package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The pipes that derive detected_level (translate.BuildDetectedLevelChain)
// each pass every block of a window, so the full chain, which knows 16 stored
// level fields and 14 body keys, costs far more than a window that holds one
// field and one key needs. One VictoriaLogs stats query tells which of them
// the window holds, and the chain is built from those alone.
//
// The answer is a mask that may only over-report. A field or key reported
// present that is not costs a pipe; one reported absent that a line holds
// would be a wrong answer. So:
//   - the probe runs over the stats query's own base and window;
//   - a stored field counts as present when any row has it non-empty;
//   - a body key counts as present when its words occur in the line (the same
//     word index the guard probes use), and only rows that no definite stored
//     level field decides are looked at, because the chain unpacks no other;
//   - an escape sequence (\u) in such a line may spell a key (unpack_json
//     decodes `level`), which the word test cannot see, so one makes
//     every body key present;
//   - a probe error, or a response that is not the expected row, yields the
//     full chain.
//
// The mask of a window is cached per tenant and base like the guard probes'
// verdicts (coveredWindowProbe): only the part older than -parse-risk-probe-settle
// is remembered, the rest is probed on every request, so a key that first
// appears in recent lines is seen at once.

// levelPresenceUndecided lists the stored fields that do not decide a row's
// level by themselves; every other level field, when non-empty, does (the
// chain's stored pick for it has no further condition).
var levelPresenceUndecided = []string{"severity", "severity_text", "severity_number"}

// levelPresenceLayout is the order of the mask: the stored fields, the body
// keys, and the escape flag.
var (
	levelPresenceStored = translate.DetectedLevelFieldNames
	levelPresenceBody   = translate.DetectedLevelBodyKeys()
)

func levelPresenceMaskLen() int { return len(levelPresenceStored) + len(levelPresenceBody) + 1 }

// notLevelWordRune is true for the runes that end a word of VictoriaLogs'
// tokenizer in a level key (ASCII letters, digits and the underscore continue it).
func notLevelWordRune(r rune) bool {
	return r != '_' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z')
}

// levelPresenceDecided is the pipe flagging the rows a definite stored level
// field decides (every other field of the mask when non-empty), which the body
// predicates leave out because the chain unpacks no body key for them.
func levelPresenceDecided() string {
	var decided []string
	for _, name := range levelPresenceStored {
		if !containsString(levelPresenceUndecided, name) {
			decided = append(decided, quoteLogsQLIdent(name)+":*")
		}
	}
	return ` | format if (` + strings.Join(decided, " OR ") + `) "1" as __p_h`
}

// levelPresencePredicate is the filter a row satisfies when it holds what mask
// position i stands for: a stored field non-empty, the words of a body key in
// the line of a row no definite stored field decides, or an escape sequence in
// such a line. The probe counts the rows satisfying it and, in the pruned
// query, the witness flags them (levelWitnessPipes), so the two cannot drift.
func levelPresencePredicate(i int) string {
	switch {
	case i < len(levelPresenceStored):
		return quoteLogsQLIdent(levelPresenceStored[i]) + ":*"
	case i < len(levelPresenceStored)+len(levelPresenceBody):
		words := strings.FieldsFunc(levelPresenceBody[i-len(levelPresenceStored)], notLevelWordRune)
		for j, w := range words {
			words[j] = "_msg:" + strconv.Quote(w)
		}
		return "-__p_h:* " + strings.Join(words, " ")
	}
	// A substring filter, not a regexp for the two bytes backslash and u: the
	// same lines, without the regexp engine over every undecided row, which
	// was most of what the witness cost.
	return `-__p_h:* _msg:*"\\u"*`
}

// levelPresenceQuery returns the probe: one row of counts, one per stored
// field, per body key and for the escape flag, in mask order.
func levelPresenceQuery(base string) string {
	counts := make([]string, levelPresenceMaskLen())
	for i := range counts {
		counts[i] = "count() if (" + levelPresencePredicate(i) + ") as p" + strconv.Itoa(i)
	}
	return base + levelPresenceDecided() + " | stats " + strings.Join(counts, ", ")
}

// levelPresenceMask runs the probe over [start, end] and returns its mask.
func (p *Proxy) levelPresenceMask(ctx context.Context, base string, start, end time.Time) (string, error) {
	params := url.Values{"query": {levelPresenceQuery(base)}, "start": {start.UTC().Format(time.RFC3339Nano)}, "end": {end.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 400 {
		return "", p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	var row map[string]string
	line, _, _ := strings.Cut(strings.TrimSpace(string(body)), "\n")
	if err := json.Unmarshal([]byte(line), &row); err != nil {
		return "", fmt.Errorf("level presence probe: %w", err)
	}
	mask := make([]byte, levelPresenceMaskLen())
	for i := range mask {
		n, ok := row["p"+strconv.Itoa(i)]
		if !ok {
			return "", fmt.Errorf("level presence probe: no count p%d", i)
		}
		mask[i] = '0'
		if v, err := strconv.ParseInt(n, 10, 64); err != nil || v > 0 {
			mask[i] = '1' // an unreadable count over-reports
		}
	}
	return string(mask), nil
}

// orMasks returns the union of two masks; an empty one is the identity.
func orMasks(a, b string) string {
	if a == "" || len(a) != len(b) {
		return b
	}
	out := []byte(a)
	for i := range out {
		if b[i] == '1' {
			out[i] = '1'
		}
	}
	return string(out)
}

// levelPresenceFromMask turns a mask into the chain's presence set.
func levelPresenceFromMask(mask string) *translate.DetectedLevelPresence {
	present := &translate.DetectedLevelPresence{}
	escaped := mask[len(mask)-1] == '1'
	for i, name := range levelPresenceStored {
		if mask[i] == '1' {
			present.Stored = append(present.Stored, name)
		}
	}
	for i, key := range levelPresenceBody {
		if escaped || mask[len(levelPresenceStored)+i] == '1' {
			present.BodyKeys = append(present.BodyKeys, key)
		}
	}
	return present
}

// fullLevelChain is the chain every route puts into a query that groups by or
// filters on detected_level; vlPostHTTP narrows it (pruneLevelChain).
var fullLevelChain = sync.OnceValue(func() string {
	return translate.BuildDetectedLevelChain(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil)
})

type levelSharedUnpackKey struct{}

// withLevelSharedUnpack tells pruneLevelChain that the chain of the requests
// under ctx also unpacks the labels of shared (see translate.SharedUnpack):
// it finds that chain by its text and builds the narrowed one with the same
// labels, which no presence mask may drop.
func withLevelSharedUnpack(ctx context.Context, shared *translate.SharedUnpack) context.Context {
	return context.WithValue(ctx, levelSharedUnpackKey{}, shared)
}

type levelChainPattern struct {
	sequence *logsql.PipeSequence
	shared   *translate.SharedUnpack
}

// The syntax package compiles every trusted rendering of the generated chain.
// A long prefix also selects the whole-query compact regexp form.
func parsedLevelChain(chain string, shared *translate.SharedUnpack) levelChainPattern {
	core := strings.TrimSuffix(chain, levelChainDelete)
	short := "* " + core
	long := `guard_padding:="` + strings.Repeat("x", 8193) + `" ~".+x.+" ` + core
	sequence, _ := logsql.CompilePipeSequence(core, logsql.GuardRegexpExact(short), logsql.GuardRegexpNewlines(short), logsql.GuardRegexpExact(long))
	return levelChainPattern{sequence: sequence, shared: shared}
}

var plainLevelChainPattern = sync.OnceValue(func() levelChainPattern { return parsedLevelChain(fullLevelChain(), nil) })

type levelChainLocation struct {
	base, rest string
	prefix     string
	shared     *translate.SharedUnpack
	phaseAfter int
	phaseText  string
	canonical  bool
}

// This memo stores only a pure parsing result, never backend data or an AST.
// Its bound includes rejected lookalikes. Each key and entry together retain at
// most 64 KiB of string payload, at most 8 MiB over the 128-entry memo.
const maxLevelChainLocations, maxLevelChainLocationBytes = 128, 16 << 10
const maxLevelChainEntryBytes = 4 * maxLevelChainLocationBytes

type levelChainMemoKey struct{ query, sharedChain string }

type levelChainMemoEntry struct {
	base, prefix, rest, phaseText string
	phaseAfter                    int
	canonical, found, usesShared  bool
}

type levelChainLocationMemo struct {
	entries sync.Map
	count   atomic.Uint32
}

var levelChainLocations levelChainLocationMemo

func locateLevelChain(ctx context.Context, text string) (levelChainLocation, bool) {
	return levelChainLocations.locate(ctx, text)
}

func (memo *levelChainLocationMemo) locate(ctx context.Context, text string) (levelChainLocation, bool) {
	if !strings.Contains(text, "__dl_s") {
		return levelChainLocation{}, false
	}
	shared, _ := ctx.Value(levelSharedUnpackKey{}).(*translate.SharedUnpack)
	key := levelChainMemoKey{query: text}
	if shared != nil {
		// The complete generated chain fingerprints the context's labels and
		// condition without retaining its pointer or mutable key slice.
		key.sharedChain = translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil, shared)
	}
	cacheable := len(text) <= maxLevelChainLocationBytes && len(key.sharedChain) <= maxLevelChainLocationBytes
	if cacheable {
		if v, ok := memo.entries.Load(key); ok {
			e := v.(levelChainMemoEntry)
			loc := levelChainLocation{base: e.base, prefix: e.prefix, rest: e.rest, phaseAfter: e.phaseAfter, phaseText: e.phaseText, canonical: e.canonical}
			if e.usesShared {
				loc.shared = shared // only the current request's context, never stored
			}
			return loc, e.found
		}
	}
	loc, found := computeLevelChainLocation(ctx, text)
	bytes := len(text) + len(key.sharedChain) + len(loc.base) + len(loc.prefix) + len(loc.rest) + len(loc.phaseText)
	cacheable = cacheable && len(loc.phaseText) <= maxLevelChainLocationBytes && bytes <= maxLevelChainEntryBytes
	if cacheable {
		if n := memo.count.Add(1); n <= maxLevelChainLocations {
			e := levelChainMemoEntry{base: loc.base, prefix: loc.prefix, rest: loc.rest, phaseText: loc.phaseText, phaseAfter: loc.phaseAfter, canonical: loc.canonical, found: found, usesShared: loc.shared != nil}
			if _, loaded := memo.entries.LoadOrStore(key, e); loaded {
				memo.count.Add(^uint32(0))
			}
		} else {
			memo.count.Add(^uint32(0))
		}
	}
	return loc, found
}

// locateLevelChain recognizes exactly one complete top-level generated pipe
// sequence. Pipe values inside a literal or nested query are never candidates.
func computeLevelChainLocation(ctx context.Context, text string) (levelChainLocation, bool) {
	if !strings.Contains(text, "__dl_s") {
		return levelChainLocation{}, false
	}
	refs := []levelChainPattern{plainLevelChainPattern()}
	if shared, _ := ctx.Value(levelSharedUnpackKey{}).(*translate.SharedUnpack); shared != nil {
		chain := translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil, shared)
		refs = append([]levelChainPattern{parsedLevelChain(chain, shared)}, refs...)
	}
	sequences := make([]*logsql.PipeSequence, len(refs))
	for i, ref := range refs {
		sequences[i] = ref.sequence
	}
	loc, ok := logsql.LocatePipeSequence(text, sequences, isLevelChainDelete)
	if !ok {
		return levelChainLocation{}, false
	}
	result := levelChainLocation{base: loc.Base, prefix: loc.Prefix, rest: loc.Rest, shared: refs[loc.Sequence].shared, phaseAfter: loc.BoundaryAfter, canonical: loc.Canonical}
	if loc.Canonical {
		result.phaseText = loc.BoundaryText
	}
	return result, true
}

func isLevelChainDelete(pipe logsql.Pipe) bool {
	d, ok := pipe.(logsql.PipeDelete)
	return ok && slices.Equal(d.Labels, []string{"__dl", "__dl_*", "__j_*", "__l_*"})
}

// phaseBoundary is the same verified chain boundary, including its optional
// scratch-field delete. No pipe of a caller-owned or cached tree is modified.
func (loc levelChainLocation) phaseBoundary(original string) (string, int) {
	if loc.canonical {
		return loc.phaseText, loc.phaseAfter
	}
	return original, loc.phaseAfter
}

func (loc levelChainLocation) splice(witness, pruned, rest string) (string, bool) {
	if loc.canonical {
		if witness != "" {
			return loc.base + " " + witness + " " + pruned + rest, true
		}
		return loc.base + " " + pruned + rest, true
	}
	return loc.prefix + witness + " " + pruned + rest, true
}

// levelChainDelete ends the chain; the native route drops it from its query,
// so the chain is matched and replaced without it.
const levelChainDelete = " | delete __dl, __dl_*, __j_*, __l_*"

// levelWitness marks a stats_query_range request whose chain was pruned and
// which therefore carries the witness (see pruneLevelChain).
type levelWitness struct{ base string }

type levelFullChainKey struct{}

// pruneLevelChain narrows the detected_level chain of a stats_query_range
// request to the fields and keys its window holds. The pipes before the chain
// are the rows the chain reads, so they are the probe's base; the request's
// start and end are its window. Other requests (an instant query has no
// window to probe), a probe that fails, and a query without the chain keep
// the query as it is.
//
// The mask the probe gave may be older than the data: a line that arrives
// late for a timestamp the cache covers, holding a field or key the pruned
// chain no longer reads, would be misread. So the pruned query also carries a
// witness: pipes flagging every row that holds what the mask left out (the
// probe's own predicates, levelWitnessPipes) as a field the stats group by,
// which levelWitnessResponse reads back; a flagged row sends the request again
// with the full chain, which is exact. The witness costs one more predicate
// pass over the rows, on the same scan.
func (p *Proxy) pruneLevelChain(ctx context.Context, path string, params url.Values) (url.Values, *levelWitness) {
	if full, _ := ctx.Value(levelFullChainKey{}).(bool); full {
		return params, nil
	}
	if done, _ := ctx.Value(levelPrunedKey{}).(*levelPruned); done != nil && done.path == path && sameStatsParams(done.sent, params) {
		return done.out, done.witness // pruned before the caller took its stats slot
	}
	query := params.Get("query")
	// One chain only: its base is the probe's, and a second chain (a query of
	// several segments) may sit on a different one. The read of the streams
	// without a level label (levelLessRead) is narrowed on the instant stats
	// route too, and its witness rides every stats pipe, as it does on the read
	// that picks min's or max's text (extremePickRead).
	levelLess := levelLessRead(ctx)
	statsPath := path == "/select/logsql/stats_query_range" || levelLess && path == "/select/logsql/stats_query"
	if !statsPath {
		return params, nil
	}
	loc, found := locateLevelChain(ctx, query)
	if !found {
		return params, nil
	}
	from, okFrom := parseFlexibleUnixNanos(params.Get("start"))
	to, okTo := parseFlexibleUnixNanos(params.Get("end"))
	if !okFrom || !okTo {
		return params, nil
	}
	base := translate.DetectedLevelProbeBase(loc.base)
	mask := p.detectedLevelMaskAhead(ctx, base, time.Unix(0, from), time.Unix(0, to))
	if mask == "" {
		return params, nil
	}
	pruned := translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, levelPresenceFromMask(mask), loc.shared)
	pruned = strings.TrimSuffix(pruned, levelChainDelete)
	// The witness precedes the chain, whose last pipe overwrites the stored
	// detected_level field: the rows are as the probe read them.
	rest := loc.rest
	rest, deleted := strings.CutPrefix(rest, levelChainDelete)
	witness := levelWitnessPipes(mask)
	if witness != "" {
		grouped, ok := withWitnessGroup(rest)
		if !ok && (levelLess || extremePickRead(ctx)) {
			grouped, ok = logsql.WithGroupKeyInEveryStats(rest, levelWitnessField)
		}
		if !ok {
			return params, nil // a stats pipe the witness cannot ride: the full chain
		}
		rest = grouped
	}
	if deleted {
		pruned += levelChainDelete
	}
	text, ok := loc.splice(witness, pruned, rest)
	if !ok {
		return params, nil
	}
	out := cloneURLValues(params)
	out.Set("query", text)
	if witness == "" {
		return out, nil
	}
	return out, &levelWitness{base: base}
}

type levelPrunedKey struct{}

// levelPruned is a request pruned (pruneLevelChain) ahead of vlPostHTTP.
type levelPruned struct {
	path      string
	sent, out url.Values
	witness   *levelWitness
}

func sameStatsParams(a, b url.Values) bool {
	return a.Get("query") == b.Get("query") && a.Get("start") == b.Get("start") && a.Get("end") == b.Get("end")
}

// pruneBeforeSlot prunes a stats_query_range request before its caller takes a
// stats_query_range slot (-stats-query-range-concurrency): the presence probe
// is a request of its own that may queue for backend admission, and a slot
// must not wait for it. The returned context makes vlPostHTTP use the result.
// A request that unwrap checks rewrite on its way is left to vlPostHTTP.
func (p *Proxy) pruneBeforeSlot(ctx context.Context, params url.Values) context.Context {
	const path = "/select/logsql/stats_query_range"
	if p.statsQueryRangeSem == nil || unwrapCheckFrom(ctx) != nil {
		return ctx
	}
	// Appended stats can select the compact regexp form after translation.
	// Match vlPostHTTP's normalization before computing the witness and taking
	// the stats slot; the guard clones changed parameters without mutating callers.
	params = guardOutboundQuery(params, p.exactRegexps())
	out, witness := p.pruneLevelChain(ctx, path, params)
	// Kept even when nothing was narrowed (no chain, or a probe that failed):
	// vlPostHTTP must not probe again.
	return context.WithValue(ctx, levelPrunedKey{}, &levelPruned{path: path, sent: params, out: out, witness: witness})
}

// levelWitnessField is the field the witness pipes set to 1 on a row holding
// what the pruned chain no longer reads; the stats group by it.
const levelWitnessField = translate.LevelWitnessField

// levelWitnessPipes returns the pipes flagging a row that holds a stored field
// or a body key the mask left out, or "" when it left out nothing.
func levelWitnessPipes(mask string) string {
	var left []string
	for i := 0; i < len(mask); i++ {
		if mask[i] != '1' {
			left = append(left, "("+levelPresencePredicate(i)+")")
		}
	}
	if len(left) == 0 {
		return ""
	}
	return strings.TrimPrefix(levelPresenceDecided()+` | format if (`+strings.Join(left, " OR ")+`) "1" as `+levelWitnessField, " ")
}

// withWitnessGroup adds the witness field to the group-by of the first (and
// only) stats pipe of the pipes after the chain, or reports false when they
// hold no stats pipe it can extend.
func withWitnessGroup(rest string) (string, bool) {
	const stats = " | stats "
	at := strings.Index(rest, stats)
	if at < 0 || strings.Count(rest, stats) != 1 || strings.Contains(rest[:at], " | fields ") {
		// A fields pipe (keep) would drop the witness before the stats read it.
		return "", false
	}
	tail := rest[at+len(stats):]
	if !strings.HasPrefix(tail, "by (") {
		return rest[:at] + stats + "by (" + levelWitnessField + ") " + tail, true
	}
	end := strings.IndexByte(tail, ')')
	if end < 0 || strings.ContainsAny(tail[len("by ("):end], "\"`'(") {
		return "", false
	}
	return rest[:at] + stats + tail[:end] + ", " + levelWitnessField + tail[end:], true
}

// levelWitnessResponse reads the answer to a request carrying the witness and
// reports whether a row was flagged (or the answer is too large to check), in
// which case the request is sent again with the full chain. Otherwise the
// witness field, empty in every group, is taken out of the labels.
//
// A body past the stats body bound is flagged too (the full chain's answer is read in its place), except for a read
// whose caller reads its steps again in time chunks when it passes the bound (statsReadMeter.chunks): the full
// chain's answer holds the same groups without the witness, so it would pass the bound as well, and the read ends
// with the overflow at once instead of after a second read of the whole range.
func (p *Proxy) levelWitnessResponse(ctx context.Context, resp *http.Response) (flagged bool, err error) {
	if resp.StatusCode != http.StatusOK {
		return false, nil
	}
	body, err := readBodyLimited(resp.Body, maxStatsBucketResponseBytes)
	_ = resp.Body.Close()
	if errors.Is(err, errBodyTooLarge) && statsReadChunks(ctx) {
		return false, err
	}
	if errors.Is(err, errBodyTooLarge) || bytes.Contains(body, []byte(`"`+levelWitnessField+`":"1"`)) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	body = withoutEmptyWitness(body)
	resp.Body = newMemoryBody(body)
	resp.ContentLength = int64(len(body))
	resp.Header.Del("Content-Length")
	return false, nil
}

// withoutEmptyWitness takes the empty witness label out of every group of body in one pass, with the comma that joins
// it to the label before it, else to the one after it: as removing every `,"__lw":""`, then every `"__lw":"",`, then
// every `"__lw":""` would, without a copy of the body per form. The body is rewritten in place (it is the reader's
// own copy): what is kept moves forward over what is cut, so nothing is written before it is read.
func withoutEmptyWitness(body []byte) []byte {
	empty := []byte(`"` + levelWitnessField + `":""`)
	at := bytes.Index(body, empty)
	if at < 0 {
		return body
	}
	w, r := 0, 0
	for at >= 0 {
		from, to := r+at, r+at+len(empty)
		switch {
		case from > r && body[from-1] == ',':
			from--
		case to < len(body) && body[to] == ',':
			to++
		}
		w += copy(body[w:], body[r:from])
		r = to
		at = bytes.Index(body[r:], empty)
	}
	w += copy(body[w:], body[r:])
	return body[:w]
}

// detectedLevelPresence returns the level fields and body keys the stats query
// over [start, end] on base can read, or nil (the full chain) when they
// cannot be told.
func (p *Proxy) detectedLevelPresence(ctx context.Context, base string, start, end time.Time) *translate.DetectedLevelPresence {
	mask := p.detectedLevelMask(ctx, base, start, end)
	if mask == "" {
		return nil
	}
	return levelPresenceFromMask(mask)
}

// detectedLevelMask is the presence mask of the window, or "" when it cannot
// be told.
func (p *Proxy) detectedLevelMask(ctx context.Context, base string, start, end time.Time) string {
	mask, _, err := p.coveredWindowProbe(ctx, levelPresenceKey(ctx, base), start, end, func(from, to time.Time, acc string) (string, bool, error) {
		found, err := p.levelPresenceMask(ctx, base, from, to)
		return orMasks(acc, found), false, err
	})
	if err != nil || len(mask) != levelPresenceMaskLen() {
		return ""
	}
	return mask
}

// detectedLevelMaskAhead is detectedLevelMask for a read that carries the
// witness (pruneLevelChain). When the cached mask of base covers the window's
// start and only the window's newer part is unchecked (a near-now chart whose
// window moved since the last probe, which is every refresh: the last
// -parse-risk-probe-settle is never remembered), the cached mask answers at
// once and the probe of that part runs in the background, extending the entry
// as the synchronous probe would. A Logs Drilldown level chart then waits for
// one VictoriaLogs round instead of the probe's round and then the read's.
//
// The answer does not depend on the probe having run: a row of the unchecked
// part holding a field or key the mask leaves out is flagged by the witness,
// which drops the mask and reads the full chain (vlPostHTTP), exactly as for a
// late line inside the checked part. Any other window probes first, as before.
//
// A request marked by the route parity harness (deterministicProbes) probes
// first: its VictoriaLogs calls must not depend on when a background probe
// ends, and probing first sends the calls the background would.
func (p *Proxy) detectedLevelMaskAhead(ctx context.Context, base string, start, end time.Time) string {
	if mask, ok := windowLevelMaskFor(ctx, base, start, end); ok {
		return mask // the bucket merge probed the whole window once for its time parts (root_level_mask.go)
	}
	if p.cache != nil && p.parseRiskProbeCacheTTL > 0 && !deterministicProbes(ctx) {
		key := p.windowProbeKey(ctx, levelPresenceKey(ctx, base))
		if entry, ok := p.levelPresenceEntry(ctx, key); ok && !start.Before(entry.from) && !start.After(entry.to) && end.After(entry.to) {
			p.observeInternalOperation(ctx, levelPresenceOperation, "cached_ahead", 0)
			p.refreshLevelPresence(ctx, key, base, end)
			return entry.mask
		}
	}
	return p.detectedLevelMask(ctx, base, start, end)
}

// levelPresenceOperation names the presence probe's internal operation
// (loki_vl_proxy_internal_operation_*): cached_ahead counts reads answered
// from the cached mask with the probe moved to the background, whose outcome
// (operation detected_level_presence_refresh) is refreshed, covered,
// superseded, skipped or failed.
const levelPresenceOperation = "detected_level_presence"

// levelPresenceCached is the cached mask of a base and the window it covers,
// as coveredWindowProbe stores it ("from to mask").
type levelPresenceCached struct {
	raw      string
	from, to time.Time
	mask     string
	ttl      time.Duration // what is left of the entry's life
}

func (p *Proxy) levelPresenceEntry(ctx context.Context, key string) (levelPresenceCached, bool) {
	raw, remaining, ok := p.cacheGetWithTTL(ctx, p.cache, key)
	if !ok {
		return levelPresenceCached{}, false
	}
	parts := strings.SplitN(string(raw), " ", 3)
	if len(parts) != 3 || len(parts[2]) != levelPresenceMaskLen() {
		return levelPresenceCached{}, false
	}
	fromNs, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return levelPresenceCached{}, false
	}
	toNs, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return levelPresenceCached{}, false
	}
	return levelPresenceCached{raw: string(raw), from: time.Unix(0, fromNs), to: time.Unix(0, toNs), mask: parts[2], ttl: remaining}, true
}

// extendLevelPresence probes the part of the window after the cached entry of
// base, up to end, and extends the entry with what it found, keeping the
// entry's expiry and never covering the last -parse-risk-probe-settle
// (coveredWindowProbe's rules). An entry that changed while the probe ran is
// left as it is: the witness may have dropped it for a row the mask missed,
// and the extension must not bring that mask back.
func (p *Proxy) extendLevelPresence(ctx context.Context, key, base string, end time.Time) string {
	entry, ok := p.levelPresenceEntry(ctx, key)
	if !ok {
		return "superseded"
	}
	if !end.After(entry.to) {
		return "covered"
	}
	found, err := p.levelPresenceMask(ctx, base, entry.to, end)
	if err != nil {
		if isHeavyQueryQueueFull(err) {
			return "skipped" // a busy replica: the next read uses the entry as it is
		}
		if ctx.Err() != nil {
			return "stopped"
		}
		return "failed"
	}
	now, ok := p.levelPresenceEntry(ctx, key)
	if !ok || now.raw != entry.raw {
		return "superseded"
	}
	coveredTo := end
	if settled := cache.Now().Add(-p.parseRiskProbeSettle); coveredTo.After(settled) {
		coveredTo = settled
	}
	if coveredTo.After(entry.to) && now.ttl > 0 {
		p.cache.SetLocalOnlyWithTTL(key, []byte(fmt.Sprintf("%d %d %s", entry.from.UnixNano(), coveredTo.UnixNano(), orMasks(entry.mask, found))), now.ttl)
	}
	return "refreshed"
}

// levelPresenceRefreshes runs the presence probes moved off a read's path
// (detectedLevelMaskAhead): one at a time per cached entry, stopped when the
// proxy shuts down.
type levelPresenceRefreshes struct {
	mu       sync.Mutex
	stopped  context.Context
	stop     context.CancelFunc
	wg       sync.WaitGroup
	inFlight map[string]struct{} // entry keys with a probe running
}

// refreshLevelPresence runs extendLevelPresence in the background. The probe
// is the one the read would have made before (no VictoriaLogs call is added);
// it does not count against the request and never waits for an admission
// slot. A read whose entry already has a probe running starts none: that
// probe covers the window up to its own end, and the next read probes the rest.
func (p *Proxy) refreshLevelPresence(ctx context.Context, key, base string, end time.Time) {
	s := &p.levelPresenceAhead
	s.mu.Lock()
	if s.stopped == nil {
		s.stopped, s.stop = context.WithCancel(context.Background())
	}
	stopped := s.stopped
	if _, running := s.inFlight[key]; running || stopped.Err() != nil {
		s.mu.Unlock()
		return
	}
	if s.inFlight == nil {
		s.inFlight = make(map[string]struct{})
	}
	s.inFlight[key] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()
	detached := withBackgroundInventory(context.WithValue(context.WithoutCancel(ctx), requestTelemetryKey, (*requestTelemetry)(nil)))
	go func() {
		defer s.wg.Done()
		defer func() {
			s.mu.Lock()
			delete(s.inFlight, key)
			s.mu.Unlock()
		}()
		started := time.Now()
		bg, cancel := context.WithTimeout(detached, p.labelBackgroundTimeout())
		defer cancel()
		defer context.AfterFunc(stopped, cancel)()
		outcome := p.extendLevelPresence(bg, key, base, end)
		p.observeInternalOperation(bg, levelPresenceOperation+"_refresh", outcome, time.Since(started))
	}()
}

// stopLevelPresenceRefreshes stops the background presence probes and waits
// for them (bounded by ctx).
func (p *Proxy) stopLevelPresenceRefreshes(ctx context.Context) {
	s := &p.levelPresenceAhead
	s.mu.Lock()
	if s.stopped == nil {
		s.stopped, s.stop = context.WithCancel(context.Background())
	}
	s.stop()
	s.mu.Unlock()
	waitKeepWarm(ctx, &s.wg)
}

func levelPresenceKey(ctx context.Context, base string) string {
	return "level-presence:v1:" + getOrgID(ctx) + ":" + base
}

// dropLevelPresence forgets the mask of base: a row it did not account for
// appeared.
func (p *Proxy) dropLevelPresence(ctx context.Context, base string) {
	if p.cache != nil {
		p.cache.Invalidate(p.windowProbeKey(ctx, levelPresenceKey(ctx, base)))
	}
}

// windowProbeKey is the key coveredWindowProbe stores key under: what a
// window holds depends on what the caller may see, the tenant, the routing and
// the forwarded identity, as for every cached response.
func (p *Proxy) windowProbeKey(ctx context.Context, key string) string {
	return key + ":scope:" + p.contextScopeFingerprint(ctx)
}

// coveredWindowProbe runs check over the parts of [start, end] that the entry
// under key does not already cover, passing it what the entry (and the parts
// checked before) found, and returns what the last check returned; a check that
// stops, or fails, ends the run and nothing is remembered. The entry covers a
// window per tenant and key, so a refresh or a wider range checks only the
// uncovered part. It never covers time later than -parse-risk-probe-settle
// before now, whatever the window, so lines arriving late for recent
// timestamps are checked on every request, and it keeps the age of the check
// that covered each part: extending an entry leaves its expiry where it was,
// because a part checked long ago must not look checked now.
//
// A request marked by a test harness (deterministicProbes) neither reads nor writes the entry: concurrent parts of
// one request (the time chunks of a read) would otherwise each probe what the others had not yet covered, so the
// windows sent would depend on which part probed first. It checks each window once per request instead
// (deterministicMark.window): parts that ask for the same window share one check.
func (p *Proxy) coveredWindowProbe(ctx context.Context, key string, start, end time.Time, check func(from, to time.Time, acc string) (string, bool, error)) (string, bool, error) {
	if deterministicProbes(ctx) {
		return deterministicMarkOf(ctx).window(ctx, p.windowProbeKey(ctx, key), start, end, func() (string, bool, error) { return check(start, end, "") })
	}
	if p.cache == nil {
		return check(start, end, "")
	}
	key = p.windowProbeKey(ctx, key)
	type window struct{ from, to time.Time }
	todo := []window{{start, end}}
	coveredFrom, coveredTo := start, end
	acc, ttl := "", p.parseRiskProbeCacheTTL
	if raw, remaining, ok := p.cacheGetWithTTL(ctx, p.cache, key); ok {
		parts := strings.SplitN(string(raw), " ", 3)
		var fromNs, toNs int64
		var err error
		if len(parts) == 3 {
			fromNs, err = strconv.ParseInt(parts[0], 10, 64)
			if err == nil {
				toNs, err = strconv.ParseInt(parts[1], 10, 64)
			}
		}
		cachedFrom, cachedTo := time.Unix(0, fromNs), time.Unix(0, toNs)
		if len(parts) == 3 && err == nil && !start.After(cachedTo) && !end.Before(cachedFrom) {
			acc = parts[2]
			if remaining < ttl {
				ttl = remaining
			}
			todo = todo[:0]
			if start.Before(cachedFrom) {
				todo = append(todo, window{start, cachedFrom})
			} else {
				coveredFrom = cachedFrom
			}
			if end.After(cachedTo) {
				todo = append(todo, window{cachedTo, end})
			} else {
				coveredTo = cachedTo
			}
		}
	}
	for _, w := range todo {
		var stop bool
		var err error
		if acc, stop, err = check(w.from, w.to, acc); err != nil || stop {
			return acc, stop, err
		}
	}
	if settled := cache.Now().Add(-p.parseRiskProbeSettle); coveredTo.After(settled) {
		coveredTo = settled
	}
	if len(todo) > 0 && ttl > 0 && coveredTo.After(coveredFrom) {
		// Only a window that was actually checked refreshes the entry (see above).
		p.cache.SetLocalOnlyWithTTL(key, []byte(fmt.Sprintf("%d %d %s", coveredFrom.UnixNano(), coveredTo.UnixNano(), acc)), ttl)
	}
	return acc, false, nil
}

// The fields a plan reading detected_level groups by when the stored level
// fields alone decide it (orderedJSONStatsBucketsWithReason): copies of the
// stored detected_level and level, taken before any unpack so that a body key
// never looks stored.
const (
	storedDetectedLevelField = "__dl_d"
	storedLevelField         = "__dl_l"
)

// storedLevelSeries gives each series of a stats query grouped by the stored
// level fields its detected_level label, applies the filters on it, and reports
// false when a series is one the stored fields do not decide exactly: no
// stored level (the line decides), or a stored detected_level (a stream label
// keeps its stored spelling, structured metadata is normalised; the stats
// cannot tell them apart). A stored detected_level outranks level, which
// outranks every later field, so a series with a level needs no other field.
func storedLevelSeries(series map[string]manualSeriesSamples, filters []translator.DropCondition) (map[string]manualSeriesSamples, bool) {
	out := make(map[string]manualSeriesSamples, len(series))
	for key, entry := range series {
		stored := entry.Metric[storedLevelField]
		if stored == "" || entry.Metric[storedDetectedLevelField] != "" {
			return nil, false
		}
		level := translate.NormalizeStoredLevel(stored)
		keep := true
		for _, filter := range filters {
			keep = keep && filter.Matches(level)
		}
		if !keep {
			continue
		}
		metric := maps.Clone(entry.Metric)
		metric["detected_level"] = level
		entry.Metric = metric
		out[key] = entry
	}
	return out, true
}

// levelNeedsChain reports whether a window of base held rows the stored level
// fields do not decide, so the next ask goes to the chain at once; the verdict
// expires with the guard verdicts, so data that changes is tried again.
func (p *Proxy) levelNeedsChain(ctx context.Context, base string) bool {
	if p.cache == nil {
		return false
	}
	_, _, ok := p.cacheGetWithTTL(ctx, p.cache, levelNeedsChainKey(p, ctx, base))
	return ok
}

func (p *Proxy) markLevelNeedsChain(ctx context.Context, base string) {
	if p.cache != nil && p.parseRiskProbeCacheTTL > 0 {
		p.cache.SetLocalOnlyWithTTL(levelNeedsChainKey(p, ctx, base), []byte("1"), p.parseRiskProbeCacheTTL)
	}
}

// levelShapeSeparator follows the base in the verdict of one query shape, which
// a read past the group guard leaves (the same rows may answer a query with
// fewer groups from the stored fields).
const levelShapeSeparator = "\x00"

func levelNeedsChainKey(p *Proxy, ctx context.Context, base string) string {
	if at := strings.Index(base, levelShapeSeparator); at >= 0 {
		// the shape is long: its digest stands for it
		sum := sha256.Sum256([]byte(base[at+1:]))
		base = base[:at+1] + hex.EncodeToString(sum[:8])
	}
	return "level-needs-chain:v1:" + getOrgID(ctx) + ":" + p.contextScopeFingerprint(ctx) + ":" + base
}
