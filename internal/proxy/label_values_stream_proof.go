package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/valyala/fastjson"
	"golang.org/x/sync/errgroup"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// Stream label values without building every stream.
//
// VictoriaLogs answers stream_field_values by building every stream of the
// window: on the e2e generator about 324,000 streams a day, so the values of
// a low-cardinality stream label (a namespace, an env) over 24 h cost about
// 1 s of VictoriaLogs time whatever the bucket plan, against Loki's 0.1 s
// from its index. field_values reads the field's column instead, in a few
// milliseconds, but it is not exact for a stream label: VictoriaLogs' Loki
// push route appends structured metadata after the stream labels, so a row
// whose structured metadata repeats a stream label's name lists the metadata
// value under that name and can hide the label's own value.
//
// streamLabelValuesByProof uses a same-field equality or field_values
// to propose candidates and proves the answer with stream filters, which read the
// stream index and never the column:
//   - each candidate v is kept only when {F="v"} <query> matches a row: a
//     stream with label F="v" holds a row of the query in the window, which
//     is what puts v in stream_field_values;
//   - {F!="", F!="v1", ..., F!="vN"} <query> must match no row: no stream
//     with any other value of F holds a row of the query in the window.
//
// The kept candidates are then exactly the stream label's values over the
// window, whatever the columns hold. When the second probe finds a row (a
// value only the stream knows), when there are more than
// streamLabelProofMaxValues candidates (a pod or ID label, whose probes would
// cost more than the listing), or when any call fails, the caller lists the
// values with stream_field_values as before. A wide name is remembered for an
// hour per tenant, auth scope, name and query, so its later listings skip the
// candidate call.

// streamLabelProofMaxValues bounds the candidates one listing probes.
const streamLabelProofMaxValues = 64

// fitsLabelProofBudget applies the same fan-out cutoff to column candidates,
// exclusion filters and stored service names. Overflow selects the full
// listing. It never truncates an answer or rejects a client request.
func fitsLabelProofBudget(values []string) bool {
	return len(values) <= streamLabelProofMaxValues
}

// streamLabelProofMinWindow is the shortest window for a candidate listing. Over an
// hour the window's streams are few and its bucket listings as fast as the
// proof's calls (isolated stack, 2026-11-29: a first 1h env listing 0.016-0.024 s
// from buckets, 0.06-0.07 s proved, the stream filter's first lookup of a
// window costing VictoriaLogs 20-40 ms), so short windows keep the buckets
// unless an exact selector supplies the candidate without a listing.
const streamLabelProofMinWindow = 3 * time.Hour

// streamLabelProofWideTTL is how long a name with too many values skips the proof.
const streamLabelProofWideTTL = time.Hour

// streamLabelValuesByProof returns the values of stream label field over the
// listing's params (query and range) and true, or false when the caller must
// list them with stream_field_values.
func (p *Proxy) streamLabelValuesByProof(ctx context.Context, field string, params url.Values) ([]string, bool) {
	candidate, applies := p.streamLabelProofApplies(ctx, field, params)
	if !applies {
		return nil, false
	}
	// Both query probes stand in for a stream listing. Match its delete
	// policy even though the wire endpoint reads rows. Detected fields
	// explicitly filter listings too and must keep their filter.
	if deleteFilterModeFrom(ctx) == deleteFilterRows {
		ctx = withDeleteUnfilteredRoute(ctx)
	}
	query := strings.TrimSpace(params.Get("query"))
	wideKey := p.metadataFieldNamesCacheKey(ctx, "lvproof-wide:", url.Values{"field": {field}, "query": {query}})
	if _, wide := p.cacheGet(ctx, p.cache, wideKey); wide {
		p.observeInternalOperation(ctx, "label_values_stream_proof", "wide", 0)
		return nil, false
	}
	started := time.Now()
	// The label name is quoted: VictoriaLogs reads a quoted stream label name, dotted or not.
	name := strconv.Quote(field)
	matcher := func(op, value string) logsql.LabelMatcher {
		return logsql.LabelMatcher{Name: name, Op: op, Value: value}
	}
	// A newline ends a trailing "# comment" in the query.
	scoped := func(matchers ...logsql.LabelMatcher) string {
		return logsql.StreamFilter{Matchers: matchers}.String() + " (" + query + "\n)"
	}

	if candidate == "" && isNamesOnlyListing(ctx) && p.metadataScanLimiter != nil {
		exclude := []logsql.LabelMatcher{matcher("!=", "")}
		var values []string
		for range 2 {
			scope := query
			if len(exclude) > 1 {
				scope = scoped(exclude...)
			}
			vals, complete, ok := p.boundedStreamWitnesses(ctx, params, scope, field)
			if !ok {
				break
			}
			if len(vals) == 0 {
				// An empty body has no count. Confirm it independently.
				if found, err := p.streamProofMatches(ctx, params, scoped(exclude...)); err != nil || found {
					break
				}
			}
			if len(values)+len(vals) > witnessGroups {
				return nil, false
			}
			values = append(values, vals...)
			if complete {
				sort.Strings(values)
				return values, true
			}
			if !fitsLabelProofBudget(values) {
				return nil, false
			}
			for _, v := range vals {
				exclude = append(exclude, matcher("!=", v))
			}
		}
	}

	candidates, err := p.streamProofCandidates(ctx, field, params, candidate, scoped(matcher("!=", "")))
	if err != nil {
		p.observeInternalOperation(ctx, "label_values_stream_proof", "error", time.Since(started))
		return nil, false
	}
	if !fitsLabelProofBudget(candidates) {
		p.cache.SetWithTTL(wideKey, []byte("1"), streamLabelProofWideTTL)
		p.observeInternalOperation(ctx, "label_values_stream_proof", "wide", time.Since(started))
		return nil, false
	}

	rest := make([]logsql.LabelMatcher, 0, len(candidates)+1)
	rest = append(rest, matcher("!=", ""))
	for _, v := range candidates {
		rest = append(rest, matcher("!=", v))
	}
	kept := make([]bool, len(candidates))
	// The probes are a few milliseconds each and are not cancelled when one
	// decides the outcome: a cancelled call is logged as a failed upstream read.
	var unlisted bool
	var group errgroup.Group
	group.SetLimit(p.metadataInventoryParallelism)
	group.Go(func() error {
		found, err := p.streamProofMatches(ctx, params, scoped(rest...))
		unlisted = found
		return err
	})
	for i, v := range candidates {
		group.Go(func() error {
			found, err := p.streamProofMatches(ctx, params, scoped(matcher("=", v)))
			kept[i] = found
			return err
		})
	}
	if err := group.Wait(); err != nil || unlisted {
		outcome := "error"
		if unlisted {
			outcome = "unlisted"
		}
		p.observeInternalOperation(ctx, "label_values_stream_proof", outcome, time.Since(started))
		return nil, false
	}
	// All probes have finished. Compact the private candidate slice in place.
	values := candidates[:0]
	for i, v := range candidates {
		if kept[i] {
			values = append(values, v)
		}
	}
	clear(candidates[len(values):])
	sort.Strings(values)
	p.observeInternalOperation(ctx, "label_values_stream_proof", "proved", time.Since(started))
	return values, true
}

// exactStreamCandidate accepts only a single equality on the resolved field.
// The value is a hint until both stream probes succeed.
func exactStreamCandidate(field, query string) string {
	name, value := exactLabelPredicate(query)
	if name != field {
		return ""
	}
	return value
}

func streamEqualityText(field, value string) string {
	return logsql.StreamFilter{Matchers: []logsql.LabelMatcher{{Name: strconv.Quote(field), Op: "=", Value: value}}}.String()
}

func exactLabelPredicate(query string) (string, string) {
	sc := logsql.NewScanner(query)
	name := sc.Next()
	stream := name.Typ == logsql.TokLBrace
	op := logsql.TokColonEq
	if stream {
		name = sc.Next()
		op = logsql.TokEq
	}
	if (name.Typ != logsql.TokIdent && name.Typ != logsql.TokString) || sc.Next().Typ != op {
		return "", ""
	}
	value := sc.Next()
	if value.Typ != logsql.TokString || (stream && sc.Next().Typ != logsql.TokRBrace) || sc.Next().Typ != logsql.TokEOF {
		return "", ""
	}
	return name.Val, value.Val
}

// streamProofCandidates avoids a column listing when the resolved field
// already has an exact value. Even then a column may hide a different stream
// label. Both the membership and completeness probes still run.
func (p *Proxy) streamProofCandidates(ctx context.Context, field string, params url.Values, candidate, scope string) ([]string, error) {
	if candidate != "" {
		return []string{candidate}, nil
	}
	candidateParams := streamProofParams(params)
	candidateParams.Set("field", field)
	candidateParams.Set("query", scope)
	candidateParams.Set("limit", strconv.Itoa(streamLabelProofMaxValues+2)) // the empty value and one more
	// Every call of the proof takes a slot of -metadata-inventory-max-concurrent-reads, as a bucket scan does.
	items, err := p.fetchInventoryRead(ctx, "/select/logsql/field_values", candidateParams)
	if err != nil {
		return nil, err
	}
	candidates := make([]string, 0, len(items))
	for _, item := range items {
		if item.Value != "" {
			candidates = append(candidates, item.Value)
		}
	}
	return candidates, nil
}

// streamLabelProofApplies reports whether a stream label listing may be
// answered by streamLabelValuesByProof: a whole listing (no limit, no
// search) of a query made of filters only (inventoryQueryShape's countable
// shape: no pipes, no _time filter, no word or phrase filter), not a warm
// fill (which keeps the listing's hour buckets), and not one whose buckets
// are already in memory (a refresh of a warmed or recent window, answered
// from them). It returns the exact candidate, if any, for the two probes.
func (p *Proxy) streamLabelProofApplies(ctx context.Context, field string, params url.Values) (string, bool) {
	if p == nil || p.cache == nil || field == "" || isInventoryWarm(ctx) || p.streamLabelProofOff {
		return "", false
	}
	if limit := strings.TrimSpace(params.Get("limit")); limit != "" && limit != "0" {
		return "", false
	}
	if params.Get("q") != "" || params.Get("filter") != "" {
		return "", false
	}
	if _, countable := inventoryQueryShape(params.Get("query")); !countable {
		return "", false
	}
	if p.metadataInventoryParallelism <= 0 {
		return "", false
	}
	startNs, okStart := parseLokiTimeToUnixNano(params.Get("start"))
	endNs, okEnd := parseLokiTimeToUnixNano(params.Get("end"))
	if !okStart || !okEnd || endNs-startNs < int64(time.Hour) {
		return "", false
	}
	candidate := exactStreamCandidate(field, strings.TrimSpace(params.Get("query")))
	if candidate == "" && endNs-startNs < int64(streamLabelProofMinWindow) {
		return "", false
	}
	return candidate, !p.inventoryMiddleCached(ctx, "/select/logsql/stream_field_values", withField(params, field))
}

// inventoryMiddleCached reports whether the middle hour or day bucket of a
// listing's plan is in memory, the same test coverFinePieces makes before it
// trusts the cached part of a window.
func (p *Proxy) inventoryMiddleCached(ctx context.Context, path string, params url.Values) bool {
	plan, ok := p.inventoryPlan(path, params, time.Now())
	if !ok {
		return false
	}
	var whole []inventorySegment
	for _, seg := range plan {
		if seg.level == 0 || seg.level == 1 {
			whole = append(whole, seg)
		}
	}
	if len(whole) == 0 {
		return false
	}
	base := p.inventoryKeyBase(ctx, path, params)
	key := inventoryBucketKey(base, whole[len(whole)/2])
	if _, cached := p.cache.Peek(key); cached {
		return true
	}
	if p.indexStore == nil {
		return false
	}
	// The marker and the segments are read from this replica's memory and
	// disk: after a restart both are on disk only, and the segments answer
	// faster than the proof (which then falls back to one full listing).
	if marker, ok := p.cache.GetLocal(base + ":oversize"); !ok || string(marker) != inventoryIndexedMarker {
		return false
	}
	_, cached := p.indexStore.get(IndexKindLabelValues, getOrgID(ctx), key, false)
	return cached
}

func withField(params url.Values, field string) url.Values {
	out := make(url.Values, len(params)+1)
	for k, vs := range params {
		out[k] = vs
	}
	out.Set("field", field)
	return out
}

// streamProofParams copies a listing's params without the listing's own.
func streamProofParams(params url.Values) url.Values {
	out := make(url.Values, len(params))
	for k, vs := range params {
		switch k {
		case "field", "limit", "q", "filter", "query":
			continue
		}
		out[k] = append([]string(nil), vs...)
	}
	return out
}

// streamProofMatches reports whether query matches a row in the listing's range.
func (p *Proxy) streamProofMatches(ctx context.Context, listing url.Values, query string) (bool, error) {
	params := streamProofParams(listing)
	params.Set("query", query+"\n"+logsql.PipeLimit{N: 1}.String()+" "+logsql.PipeFields{Labels: []string{"_time"}}.String())
	body, err := p.streamProbeBody(ctx, params, 4<<10)
	if err != nil {
		return false, err
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return false, nil
	}
	// The request selects one timestamp. A malformed body is not a witness.
	var row struct {
		Time string `json:"_time"`
	}
	if err := json.Unmarshal(body, &row); err != nil {
		return false, err
	}
	if _, ok := parseVLTimeNanos(row.Time); !ok {
		return false, errors.New("invalid metadata probe timestamp")
	}
	return true, nil
}

func (p *Proxy) streamProbeBody(ctx context.Context, params url.Values, capBytes int64) ([]byte, error) {
	if !p.breaker.Allow() {
		return nil, errors.New("circuit breaker open")
	}
	if l := p.inventoryReads; l != nil {
		release, err := l.acquireUntil(ctx, getOrgID(ctx), time.Now().Add(24*time.Hour))
		if err != nil {
			return nil, err
		}
		defer release()
	}
	resp, err := p.vlGetInner(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, capBytes)
	if err != nil {
		return nil, err
	}
	if err := p.metadataReadError(resp.StatusCode, body); err != nil {
		return nil, err
	}
	return body, nil
}

// Group only a bounded prefix. One extra input row or output group
// detects truncation. The independent 32 KiB response bound and tenant
// cap still apply. The exclusion expression retains its smaller limit.
const witnessRows = 4096
const witnessGroups = 1024

func (p *Proxy) boundedStreamWitnesses(ctx context.Context, listing url.Values, query, field string) ([]string, bool, bool) {
	if field == "" || !isValidLabelName(field) {
		return nil, false, false
	}
	pattern := `(?:^\{|,)` + field + `="(?P<w>(?:[^"\\]|\\.)+)"`
	return p.boundedLabelGroups(ctx, listing, query, "w",
		logsql.PipeFields{Labels: []string{"_stream"}},
		logsql.PipeExtractRegexp{From: "_stream", Pattern: pattern})
}

func (p *Proxy) boundedLabelGroups(ctx context.Context, listing url.Values, query, field string, projection ...logsql.Pipe) ([]string, bool, bool) {
	params := streamProofParams(listing)
	text := appendPipes(query+"\n", logsql.PipeLimit{N: witnessRows + 1})
	text = appendPipes(text, projection...)
	params.Set("query", appendPipes(text, logsql.PipeStats{By: []logsql.GroupKey{{Field: field}}, Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "n"}}}, logsql.PipeLimit{N: witnessGroups + 1}))
	body, err := p.streamProbeBody(ctx, params, 32<<10)
	if err != nil {
		return nil, false, false
	}
	var values []string
	var total int
	var parser fastjson.Parser
	for line := range bytes.Lines(body) {
		if !json.Valid(line) {
			return nil, false, false
		}
		row, err := parser.ParseBytes(line)
		if err != nil {
			return nil, false, false
		}
		n, err := strconv.Atoi(string(row.GetStringBytes("n")))
		if err != nil || n < 1 || n > witnessRows+1-total {
			return nil, false, false
		}
		total += n
		// Copy before the parser reuses its buffer on the next line.
		value := string(row.GetStringBytes(field))
		if field == "w" && strings.ContainsAny(value, `"\`) {
			value, err = strconv.Unquote(`"` + value + `"`)
			if err != nil {
				return nil, false, false
			}
		}
		if value == "" {
			return nil, false, false
		}
		values = append(values, value)
	}
	return values, total <= witnessRows, true
}
