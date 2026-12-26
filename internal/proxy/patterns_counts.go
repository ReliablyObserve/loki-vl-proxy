package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// patternCountsMinStep is the resolution Loki keeps pattern samples at (registry drilldown/patterns-counts-tier-step-buckets): a
// smaller step is answered at it.
const patternCountsMinStep = 10 * time.Second

// patternCountsLevelFields are the fields the level of a row is read from (levelFieldSlot), grouped by so that
// each counted group keeps the level its rows have. Stream labels are fields to VictoriaLogs, so a level stored
// as a stream label is grouped by too.
var patternCountsLevelFields = []string{
	"detected_level", "level", "LEVEL", "Level", "log.level",
	"severity", "SEVERITY", "Severity", "SeverityText",
	"lvl", "LVL", "Lvl",
	"severity_text", "Severity_Text", "SEVERITY_TEXT", "severity_number",
}

// patternCountsGroupField holds a row's message with its numbers collapsed (collapse_nums): rows that differ only
// in numbers form one group. VictoriaLogs' collapse_nums takes digit-free hex such as aaabafcb for a number, which
// Loki's tokenizer does not, so a range counted this way mines such ids as one group; the exact tier does not (a
// replace_regexp of the tokens that hold a digit would, but costs three to five times the VictoriaLogs time on a
// large range).
const patternCountsGroupField = "_lvp_collapsed"

// patternCountsGroupHash is the collapsed message's hash: the timeline names a group by it, so a row of it carries
// a few bytes rather than the message.
const patternCountsGroupHash = "_lvp_group"

// patternCountsMaxField is a group's largest message; the smallest is returned as _msg.
const patternCountsMaxField = "_lvp_max"

// patternCountsFirstField is a group's earliest time: a stream's groups are mined in the order they first appear.
const patternCountsFirstField = "_lvp_first"

// maxPatternCountsRowBytes bounds one row of a counts query: a group's messages with its fields.
const maxPatternCountsRowBytes = 4 << 20

// patternCountsStep is the step Loki answers /patterns at (pkg/loghttp ParsePatternsQuery, then the pattern
// samples' resolution): the request's step, or the range over 250 points in whole seconds, and no less than
// patternCountsMinStep.
func patternCountsStep(startNs, endNs int64, stepParam string) (time.Duration, bool) {
	var step time.Duration
	if strings.TrimSpace(stepParam) != "" {
		d, ok := parsePositiveStepDuration(stepParam)
		if !ok {
			return 0, false
		}
		step = d
	} else {
		step = time.Duration((endNs-startNs)/250) / time.Second * time.Second
		if step < time.Second {
			step = time.Second
		}
	}
	return max(step, patternCountsMinStep).Truncate(time.Second), true
}

// patternCountsGroupBy is the group of a counted row: the level fields, then the collapsed message. Streams are
// not part of it: a service that runs thousands of short-lived pods would count thousands of groups for each
// message, so the counts flow mines the lines of all of a level's streams together, unlike Loki, which mines each
// stream apart (the exact tier does too).
func patternCountsGroupBy() []logsql.GroupKey {
	by := make([]logsql.GroupKey, 0, len(patternCountsLevelFields)+1)
	for _, field := range patternCountsLevelFields {
		if strings.Contains(field, ".") {
			field = logsql.QuoteValue(field)
		}
		by = append(by, logsql.GroupKey{Field: field})
	}
	return append(by, logsql.GroupKey{Field: patternCountsGroupHash})
}

// patternCountsQuery allows one row more than maxRows so a truncated answer
// can be rejected. Apply that bound only to the final aggregation.
func patternCountsQuery(filter logsql.FilterExpr, maxRows int, stats ...logsql.Pipe) *logsql.Query {
	pipes := []logsql.Pipe{
		logsql.PipeCopy{Pairs: [][2]string{{"_msg", patternCountsGroupField}}},
		logsql.PipeCollapseNums{Field: patternCountsGroupField},
		logsql.PipeHash{Fields: []string{patternCountsGroupField}, Result: patternCountsGroupHash},
	}
	pipes = append(pipes, stats...)
	return logsql.NewQuery(filter, append(pipes, logsql.PipeLimit{N: maxRows + 1})...)
}

// patternGroupsQuery counts every group over the range and keeps its smallest and largest message: two real lines
// that differ where the group's numbers vary, which the miner trains in that order (observeGroup).
func patternGroupsQuery(filter logsql.FilterExpr, maxRows int) *logsql.Query {
	return patternCountsQuery(filter, maxRows, logsql.PipeStats{By: patternCountsGroupBy(), Funcs: []logsql.StatsFuncAlias{
		{Func: logsql.Count{}, Alias: "c"},
		{Func: logsql.Min{Field: "_msg"}, Alias: "_msg"},
		{Func: logsql.Max{Field: "_msg"}, Alias: patternCountsMaxField},
		{Func: logsql.Min{Field: "_time"}, Alias: patternCountsFirstField},
	}})
}

// patternTimelineQuery follows Loki's patternBucketStart: a line contributes
// to the step containing the start of its 10 s sample. Sum those samples in
// VictoriaLogs so only one row per group and step crosses the wire. Steps
// made of whole samples already give that answer with a single aggregation.
func patternTimelineQuery(filter logsql.FilterExpr, step time.Duration, maxRows int) *logsql.Query {
	by := func(d time.Duration) []logsql.GroupKey {
		return append([]logsql.GroupKey{{Field: "_time", Bucket: strconv.FormatInt(int64(d/time.Second), 10) + "s"}}, patternCountsGroupBy()...)
	}
	count := logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}}
	if step%lokiPatternSampleInterval == 0 {
		count.By = by(step)
		return patternCountsQuery(filter, maxRows, count)
	}
	count.By = by(lokiPatternSampleInterval)
	sum := logsql.PipeStats{By: by(step), Funcs: []logsql.StatsFuncAlias{{Func: logsql.Sum{Field: "c"}, Alias: "c"}}}
	return patternCountsQuery(filter, maxRows, count, sum)
}

// patternGroupKey identifies a counted row's group: its level fields and the hash of its collapsed message.
func patternGroupKey(v *fj.Value) string {
	var b strings.Builder
	for _, field := range patternCountsLevelFields {
		b.Write(v.GetStringBytes(field))
		b.WriteByte(0)
	}
	b.Write(v.GetStringBytes(patternCountsGroupHash))
	return b.String()
}

// patternGroupInput is one row of the groups query: a mining input of the counts flow.
type patternGroupInput struct {
	Key   string `json:"k"`
	Level string `json:"v"`
	Lo    string `json:"lo"`
	Hi    string `json:"hi"`
	Count int    `json:"c"`
	// FirstNs is the time of the group's earliest line, in unix nanoseconds, 0 when the row has none.
	FirstNs int64 `json:"t"`
}

// patternTimelineInput is one row of the timeline query, its group named by index into the window's keys.
type patternTimelineInput struct {
	Group  int   `json:"g"`
	Bucket int64 `json:"b"`
	Count  int   `json:"c"`
}

// patternWindowInputs are what the counts flow reads from VictoriaLogs for one window: the inputs of mining, not
// its result, so that a long range is mined in one pass over the lines of all its windows rather than window by
// window, and cached as such.
type patternWindowInputs struct {
	Keys     []string               `json:"keys"`
	Groups   []patternGroupInput    `json:"groups"`
	Timeline []patternTimelineInput `json:"timeline"`
}

// patternCountsWindow is the shortest window a range longer than it is counted in; patternCountsMaxWindows bounds
// the windows, which double in length until it holds. Windows are aligned to their length, so a refresh that moves
// the range counts only its ends: a settled window's patterns come from the cache.
const (
	patternCountsWindow     = time.Hour
	patternCountsMaxWindows = 16
	patternCountsParallel   = 8
)

func patternCountsWindows(startNs, endNs int64) []queryRangeWindow {
	span := time.Duration(endNs - startNs)
	if span <= patternCountsWindow {
		return []queryRangeWindow{{startNs: startNs, endNs: endNs}}
	}
	window := patternCountsWindow
	for span/window > patternCountsMaxWindows {
		window *= 2
	}
	return splitQueryRangeWindowsWithOptions(startNs, endNs, window, "backward", true)
}

// patternQueryScope is a /patterns request the counts and exact flows answer: the stream selector's filter, the
// range and Loki's step.
// patternMinableLines keeps the lines a pattern can be mined from: it leaves out a JSON line (one starting with {
// and ending with }) whose text holds none of the message fields' keys, quoted, which no pattern is mined from
// (patternJSONMessage reads the raw text for a top-level key the same way), so a service that writes only such lines
// reads nothing and counts nothing. A line holding a key's quoted name anywhere is kept, the miner telling a key from
// a value: phrases VictoriaLogs finds through its token index, where a regexp of the key and its colon scans every
// line (env=production over 3h: 95 ms against 230 ms, the same lines kept).
var patternMinableLines = logsql.Exclude{Expr: logsql.Group{Expr: logsql.AllOf{
	// An exact prefix: the whole line starts with {, where a prefix filter matches a word starting with { anywhere.
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpExactPrefix, Value: "{"},
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `\}$`},
	logsql.Exclude{Expr: logsql.Group{Expr: patternMessageKeyPhrases()}},
}}}

// patternMessageKeyPhrases matches a line holding the quoted name of one of patternJSONMessageFields.
func patternMessageKeyPhrases() logsql.AnyOf {
	keys := make(logsql.AnyOf, len(patternJSONMessageFields))
	for i, key := range patternJSONMessageFields {
		keys[i] = logsql.Phrase{Value: `"` + key + `"`}
	}
	return keys
}

type patternQueryScope struct {
	filter         logsql.FilterExpr
	startNs, endNs int64
	step           time.Duration
	// readFromNs, when over startNs, is where a read without the pattern state starts: Loki's pattern ingester holds
	// the last retain_for of lines, so what a range wider than that mines is the retention's lines, not the whole
	// range's. The steps stay on the request's grid (startNs). 0 reads from startNs.
	readFromNs int64
}

// readStart is where the lines of the range are read from.
func (s patternQueryScope) readStart() int64 {
	if s.readFromNs > s.startNs {
		return s.readFromNs
	}
	return s.startNs
}

// patternSelectorFilter is the VictoriaLogs filter of a /patterns query that is a bare stream selector, from its
// parsed tree: the filter the translator writes for it. ok is false for another query.
func (p *Proxy) patternSelectorFilter(lt *LabelTranslator, query string) (logsql.FilterExpr, bool) {
	lq, err := parsedLogQuery(strings.TrimSpace(query))
	if err != nil || len(lq.Pipeline) > 0 {
		return nil, false
	}
	p.configMu.RLock()
	streamFields := p.streamFieldsMap
	var labelFn translate.LabelTranslateFunc
	if lt != nil {
		labelFn = lt.ToVL
	}
	p.configMu.RUnlock()
	filter, err := translate.StreamSelectorFilter(lq.Selector.Matchers, labelFn, streamFields)
	if err != nil {
		return nil, false
	}
	return logsql.RegexpReadFilter(filter, p.exactRegexps())
}

// patternScope reads a request into a patternQueryScope. ok is false for a request they do not answer: a query that
// is not a bare stream selector, or bounds or a step it cannot read.
func (p *Proxy) patternScope(lt *LabelTranslator, query, startParam, endParam, stepParam string) (patternQueryScope, bool) {
	filter, ok := p.patternSelectorFilter(lt, query)
	if !ok {
		return patternQueryScope{}, false
	}
	startNs, endNs, ok := parseLokiTimeRangeToUnixNano(startParam, endParam)
	if !ok || endNs <= startNs {
		return patternQueryScope{}, false
	}
	step, ok := patternCountsStep(startNs, endNs, stepParam)
	if !ok {
		return patternQueryScope{}, false
	}
	filter = logsql.AllOf{filter, patternMinableLines}
	scope := patternQueryScope{filter: filter, startNs: startNs, endNs: endNs, step: step}
	if !p.patternsFullRange {
		// The answer is Loki's: the lines of its retention (a range charted whole, -patterns-full-range, counts the
		// part before onto the state's patterns instead).
		now := time.Now()
		if p.patternState != nil {
			now = p.patternState.now()
		}
		if from := now.Add(-p.patternsModel.retention()).Truncate(time.Hour).UnixNano(); from < endNs {
			scope.readFromNs = from
		}
	}
	return scope, true
}

// patternsFromCounts answers /patterns from VictoriaLogs' counts of every line in the range rather than from a
// sample of lines, window by window over a long range, the windows' inputs mined together in one pass in the order
// the groups first appeared in, as the lines of a short range are. ok is false when the request is one it does not
// answer (a query that is not a bare stream selector, bounds it cannot read, more rows than
// -patterns-max-counts-rows, a row without a message) or VictoriaLogs fails; the caller then samples lines.
func (p *Proxy) patternsFromCounts(r *http.Request, query, startParam, endParam, stepParam string, patternLimit int) ([]patternResultEntry, bool) {
	if !p.patternsCounts {
		return nil, false
	}
	scope, ok := p.patternScope(p.labelsFor(r.Context()), query, startParam, endParam, stepParam)
	if !ok || r.Context().Err() != nil {
		// (A request whose client went away counts nothing: each read would fail at once.)
		return nil, false
	}
	// Only samples starting inside the range contribute, including all
	// lines of the final sample when the request ends partway through it.
	readStart, readEnd := patternSamplesEndNs(scope.readStart()), patternSamplesEndNs(scope.endNs)
	if readStart >= readEnd {
		return nil, true
	}
	// VictoriaLogs reads a window up to its end left out: each window ends where the next one starts.
	windows := halfOpenQueryRangeWindows(patternCountsWindows(readStart, readEnd), readEnd)
	inputs := make([]patternWindowInputs, len(windows))
	oks := make([]bool, len(windows))
	if len(windows) == 1 {
		inputs[0], oks[0] = p.readPatternWindowInputs(r.Context(), scope.filter, scope.step, readStart, readEnd)
	} else {
		sem := make(chan struct{}, patternCountsParallel)
		var wg sync.WaitGroup
		for i, w := range windows {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				if r.Context().Err() != nil {
					return // the client went away while the window waited for its turn
				}
				inputs[i], oks[i] = p.patternWindowInputsCached(r, scope.filter, scope.step, w, i > 0 && i < len(windows)-1)
			}()
		}
		wg.Wait()
	}
	for _, ok := range oks {
		if !ok {
			return nil, false
		}
	}
	entries := minePatternWindowInputs(inputs, patternLimit)
	return entries, len(entries) > 0
}

// patternWindowInputsCached is readPatternWindowInputs for one window of a long range, its inputs cached when the
// window is interior and settled (queryRangeWindowTTL), as the sampled windows' patterns are.
func (p *Proxy) patternWindowInputsCached(r *http.Request, filter logsql.FilterExpr, step time.Duration, w queryRangeWindow, interior bool) (patternWindowInputs, bool) {
	ctx := r.Context()
	ttl := p.queryRangeWindowTTL(w.endNs)
	cacheKey := ""
	if interior && ttl > 0 {
		cacheKey = p.patternWindowInputsKey(r, filter, step, w)
		lookup := time.Now()
		if cached, ok := p.cacheGet(r.Context(), p.cache, cacheKey); ok {
			var value patternWindowInputs
			if json.Unmarshal(cached, &value) == nil {
				p.observeInternalOperation(ctx, "patterns_window_cache", "hit", time.Since(lookup))
				return value, true
			}
		}
		p.observeInternalOperation(ctx, "patterns_window_cache", "miss", time.Since(lookup))
	}
	inputs, ok := p.readPatternWindowInputs(ctx, filter, step, w.startNs, w.endNs)
	if ok && cacheKey != "" && ctx.Err() == nil {
		if encoded, err := json.Marshal(inputs); err == nil {
			p.cache.SetWithTTL(cacheKey, encoded, ttl)
		}
	}
	return inputs, ok
}

// patternWindowInputsKey names a window's counted inputs in the cache: the counts flow's, each window counted over
// its own lines. "counts3": each timeline now counts whole samples before steps.
// The history once cached its windows under the same key with each step counted whole in
// the window it starts in, so the two flows read each other's windows and lost or doubled the lines of a step that
// crosses a window's edge; the history has its own key now (patternHistoryWindowKey) and records of either earlier
// form are not read.
func (p *Proxy) patternWindowInputsKey(r *http.Request, filter logsql.FilterExpr, step time.Duration, w queryRangeWindow) string {
	stepParam := strconv.FormatInt(int64(step/time.Second), 10) + "s"
	return p.patternWindowCacheKey(r, "counts3 "+filter.String(), stepParam, maxPatternResponseLimit, p.limits().PatternsCountsRows, w.startNs, w.endNs)
}

// readPatternWindowInputs counts every line of [startNs, endNs]: two typed stats queries run at once, the groups,
// each with its smallest and largest real message and its earliest time, which are mined; and their counts per
// step, which become the patterns' samples.
func (p *Proxy) readPatternWindowInputs(ctx context.Context, filter logsql.FilterExpr, step time.Duration, startNs, endNs int64) (patternWindowInputs, bool) {
	inputs, err := p.countPatternWindowInputs(ctx, filter, step, startNs, endNs)
	return inputs, err == nil
}

// countPatternWindowInputs is readPatternWindowInputs with the failure: errPatternCountsRows when a query has more
// rows than -patterns-max-counts-rows.
func (p *Proxy) countPatternWindowInputs(ctx context.Context, filter logsql.FilterExpr, step time.Duration, startNs, endNs int64) (patternWindowInputs, error) {
	maxRows := p.limits().PatternsCountsRows
	levels := p.newLogRowLevels()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var inputs patternWindowInputs
	var groupsErr, timelineErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		groupsErr = p.readPatternCountRows(ctx, patternGroupsQuery(filter, maxRows), startNs, endNs, maxRows, func(v *fj.Value) bool {
			lo, hi := v.GetStringBytes("_msg"), v.GetStringBytes(patternCountsMaxField)
			count, err := strconv.Atoi(string(v.GetStringBytes("c")))
			if err != nil || count <= 0 || isVLMissingMsgBytes(lo, levels.defaultMsg) {
				// Not a row of the groups query, or a row without a message, whose line is built from all of its
				// fields, which a group does not keep.
				return false
			}
			firstNs, _ := parseLokiTimeToUnixNano(string(v.GetStringBytes(patternCountsFirstField)))
			inputs.Groups = append(inputs.Groups, patternGroupInput{Key: patternGroupKey(v), Level: patternLevelFromFJ(v, &levels), Lo: string(lo), Hi: string(hi), Count: count, FirstNs: firstNs})
			return true
		})
		if groupsErr != nil {
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		interned := map[string]int{}
		timelineErr = p.readPatternCountRows(ctx, patternTimelineQuery(filter, step, maxRows), startNs, endNs, maxRows, func(v *fj.Value) bool {
			at, err := time.Parse(time.RFC3339Nano, string(v.GetStringBytes("_time")))
			if err != nil {
				return false
			}
			count, err := strconv.Atoi(string(v.GetStringBytes("c")))
			if err != nil || count <= 0 {
				return false
			}
			key := patternGroupKey(v)
			group, seen := interned[key]
			if !seen {
				group = len(inputs.Keys)
				interned[key] = group
				inputs.Keys = append(inputs.Keys, key)
			}
			inputs.Timeline = append(inputs.Timeline, patternTimelineInput{Group: group, Bucket: at.Unix(), Count: count})
			return true
		})
		if timelineErr != nil {
			cancel()
		}
	}()
	wg.Wait()
	switch {
	case errors.Is(groupsErr, errPatternCountsRows) || errors.Is(timelineErr, errPatternCountsRows):
		return patternWindowInputs{}, errPatternCountsRows
	case timelineErr != nil && errors.Is(groupsErr, context.Canceled):
		// The timeline can fail first and cancel its sibling. Keep the
		// actual refusal for history splitting and the client error layer.
		return patternWindowInputs{}, timelineErr
	case groupsErr != nil:
		return patternWindowInputs{}, groupsErr
	case timelineErr != nil:
		return patternWindowInputs{}, timelineErr
	}
	return inputs, nil
}

// minePatternWindowInputs mines the windows' groups in one pass, in the order their earliest lines came in (then by
// key, so an answer does not depend on the order VictoriaLogs returned them in), and adds the timelines' counts to
// the clusters their groups ended in. A group the windows have more than once is counted in the cluster of its
// first.
func minePatternWindowInputs(windows []patternWindowInputs, patternLimit int) []patternResultEntry {
	var groups []patternGroupInput
	for _, w := range windows {
		groups = append(groups, w.Groups...)
	}
	if len(groups) == 0 {
		return nil
	}
	sort.SliceStable(groups, func(i, j int) bool {
		if groups[i].FirstNs != groups[j].FirstNs {
			return groups[i].FirstNs < groups[j].FirstNs
		}
		return groups[i].Key < groups[j].Key
	})
	miner := newPatternMiner()
	clusters := make(map[string]*patternBucket, len(groups))
	for _, g := range groups {
		cluster := miner.observeGroup(g.Level, g.Lo, g.Hi)
		if _, seen := clusters[g.Key]; !seen && cluster != nil {
			clusters[g.Key] = cluster
		}
	}
	for _, w := range windows {
		for _, t := range w.Timeline {
			if cluster := clusters[w.Keys[t.Group]]; cluster != nil {
				cluster.buckets[t.Bucket] += t.Count
				cluster.total += t.Count
			}
		}
	}
	return patternResultEntriesFromMaps(buildPatternResponse(miner, patternLimit))
}

// errPatternCounts marks a counts query whose answer the flow does not use.
type errPatternCounts struct{ reason string }

func (e errPatternCounts) Error() string { return "patterns counts: " + e.reason }

// errPatternCountsRows is a counts query that has more rows than -patterns-max-counts-rows.
var errPatternCountsRows = errPatternCounts{"more rows than -patterns-max-counts-rows"}

// readPatternCountRows runs a counts query over [startNs, endNs] and hands each row to read, which returns false
// for a row it cannot use. More than maxRows rows, a row read rejects or a failed request is an error.
func (p *Proxy) readPatternCountRows(ctx context.Context, q *logsql.Query, startNs, endNs int64, maxRows int, read func(*fj.Value) bool) error {
	return p.readPatternAnswer(ctx, q, startNs, endNs, func(body io.Reader) error { return scanPatternRows(body, maxRows, read) })
}

// readPatternAnswer runs a query of the patterns flow over [startNs, endNs), VictoriaLogs leaving the end out, and hands
// its answer to scan.
func (p *Proxy) readPatternAnswer(ctx context.Context, q *logsql.Query, startNs, endNs int64, scan func(io.Reader) error) error {
	if err := ctx.Err(); err != nil {
		// The request ended: nothing is sent (see readPatternRows).
		return err
	}
	params := url.Values{}
	params.Set("query", q.String())
	params.Set("start", strconv.FormatInt(startNs, 10))
	params.Set("end", strconv.FormatInt(endNs, 10))
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return p.redactedBackendStatusError("", resp.StatusCode, body)
	}
	return scan(resp.Body)
}

// scanPatternRows hands each JSON row of r to read, one at a time: the row is valid until read returns, and no
// more than one row is held. More than maxRows rows or a row read rejects is an error.
func scanPatternRows(r io.Reader, maxRows int, read func(*fj.Value) bool) error {
	var parser fj.Parser
	rows := 0
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxPatternCountsRowBytes)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		if rows++; rows > maxRows {
			return errPatternCountsRows
		}
		v, err := parser.ParseBytes(line)
		if err != nil {
			return err
		}
		if !read(v) {
			return errPatternCounts{"unexpected row"}
		}
	}
	return sc.Err()
}

// patternReadClamped reports whether a read without the state mined only Loki's retention of a wider range
// (patternQueryScope.readFromNs) while the pattern state exists: the answer is Loki's patterns, but its retention
// edge is the read's, not the state's (which trains from further back), so it is answered and not kept for a repeat:
// the state, being built, answers the repeat.
func (p *Proxy) patternReadClamped(r *http.Request, query, startParam, endParam, stepParam string) bool {
	if p.patternState == nil {
		return false
	}
	scope, ok := p.patternScope(p.labelsFor(r.Context()), query, startParam, endParam, stepParam)
	return ok && scope.readFromNs > scope.startNs
}
