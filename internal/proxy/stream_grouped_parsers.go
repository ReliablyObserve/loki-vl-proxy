package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// maxStreamGroupedValues bounds the label values the stored value check of one request names: past it the request
// keeps the route that evaluates both parsers.
const maxStreamGroupedValues = 256

// serveStreamGroupedParsers answers a sum grouped by stream labels over json and logfmt parsers from the query with
// no stage from its first parser on (lower.StreamGroupedParsersAt, semantics/stream-grouped-sum-skips-parsers),
// when every line that answer counted holds every grouping label as a stream label; it reports whether it answered.
//
// Loki writes a parsed key named like a stream label as `<name>_extracted`, so the parsers cannot move a line to
// another group, and the drop after them clears their errors: the cut query counts the same lines in the same
// groups. It is read only when its labels can be stream labels, and served only when the checks hold:
//
//   - before the read, every label is a stream label of the tenant lately or pinned by the selector
//     (streamGroupedLabelsListed, no VictoriaLogs call once the tenant's names are listed), and no line of the
//     window has a stream without one of the labels the selector does not pin (one VictoriaLogs read of at most one
//     row, from the stream index): a grouping by a parsed key spends no stats read;
//   - after it, every series of the answer holds every label with a value (a line written after the first check
//     without one is counted in a series that lacks it);
//   - after it, for a name the cut query reads from the stored field (the level names the detected_level derivation
//     reads as stored, which the stream value restore leaves, semantics/stream-label-shadowed-by-ingest-json-key), no
//     line of the window has a stored field other than its stream label's value, which the answer names: structured
//     metadata or a key VictoriaLogs unpacked at ingest can hold another value under the same name, where Loki groups
//     by the stream label (one VictoriaLogs read of at most one row).
//
// Any failure, or a check that does not hold, sends the request on to the route that evaluates both parsers (the
// ordered JSON evaluator), as before. The cut query runs through the handler like any other request: VictoriaLogs
// counts it with stats, its answer and its steps are cached under its own key, and an exact repeat is the response
// cache's.
func (p *Proxy) serveStreamGroupedParsers(w http.ResponseWriter, r *http.Request, query string, isRange bool) bool {
	if !p.queryPlanLowering || p.jsonLineKeysActive() || p.labelTranslator != nil && len(p.labelTranslator.vlToLoki) != 0 {
		return false
	}
	query = strings.TrimSpace(query)
	plan := resolvedPlan(query)
	at, keepsErrors := lower.StreamGroupedParsers(plan)
	if at < 0 {
		return false
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return false
	}
	cut, ok := streamGroupedCutOf(expr, at)
	if !ok {
		return false
	}
	start, end, _, err := orderedJSONMetricTimes(r, isRange)
	if err != nil {
		return false // the route that answers the query reports it
	}
	from, to := start.Add(-cut.window-cut.offset), end.Add(-cut.offset)
	ctx := r.Context()
	opStart := time.Now()
	outcome := "served"
	var buffered *bufferedResponseWriter
	switch {
	case !p.streamGroupedLabelsListed(ctx, cut):
		outcome = "unlisted"
	case !p.streamGroupedRowsAbsent(ctx, cut, p.streamGroupedUnlabelled(p.labelsFor(ctx), cut), nil, from, to, nil):
		outcome = "unlabelled"
	default:
		// The answers collect the ranges they read fresh from VictoriaLogs; the checks after them read those again.
		freshCtx, fresh := withStreamGroupedFreshReads(ctx, cut.window, cut.offset)
		run := r.WithContext(freshCtx)
		buffered = p.streamGroupedRun(run, cut.query, isRange)
		values, complete := streamGroupedAnswerValues(buffered.body, cut.labels)
		switch {
		case buffered.code != 0 && buffered.code != http.StatusOK || !complete:
			outcome = "incomplete"
		case cut.ranked != "" && p.streamGroupedRanked(run, cut.ranked, isRange, &buffered):
			// The ranking of the sum, read before the checks so they cover what it read too: the sum's answer is
			// the response cache's now.
			outcome = "ranking"
		case !p.streamGroupedRowsAbsent(ctx, cut, p.streamGroupedUnstored(ctx, cut, values), nil, from, to, fresh):
			outcome = "unstored"
		case keepsErrors && !p.streamGroupedRowsAbsent(ctx, cut, streamGroupedUnparsed(), streamGroupedValidityPipes(), from, to, fresh):
			// The errors reach the sum: Loki answers 400 on a line its JSON parser rejects, which the evaluator
			// tells exactly.
			outcome = "unparsed"
		}
	}
	p.observeInternalOperation(ctx, "stream_grouped_parsers", outcome, time.Since(opStart))
	if outcome != "served" {
		// A grouping by keys the lines carry (no stream label, or not on every line): the query without its
		// `| logfmt` stage, where Loki's logfmt parser reads none of them (parsed_key_parsers.go).
		return !keepsErrors && (outcome == "unlisted" || outcome == "unlabelled" || outcome == "incomplete") && p.serveParsedKeyParsers(w, r, expr, cut, isRange)
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, http.StatusOK)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buffered.body)
	return true
}

// streamGroupedRun answers query through the handler, into a buffer.
func (p *Proxy) streamGroupedRun(r *http.Request, query string, isRange bool) *bufferedResponseWriter {
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	child := cloneMetricQueryRequest(r, query)
	if isRange {
		p.handleQueryRange(buffered, child)
	} else {
		p.handleQuery(buffered, child)
	}
	return buffered
}

// streamGroupedRanked answers the ranking of the cut into *buffered and reports whether it failed.
func (p *Proxy) streamGroupedRanked(r *http.Request, ranked string, isRange bool, buffered **bufferedResponseWriter) bool {
	*buffered = p.streamGroupedRun(r, ranked, isRange)
	return (*buffered).code != 0 && (*buffered).code != http.StatusOK
}

// streamGroupedCut is the query a stream grouped sum is answered from.
type streamGroupedCut struct {
	// query is the sum with no stage from the first parser on, in the canonical spelling.
	query string
	// ranked is the ranking of query, when the request ranks the sum, in the canonical spelling.
	ranked string
	// selector is the log query's stream selector.
	selector *logqlpkg.StreamSelector
	// labels are the grouping labels; pinned are the labels the selector matches with = and a value.
	labels, pinned []string
	window, offset time.Duration
}

// streamGroupedCutOf is the cut of expr, the sum lower.StreamGroupedParsersAt read from the same text, at the stage
// at.
func streamGroupedCutOf(expr logqlpkg.Expr, at int) (streamGroupedCut, bool) {
	va, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok {
		return streamGroupedCut{}, false
	}
	var rank *logqlpkg.VectorAggregation
	switch va.Op {
	case logqlpkg.VectorSort, logqlpkg.VectorSortDesc, logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
		rank = va
		if va, ok = va.Inner.(*logqlpkg.VectorAggregation); !ok {
			return streamGroupedCut{}, false
		}
	}
	if va.Op != logqlpkg.VectorSum || va.Grouping == nil {
		return streamGroupedCut{}, false
	}
	ra, ok := va.Inner.(*logqlpkg.RangeAggregation)
	if !ok {
		return streamGroupedCut{}, false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok || lq.Selector == nil || at > len(lq.Pipeline) {
		return streamGroupedCut{}, false
	}
	cutLog := *lq
	cutLog.Pipeline = lq.Pipeline[:at:at]
	cutRange := *ra
	cutRange.Inner = &cutLog
	cutSum := *va
	cutSum.Inner = &cutRange
	ranked := ""
	if rank != nil {
		cutRank := *rank
		cutRank.Inner = &cutSum
		ranked = logqlpkg.CanonicalSpelling(cutRank.String())
	}
	var pinned []string
	for _, m := range lq.Selector.Matchers {
		if m.Op == logqlpkg.MatchEq && m.Value != "" {
			pinned = append(pinned, m.Name)
		}
	}
	return streamGroupedCut{
		pinned:   pinned,
		query:    logqlpkg.CanonicalSpelling(cutSum.String()),
		ranked:   ranked,
		selector: lq.Selector,
		labels:   va.Grouping.Labels,
		window:   ra.RangeDuration,
		offset:   ra.OffsetDuration,
	}, true
}

// streamGroupedLabelsListed reports whether every grouping label of cut can be a stream label: one its selector
// pins (an equality matcher with a value), or, once the tenant's stream label names of the last hour are known
// (knownTenantStreamLabelNames, read without starting a listing or waiting for one), one of them. It only spares the
// checks and the cut query's read for a grouping by a parsed key: the checks decide the answer, so names not known
// yet, stale or of another window never serve a wrong one (unknown names: the checks run).
func (p *Proxy) streamGroupedLabelsListed(ctx context.Context, cut streamGroupedCut) bool {
	names := p.knownTenantStreamLabelNames(ctx)
	if len(names) == 0 {
		return true
	}
	for _, label := range cut.labels {
		if !slices.Contains(cut.pinned, label) && !slices.Contains(names, label) {
			return false
		}
	}
	return true
}

// streamGroupedAnswerValues is the values each label holds in a successful matrix or vector answer, and whether
// every series holds every one of labels with a value: no counted line lacked one (Loki drops an empty label, so an
// empty value is a missing one).
func streamGroupedAnswerValues(body []byte, labels []string) (map[string][]string, bool) {
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.Status != "success" ||
		answer.Data.ResultType != "matrix" && answer.Data.ResultType != "vector" {
		return nil, false
	}
	seen := make(map[string]map[string]bool, len(labels))
	for _, label := range labels {
		seen[label] = map[string]bool{}
	}
	for _, series := range answer.Data.Result {
		for _, label := range labels {
			value := series.Metric[label]
			if value == "" {
				return nil, false
			}
			seen[label][value] = true
		}
	}
	values := make(map[string][]string, len(labels))
	for label, set := range seen {
		for value := range set {
			values[label] = append(values[label], value)
		}
		sort.Strings(values[label])
	}
	return values, true
}

// streamGroupedUnlabelled matches a line whose stream lacks one of the labels of cut its selector does not pin, or
// is nil when the selector pins them all.
func (p *Proxy) streamGroupedUnlabelled(lt *LabelTranslator, cut streamGroupedCut) logsql.FilterExpr {
	var unlabelled logsql.FilterExpr
	for _, label := range cut.labels {
		if !slices.Contains(cut.pinned, label) {
			held := logsql.StreamFilter{Matchers: []logsql.LabelMatcher{{Name: streamGroupedName(lt, label), Op: "=~", Value: ".+"}}}
			unlabelled = orFilter(unlabelled, logsql.NotExpr{Expr: held})
		}
	}
	return unlabelled
}

// streamGroupedUnstored matches a line, for a label of cut the cut query reads from the stored field, whose stream
// value is not one of the answer's values or whose stored field differs from it, or is nil when the cut query's
// translation reads every label from the stream (the stream value restore, plainStreamLabelNames) or the answer is
// empty. Past maxStreamGroupedValues values
// it matches every line: the request keeps the evaluator.
func (p *Proxy) streamGroupedUnstored(ctx context.Context, cut streamGroupedCut, values map[string][]string) logsql.FilterExpr {
	var unstored logsql.FilterExpr
	// The names the cut query's own translation writes back from _stream for this request (none outside the
	// Loki-compatible profile): only those are read from the stream; every other name is checked.
	restored := p.plainStreamLabelNames(ctx, cut.query)
	lt := p.labelsFor(ctx)
	n := 0
	for _, label := range cut.labels {
		if slices.Contains(restored, label) || len(values[label]) == 0 {
			continue
		}
		name := streamGroupedName(lt, label)
		var held logsql.FilterExpr
		for _, value := range values[label] {
			if n++; n > maxStreamGroupedValues {
				return logsql.Wildcard{}
			}
			one := logsql.AndExpr{
				Left:  logsql.StreamFilter{Matchers: []logsql.LabelMatcher{{Name: name, Op: "=", Value: value}}},
				Right: logsql.FieldFilter{Field: name, Op: logsql.FieldOpExact, Value: value},
			}
			held = orFilter(held, logsql.Group{Expr: one})
		}
		unstored = orFilter(unstored, logsql.NotExpr{Expr: logsql.Group{Expr: held}})
	}
	return unstored
}

// streamGroupedName is the stored name of a grouping label.
func streamGroupedName(lt *LabelTranslator, label string) string {
	if lt != nil {
		return lt.ToVL(label)
	}
	return label
}

// streamGroupedValidityPipes set jsonValidField exactly on the lines VictoriaLogs parses as one JSON object (the
// sentinel splice of jsonValidityPipes, as typed pipes).
func streamGroupedValidityPipes() []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeReplaceRegexp{Field: "_msg", Regex: `^\{`, Replacement: `{"` + jsonValidField + `":1,`},
		logsql.PipeUnpackJSON{Fields: []string{jsonValidField}},
	}
}

// streamGroupedUnparsed matches, after streamGroupedValidityPipes, a line Loki's JSON parser may reject: one that is
// not a JSON object VictoriaLogs parses, or one of the hazards VictoriaLogs accepts and Loki may not
// (jsonLokiRejectHazardFilter). It is a superset: a line it matches only sends the request to the evaluator.
func streamGroupedUnparsed() logsql.FilterExpr {
	return logsql.OrExpr{
		Left:  logsql.NotExpr{Expr: logsql.FieldFilter{Field: jsonValidField, Op: logsql.FieldOpAny}},
		Right: jsonLokiRejectHazardFilter(),
	}
}

// streamGroupedRowsAbsent reports whether no line of the cut's selector in [from, to] matches filter (true for a
// nil one), after the pipes pre when there are any: one VictoriaLogs read of at most one row's time. A failure, or a
// selector whose translation is not one filter, answers false.
func (p *Proxy) streamGroupedRowsAbsent(ctx context.Context, cut streamGroupedCut, filter logsql.FilterExpr, pre []logsql.Pipe, from, to time.Time, fresh *streamGroupedFreshReads) bool {
	if filter == nil {
		return true
	}
	base, err := p.streamGroupedSelectorFilter(p.labelsFor(ctx), cut)
	if err != nil || base == nil {
		return false
	}
	check := logsql.Query{
		Filter: logsql.AndExpr{Left: logsql.Group{Expr: base}, Right: logsql.Group{Expr: filter}},
		Pipes:  []logsql.Pipe{logsql.PipeFields{Labels: []string{"_time"}}, logsql.PipeLimit{N: 1}},
	}
	if len(pre) != 0 {
		check.Filter = base
		check.Pipes = append(append(pre, logsql.PipeFilter{Expr: filter}), check.Pipes...)
	}
	text := check.String()
	if len(text) > vlDefaultMaxQueryLen {
		return false
	}
	// A window remembered clean leaves only the parts outside it to read (a refresh reads the steps it adds, a
	// window moved back the steps before it), and the parts the answer read fresh from VictoriaLogs.
	key := p.metadataFieldNamesCacheKey(ctx, "sgc:", url.Values{"query": {text}})
	now := time.Now()
	parts := mergeTimeRanges(append(p.streamGroupedClean.uncovered(key, from, to, now), fresh.within(from, to)...))
	for _, part := range parts {
		if !p.streamGroupedReadClean(ctx, text, part[0], part[1]) {
			// A line the memo's window may hold: forget it.
			p.streamGroupedClean.forget(key)
			return false
		}
	}
	p.streamGroupedClean.remember(key, from, to, p.streamGroupedSettled(now), now)
	return true
}

// streamGroupedReadClean reports whether the check text finds no row in [from, to]: one VictoriaLogs read. A failure
// answers false.
func (p *Proxy) streamGroupedReadClean(ctx context.Context, text string, from, to time.Time) bool {
	params := url.Values{"query": {text}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
	return err == nil && resp.StatusCode < 400 && len(strings.TrimSpace(string(body))) == 0
}

const (
	// streamGroupedSettleMin is the least a window must be behind now to be remembered, whatever
	// -query-range-freshness says (streamGroupedSettled).
	streamGroupedSettleMin = 2 * time.Minute
	// streamGroupedCleanTTL bounds how long a clean window is remembered; streamGroupedCleanMax the entries (one
	// per tenant, auth scope and check).
	streamGroupedCleanTTL = 5 * time.Minute
	streamGroupedCleanMax = 1024
)

// streamGroupedCleanMemo remembers, per check (its text, tenant and auth scope), one settled window the check found
// no row in, so an exact repeat reads nothing and a moved window reads only the parts outside the remembered one. Only
// the part of a window older than streamGroupedSettled is remembered: the cut query's answer reads every newer bucket
// again (-query-range-freshness), so a line written late for a recent timestamp reaches both, and a line written later
// than that after its timestamp is seen once the entry expires, streamGroupedCleanTTL after the check that first read
// the remembered window (a repeat merges into the entry without extending it), as the answer caches see such a line
// once their buckets expire. The zero value is ready to use.
type streamGroupedCleanMemo struct {
	mu sync.Mutex
	m  map[string]streamGroupedCleanWindow
}

type streamGroupedCleanWindow struct {
	from, to, expires time.Time
}

// uncovered is the parts of [from, to] a read must still cover: the whole window, or the parts before and after a
// remembered clean window it overlaps (none when that window covers it).
func (c *streamGroupedCleanMemo) uncovered(key string, from, to, now time.Time) [][2]time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	w, ok := c.m[key]
	if !ok || !now.Before(w.expires) || w.from.After(to) || w.to.Before(from) {
		return [][2]time.Time{{from, to}}
	}
	var parts [][2]time.Time
	if from.Before(w.from) {
		parts = append(parts, [2]time.Time{from, w.from.Add(-time.Nanosecond)})
	}
	if to.After(w.to) {
		parts = append(parts, [2]time.Time{w.to.Add(time.Nanosecond), to})
	}
	return parts
}

// forget drops the window remembered for key.
func (c *streamGroupedCleanMemo) forget(key string) {
	c.mu.Lock()
	delete(c.m, key)
	c.mu.Unlock()
}

// purge forgets every remembered window (/admin/cache/flush), so a cold request after a flush reads its checks.
func (c *streamGroupedCleanMemo) purge() {
	c.mu.Lock()
	c.m = nil
	c.mu.Unlock()
}

// remember stores the part of the clean window [from, to] up to settled, merged with a remembered window it overlaps
// or touches.
func (c *streamGroupedCleanMemo) remember(key string, from, to, settled, now time.Time) {
	if to.After(settled) {
		to = settled
	}
	if to.Before(from) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = make(map[string]streamGroupedCleanWindow, 16)
	}
	expires := now.Add(streamGroupedCleanTTL)
	if w, ok := c.m[key]; ok && now.Before(w.expires) && !w.from.After(to.Add(time.Nanosecond)) && !from.After(w.to.Add(time.Nanosecond)) {
		if w.from.Before(from) {
			from = w.from
		}
		if w.to.After(to) {
			to = w.to
		}
		// The merged window expires with its oldest check: a repeat never extends how long a part read once stays
		// trusted.
		expires = w.expires
	} else if !ok && len(c.m) >= streamGroupedCleanMax {
		for k, old := range c.m {
			if !now.Before(old.expires) || len(c.m) >= streamGroupedCleanMax {
				delete(c.m, k)
			}
		}
	}
	c.m[key] = streamGroupedCleanWindow{from: from, to: to, expires: expires}
}

// streamGroupedSettled is the newest time a clean window is remembered up to: now minus -query-range-freshness, the
// boundary under which the answer caches read every bucket again, and at least streamGroupedSettleMin behind now.
func (p *Proxy) streamGroupedSettled(now time.Time) time.Time {
	return now.Add(-max(p.queryRangeFreshness, streamGroupedSettleMin))
}

// streamGroupedSelectorFilter is the VictoriaLogs filter of the rows the cut's stream selector reads, lowered from
// its typed plan with the read path's label spelling and stream fields (lower.PlanLogFilter, as a delete reads it).
func (p *Proxy) streamGroupedSelectorFilter(lt *LabelTranslator, cut streamGroupedCut) (logsql.FilterExpr, error) {
	plan, err := queryplan.Build(&logqlpkg.LogQuery{Selector: cut.selector}, queryplan.Inputs{})
	if err != nil {
		return nil, err
	}
	queryplan.Resolve(plan)
	p.configMu.RLock()
	labelFn, streamFields := lt.ToVL, p.streamFieldsMap
	p.configMu.RUnlock()
	prof := lt.withAliases(p.loweringProfile(labelFn, streamFields, p.logsqlCapabilities(), false))
	return lower.PlanLogFilter(plan, prof)
}

// orFilter is left OR right, or right alone when left is nil.
func orFilter(left, right logsql.FilterExpr) logsql.FilterExpr {
	if left == nil {
		return right
	}
	return logsql.OrExpr{Left: left, Right: right}
}
