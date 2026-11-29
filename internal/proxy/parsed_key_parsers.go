package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// serveParsedKeyParsers answers a sum of lower.StreamGroupedParsers' shape (bare `| json` and `| logfmt`, drops of
// whole labels, a sum by labels) grouped by keys the lines carry, not by stream labels
// (semantics/parsed-key-sum-skips-logfmt), with `__error__` dropped after the last parser, from the same query with
// its `| logfmt` stage taken out. The two answer alike where Loki's logfmt parser reads none of the grouping keys
// from a line:
//
//   - Loki's logfmt parser never sets `__error__`, and the JSON parser's labels and errors are the cut query's own
//     (the drop clears the error either way), whatever the order of the two parsers: a key the logfmt parser does not
//     read is the JSON parser's, or no one's;
//   - a logfmt key is a run of bytes between a space (any byte up to 0x20) or the line's start and an `=`, a space or
//     the line's end, and its name is sanitized rune by rune, so it is a grouping key k only where the line holds k
//     between such bounds. One VictoriaLogs count of the lines matching a superset of that (parsedKeyHazard), read
//     through the stats extent cache by step like the answer, must find none; where the answer read a range fresh
//     from VictoriaLogs (streamGroupedFreshReads), that range is counted fresh too, so the count is never older than
//     the answer.
//
// The cut query runs through the handler (its JSON parser rules, stream label and structured metadata collisions,
// caches and steps are the single-parser route's). Any other outcome reports false and the request goes on.
func (p *Proxy) serveParsedKeyParsers(w http.ResponseWriter, r *http.Request, expr logqlpkg.Expr, cut streamGroupedCut, isRange bool) bool {
	query, ok := parsedKeyCutOf(expr)
	if !ok {
		return false
	}
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	if err != nil {
		return false
	}
	from, to := start.Add(-cut.window-cut.offset), end.Add(-cut.offset)
	ctx := r.Context()
	opStart := time.Now()
	outcome := "served"
	hazard := p.parsedKeyHazard(cut)
	var buffered *bufferedResponseWriter
	switch {
	case hazard == nil:
		outcome = "unfiltered"
	case !p.parsedKeyHazardAbsent(r, hazard, from, to, step, isRange):
		outcome = "logfmt_key"
	default:
		freshCtx, fresh := withStreamGroupedFreshReads(ctx, cut.window, cut.offset)
		buffered = p.streamGroupedRun(r.WithContext(freshCtx), query, isRange)
		if buffered.code != 0 && buffered.code != http.StatusOK {
			outcome = "cut_status" // a failure: the evaluator answers
			break
		}
		check := logsql.Query{Filter: hazard, Pipes: []logsql.Pipe{logsql.PipeFields{Labels: []string{"_time"}}, logsql.PipeLimit{N: 1}}}
		for _, part := range fresh.within(from, to) {
			if !p.streamGroupedReadClean(ctx, check.String(), part[0], part[1]) {
				outcome = "logfmt_key_fresh"
				break
			}
		}
	}
	p.observeInternalOperation(ctx, "parsed_key_parsers", outcome, time.Since(opStart))
	if outcome != "served" {
		return false
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, http.StatusOK)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buffered.body)
	return true
}

// parsedKeyCutOf is expr with its log query's `| logfmt` stage taken out, in the canonical spelling; false unless the
// pipeline holds exactly one bare `| json` and one bare `| logfmt`, and for sort and sort_desc.
func parsedKeyCutOf(expr logqlpkg.Expr) (string, bool) {
	va, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || va.Op == logqlpkg.VectorSort || va.Op == logqlpkg.VectorSortDesc {
		// sort and sort_desc of the json query answer a point per step where Loki's do not, at a step below the range
		// (TestParsedKeyParsersMatchLoki): they keep the evaluator.
		return "", false
	}
	outer := *va
	sum := &outer
	if inner, ranked := va.Inner.(*logqlpkg.VectorAggregation); ranked {
		copied := *inner
		outer.Inner = &copied
		sum = &copied
	}
	ra, ok := sum.Inner.(*logqlpkg.RangeAggregation)
	if !ok {
		return "", false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return "", false
	}
	var stages []logqlpkg.Stage
	jsons, logfmts := 0, 0
	for _, stage := range lq.Pipeline {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			switch s.Type {
			case logqlpkg.ParserJSON:
				jsons++
			case logqlpkg.ParserLogfmt:
				logfmts++
				continue
			}
		}
		stages = append(stages, stage)
	}
	if jsons != 1 || logfmts != 1 {
		return "", false
	}
	cutLog := *lq
	cutLog.Pipeline = stages
	cutRange := *ra
	cutRange.Inner = &cutLog
	sum.Inner = &cutRange
	return logqlpkg.CanonicalSpelling(outer.String()), true
}

// parsedKeyNamePattern is a grouping key the hazard regexp can hold literally.
var parsedKeyNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// parsedKeyHazard matches, among the lines of the cut's selector, a line holding a grouping key between a byte that
// is no name character (or the line's start) and a byte up to 0x20, an `=` or the line's end: a superset of the
// lines from which Loki's logfmt parser can read the key. Nil when a key is not a plain name or the selector does not
// lower to one filter.
func (p *Proxy) parsedKeyHazard(cut streamGroupedCut) logsql.FilterExpr {
	base, err := p.streamGroupedSelectorFilter(cut)
	if err != nil || base == nil {
		return nil
	}
	var keys logsql.FilterExpr
	for _, label := range cut.labels {
		if !parsedKeyNamePattern.MatchString(label) {
			return nil
		}
		// A literal ahead of the class lets VictoriaLogs skip the lines without the name.
		keys = orFilter(keys, logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `(?:^|[^A-Za-z0-9_])` + label + `(?:[\x00-\x20=]|$)`})
	}
	return logsql.AndExpr{Left: logsql.Group{Expr: base}, Right: logsql.Group{Expr: keys}}
}

// parsedKeyHazardAbsent reports whether no line of [from, to] matches hazard: for a range request one stats count per
// step through the stats extent cache (the buckets the answer's steps read, kept and shared like the answer's), for an
// instant one read of at most one row. A failure answers false.
func (p *Proxy) parsedKeyHazardAbsent(r *http.Request, hazard logsql.FilterExpr, from, to time.Time, step time.Duration, isRange bool) bool {
	if !isRange || step <= 0 {
		check := logsql.Query{Filter: hazard, Pipes: []logsql.Pipe{logsql.PipeFields{Labels: []string{"_time"}}, logsql.PipeLimit{N: 1}}}
		return p.streamGroupedReadClean(r.Context(), check.String(), from, to)
	}
	count := logsql.Query{Filter: hazard, Pipes: []logsql.Pipe{logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}}}}
	params := url.Values{
		"query": {count.String()},
		"start": {from.UTC().Format(time.RFC3339Nano)},
		"end":   {to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)},
		"step":  {parsedKeyStep(step)},
	}
	resp, err := p.vlPost(p.withStatsExtentCache(r).Context(), statsQueryRangePath, params)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, maxStatsBucketResponseBytes)
	if err != nil || resp.StatusCode >= 400 {
		return false
	}
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil {
		return false
	}
	for _, series := range answer.Data.Result {
		for _, v := range series.Values {
			if string(v[1]) != `"0"` {
				return false
			}
		}
	}
	return true
}

// parsedKeyStep is step as a VictoriaLogs duration.
func parsedKeyStep(step time.Duration) string {
	if step%time.Second == 0 {
		return fmt.Sprintf("%ds", step/time.Second)
	}
	return fmt.Sprintf("%dms", step/time.Millisecond)
}
