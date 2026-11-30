package proxy

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/grafana/jsonparser"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// An unpack split answers a metric over an unpack whose answer reads what the unpack made of a line: a byte count
// (Loki counts the `_entry` it replaced a packed line with), a line filter after it (which reads that `_entry`) or
// a filter on __error__ after it (which drops the lines it rejects). VictoriaLogs attaches no parser error and does
// not replace the line, so one stats read splits the selected lines in three:
//
//   - plain lines: VictoriaLogs parses them as one JSON object opening with a brace, they hold no backslash and no
//     `_entry` word: Loki's unpack keeps them as they are;
//   - packed lines: the same, with exactly one `_entry` word, which is a key followed by a string, and a non-empty
//     top-level `_entry` VictoriaLogs unpacked: Loki's unpack replaces the line with it (no backslash, so the stored
//     string is the decoded one), and the split writes it into _msg before the line filters and the byte count;
//   - the rest (a line opening with no brace, a broken object, an escape, an empty, nested, repeated or non-string
//     `_entry`): read as raw rows only from the buckets holding them (collectRangeMetricHitsAux's aux count) and
//     evaluated by the row evaluator, whose unpack stage follows Loki's (unpackLineError, unpackedLine) and answers
//     Loki's pipeline error for a line the unpack rejects.
//
// A member value both parsers read and only Loki's rejects (NaN, `.5`, `+1`) is not looked for, as the JSON parser
// error check does not mark it (jsonErrorMarkSpec: the filter costs VictoriaLogs a compile on every query and a
// regular expression per line); every escape is, since a line with a backslash is a raw row.
//
// The empty line and the -defaultMsgValue of a line VictoriaLogs unpacked at ingest count as plain, as the JSON
// parser error check counts them (newJSONErrorCheck): Loki's unpack fails on neither.

// jsonSplitUnpack is the mode of an unpack split plan (compileUnpackSplitMetric).
const jsonSplitUnpack jsonSplitMode = jsonSplitErrors + 1

const (
	// unpackSplitValid is set on a line VictoriaLogs parses as one JSON object: the sentinel member spliced in after
	// its first brace, unpacked under the split's prefix.
	unpackSplitValid = "__vlu" + jsonValidField
	// unpackSplitEntry is the top-level `_entry` VictoriaLogs unpacked.
	unpackSplitEntry = "__vlu_entry"
)

// compileUnpackSplitMetric is the plan of a count, a rate or a byte count over a log query whose only parser is an
// unpack, bare or under a sum by labels, that an unpack split answers: a byte count, or a count or rate with a line
// filter or a filter `__error__=""` after the unpack. Every other stage after the unpack is a drop of labels the sum
// does not group by. ok is false for any other query, which keeps its route.
func compileUnpackSplitMetric(expr logqlpkg.Expr) (*orderedJSONMetricPlan, bool) {
	plan := &orderedJSONMetricPlan{parser: "json", split: jsonSplitUnpack}
	if outer, ok := expr.(*logqlpkg.VectorAggregation); ok {
		// A sum with no label reads no line for the unpack (semantics/ungrouped-sum-skips-unpack).
		if outer.Op != logqlpkg.VectorSum || outer.Grouping == nil || outer.Grouping.Without || len(outer.Grouping.Labels) == 0 {
			return nil, false
		}
		plan.aggregated, plan.grouping = true, outer.Grouping
		expr = outer.Inner
	}
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok || ra.HasOffset() || ra.Grouping != nil || ra.RangeDuration <= 0 {
		return nil, false
	}
	bytesMetric := false
	switch ra.Op {
	case logqlpkg.RangeBytesRate, logqlpkg.RangeBytesOverTime:
		bytesMetric = true
	case logqlpkg.RangeRate, logqlpkg.RangeCountOverTime:
	default:
		return nil, false
	}
	plan.function, plan.window = string(ra.Op), ra.RangeDuration
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok || !plan.compileUnpackSplitPipeline(lq, bytesMetric) {
		return nil, false
	}
	return plan, true
}

// compileUnpackSplitPipeline compiles the pipeline of an unpack split's log query: the stages before its one unpack
// into the fetch query, the stages after it into row stages. It is false for a pipeline the split does not answer.
func (plan *orderedJSONMetricPlan) compileUnpackSplitPipeline(lq *logqlpkg.LogQuery, bytesMetric bool) bool {
	at := soleUnpackStage(lq.Pipeline)
	if at < 0 {
		return false
	}
	plan.selector = unpackSelector(lq)
	retained, _, _, ok := plan.compilePipeline(lq.Pipeline[:at])
	if !ok || len(plan.preLevelFilters) > 0 {
		return false
	}
	plan.fetchQuery = plan.selector + retained
	plan.stages = append(plan.stages, orderedJSONStage{unpack: true, parser: true})
	reads := bytesMetric
	for _, stage := range lq.Pipeline[at+1:] {
		switch s := stage.(type) {
		case *logqlpkg.LineFilterStage:
			plan.afterUnpack = append(plan.afterUnpack, s)
			reads = true
		case *logqlpkg.LabelFilterStage:
			if e := s.Expr; e == nil || e.Name != "__error__" || e.Cmp != "=" || e.Value != "" {
				return false
			}
			reads = true
		case *logqlpkg.DropStage:
			if len(s.Matchers) != 0 {
				return false
			}
			for _, name := range s.Labels {
				if plan.grouping != nil && containsString(plan.grouping.Labels, name) {
					return false
				}
			}
		default:
			return false
		}
		compiled, ok := compileOrderedJSONStage(stage)
		if !ok {
			return false
		}
		plan.stages = append(plan.stages, compiled)
	}
	return reads
}

// soleUnpackStage is the index of the pipeline's only parser when that parser is an unpack, else -1.
func soleUnpackStage(pipeline []logqlpkg.Stage) int {
	at := -1
	for i, stage := range pipeline {
		if p, isParser := stage.(*logqlpkg.ParserStage); isParser {
			if p.Type != logqlpkg.ParserUnpack || at >= 0 {
				return -1
			}
			at = i
		}
	}
	return at
}

// unpackedLine is the line Loki's unpack leaves of a line it accepts: the decoded string of the last top-level
// `_entry` member holding a string (a repeated key: the last one, as Loki's recorded answers show), or the line itself.
func unpackedLine(line string) string {
	entry, packed := "", false
	_ = jsonparser.ObjectEach([]byte(line), func(key, value []byte, kind jsonparser.ValueType, _ int) error {
		if kind == jsonparser.String && string(key) == "_entry" {
			if s, err := jsonparser.ParseString(value); err == nil {
				entry, packed = s, true
			}
		}
		return nil
	})
	if !packed {
		return line
	}
	return entry
}

// unpackSplitPipes classify the selected lines (see above): jsonRawField on a line read as a raw row, and a packed
// line's _msg replaced with its `_entry`. On a line without the `_entry` word the sentinel member is spliced into _msg
// after its first brace and taken out again after the unpack, with literal replacements as the parser error check's
// mark does (logsql.JSONMark): a line opening with no brace is no object for Loki's unpack, so it is no plain or packed
// line whatever the splice did.
func (p *Proxy) unpackSplitPipes() []logsql.Pipe {
	member := "{\"" + jsonValidField + "\":1"
	plain := logsql.AnyOf{logsql.FieldExact("_msg", ""), logsql.FieldExact("_msg", vlDefaultMsgValue)}
	if v := p.defaultMsgValue(); v != "" && v != vlDefaultMsgValue {
		plain = append(plain, logsql.FieldExact("_msg", v))
	}
	// A line with the `_entry` word gets no sentinel: it is plain or packed only when VictoriaLogs unpacked a
	// non-empty top-level `_entry` from it, which only a line it parses as one object yields, so the unpacked `_entry`
	// witnesses that parse as the sentinel does (and the sentinel's replaces skip those lines).
	entry := logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpPhrase, Value: "_entry"}
	plain = append(plain, logsql.Group{Expr: logsql.AllOf{
		logsql.Group{Expr: logsql.AnyOf{logsql.FieldAny(unpackSplitValid), logsql.FieldAny(unpackSplitEntry)}},
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpExactPrefix, Value: "{"},
		logsql.Not(logsql.FieldSubstring("_msg", `\`)),
	}})
	packed := logsql.AllOf{
		logsql.FieldAny(unpackSplitEntry),
		logsql.Not(logsql.Sequence{Field: "_msg", Parts: []string{"_entry", "_entry"}}),
		// The substring finds the usual spelling with no regular expression; the expression reads blanks around the
		// colon on the lines left.
		logsql.Group{Expr: logsql.AnyOf{logsql.FieldSubstring("_msg", `"_entry":"`), logsql.FieldRegexp("_msg", `"_entry"\s*:\s*"`)}},
	}
	noEntry := logsql.Not(entry)
	return []logsql.Pipe{
		logsql.PipeReplace{Field: "_msg", Old: "{", New: member + ",", If: noEntry, Limit: 1},
		logsql.PipeReplace{Field: "_msg", Old: member + ",}", New: member + "}", If: noEntry, Limit: 1},
		logsql.PipeUnpackJSON{Fields: []string{jsonValidField, "_entry"}, ResultPrefix: "__vlu"},
		logsql.PipeReplace{Field: "_msg", Old: member + ",", New: "{", If: noEntry, Limit: 1},
		logsql.PipeReplace{Field: "_msg", Old: member + "}", New: "{}", If: noEntry, Limit: 1},
		logsql.PipeFormat{Template: "1", ResultField: jsonRawField, If: logsql.AnyOf{
			logsql.Not(logsql.Group{Expr: plain}),
			logsql.Group{Expr: logsql.AllOf{entry, logsql.Not(logsql.Group{Expr: packed})}},
		}},
		logsql.PipeFormat{Template: unpackSplitEntryTemplate, If: logsql.AllOf{logsql.Not(logsql.FieldAny(jsonRawField)), entry}},
	}
}

// unpackSplitEntryTemplate writes the unpacked `_entry` into _msg.
var unpackSplitEntryTemplate = "<" + unpackSplitEntry + ">"

// unpackSplitLineFilter is the VictoriaLogs filter of the plan's line filters after the unpack, nil without one;
// ok is false for one translate.LineFilter does not write as a filter.
func unpackSplitLineFilter(plan *orderedJSONMetricPlan) (logsql.FilterExpr, bool) {
	var all logsql.AllOf
	for _, stage := range plan.afterUnpack {
		f, ok := translate.LineFilter(stage)
		if !ok {
			return nil, false
		}
		if f != nil {
			all = append(all, f)
		}
	}
	if len(all) == 0 {
		return nil, true
	}
	return all, true
}

// pipesText is the text of pipes, each after a space.
func unpackSplitText(base string, pipes ...logsql.Pipe) string {
	b := []byte(base)
	for _, pipe := range pipes {
		b = logsql.AppendPipe(append(b, ' '), pipe)
	}
	return string(b)
}

// serveUnpackSplitMetric answers the plan of compileUnpackSplitMetric; false leaves the query to its route (a step
// grid finer than a millisecond, or line filters whose translation is no filter).
func (p *Proxy) serveUnpackSplitMetric(w http.ResponseWriter, r *http.Request, requestStart time.Time, query string, isRange bool, plan *orderedJSONMetricPlan) bool {
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	readAt := time.Now().UnixNano()
	var body []byte
	if err == nil {
		var served bool
		body, served, err = p.unpackSplitBuckets(r.Context(), plan, start, end, step, !isRange)
		if !served && err == nil {
			return false
		}
	}
	if isRange && err == nil {
		// Each step's answer is exact on its own (stats buckets and raw rows of its windows), as the strict split's.
		armUnpackSplitSteps(r, readAt)
	}
	p.metrics.RecordParserMetricEvaluator(rangeMetricEvaluatorStats, rangeMetricReasonPushdown)
	traceStep(r.Context(), slowTraceStep{kind: "operation", route: "unpack_split_metric", outcome: rangeMetricEvaluatorStats + "/" + rangeMetricReasonPushdown})
	status := http.StatusOK
	if err != nil {
		status = p.writeErr(w, r.Context(), err)
	} else {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
	status = unwrapRecordedStatus(r.Context(), status)
	if run := queryStepsRunFor(r); run != nil && run.inner {
		return true
	}
	if ranked, _ := r.Context().Value(rankedSplitOperandKey{}).(bool); ranked {
		return true // serveRankedUnpackSplit records the request with the ranking's answer
	}
	p.recordUnpackSplitRequest(r.Context(), query, isRange, status, requestStart)
	return true
}

// rankedSplitOperandKey marks the operand request of a ranking over an unpack split (serveRankedUnpackSplit).
type rankedSplitOperandKey struct{}

// recordUnpackSplitRequest records the request an unpack split answered, with the status the client got.
func (p *Proxy) recordUnpackSplitRequest(ctx context.Context, query string, isRange bool, status int, requestStart time.Time) {
	endpoint := "query"
	if isRange {
		endpoint = "query_range"
	}
	p.recordRangeRequest(ctx, endpoint, status, time.Since(requestStart))
	p.queryTracker.Record(endpoint, query, time.Since(requestStart), status >= 400)
}

// serveRankedUnpackSplit answers a ranking (sort, sort_desc, topk, bottomk) whose operand an unpack split answers
// (compileUnpackSplitMetric): the split answers the operand, as Loki evaluates it, and the ranking runs on that
// answer, step by step. Any other query, a ranking under other aggregations among them, keeps its route; false when
// the split leaves the operand to its route.
func (p *Proxy) serveRankedUnpackSplit(w http.ResponseWriter, r *http.Request, requestStart time.Time, query string, isRange bool) bool {
	if !strings.Contains(query, "unpack") {
		return false
	}
	postAgg, ok := parseInstantMetricPostAggQuery(query)
	if !ok || postAgg.outer != nil || postAgg.name == "stddev" || postAgg.name == "stdvar" {
		return false
	}
	plan, ok := compileOrderedMetric(postAgg.inner, true)
	if !ok || plan.split != jsonSplitUnpack {
		return false
	}
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	operand := withFoldedSeries(cloneMetricQueryRequest(r, postAgg.inner))
	operand = operand.WithContext(context.WithValue(operand.Context(), rankedSplitOperandKey{}, true))
	if !p.serveUnpackSplitMetric(buffered, operand, requestStart, postAgg.inner, isRange, plan) {
		return false
	}
	recorded := queryStepsRunFor(r) == nil || !queryStepsRunFor(r).inner
	body := buffered.body
	if buffered.code == 0 || buffered.code == http.StatusOK {
		if isRange {
			body = applyMatrixPostAggregation(body, postAgg)
		} else {
			body = applyInstantVectorPostAggregation(body, postAgg)
		}
		capped, err := capSeriesToLimit(r.Context(), body, p.resolvedMaxStatsQuerySeries(r.Context()))
		if err != nil {
			status := p.writeErr(w, r.Context(), err)
			if recorded {
				p.recordUnpackSplitRequest(r.Context(), query, isRange, status, requestStart)
			}
			return true
		}
		body = capped
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, buffered.code)
	if buffered.code != 0 {
		w.WriteHeader(buffered.code)
	}
	_, _ = w.Write(body)
	if recorded {
		status := buffered.code
		if status == 0 {
			status = http.StatusOK
		}
		p.recordUnpackSplitRequest(r.Context(), query, isRange, status, requestStart)
	}
	return true
}

// armUnpackSplitSteps keeps the steps of a complete unpack split answer (settled steps), as armOrderedJSONSteps does
// for the ordered JSON evaluator, whose admission (queryStepsOrderedJSON) reads no unpack plan. A Drilldown result
// ranked or truncated over the whole window is never kept.
func armUnpackSplitSteps(r *http.Request, readAt int64) {
	scope, _ := r.Context().Value(seriesLimitScopeKey{}).(*seriesLimitScope)
	if run := queryStepsRunFor(r); run != nil && (scope == nil || scope.truncated.Load() == 0) {
		run.arm()
		markQueryStepsEvaluated(r.Context())
		markQueryStepsRoute(r.Context(), "unpack-split")
		noteQueryStepsRead(r.Context(), readAt)
	}
}

// unpackSplitBuckets is the answer of an unpack split: one stats read of the plain and packed lines, with the buckets
// holding raw-row lines, and those lines evaluated by the row evaluator.
func (p *Proxy) unpackSplitBuckets(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration, instant bool) ([]byte, bool, error) {
	if instant {
		step = plan.window
	}
	bucket, ok := slidingStatsBucket(step, plan.window)
	if !ok {
		return nil, false, nil
	}
	filter, ok := unpackSplitLineFilter(plan)
	if !ok {
		return nil, false, nil
	}
	base, err := p.translateQueryWithContext(ctx, plan.fetchQuery)
	if err != nil {
		return nil, false, err
	}
	fetchStart, sampleShift, rowBase := start.Add(-plan.window), time.Duration(0), base
	if !instant && plan.window < step {
		// Disjoint windows: only the lines inside one (see orderedJSONStatsBuckets).
		bucket, fetchStart, sampleShift = step, start.Add(-step), step-plan.window
		rowBase = withWindowPhaseFilter(ctx, base, start, step, plan.window)
	}
	classify := p.unpackSplitPipes()
	raw := logsql.FieldAny(jsonRawField)
	counted := logsql.Not(raw)
	stats := classify
	if filter != nil {
		stats = append(stats, logsql.PipeFilter{Expr: logsql.AnyOf{raw, logsql.Group{Expr: filter}}})
	}
	groupBy, lokiGroupBy := []string{"_stream"}, []string{"_stream"}
	if plan.aggregated {
		groupBy, lokiGroupBy = nil, nil
		for _, label := range plan.grouping.Labels {
			if p.labelTranslator != nil && p.labelTranslator.ToVL(label) != label {
				return nil, false, nil // an alias may match either stored spelling (orderedJSONNativeGroupingIsExact)
			}
			groupBy, lokiGroupBy = append(groupBy, label), append(lokiGroupBy, label)
		}
	}
	funcs := []logsql.StatsFuncAlias{{Func: logsql.Count{}, If: counted, Alias: "c"}}
	bytesMetric := plan.function == "bytes_rate" || plan.function == "bytes_over_time"
	if bytesMetric {
		funcs = []logsql.StatsFuncAlias{{Func: logsql.SumLen{Field: "_msg"}, If: counted, Alias: "c"}, {Func: logsql.Count{}, If: counted, Alias: "__sample_count"}}
	}
	agg := string(logsql.AppendStatsFuncs(nil, append(funcs, logsql.StatsFuncAlias{Func: logsql.Count{}, If: raw, Alias: jsonInvalidRowsName})))
	query := unpackSplitText(rowBase, stats...)
	series, rowEdges, err := p.collectRangeMetricHitsAux(ctx, query, groupBy, lokiGroupBy, false, agg, fetchStart, end, bucket, jsonInvalidRowsName)
	if err != nil {
		return nil, false, err
	}
	series = shiftSeriesSamples(series, sampleShift)
	merged := series
	if plan.aggregated {
		merged = plan.mergeGroups(series)
	}
	dropSeriesWithoutPoints(merged, start, end, step, plan.window)
	// The operand of a ranking is limited by the ranking's answer (serveRankedUnpackSplit), as Loki limits the whole query.
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	if outerSeriesFolded(ctx) {
		limit = 0
	}
	if len(rowEdges) > 0 {
		if !requestKeepsPartialSeries(ctx) {
			if _, err = capSeriesForRequest(ctx, merged, limit); err != nil {
				return nil, false, err
			}
		}
		rowQuery := unpackSplitText(rowBase, append(classify, logsql.PipeFilter{Expr: raw},
			logsql.PipeDelete{Labels: []string{unpackSplitValid, unpackSplitEntry, jsonRawField}})...)
		rows, err := p.collectOrderedJSONRowSpans(ctx, plan, rowQuery, orderedJSONRowSpans(rowEdges, bucket), start, end, step)
		if err != nil {
			return nil, false, err
		}
		if instant {
			// One window: every raw line counts in the one bucket the answer reads.
			edge := start.Add(-plan.window).UnixNano() + 1
			for key, entry := range rows {
				for i := range entry.Samples {
					entry.Samples[i].ts = edge
				}
				rows[key] = entry
			}
		}
		mergeOrderedJSONRowSeries(merged, rows, bytesMetric)
	}
	if merged, err = capSeriesForRequest(ctx, merged, limit); err != nil {
		return nil, false, err
	}
	var body []byte
	if instant {
		body, err = buildStatsInstantVector(plan, merged, start, p.limits().BufferedBackendBodyBytes)
	} else {
		body, err = buildHitsRangeMetricMatrix(plan.function, merged, start, end, step, plan.window, p.limits().BufferedBackendBodyBytes)
	}
	return body, err == nil, err
}
