package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// absent_over_time (Loki v3.7.7).
//
// Loki answers a step whose window (t-range, t] holds no sample with
// one series valued 1 and a step that holds one with nothing. The series
// carries the labels it takes from the stream selector:
// a name with exactly one equality matcher; a name any other matcher also
// names, a regexp or inequality matcher, and a value of "" give none. The
// sample extractor keeps no labels, so every line
// the pipeline keeps is one sample whatever the parser extracted, and an
// unwrapped label that is empty or absent makes no sample
// (registry semantics/absent-over-time-semantics). The steps are start, start+step, ...:
// Loki aligns a query to its step only with -querier.align-querier-with-step,
// off by default.
//
// The proxy asks the metric path for the presence of samples instead: the
// ungrouped `sum(count_over_time(...))`, or `sum(rate(...))` for an unwrapped
// label (Loki has no count_over_time with unwrap), which that path answers from
// VictoriaLogs stats as one series with a point at each step whose window
// holds a line, on Loki's window bounds and step grid
// (semantics/unwrap-rate-ungrouped-sum-per-stream). The answer is those steps
// inverted, on Loki's grid. The proxy reads no rows of its own; a label filter
// on a JSON-parsed field goes through the existing ordered-JSON metric route
// (handleOrderedJSONMetric), which pushes the parse down to stats and reads
// bounded rows only where VictoriaLogs' unpack cannot give Loki's parse.

// absentOverTimeCompatSpec is an absent_over_time, possibly under vector
// aggregations (outermost first).
type absentOverTimeCompatSpec struct {
	baseQuery      string
	rangeWindow    time.Duration
	rangeWindowStr string
	aggs           []*logqlpkg.VectorAggregation
	// labelReplaces are the label_replace calls around it, outermost first.
	labelReplaces []physical.LabelReplace
	// err is Loki's parse error for a form it rejects; the handlers answer 400.
	err string
}

// errAbsentGrouping is Loki's rejection of `absent_over_time(...) by (...)`
// (a parse error).
const (
	errAbsentGroupingDetail = "grouping not allowed for absent_over_time aggregation"
	errAbsentGrouping       = "parse error : " + errAbsentGroupingDetail
)

// parseAbsentOverTimeCompatSpec reads absent_over_time(<log query>[range]),
// alone or under vector aggregations and label_replace calls. The query is
// parsed once (the memoised parse, sharedLogQLExpr) and its label_replace calls
// are read from the parsed tree, outermost first.
func parseAbsentOverTimeCompatSpec(logql string) (absentOverTimeCompatSpec, bool) {
	query := strings.TrimSpace(logql)
	var replaces []physical.LabelReplace
	expr, parsed := sharedLogQLExpr(query)
	for parsed {
		call, ok := expr.(*logqlpkg.OpaqueMetricExpr)
		if !ok || call.Func != "label_replace" || !call.Typed || len(call.Args) != 4 {
			break
		}
		replaces = append(replaces, physical.LabelReplace{DstLabel: call.Args[0], Replacement: call.Args[1], SrcLabel: call.Args[2], Regex: call.Args[3]})
		expr = call.Inner
	}
	var aggs []*logqlpkg.VectorAggregation
	var absent *logqlpkg.RangeAggregation
	if parsed {
		node := expr
		for {
			agg, ok := node.(*logqlpkg.VectorAggregation)
			if !ok {
				break
			}
			aggs = append(aggs, agg)
			node = agg.Inner
		}
		ra, ok := node.(*logqlpkg.RangeAggregation)
		if !ok || ra.Op != logqlpkg.RangeAbsentOverTime {
			return absentOverTimeCompatSpec{}, false
		}
		for _, spec := range replaces {
			if _, err := regexp.Compile("^(?:" + spec.Regex + ")$"); err != nil {
				return absentOverTimeCompatSpec{}, false // the label_replace handlers report it
			}
		}
		if ra.Grouping != nil {
			return absentOverTimeCompatSpec{err: errAbsentGrouping}, true
		}
		absent = ra
		query = ra.String()
	} else if !absentOverTimeCompatRE.MatchString(query) {
		return absentOverTimeCompatSpec{}, false
	}
	matches := absentOverTimeCompatRE.FindStringSubmatch(query)
	if len(matches) != 3 || (absent == nil && len(aggs) > 0) {
		return absentOverTimeCompatSpec{}, false
	}
	window, ok := parsePositiveStepDuration(matches[2])
	if !ok {
		return absentOverTimeCompatSpec{}, false
	}
	baseQuery := strings.TrimSpace(matches[1])
	if baseQuery == "" {
		return absentOverTimeCompatSpec{}, false
	}
	return absentOverTimeCompatSpec{baseQuery: baseQuery, rangeWindow: window, rangeWindowStr: matches[2], aggs: aggs, labelReplaces: replaces}, true
}

// invalid returns the client error of a spec the handlers cannot answer, nil for one they can: Loki's rejection of
// a grouping, and a range the spec holds no window for (a query Loki rejects with a position the proxy lacks).
func (s absentOverTimeCompatSpec) invalid() *lokierr.Error {
	switch {
	case s.err != "":
		return lokierr.Parse(0, 0, errAbsentGroupingDetail)
	case s.rangeWindowStr == "":
		return unplacedSyntaxError(errors.New("absent_over_time without a range window"))
	}
	return nil
}

// unwrapped reports whether the log query unwraps a label.
func (s absentOverTimeCompatSpec) unwrapped() bool {
	return bareParserUnwrapFieldRE.MatchString(s.baseQuery)
}

// presenceQuery is the LogQL whose points are the steps that hold a sample.
func (s absentOverTimeCompatSpec) presenceQuery() string {
	fn := "count_over_time"
	if s.unwrapped() {
		fn = "rate"
	}
	return fmt.Sprintf("sum(%s(%s[%s]))", fn, s.baseQuery, s.rangeWindowStr)
}

// absentOverTimeLabels takes the labels of the absent series from the stream
// selector, matcher by matcher, with the label builder's rule that an empty value
// deletes the label.
func absentOverTimeLabels(baseQuery string) map[string]string {
	lq, err := parseLogQLQuery(noFlowCtx, strings.TrimSpace(baseQuery))
	if err != nil {
		return map[string]string{}
	}
	return absentLabelsOf(lq)
}

// absentLabelsOf is absentOverTimeLabels of a parsed log query.
func absentLabelsOf(lq *logqlpkg.LogQuery) map[string]string {
	labels := map[string]string{}
	var other []string
	for _, m := range lq.Selector.Matchers {
		if m.Name == "__name__" {
			continue
		}
		if _, has := labels[m.Name]; m.Op == logqlpkg.MatchEq && !has {
			if m.Value != "" {
				labels[m.Name] = m.Value
			}
		} else {
			other = append(other, m.Name)
		}
	}
	for _, name := range other {
		delete(labels, name)
	}
	return labels
}

// series folds the one absent series through the vector aggregations, as
// Loki's vector aggregation folds a single series:
// the grouping keeps or drops labels, count is 1, stddev and stdvar are 0, sum,
// avg, min and max keep the value, topk, bottomk and sort keep the series whole
// (none for k < 1), and label_replace then rewrites its labels. ok is false when
// no series is left.
func (s absentOverTimeCompatSpec) series() (labels map[string]string, value string, ok bool) {
	labels, value = absentOverTimeLabels(s.baseQuery), "1"
	for i := len(s.aggs) - 1; i >= 0; i-- {
		var none bool
		if labels, value, none = foldAbsentSeries(s.aggs[i], labels, value); none {
			return nil, "", false
		}
	}
	for i := len(s.labelReplaces) - 1; i >= 0; i-- {
		spec := s.labelReplaces[i]
		labels = replaceLabel(labels, regexp.MustCompile("^(?:"+spec.Regex+")$"), spec)
	}
	return labels, value, true
}

// foldAbsentSeries folds the one absent series through one vector aggregation; none is true when no series is
// left (a ranking of k < 1).
func foldAbsentSeries(agg *logqlpkg.VectorAggregation, labels map[string]string, value string) (map[string]string, string, bool) {
	return foldSingleton(agg, labels, value, "0", "1")
}

// foldSingleton applies one aggregation to a single input. An absent result
// has a wire value, while a vector literal stays numeric until encoding.
func foldSingleton[T string | float64](agg *logqlpkg.VectorAggregation, labels map[string]string, value, zero, one T) (map[string]string, T, bool) {
	switch agg.Op {
	case logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
		return labels, value, false // a sort keeps the series whole
	case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
		if int(agg.Param) < 1 {
			var empty T
			return nil, empty, true
		}
		return labels, value, false
	case logqlpkg.VectorCount:
		value = one
	case logqlpkg.VectorStddev, logqlpkg.VectorStdvar:
		value = zero
	}
	kept := map[string]string{}
	switch g := agg.Grouping; {
	case g == nil:
	case g.Without:
		for k, v := range labels {
			kept[k] = v
		}
		for _, name := range g.Labels {
			delete(kept, name)
		}
	default:
		for _, name := range g.Labels {
			if v, has := labels[name]; has {
				kept[name] = v
			}
		}
	}
	return kept, value, false
}

// absentPresenceDegraded reports a presence answer that is a stand-in for a
// failed or suppressed one: the partial-result reply (headers), the split
// residual suppression, and the series-limit partial whose warning is in the
// body (the body is authoritative, including without warning headers).
// Inverting it would claim data is absent.
func absentPresenceDegraded(h http.Header, body []byte) bool {
	return h.Get("Warning") != "" || h.Get("X-Proxy-Drilldown-Path") != "" || h.Get("X-Proxy-Upstream-Status") != "" || hasTopLevelWarnings(body)
}

// presenceAnswer runs the presence query through the metric path (handle is
// handleQueryRange or handleQuery) and returns its body. When the answer is not
// a clean 200 it is written to w as it is and ok is false.
func (p *Proxy) presenceAnswer(w http.ResponseWriter, r *http.Request, spec absentOverTimeCompatSpec, handle func(http.ResponseWriter, *http.Request)) (body []byte, ok bool) {
	bw := &bufferedResponseWriter{header: make(http.Header)}
	sc := &statusCapture{ResponseWriter: bw, code: http.StatusOK}
	child := cloneMetricQueryRequest(r, spec.presenceQuery())
	// The presence query decides the template refusal for itself (templateRootRefusal): its template pipeline is the
	// absent query's, under a sum.
	ctx := context.WithValue(child.Context(), templatesCheckedKey{}, false)
	handle(sc, child.WithContext(context.WithValue(ctx, absentPresenceKey{}, true)))
	if sc.code != http.StatusOK || absentPresenceDegraded(bw.header, bw.body) {
		copyHeaders(w.Header(), bw.header)
		w.WriteHeader(sc.code)
		_, _ = w.Write(bw.body)
		return nil, false
	}
	return bw.body, true
}

// absentPresenceKey marks the presence query of an absent_over_time (presenceAnswer). Its sum over an unpack keeps the
// translator's unpack_json pipe (lowerMetric): the plan writes no stage from the unpack on only for a client's sum of a
// count or a rate (semantics/ungrouped-sum-skips-unpack), so an absence check reads what it read before.
type absentPresenceKey struct{}

// absentPresence reports a request marked with absentPresenceKey.
func absentPresence(ctx context.Context) bool {
	marked, _ := ctx.Value(absentPresenceKey{}).(bool)
	return marked
}

// presenceSteps returns the timestamps (ns) of the points of a presence answer.
// A point valued 0 is no sample for a count; a rate of unwrapped values may be 0 and is one.
func presenceSteps(body []byte, unwrapped bool) map[int64]bool {
	var resp struct {
		Data struct {
			Result []struct {
				Values [][]any `json:"values"`
				Value  []any   `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	present := map[int64]bool{}
	if json.Unmarshal(body, &resp) != nil {
		return present
	}
	for _, series := range resp.Data.Result {
		points := series.Values
		if series.Value != nil {
			points = [][]any{series.Value}
		}
		for _, point := range points {
			if len(point) < 2 {
				continue
			}
			ts, _ := point[0].(float64)
			raw, _ := point[1].(string)
			if v, err := strconv.ParseFloat(raw, 64); !unwrapped && err == nil && v == 0 {
				continue
			}
			present[int64(math.Round(ts*1e9))] = true
		}
	}
	return present
}

// finishAbsent writes the answer. The request itself was counted by the
// presence query's handler, which also tracked the presence query; the query as
// the client wrote it is tracked here.
func (p *Proxy) finishAbsent(w http.ResponseWriter, endpoint, originalQuery string, start time.Time, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
	p.queryTracker.Record(endpoint, originalQuery, time.Since(start), false)
}

// proxyAbsentOverTimeQuery answers absent_over_time at /query: the series at
// the evaluation time when no sample is in (time-range, time], nothing otherwise.
func (p *Proxy) proxyAbsentOverTimeQuery(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec absentOverTimeCompatSpec) {
	if invalid := spec.invalid(); invalid != nil {
		status := p.fail(w, r, invalid)
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	evalNs, ok := parseFlexibleUnixNanos(r.FormValue("time"))
	if !ok {
		evalNs = time.Now().UnixNano()
	}
	r = cloneMetricQueryRequest(r, r.FormValue("query"))
	r.Form.Set("time", encodeAlignedBound(evalNs))
	body, ok := p.presenceAnswer(w, r, spec, p.handleQuery)
	if !ok {
		p.queryTracker.Record("query", originalQuery, time.Since(start), true)
		return
	}
	result := []lokiVectorResult{}
	if labels, value, has := spec.series(); has && len(presenceSteps(body, spec.unwrapped())) == 0 {
		result = append(result, lokiVectorResult{Metric: labels, Value: []any{lokiSampleSeconds(evalNs), value}})
	}
	out, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
	p.finishAbsent(w, "query", originalQuery, start, out)
}

// proxyAbsentOverTimeQueryRange answers absent_over_time at /query_range: one
// series valued 1 at each step start, start+step, ... end whose window holds no
// sample, no series when every window holds one.
func (p *Proxy) proxyAbsentOverTimeQueryRange(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec absentOverTimeCompatSpec) {
	if invalid := spec.invalid(); invalid != nil {
		status := p.fail(w, r, invalid)
		p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	body, ok := p.presenceAnswer(w, r, spec, p.handleQueryRange)
	if !ok {
		p.queryTracker.Record("query_range", originalQuery, time.Since(start), true)
		return
	}
	startNs, okS := parseLokiTimeToUnixNano(r.FormValue("start"))
	endNs, okE := parseLokiTimeToUnixNano(r.FormValue("end"))
	step, okStep := parsePositiveStepDuration(r.FormValue("step"))
	if !okS || !okE || !okStep {
		status := p.fail(w, r, rangeParamsError(r, okS, okE))
		p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
		return
	}
	p.finishAbsent(w, "query_range", originalQuery, start, buildAbsentOverTimeMatrix(spec, presenceSteps(body, spec.unwrapped()), startNs, endNs, step.Nanoseconds()))
}

// absentMaxPoints bounds the points of one absent_over_time answer to twice
// Loki's resolution limit.
const absentMaxPoints = 2 * lokiMaxPointsPerSeries

// buildAbsentOverTimeMatrix is the matrix of the steps start, start+step, ...
// end that are not in present. A presence point is matched to its step by
// index, not by its exact nanosecond: it reaches here as float seconds, which at
// today's epoch resolve only a few hundred nanoseconds.
func buildAbsentOverTimeMatrix(spec absentOverTimeCompatSpec, present map[int64]bool, startNs, endNs, stepNs int64) []byte {
	labels, value, ok := spec.series()
	return absentMatrix(labels, value, ok, present, startNs, endNs, stepNs)
}

// absentMatrix is the matrix of the one absent series (none when has is false) at the steps start, start+step, ...
// end that are not in present.
func absentMatrix(labels map[string]string, value string, has bool, present map[int64]bool, startNs, endNs, stepNs int64) []byte {
	result := []lokiMatrixResult{}
	if has && stepNs > 0 {
		steps := make(map[int64]bool, len(present))
		for ts := range present {
			steps[int64(math.Round(float64(ts-startNs)/float64(stepNs)))] = true
		}
		var values [][]any
		// The handlers hold a range to Loki's 11,000 points per series, plus one for
		// the step alignment; a caller that reaches this builder otherwise gets the
		// first absentMaxPoints.
		for i, n := int64(0), min64(stepCount(startNs, endNs, stepNs), absentMaxPoints); i < n; i++ {
			if !steps[i] {
				values = append(values, []any{lokiSampleSeconds(startNs + i*stepNs), value})
			}
		}
		if len(values) > 0 {
			result = append(result, lokiMatrixResult{Metric: labels, Values: values})
		}
	}
	out, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}})
	return out
}

// isAbsentOverTimeQuery reports whether the query is one the absent handlers
// answer, offset or not.
func isAbsentOverTimeQuery(query string) bool {
	_, stripped, err := extractLogQLOffset(query)
	if err != nil {
		return false
	}
	spec, ok := parseAbsentOverTimeCompatSpec(stripped)
	return ok && spec.err == ""
}

// mergeAbsentMultiTenant merges the per-tenant answers of an absent_over_time.
// Loki's multi-tenant querier merges the tenants' samples into one iterator
// before the evaluator runs, so a step is absent only when no tenant has a sample, and the series carries
// the selector's labels alone, never __tenant_id__.
// A tenant's answer holds a step exactly when it has no sample there, so the
// merged answer is the steps every tenant holds, per series. Samples are
// compared by label set and value, which the tenants share.
func mergeAbsentMultiTenant(recorders []*httptest.ResponseRecorder) ([]byte, error) {
	type point struct {
		ts    string
		value string
	}
	var resultType string
	var order []string
	metrics := map[string]map[string]string{}
	counts := map[string]map[point]int{} // series key -> point -> tenants holding it
	seen := map[string]int{}             // series key -> tenants holding the series
	points := map[string][][]any{}       // series key -> samples in first-seen order
	for _, rec := range recorders {
		var resp struct {
			Data struct {
				ResultType string            `json:"resultType"`
				Result     []json.RawMessage `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			return nil, err
		}
		resultType = resp.Data.ResultType
		for _, raw := range resp.Data.Result {
			var item struct {
				Metric map[string]string `json:"metric"`
				Values [][]any           `json:"values"`
				Value  []any             `json:"value"`
			}
			if err := json.Unmarshal(raw, &item); err != nil {
				return nil, err
			}
			key, _ := json.Marshal(item.Metric)
			k := string(key)
			if _, ok := metrics[k]; !ok {
				metrics[k] = item.Metric
				counts[k] = map[point]int{}
				order = append(order, k)
			}
			seen[k]++
			vs := item.Values
			if item.Value != nil {
				vs = [][]any{item.Value}
			}
			for _, v := range vs {
				if len(v) < 2 {
					continue
				}
				pt := point{fmt.Sprint(v[0]), fmt.Sprint(v[1])}
				if counts[k][pt] == 0 {
					points[k] = append(points[k], v)
				}
				counts[k][pt]++
			}
		}
	}
	matrix, vector := []lokiMatrixResult{}, []lokiVectorResult{}
	for _, k := range order {
		if seen[k] != len(recorders) {
			continue
		}
		var held [][]any
		for _, v := range points[k] {
			if counts[k][point{fmt.Sprint(v[0]), fmt.Sprint(v[1])}] == len(recorders) {
				held = append(held, v)
			}
		}
		if len(held) == 0 {
			continue
		}
		if resultType == "vector" {
			vector = append(vector, lokiVectorResult{Metric: metrics[k], Value: held[0]})
		} else {
			matrix = append(matrix, lokiMatrixResult{Metric: metrics[k], Values: held})
		}
	}
	var result any = matrix
	if resultType == "vector" {
		result = vector
	}
	return json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": result}})
}
