package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The spans of a wrapped flagged query's operand. Loki evaluates an aggregation over a range function step by step
// and holds its series limit on the aggregation's own series: an operand that names a series per line (a key on every
// line) may name far more series over the range than the limit, or than the folded operands' ceiling the entry read
// holds its operand to (foldedGroupsSeriesCeiling), while each step's operand is small. Such a range is read in spans
// of consecutive steps, each span's window (its first step's range to its last step) holding no more lines than the
// ceiling, so no more series: every span is the same evaluation on fewer steps, and the spans' answers, in step order,
// are the range's. The series limit is held across them in Loki's step order (a span's pipeline error is the answer
// when the series of the steps before it are within the limit).

// wrappedSpanReads bounds the span reads in flight for one request.
const wrappedSpanReads = 4

// wrappedLeaf is the range function under expr's vector aggregations.
func wrappedLeaf(expr logql.Expr) logql.Expr {
	for {
		agg, ok := expr.(*logql.VectorAggregation)
		if !ok {
			return expr
		}
		expr = agg.Inner
	}
}

// readWrappedInSpans answers the range request r of tp (the plan of expr, an aggregation that may answer fewer series
// than its operand) by spans of its steps when its window holds more distinct lines than the folded operands' ceiling
// (logfmtIdentityLinesWithin, lower.LogfmtIdentityLineBound; without parser hints a logfmt operand names about a
// series per distinct line). nil when the range is read whole: an instant request,
// no series limit or one at the ceiling, a window within the ceiling, a step whose own window holds more lines than
// the ceiling, a read that failed, an offset.
func (p *Proxy) readWrappedInSpans(r *http.Request, expr logql.Expr, tp *templatePipelinePlan) *bufferedResponseWriter {
	ctx := r.Context()
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	if limit <= 0 || limit >= foldedGroupsSeriesCeiling {
		return nil
	}
	plan := p.logfmtIdentityPlan(logql.StripParserFlags(wrappedLeaf(expr).String()))
	if plan == nil {
		return nil
	}
	ra, ok := plan.Root.(*queryplan.RangeAgg)
	if !ok || ra.HasOffset {
		return nil
	}
	start, end, step, err := orderedJSONMetricTimes(r, true)
	if err != nil || step <= 0 || !end.After(start) {
		return nil
	}
	started := time.Now()
	spans := p.wrappedSpansOf(ctx, plan, ra.Range, start, end, step)
	if spans == nil {
		p.recordLogfmtIdentityLine("wrapped_spans_refused", started)
		return nil
	}
	p.recordLogfmtIdentityLine("wrapped_spans", started)
	answer := func(span [2]int64, endNs int64) *bufferedResponseWriter {
		return p.spanAnswer(r, tp, span[0], endNs, true)
	}
	answers := make([]*bufferedResponseWriter, len(spans))
	var wg sync.WaitGroup
	slots := make(chan struct{}, wrappedSpanReads)
	for i, span := range spans {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			answers[i] = answer(span, span[1])
		}()
	}
	wg.Wait()
	return p.joinSpanAnswers(r, spans, answers, int64(step), answer)
}

// wrappedSpansOf sizes the spans of a range (start to end by step, the range function's range rng) whose window holds
// more distinct lines than the folded operands' ceiling: nil when it holds no more, a step's window alone holds more,
// or a read failed.
func (p *Proxy) wrappedSpansOf(ctx context.Context, plan *queryplan.Plan, rng time.Duration, start, end time.Time, step time.Duration) [][2]int64 {
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return nil
	}
	from := start.Add(-rng)
	within, known := p.logfmtIdentityLinesWithin(ctx, logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBound(foldedGroupsSeriesCeiling)...), logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBoundByHour(foldedGroupsSeriesCeiling)...), from, end, foldedGroupsSeriesCeiling)
	if !known || within {
		return nil
	}
	params := url.Values{}
	params.Set("query", logfmtIdentityLineText(selector, lower.LogfmtIdentityLineCount()...))
	setSlidingStatsRangeParams(params, from, end, step)
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		return nil
	}
	body, err := readBodyLimited(resp.Body, 8<<20)
	if err != nil {
		return nil
	}
	counts, ok := lineBuckets(body)
	if !ok {
		return nil
	}
	return wrappedSpans(counts, start.UnixNano(), end.UnixNano(), int64(step), int64(rng), foldedGroupsSeriesCeiling)
}

// joinSpanAnswers joins the spans' answers in step order, the request's series limit held on the joined series as
// Loki holds it step by step: a span's error is the answer when the series of the steps before it are within the
// limit (answer reads a span again ending one step before its error). nil when a span still met the ceiling or an
// answer is not a matrix: the range is read whole.
func (p *Proxy) joinSpanAnswers(r *http.Request, spans [][2]int64, answers []*bufferedResponseWriter, step int64, answer func(span [2]int64, endNs int64) *bufferedResponseWriter) *bufferedResponseWriter {
	ctx := r.Context()
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	merged := newSpanMatrix()
	over := func() *bufferedResponseWriter {
		if len(merged.order) <= limit {
			return nil
		}
		failed := &bufferedResponseWriter{header: make(http.Header)}
		p.fail(failed, r, newSeriesLimitError(ctx, limit))
		return failed
	}
	for i, res := range answers {
		if res.code == http.StatusOK {
			if !merged.add(res.body) {
				return nil
			}
			if failed := over(); failed != nil {
				return failed
			}
			continue
		}
		if foldedCeilingFailure(res.failure) {
			return nil
		}
		var pipelineErr *orderedJSONPipelineError
		if errors.As(res.failure, &pipelineErr) && pipelineErr.at-step >= spans[i][0] {
			if before := answer(spans[i], pipelineErr.at-step); before.code == http.StatusOK && merged.add(before.body) {
				if failed := over(); failed != nil {
					return failed
				}
			}
		}
		return res
	}
	out := &bufferedResponseWriter{header: answers[0].header.Clone(), code: http.StatusOK}
	var ok bool
	if out.body, ok = merged.body(answers[0].body); !ok {
		return nil
	}
	return out
}

// spanAnswer is the evaluator's answer of tp over the range request r's steps from startNs to endNs (Unix ns), under
// the folded operands' ceiling when folded is set. Its status is never 0.
func (p *Proxy) spanAnswer(r *http.Request, tp *templatePipelinePlan, startNs, endNs int64, folded bool) *bufferedResponseWriter {
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	p.serveTemplatePlan(buffered, requestSpanning(r, startNs, endNs, folded), tp, false)
	if buffered.code == 0 {
		buffered.code = http.StatusOK
	}
	return buffered
}

// foldedCeilingFailure reports the series limit raised at the folded operands' ceiling.
func foldedCeilingFailure(failure error) bool {
	typed, ok := lokierr.As(failure)
	if !ok || typed.Msg() != lokierr.MsgSeriesLimit {
		return false
	}
	_, value, ok := typed.Limit()
	return ok && value == foldedGroupsSeriesCeiling
}

// requestSpanning is r with its evaluations from startNs to endNs (Unix ns), under the folded operands' ceiling when
// folded is set.
func requestSpanning(r *http.Request, startNs, endNs int64, folded bool) *http.Request {
	if folded {
		r = r.WithContext(context.WithValue(r.Context(), foldedGroupsKey{}, true))
	}
	r = cloneMetricQueryRequest(r, r.FormValue("query"))
	params := r.URL.Query()
	for key, ns := range map[string]int64{"start": startNs, "end": endNs} {
		value := time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
		r.Form.Set(key, value)
		if r.Method == http.MethodPost {
			r.PostForm.Set(key, value)
		}
		params.Set(key, value)
	}
	r.URL.RawQuery = params.Encode()
	return r
}

// lineBucket is a stats_query_range bucket of lines: its time (Unix ns) and its count.
type lineBucket struct {
	at, lines int64
}

// lineBuckets reads the buckets of a count's stats_query_range answer, in time order.
func lineBuckets(body []byte) ([]lineBucket, bool) {
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil {
		return nil, false
	}
	var buckets []lineBucket
	for _, series := range answer.Data.Result {
		for _, v := range series.Values {
			at, err := strconv.ParseFloat(string(v[0]), 64)
			if err != nil {
				return nil, false
			}
			var text string
			if json.Unmarshal(v[1], &text) != nil {
				return nil, false
			}
			n, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				return nil, false
			}
			buckets = append(buckets, lineBucket{int64(at * 1e9), n})
		}
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].at < buckets[j].at })
	return buckets, true
}

// wrappedSpans splits the steps start, start+step, ... end into spans of consecutive steps whose windows (from the
// first step's range to the last step) hold at most ceiling lines, counted from buckets: a bucket counts toward a
// window it may overlap (one step of slack on each side, whatever the buckets' alignment). nil when one step's window
// alone holds more.
func wrappedSpans(buckets []lineBucket, start, end, step, rng int64, ceiling int64) [][2]int64 {
	prefix := make([]int64, len(buckets)+1)
	for i, b := range buckets {
		prefix[i+1] = prefix[i] + b.lines
	}
	lines := func(lo, hi int64) int64 {
		first := sort.Search(len(buckets), func(i int) bool { return buckets[i].at > lo-2*step })
		last := sort.Search(len(buckets), func(i int) bool { return buckets[i].at > hi+step })
		if last <= first {
			return 0
		}
		return prefix[last] - prefix[first]
	}
	var spans [][2]int64
	for first := start; first <= end; {
		if lines(first-rng, first) > ceiling {
			return nil
		}
		last := first
		for last+step <= end && lines(first-rng, last+step) <= ceiling {
			last += step
		}
		spans = append(spans, [2]int64{first, last})
		first = last + step
	}
	return spans
}

// spanMatrix gathers the series of spans' matrix answers, each series' points in the spans' order.
type spanMatrix struct {
	order  []string
	series map[string]*spanSeries
}

type spanSeries struct {
	metric json.RawMessage
	values []json.RawMessage
}

func newSpanMatrix() *spanMatrix { return &spanMatrix{series: map[string]*spanSeries{}} }

// add appends the series of a matrix answer; false when body is not one.
func (m *spanMatrix) add(body []byte) bool {
	var answer struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values []json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.Data.ResultType != "matrix" {
		return false
	}
	for _, s := range answer.Data.Result {
		key := canonicalLabelsKey(s.Metric)
		held, ok := m.series[key]
		if !ok {
			metric, err := json.Marshal(s.Metric)
			if err != nil {
				return false
			}
			held = &spanSeries{metric: metric}
			m.series[key] = held
			m.order = append(m.order, key)
		}
		held.values = append(held.values, s.Values...)
	}
	return true
}

// body is template (a span's answer) with its result the gathered series, in Loki's order of a range answer.
func (m *spanMatrix) body(template []byte) ([]byte, bool) {
	var top, data map[string]json.RawMessage
	if json.Unmarshal(template, &top) != nil || json.Unmarshal(top["data"], &data) != nil {
		return nil, false
	}
	type series struct {
		Metric json.RawMessage   `json:"metric"`
		Values []json.RawMessage `json:"values"`
	}
	result := make([]series, 0, len(m.order))
	for _, key := range m.order {
		held := m.series[key]
		result = append(result, series{held.metric, held.values})
	}
	var err error
	if data["result"], err = json.Marshal(result); err != nil {
		return nil, false
	}
	if top["data"], err = json.Marshal(data); err != nil {
		return nil, false
	}
	body, err := json.Marshal(top)
	if err != nil {
		return nil, false
	}
	return sortSeriesByLabels(body, false), true
}
