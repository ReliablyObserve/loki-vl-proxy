package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// bufferedResponseWriter captures the response body for post-processing.
type bufferedResponseWriter struct {
	header http.Header
	body   []byte
	code   int
	// failure is the error the error layer answered the request with, when it
	// did: callers that retry a failure read it with errors.Is instead of
	// reading the client text.
	failure error
	// foldPending, when set, builds the answer the writer was given no body for: a without aggregation's fold of an
	// identity leaf whose matrix passes the buffered bound (identityLeafFold.pending), run where the query's answer
	// is written so that it may stream.
	foldPending identityLeafFoldBuild
	// foldLines: the answer is a busy sum's, folded from its line read (identityLeafFold.prefolded).
	foldLines bool
}

func (w *bufferedResponseWriter) recordFailure(err error) { w.failure = err }

func (w *bufferedResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *bufferedResponseWriter) Write(b []byte) (int, error) {
	w.body = append(w.body, b...)
	return len(b), nil
}
func (w *bufferedResponseWriter) WriteHeader(code int) {
	w.code = code
}

// withoutAggregationOp returns the outer aggregation of a `<op> without (...)`
// query, which decides how the series that share a label set are combined.
func withoutAggregationOp(logql string) string {
	expr, ok := sharedLogQLExpr(strings.TrimSpace(logql))
	if !ok {
		return ""
	}
	aggregation, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok {
		return ""
	}
	return strings.ToLower(string(aggregation.Op))
}

// withoutFoldOp returns the operator that combines the rows sharing a label set
// after a `without` marker's labels are dropped (see ParseWithoutMarker), and
// whether the query is one the proxy folds from a row per stream: a sum, min,
// max, avg or count without, the outermost aggregation of the query. The marker
// of any other query leaves the answer to the aggregation of the whole query
// (logql), as it was before the fold.
func withoutFoldOp(markerOp, logql string) (op string, fold bool) {
	if markerOp != "" {
		return markerOp, true
	}
	return withoutAggregationOp(logql), false
}

// withoutMerge is how the values of the series that share a label set after
// the excluded labels are dropped are combined: Loki's outer aggregation.
type withoutMerge struct {
	sum, count bool
	min, max   bool
	avg        bool
}

// withoutMergeForOp returns the merge for a `<op> without (...)` aggregation.
// sum is the default: it is what every caller did before the other operators
// were translated series by series.
func withoutMergeForOp(op string) withoutMerge {
	switch op {
	case "count":
		return withoutMerge{count: true}
	case "min":
		return withoutMerge{min: true}
	case "max":
		return withoutMerge{max: true}
	case "avg":
		return withoutMerge{avg: true}
	default:
		return withoutMerge{sum: true}
	}
}

// combine folds value into the accumulator of a group. n is how many values,
// including this one, the group has seen.
func (m withoutMerge) combine(acc, value float64, n int) float64 {
	switch {
	case n == 1 && !m.count:
		return value
	case m.count:
		return acc + 1
	case m.min:
		// A NaN accumulator is replaced and a later NaN never wins, as in Loki.
		if math.IsNaN(acc) || value < acc {
			return value
		}
		return acc
	case m.max:
		if math.IsNaN(acc) || value > acc {
			return value
		}
		return acc
	case m.avg:
		return acc + (value-acc)/float64(n)
	default:
		return acc + value
	}
}

// withWithoutFold marks a request whose series the proxy folds by `without` once
// VictoriaLogs has answered (applyWithoutGrouping): VictoriaLogs returns a row
// per stream, since a LogsQL `by` cannot name every label but the excluded ones,
// and Loki counts max_query_series on the folded answer
// (registry limits/series-limit-error). It reuses
// foldedSumKey, the mark of an ungrouped sum folded afterwards: the reads before
// the fold are bounded by the raw-row budget (-manual-range-metric-row-limit)
// unless the tenant's limit is lower, the budget's error is what they answer,
// and capWithoutFold applies the tenant's limit to the answer.
func (p *Proxy) withWithoutFold(r *http.Request) *http.Request {
	p.recordFoldBudget(r.Context())
	ctx := context.WithValue(r.Context(), withoutFoldKey{}, true)
	return r.WithContext(context.WithValue(ctx, foldedSumKey{}, true))
}

// withWithoutBuilderFold marks a `without` request of Loki's structured-metadata series (-structured-metadata-series-
// identity) whose `without` the bucket matrix builder folds as it builds the answer (matrixFold), and returns the fold
// the caller reads back: such a read holds a series per line, whose per-series matrix passed the buffered bound before
// the fold of the encoded answer could run. One level only (a chain over it is folded afterwards, applyWithoutChain).
// A label a line carries of its own (a per-line trace_id) survives the `without`, so the folded answer can be as
// large: it streams past the buffered bound once its series limit is decided (streamCheck: Loki's error for a plain
// client, the caller's cap for Logs Drilldown, capWithoutFold). Without the flag, r is unchanged and fold nil.
func (p *Proxy) withWithoutBuilderFold(r *http.Request, query string, labels []string, op string) (*http.Request, *matrixFold) {
	if metadataSeriesOf(r.Context()) == nil || len(labels) == 0 {
		return r, nil
	}
	if _, chained := withoutAggregationChain(query); chained {
		return r, nil
	}
	ctx, fold := withMatrixFold(r.Context(), []foldLevel{withoutFoldLevel(labels, op, true)})
	// Its groups keep a series per line, so the request holds them and a read: the read is one time chunk's.
	fold.chunkRows = true
	limitCtx := context.WithValue(ctx, foldedSumKey{}, false) // as capWithoutFold reads it
	limit := p.resolvedMaxStatsQuerySeries(limitCtx)
	fold.streamCheck = func(series int) error {
		if limit <= 0 || series <= limit {
			return nil
		}
		if err := seriesLimitReached(limitCtx, limit); err != nil {
			return err
		}
		return errFoldStaysBuffered
	}
	return r.WithContext(ctx), fold
}

// recordFoldBudget records the raw-row budget the reads of a request that
// folds its series afterwards are bounded by, unless the tenant's limit is the
// lower of the two, which then stays the bound (equal limits: the budget, which
// is what the request is reading under).
func (p *Proxy) recordFoldBudget(ctx context.Context) {
	if scope, _ := ctx.Value(seriesLimitScopeKey{}).(*seriesLimitScope); scope != nil {
		if budget, err := p.manualMetricRowBudget(); err == nil && budget >= p.requestQueryLimits(ctx).MaxQuerySeries {
			scope.foldBudget = budget
		}
	}
}

// withoutFoldKey marks a request whose `without` the proxy folds
// (withWithoutFold), unlike foldedSumKey, which an ungrouped sum sets too and
// the series limit checks clear. Only such a request names the labels an
// extraction list extracts in its series (withParsedGroupLabels).
type withoutFoldKey struct{}

// capWithoutFold applies max_query_series to the folded answer of a
// withWithoutFold request, or to the answer of a query whose operand was read as
// a vector an outer construct reduces (reducedOperandKey): Loki's error for a
// plain client, the busiest series with Loki's warning for Logs Drilldown.
func (p *Proxy) capWithoutFold(ctx context.Context, body []byte) ([]byte, error) {
	ctx = finalSeriesLimitContext(ctx)
	return capSeriesToLimit(ctx, body, p.resolvedMaxStatsQuerySeries(ctx))
}

// withoutAllLabels, as an excluded label, drops every label: the series of the
// response fold into one, an aggregation with no by() or without().
const withoutAllLabels = "*"

// applyWithoutGrouping removes excluded labels from metric results and folds the
// series that now share a label set with op, the `without` aggregation:
//   - VL returns a row per stream, with all its labels
//   - the excluded labels are removed and the values of the series that share the
//     key are combined as op says (sum when it is unknown)
//
// without says the grouping is a `without` as written: Loki builds its series without the labels whose value is empty
// (a capture that matched nothing). A `by`, run here as a without of the other labels, keeps them.
func applyWithoutGrouping(body []byte, excludeLabels []string, op string, without bool) []byte {
	if folded, ok := foldLevels(body, withoutFoldLevel(excludeLabels, op, without)); ok {
		return folded
	}
	return applyWithoutGroupingGeneric(body, excludeLabels, op, without)
}

// applyWithoutGroupingGeneric folds the answers foldLevels does not read. without says the level is a `without`:
// Loki builds its series without the labels whose value is empty (a capture that matched nothing), where a `by`
// keeps them.
func applyWithoutGroupingGeneric(body []byte, excludeLabels []string, op string, without bool) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string            `json:"resultType"`
			Result     []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" {
		return body
	}

	exclude := make(map[string]bool, len(excludeLabels))
	for _, l := range excludeLabels {
		exclude[strings.TrimSpace(l)] = true
	}

	merge := withoutMergeForOp(op)
	if resp.Data.ResultType == "vector" {
		return applyWithoutVector(body, exclude, merge, without)
	}
	if resp.Data.ResultType == "matrix" {
		return applyWithoutMatrix(body, exclude, merge, without)
	}
	return body
}

func applyWithoutVector(body []byte, exclude map[string]bool, merge withoutMerge, dropEmpty bool) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []interface{}     `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return body
	}

	// Group by remaining labels (after excluding)
	type groupEntry struct {
		metric map[string]interface{}
		value  float64
		count  int
		ts     interface{}
	}
	groups := make(map[string]*groupEntry)
	labelSets := make(map[string]map[string]string)

	for _, series := range resp.Data.Result {
		// Strip excluded labels
		filtered := make(map[string]string)
		for k, v := range series.Metric {
			if !exclude[k] && !exclude[withoutAllLabels] && (!dropEmpty || v != "") {
				filtered[k] = v
			}
		}

		key := binaryLabelKey(filtered) // escaped: `a="b,c=d"` is not `a="b",c="d"`
		labelSets[key] = filtered
		val := 0.0
		var ts interface{}
		if len(series.Value) >= 2 {
			ts = series.Value[0]
			if s, ok := series.Value[1].(string); ok {
				val, _ = strconv.ParseFloat(s, 64)
			}
		}

		if existing, ok := groups[key]; ok {
			existing.count++
			existing.value = merge.combine(existing.value, val, existing.count)
		} else {
			// Convert to map[string]interface{} for JSON marshaling
			m := make(map[string]interface{}, len(filtered))
			for k, v := range filtered {
				m[k] = v
			}
			groups[key] = &groupEntry{metric: m, value: merge.combine(0, val, 1), count: 1, ts: ts}
		}
	}

	// Build result, in label order as Loki sorts the vector.
	result := []map[string]interface{}{}
	for _, key := range keysInLabelOrder(labelSets) {
		g := groups[key]
		result = append(result, map[string]interface{}{
			"metric": g.metric,
			"value":  []interface{}{g.ts, strconv.FormatFloat(g.value, 'f', -1, 64)},
		})
	}

	out, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "vector",
			"result":     result,
		},
	})
	return out
}

func applyWithoutMatrix(body []byte, exclude map[string]bool, merge withoutMerge, dropEmpty bool) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values [][]interface{}   `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return body
	}

	type groupedSeries struct {
		metric map[string]interface{}
		values map[string]float64
		counts map[string]int
		order  map[string]interface{}
	}
	groups := make(map[string]*groupedSeries)
	labelSets := make(map[string]map[string]string)
	for _, series := range resp.Data.Result {
		filtered := make(map[string]string)
		for k, v := range series.Metric {
			if !exclude[k] && !exclude[withoutAllLabels] && (!dropEmpty || v != "") {
				filtered[k] = v
			}
		}
		key := binaryLabelKey(filtered) // escaped: `a="b,c=d"` is not `a="b",c="d"`
		labelSets[key] = filtered
		group := groups[key]
		if group == nil {
			metric := make(map[string]interface{}, len(filtered))
			for k, v := range filtered {
				metric[k] = v
			}
			group = &groupedSeries{
				metric: metric,
				values: make(map[string]float64, len(series.Values)),
				counts: make(map[string]int, len(series.Values)),
				order:  make(map[string]interface{}, len(series.Values)),
			}
			groups[key] = group
		}
		for _, point := range series.Values {
			if len(point) < 2 {
				continue
			}
			tsKey := fmt.Sprintf("%v", point[0])
			group.order[tsKey] = point[0]
			value, ok := 0.0, false
			switch raw := point[1].(type) {
			case string:
				value, ok = 0, true
				value, _ = strconv.ParseFloat(raw, 64)
			case float64:
				value, ok = raw, true
			}
			if !ok {
				continue
			}
			group.counts[tsKey]++
			group.values[tsKey] = merge.combine(group.values[tsKey], value, group.counts[tsKey])
		}
	}

	result := []map[string]interface{}{}
	for _, key := range keysInLabelOrder(labelSets) { // as Loki's sort.Sort(matrix)
		group := groups[key]
		type sampleTime struct {
			key     string
			seconds float64
			ok      bool
		}
		timestamps := make([]sampleTime, 0, len(group.values))
		for ts := range group.values {
			seconds, ok := sampleTimeSeconds(group.order[ts])
			timestamps = append(timestamps, sampleTime{ts, seconds, ok})
		}
		// Sample times order numerically: their text form ("1.79166e+09",
		// "1.7916642e+09") does not.
		sort.Slice(timestamps, func(i, j int) bool {
			a, b := timestamps[i], timestamps[j]
			if a.ok && b.ok && a.seconds != b.seconds {
				return a.seconds < b.seconds
			}
			return a.key < b.key
		})
		values := make([][]interface{}, 0, len(timestamps))
		for _, t := range timestamps {
			ts := t.key
			values = append(values, []interface{}{
				group.order[ts],
				strconv.FormatFloat(group.values[ts], 'f', -1, 64),
			})
		}
		result = append(result, map[string]interface{}{
			"metric": group.metric,
			"values": values,
		})
	}

	out, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "matrix",
			"result":     result,
		},
	})
	return out
}

type vectorMatchError string

func (e vectorMatchError) Error() string { return string(e) }

func validateVectorMatchCardinality(leftBody, rightBody []byte, onLabels []string, ignoringLabels []string, allowGroupLeft, allowGroupRight bool) error {
	return validateVectorMatchCardinalityContext(context.Background(), leftBody, rightBody, onLabels, ignoringLabels, allowGroupLeft, allowGroupRight)
}

func validateVectorMatchCardinalityContext(ctx context.Context, leftBody, rightBody []byte, onLabels []string, ignoringLabels []string, allowGroupLeft, allowGroupRight bool) error {
	// An answer that does not decode has no series to check.
	left, _ := decodeBinaryOperand(leftBody)
	right, _ := decodeBinaryOperand(rightBody)
	_, err := firstVectorMatchFailure(ctx, left, right, onLabels, ignoringLabels, allowGroupLeft, allowGroupRight)
	return err
}

// vectorMatchKeys is the match key of every series of an operand: its non-empty on() labels, or every non-empty label
// but the ignoring() ones. unique reports that no two of its samples share a key and an evaluation: every key belongs
// to one series, whose samples are in time order.
func vectorMatchKeys(ctx context.Context, operand []*binaryOperandSeries, onLabels, ignoringLabels []string) (keys []string, unique bool, err error) {
	ignore := make(map[string]bool, len(ignoringLabels))
	for _, label := range ignoringLabels {
		ignore[label] = true
	}
	keys, unique = make([]string, len(operand)), true
	seen := make(map[string]bool, len(operand))
	for i, series := range operand {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		labels := make(map[string]string, len(series.Metric))
		if onLabels != nil {
			for _, label := range onLabels {
				if value := series.Metric[label]; value != "" {
					labels[label] = value
				}
			}
		} else {
			for label, value := range series.Metric {
				if !ignore[label] && value != "" {
					labels[label] = value
				}
			}
		}
		keys[i] = binaryLabelKey(labels)
		unique = unique && !seen[keys[i]] && pointsInTimeOrder(series.points())
		seen[keys[i]] = true
	}
	return keys, unique, nil
}

// pointsInTimeOrder reports whether every point has a timestamp later than the one before it.
func pointsInTimeOrder(points binaryPoints) bool {
	last := math.Inf(-1)
	for _, point := range points {
		if point.fault != 0 || point.ts <= last {
			return false
		}
		last = point.ts
	}
	return true
}

// vectorMatchCounts counts, for every evaluation time, how many series share each match key (vectorMatchKeys).
func vectorMatchCounts(ctx context.Context, operand []*binaryOperandSeries, keys []string) (map[float64]map[string]int, error) {
	result := make(map[float64]map[string]int)
	poll := contextPoll{ctx: ctx}
	for i, series := range operand {
		for _, point := range series.points() {
			if err := poll.err(); err != nil {
				return result, err
			}
			if point.fault != 0 {
				continue
			}
			if result[point.ts] == nil {
				result[point.ts] = make(map[string]int)
			}
			result[point.ts][keys[i]]++
		}
	}
	return result, nil
}

// firstVectorMatchFailure returns the first evaluation, by time, whose join
// Loki rejects for its cardinality, with the error it raises there. Any other
// error (a cancelled context) is returned with no evaluation.
func firstVectorMatchFailure(ctx context.Context, left, right []*binaryOperandSeries, onLabels []string, ignoringLabels []string, allowGroupLeft, allowGroupRight bool) (float64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// Loki joins one evaluation at a time and stops at the first one that
	// fails (it reads the evaluator's error after every
	// step), so the checks run per evaluation, oldest first. Streams which
	// never overlap must not create a false many-to-one error across the
	// whole range.
	leftKeys, leftUnique, err := vectorMatchKeys(ctx, left, onLabels, ignoringLabels)
	if err != nil {
		return 0, err
	}
	rightKeys, rightUnique, err := vectorMatchKeys(ctx, right, onLabels, ignoringLabels)
	if err != nil {
		return 0, err
	}
	if leftUnique && rightUnique {
		return 0, nil // no evaluation can hold a key twice on either side
	}
	leftCounts, err := vectorMatchCounts(ctx, left, leftKeys)
	if err != nil {
		return 0, err
	}
	rightCounts, err := vectorMatchCounts(ctx, right, rightKeys)
	if err != nil {
		return 0, err
	}
	axis := make([]float64, 0, len(leftCounts)+len(rightCounts))
	for ts := range leftCounts {
		axis = append(axis, ts)
	}
	for ts := range rightCounts {
		if _, both := leftCounts[ts]; !both {
			axis = append(axis, ts)
		}
	}
	sort.Float64s(axis)
	// The "one" side must be unique even without a matching sample.
	oneSide, side := rightCounts, "right"
	if allowGroupRight {
		oneSide, side = leftCounts, "left"
	}
	for _, ts := range axis {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		for _, count := range oneSide[ts] {
			if count > 1 {
				// Loki's text joins the two halves with ";" and no space.
				return ts, vectorMatchError(fmt.Sprintf("found duplicate series on the %s hand-side;many-to-many matching not allowed: matching labels must be unique on one side", side))
			}
		}
		if allowGroupLeft || allowGroupRight {
			continue
		}
		for key, count := range leftCounts[ts] {
			if count > 1 && rightCounts[ts][key] > 0 {
				return ts, vectorMatchError("multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)")
			}
		}
	}
	return 0, nil
}

// applyOnMatching joins two metric results by a specified label subset.
// on(label1, label2) means: match series where label1 and label2 are equal.
func applyOnMatching(leftBody, rightBody []byte, op string, onLabels []string, resultType string) []byte {
	leftSeries := parseMetricSeries(leftBody)
	rightSeries := parseMetricSeries(rightBody)

	// Build right-side index keyed by on-labels
	rightByKey := make(map[string][]metricSeries)
	for _, s := range rightSeries {
		key := subsetKey(s.metric, onLabels)
		rightByKey[key] = append(rightByKey[key], s)
	}

	var result []map[string]interface{}
	for _, left := range leftSeries {
		leftKey := subsetKey(left.metric, onLabels)
		matches := rightByKey[leftKey]
		for _, right := range matches {
			val := applyArithmeticOp(left.value, right.value, op)
			result = append(result, map[string]interface{}{
				"metric": left.metric,
				"value":  []interface{}{left.ts, strconv.FormatFloat(val, 'f', -1, 64)},
			})
		}
	}

	if result == nil {
		result = []map[string]interface{}{}
	}
	out, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": resultType,
			"result":     result,
		},
	})
	return out
}

// applyIgnoringMatching joins two metric results ignoring specified labels.
// ignoring(label1) means: match on all labels EXCEPT label1.
func applyIgnoringMatching(leftBody, rightBody []byte, op string, ignoringLabels []string, resultType string) []byte {
	ignore := make(map[string]bool, len(ignoringLabels))
	for _, l := range ignoringLabels {
		ignore[strings.TrimSpace(l)] = true
	}

	leftSeries := parseMetricSeries(leftBody)
	rightSeries := parseMetricSeries(rightBody)

	// Build right-side index keyed by all labels except ignored ones
	rightByKey := make(map[string][]metricSeries)
	for _, s := range rightSeries {
		key := excludeKey(s.metric, ignore)
		rightByKey[key] = append(rightByKey[key], s)
	}

	var result []map[string]interface{}
	for _, left := range leftSeries {
		leftKey := excludeKey(left.metric, ignore)
		matches := rightByKey[leftKey]
		for _, right := range matches {
			val := applyArithmeticOp(left.value, right.value, op)
			result = append(result, map[string]interface{}{
				"metric": left.metric,
				"value":  []interface{}{left.ts, strconv.FormatFloat(val, 'f', -1, 64)},
			})
		}
	}

	if result == nil {
		result = []map[string]interface{}{}
	}
	out, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": resultType,
			"result":     result,
		},
	})
	return out
}

type metricSeries struct {
	metric map[string]string
	value  float64
	ts     interface{}
}

func parseMetricSeries(body []byte) []metricSeries {
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []interface{}     `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil
	}

	var series []metricSeries
	for _, r := range resp.Data.Result {
		val := 0.0
		var ts interface{}
		if len(r.Value) >= 2 {
			ts = r.Value[0]
			if s, ok := r.Value[1].(string); ok {
				val, _ = strconv.ParseFloat(s, 64)
			}
		}
		series = append(series, metricSeries{metric: r.Metric, value: val, ts: ts})
	}
	return series
}

func subsetKey(metric map[string]string, labels []string) string {
	var parts []string
	for _, l := range labels {
		l = strings.TrimSpace(l)
		parts = append(parts, l+"="+metric[l])
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func excludeKey(metric map[string]string, exclude map[string]bool) string {
	var parts []string
	for k, v := range metric {
		if !exclude[k] {
			parts = append(parts, k+"="+v)
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// metricKeyStr is a label set as sorted `name=value` text joined by commas. It
// is not a unique key (a value may hold `,` or `=`): a fold keys by
// binaryLabelKey.
func metricKeyStr(metric map[string]string) string {
	var parts []string
	for k, v := range metric {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func applyArithmeticOp(left, right float64, op string) float64 {
	switch op {
	case "/":
		if right == 0 {
			return 0
		}
		return left / right
	case "*":
		return left * right
	case "+":
		return left + right
	case "-":
		return left - right
	case "%":
		if right == 0 {
			return 0
		}
		return float64(int64(left) % int64(right))
	case "==":
		if left == right {
			return 1
		}
		return 0
	case "!=":
		if left != right {
			return 1
		}
		return 0
	case ">":
		if left > right {
			return 1
		}
		return 0
	case "<":
		if left < right {
			return 1
		}
		return 0
	case ">=":
		if left >= right {
			return 1
		}
		return 0
	case "<=":
		if left <= right {
			return 1
		}
		return 0
	default:
		return left
	}
}

// --- label_replace() post-processing ---

// transformSeriesLabels rewrites the label set of every series of a matrix or
// a vector answer with fn, keeping the rest of the answer as it is. Series
// that end with one label set are not an error in Loki: an instant vector
// keeps each sample, a range matrix files their points under one series, those
// of each step in turn.
func transformSeriesLabels(body []byte, fn func(map[string]string) map[string]string) []byte {
	var top, data map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil || json.Unmarshal(top["data"], &data) != nil {
		return body
	}
	var resultType string
	var series []map[string]json.RawMessage
	_ = json.Unmarshal(data["resultType"], &resultType)
	if (resultType != "matrix" && resultType != "vector") || json.Unmarshal(data["result"], &series) != nil {
		return body
	}
	merged := make(map[string]int, len(series))
	out := series[:0]
	for _, s := range series {
		var metric map[string]string
		_ = json.Unmarshal(s["metric"], &metric)
		if metric == nil {
			metric = map[string]string{}
		}
		metric = fn(metric)
		s["metric"], _ = json.Marshal(metric)
		if resultType == "matrix" {
			key := binaryLabelKey(metric)
			if at, dup := merged[key]; dup {
				var more, have []json.RawMessage
				_ = json.Unmarshal(s["values"], &more)
				_ = json.Unmarshal(out[at]["values"], &have)
				all := append(have, more...)
				sort.SliceStable(all, func(i, j int) bool { return pointSeconds(all[i]) < pointSeconds(all[j]) })
				out[at]["values"], _ = json.Marshal(all)
				continue
			}
			merged[key] = len(out)
		}
		out = append(out, s)
	}
	data["result"], _ = json.Marshal(out)
	top["data"], _ = json.Marshal(data)
	b, err := json.Marshal(top)
	if err != nil {
		return body
	}
	return b
}

// sortSeriesByLabels orders the series of a matrix or vector answer as Loki
// does after a label_replace: a range result by label set, an instant vector
// the same way unless the query sorts by value (sort, sort_desc), in which
// case sortable is set and the order is kept.
func sortSeriesByLabels(body []byte, sortable bool) []byte {
	var top, data map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil || json.Unmarshal(top["data"], &data) != nil {
		return body
	}
	var resultType string
	type orderedSeries struct {
		raw    json.RawMessage
		labels orderedLabelSet
	}
	var raws []json.RawMessage
	_ = json.Unmarshal(data["resultType"], &resultType)
	if (resultType != "matrix" && resultType != "vector") || (resultType == "vector" && sortable) || json.Unmarshal(data["result"], &raws) != nil {
		return body
	}
	series := make([]orderedSeries, 0, len(raws))
	for _, raw := range raws {
		var m struct {
			Metric map[string]string `json:"metric"`
		}
		_ = json.Unmarshal(raw, &m)
		series = append(series, orderedSeries{raw, prepareLabelOrder(m.Metric)})
	}
	sort.SliceStable(series, func(i, j int) bool { return series[i].labels.compare(series[j].labels) < 0 })
	for i := range series {
		raws[i] = series[i].raw
	}
	data["result"], _ = json.Marshal(raws)
	top["data"], _ = json.Marshal(data)
	if b, err := json.Marshal(top); err == nil {
		return b
	}
	return body
}

var sortCallRE = regexp.MustCompile(`(^|[^\w])sort(_desc)?\s*\(`)

// queryIsSortable reports whether a query orders by value (a sort or sort_desc
// anywhere in it).
func queryIsSortable(logql string) bool { return sortCallRE.MatchString(logql) }

// keysInLabelOrder returns the keys of the label sets in Loki's series order.
func keysInLabelOrder(sets map[string]map[string]string) []string {
	return seriesKeysInLabelOrder(sets, func(labels map[string]string) map[string]string { return labels })
}

// seriesKeysInLabelOrder are the keys of the series in Loki's label order, series of one label set (kept apart until a
// fold) in the order of their keys' text: an order of its own each time would change a fold's float sums from one
// evaluation to the next. Each label set is written once as a text that sorts as the label order does (see
// labelOrderText), so the series are put in order by one sort of plain strings.
func seriesKeysInLabelOrder[T any](sets map[string]T, metric func(T) map[string]string) []string {
	type seriesKey struct {
		key, labels string
	}
	order := make([]seriesKey, 0, len(sets))
	var buf []byte
	var names []string
	ends := make([]int, 0, len(sets))
	keys := make([]string, 0, len(sets))
	plain := true
	for key, entry := range sets {
		var ok bool
		buf, names, ok = appendLabelOrderText(buf, names, metric(entry))
		if !ok {
			plain = false
			break
		}
		if len(keys) == 0 {
			buf = slices.Grow(buf, len(buf)*len(sets)) // the series' label sets are about as long as the first's
		}
		ends = append(ends, len(buf))
		keys = append(keys, key)
	}
	if !plain {
		return seriesKeysInLabelOrderCompared(sets, metric)
	}
	text := string(buf)
	start := 0
	for i, key := range keys {
		order = append(order, seriesKey{key, text[start:ends[i]]})
		start = ends[i]
	}
	slices.SortFunc(order, func(a, b seriesKey) int {
		if c := strings.Compare(a.labels, b.labels); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	for i, entry := range order {
		keys[i] = entry.key
	}
	return keys
}

// appendLabelOrderText appends labels as one text: the names in order, each followed by \x00 and its value and \x01.
// Two label sets' texts compare as orderedLabelSet.compare orders the sets (name by name, a name before the names it is
// the prefix of, then its value, a value before the values it is the prefix of, a set before the sets it is the prefix
// of) as long as no name or value holds a byte below \x02; ok is false when one does. names is scratch.
func appendLabelOrderText(buf []byte, names []string, labels map[string]string) ([]byte, []string, bool) {
	names = names[:0]
	for name := range labels {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		value := labels[name]
		if hasLowControlByte(name) || hasLowControlByte(value) {
			return buf, names, false
		}
		buf = append(buf, name...)
		buf = append(buf, 0)
		buf = append(buf, value...)
		buf = append(buf, 1)
	}
	return buf, names, true
}

func hasLowControlByte(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 2 {
			return true
		}
	}
	return false
}

// seriesKeysInLabelOrderCompared is seriesKeysInLabelOrder by comparing label sets, for label sets whose names or values
// hold a control byte the text of appendLabelOrderText leaves out.
func seriesKeysInLabelOrderCompared[T any](sets map[string]T, metric func(T) map[string]string) []string {
	type seriesKey struct {
		key    string
		labels orderedLabelSet
	}
	order := make([]seriesKey, 0, len(sets))
	for key, entry := range sets {
		order = append(order, seriesKey{key, prepareLabelOrder(metric(entry))})
	}
	slices.SortFunc(order, func(a, b seriesKey) int {
		if c := a.labels.compare(b.labels); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	keys := make([]string, len(order))
	for i, entry := range order {
		keys[i] = entry.key
	}
	return keys
}

// orderedLabelSet is a label set read once for comparing: the names in order and the value of each.
type orderedLabelSet struct {
	names  []string
	values []string
}

func prepareLabelOrder(values map[string]string) orderedLabelSet {
	names := make([]string, 0, len(values))
	for k := range values {
		names = append(names, k)
	}
	sort.Strings(names)
	vals := make([]string, len(names))
	for i, name := range names {
		vals[i] = values[name]
	}
	return orderedLabelSet{names, vals}
}

// compareLabelSets is Prometheus' labels.Compare: label by label in name
// order, the name first and then the value, a shorter prefix first.
func compareLabelSets(a, b map[string]string) int {
	return prepareLabelOrder(a).compare(prepareLabelOrder(b))
}

func (a orderedLabelSet) compare(b orderedLabelSet) int {
	for i := 0; i < len(a.names) && i < len(b.names); i++ {
		if a.names[i] != b.names[i] {
			return strings.Compare(a.names[i], b.names[i])
		}
		if c := strings.Compare(a.values[i], b.values[i]); c != 0 {
			return c
		}
	}
	return len(a.names) - len(b.names)
}

// pointSeconds is the time of a sample point `[time, "value"]`.
func pointSeconds(point json.RawMessage) float64 {
	var p []any
	if json.Unmarshal(point, &p) != nil || len(p) == 0 {
		return 0
	}
	t, _ := sampleTimeSeconds(p[0])
	return t
}

// applyLabelReplace applies label_replace to every series of a matrix or vector
// answer as Loki does: the
// regexp is anchored, a series it does not match is left as it is, and the
// expanded replacement ($1, ${1}, $name) replaces the destination label, which
// an empty expansion removes.
func applyLabelReplace(body []byte, spec translator.LabelReplaceSpec) []byte {
	re, err := regexp.Compile("^(?:" + spec.Regex + ")$")
	if err != nil {
		return body
	}
	return transformSeriesLabels(body, func(in map[string]string) map[string]string {
		return replaceLabel(in, re, spec)
	})
}

func replaceLabel(in map[string]string, re *regexp.Regexp, spec translator.LabelReplaceSpec) map[string]string {
	src := in[spec.SrcLabel]
	idx := re.FindStringSubmatchIndex(src)
	if idx == nil {
		return in
	}
	res := re.ExpandString(nil, spec.Replacement, src, idx)
	out := make(map[string]string, len(in)+1)
	for k, v := range in {
		out[k] = v
	}
	delete(out, spec.DstLabel)
	if len(res) > 0 {
		out[spec.DstLabel] = string(res)
	}
	return out
}

// labelTransforms are the label_replace calls of a query, in
// the order they apply: the innermost first.
type labelTransforms struct {
	replaces []physical.LabelReplace
	// dropsEmpty writes the answer as Loki's label builder does over labels a `| logfmt --keep-empty` stage wrote
	// without a value: the empty labels are dropped first, the series that then share a label set are one (a range
	// series holding the points of each, an instant answer an element of each), and the answer is ordered by label
	// set after the calls.
	dropsEmpty bool
}

// splitPostProcessing reads the `without` marker the translator left in a query through the physical-plan codec. It
// returns the clean query (every marker removed), the operator and labels of the `without` fold the proxy applies
// (empty and nil without one), and whether the translation carries label_replace calls. The calls the proxy applies
// are read from the query's plan (planLabelReplaces), not from their markers: a translation without any asks for no
// plan.
func splitPostProcessing(translated string) (clean, markerOp string, withoutLabels []string, labelReplaced bool) {
	clean, post := translator.SplitPost(translated)
	if post.Folds() {
		markerOp, withoutLabels = post.Without.Op, post.Without.Labels
	}
	return clean, markerOp, withoutLabels, len(post.LabelReplace) > 0
}

// planLabelReplaces are the label_replace calls at the root of query, innermost first, read from its resolved plan
// (lower.LabelReplaces): the physical.LabelMap the proxy applies to the answer of the expression they wrap. A query
// whose root is another expression has none here (an operand of a binary operation or of an aggregation applies its
// own).
func planLabelReplaces(query string) []physical.LabelReplace {
	p := resolvedPlan(query)
	if p == nil {
		return nil
	}
	specs, _ := lower.LabelReplaces(p.Root)
	return specs
}

// newLabelTransforms holds the label_replace calls of a query. It returns Loki's parse error when a
// label_replace regexp does not compile, and nil otherwise.
func newLabelTransforms(replaces []physical.LabelReplace) (labelTransforms, *lokierr.Error) {
	for _, spec := range replaces {
		if _, err := regexp.Compile("^(?:" + spec.Regex + ")$"); err != nil {
			return labelTransforms{}, labelReplaceRegexError(err)
		}
	}
	return labelTransforms{replaces: replaces}, nil
}

// labelTransformsOf holds the label_replace calls at the root of query (planLabelReplaces).
func labelTransformsOf(query string) (labelTransforms, *lokierr.Error) {
	return newLabelTransforms(planLabelReplaces(query))
}

// apply runs the transforms over a matrix or vector answer.
func (t labelTransforms) apply(body []byte) []byte {
	if t.dropsEmpty {
		body = dropEmptySeriesLabels(body)
	}
	for _, spec := range t.replaces {
		body = applyLabelReplace(body, spec)
	}
	if t.dropsEmpty {
		body = sortSeriesByLabels(body, false)
	}
	return body
}

// dropEmptySeriesLabels drops the labels without a value from every series of a matrix or vector answer, as Loki's
// label builder writes a series: a range answer's series that then share a label set are one series holding the
// points of each, in time order (transformSeriesLabels), an instant answer keeps an element of each.
func dropEmptySeriesLabels(body []byte) []byte {
	return transformSeriesLabels(body, func(in map[string]string) map[string]string {
		dropEmptyLabelValues(in, nil) // every empty label, the kept captures included: the builder drops them all here
		return in
	})
}

// sampleTimeSeconds reads a sample time of a decoded response: a JSON number, or
// its text.
func sampleTimeSeconds(v interface{}) (float64, bool) {
	switch t := v.(type) {
	case float64:
		return t, true
	case string:
		f, err := strconv.ParseFloat(t, 64)
		return f, err == nil
	}
	return 0, false
}
