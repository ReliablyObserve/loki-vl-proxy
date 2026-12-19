package proxy

import (
	"context"
	"math"
	"net/http"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

const orderedJSONVectorResponseVersion = "@ordered-json-vector-v1:"

// orderedJSONVectorResponseKeyVersion fences exact replies from older peers,
// including local-memory copies installed by optional peer hot read-ahead.
// Scope it to the newly owned expressions; unrelated response keys stay intact.
func orderedJSONVectorResponseKeyVersion(r *http.Request, query string) string {
	other := spelledOtherwise(query)
	return orderedJSONVectorFence(r, query, other, containsWord(query, "json", other))
}

// orderedJSONVectorFence is the fence of a query that spelledOtherwise reported on (other).
func orderedJSONVectorFence(r *http.Request, query string, other, jsonWord bool) string {
	if !jsonWord || !orderedJSONVectorFenceKeywords(query, other) {
		return ""
	}
	query = resolveGrafanaRangeTemplateTokens(query, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
	if affectedOrderedJSONVectorTree(query) {
		return orderedJSONVectorResponseVersion
	}
	return ""
}

// orderedJSONVectorFenceCandidate is orderedJSONVectorCandidate for the fence, with every word in any case: the
// parser reads `| JSON`, `TOPK(` and `Sum by` as the lower case words. The handler's own screen is not changed here.
func orderedJSONVectorFenceCandidate(query string, other bool) bool {
	return containsWord(query, "json", other) && orderedJSONVectorFenceKeywords(query, other)
}

// orderedJSONVectorFenceKeywords is orderedJSONVectorFenceCandidate past its json word.
func orderedJSONVectorFenceKeywords(query string, other bool) bool {
	if !other {
		return orderedJSONVectorCandidate(query)
	}
	return nestedVectorKeywordsFold(query) || containsFold(query, "topk") || containsFold(query, "bottomk") || containsFold(query, "logfmt") && (containsFold(query, "sort") || containsFold(query, "keep"))
}

func affectedOrderedJSONVectorQuery(query string) bool {
	if !orderedJSONVectorCandidate(query) {
		return false
	}
	return affectedOrderedJSONVectorTree(query)
}

// affectedOrderedJSONVectorTree is affectedOrderedJSONVectorQuery for a query the caller's own screen let through.
func affectedOrderedJSONVectorTree(query string) bool {
	if strings.Contains(query, "offset") {
		_, stripped, err := extractLogQLOffset(query)
		if err != nil {
			return false
		}
		query = stripped
	}
	expr, err := parseLogQLExpr(noFlowCtx, query)
	return err == nil && containsOrderedJSONVectorExpr(expr)
}

// orderedJSONVectorPlan keeps the innermost sum's parser hints and ordered
// pipeline semantics. Outer vector operators consume its samples; they cannot
// turn parser failures into successful samples or discard its error filters.
// Read the AST directly: its display rendering need not preserve pipeline text.
func orderedJSONVectorPlan(query string) (*orderedJSONMetricPlan, []*logqlpkg.VectorAggregation, bool) {
	if !orderedJSONVectorCandidate(query) {
		return nil, nil, false
	}
	expr, err := parseLogQLExpr(noFlowCtx, query)
	if err != nil {
		return nil, nil, false
	}
	return orderedJSONVectorExpr(expr)
}

func orderedJSONVectorCandidate(query string) bool {
	return strings.Contains(query, "json") && (translator.HasNestedVectorKeywords(query) || strings.Contains(query, "topk") || strings.Contains(query, "bottomk") || strings.Contains(query, "logfmt") && (strings.Contains(query, "sort") || strings.Contains(query, "keep")))
}

// A parent expression can cache an answer evaluated through a nested operand.
// Walk the AST rather than rendering it, which can lose ordered pipeline text.
func containsOrderedJSONVectorExpr(expr logqlpkg.Expr) bool {
	if _, _, ok := orderedJSONVectorExprFor(expr, false); ok {
		return true
	}
	switch e := expr.(type) {
	case *logqlpkg.VectorAggregation:
		return containsOrderedJSONVectorExpr(e.Inner)
	case *logqlpkg.BinOpExpr:
		return containsOrderedJSONVectorExpr(e.Left) || containsOrderedJSONVectorExpr(e.Right)
	default:
		return false
	}
}

func orderedJSONVectorExpr(expr logqlpkg.Expr) (*orderedJSONMetricPlan, []*logqlpkg.VectorAggregation, bool) {
	return orderedJSONVectorExprFor(expr, true)
}

func orderedJSONVectorExprFor(expr logqlpkg.Expr, execute bool) (*orderedJSONMetricPlan, []*logqlpkg.VectorAggregation, bool) {
	var outer []*logqlpkg.VectorAggregation
	sorted := false
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			ra, bare := expr.(*logqlpkg.RangeAggregation)
			if len(outer) == 0 || !bare || !mixedMetricRange(nil, true, ra) {
				return nil, nil, false
			}
			if !execute {
				return nil, outer, true
			}
			plan, ok := compileOrderedJSONMetricExpr(ra)
			return plan, outer, ok
		}
		if len(outer) > 0 {
			if !execute {
				if ra, ok := agg.Inner.(*logqlpkg.RangeAggregation); ok && agg.Op == logqlpkg.VectorSum && mixedMetricRange(agg.Grouping, false, ra) {
					return nil, outer, true
				}
			}
			if plan, ok := compileOrderedJSONMetricExpr(expr); ok && plan.parser == "json" && (!sorted || plan.mixedParsers) {
				if foldsKeepGrouping(outer[len(outer)-1], agg) {
					plan.withoutGroupingHints()
				}
				return plan, outer, true
			}
		}
		// A sum directly over a range supplies its own parser hints. It can
		// only be the grouped leaf above or the direct metric handler's leaf.
		if _, ranged := agg.Inner.(*logqlpkg.RangeAggregation); ranged && agg.Op == logqlpkg.VectorSum {
			return nil, nil, false
		}
		switch agg.Op {
		case logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
			sorted = true
		case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount:
		case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
			if !orderedJSONRankSupported(agg) {
				return nil, nil, false
			}
		default:
			return nil, nil, false
		}
		outer = append(outer, agg)
		expr = agg.Inner
	}
}

// foldsKeepGrouping reports a sum with no label (no clause, or an empty by) over the grouping keepSeriesGrouping wrote
// for a range behind a keep (keepGrouped): the query the client sent sums every series of the range, so Loki's
// parser hints need no label of it, where the synthetic grouping names the kept labels.
func foldsKeepGrouping(sum, inner *logqlpkg.VectorAggregation) bool {
	return sum.Op == logqlpkg.VectorSum && (sum.Grouping == nil || !sum.Grouping.Without && len(sum.Grouping.Labels) == 0) &&
		keepGrouped(inner)
}

func orderedJSONRankSupported(agg *logqlpkg.VectorAggregation) bool {
	return agg.HasParam && !math.IsNaN(agg.Param) && agg.Param < float64(math.MaxInt) && agg.Param >= float64(math.MinInt)
}

func (p *Proxy) handleOrderedJSONVectorMetric(w http.ResponseWriter, r *http.Request, requestStart time.Time, query string, isRange bool) bool {
	plan, outer, ok := orderedJSONVectorPlan(query)
	if !ok {
		return false
	}
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	// The native rewrite enters a complete request handler and records a
	// request before the outer result exists. Keep this inner evaluation here
	// so the final answer owns request status and tracking exactly once.
	plan.withoutJSON = ""
	// As on the existing without-fold route, read the inner series under the
	// bounded row budget and enforce the tenant's series limit on the result.
	p.recordFoldBudget(r.Context())
	inner := withFoldedSeries(r.WithContext(context.WithValue(r.Context(), foldedSumKey{}, true)))
	if !p.serveOrderedJSONMetric(buffered, inner, requestStart, query, isRange, plan, false) {
		return false
	}
	endpoint := "query"
	if isRange {
		endpoint = "query_range"
	}
	status := buffered.code
	if status == 0 {
		status = http.StatusOK
	}
	defer func() {
		if run := queryStepsRunFor(r); run != nil && run.inner {
			return // the outer settled-steps request owns client observations
		}
		p.recordRangeRequest(r.Context(), endpoint, status, time.Since(requestStart))
		p.queryTracker.Record(endpoint, query, time.Since(requestStart), status >= http.StatusBadRequest)
	}()
	body := buffered.body
	if buffered.code == 0 || buffered.code == http.StatusOK {
		sortMatrix := false
		for index := len(outer) - 1; index >= 0; index-- {
			agg := outer[index]
			switch agg.Op {
			case logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
				if isRange {
					sortMatrix = true
				} else {
					body = applyInstantSortTopkAgg(body, instantMetricPostAgg{name: string(agg.Op)})
				}
			case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
				k := max(0, int(agg.Param))
				if isRange {
					body = applyTopKToMatrix(body, k, agg.Op == logqlpkg.VectorTopK, agg.Grouping)
				} else {
					body = applyTopKToVector(body, k, agg.Op == logqlpkg.VectorTopK, agg.Grouping)
				}
			default:
				if folded, ok := foldLevels(body, foldLevelOf(agg)); ok {
					body = folded
				} else {
					body = foldByGrouping(body, agg)
				}
			}
		}
		if sortMatrix && len(outer) > 1 {
			// The mixed range serializer already placed a direct sort in label
			// order. An intervening vector operator can rearrange its series.
			body = sortSeriesByLabels(body, false)
		}
		var err error
		body, err = p.capWithoutFold(r.Context(), body)
		if err != nil {
			status = p.writeErr(w, r.Context(), err)
			return true
		}
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	writeReplayBody(w, buffered.code, body)
	return true
}
