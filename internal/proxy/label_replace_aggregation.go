package proxy

import (
	"net/http"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// labelReplaceAggregationChain returns the sum, avg, min, max and count aggregations over a label_replace call,
// innermost first, and that call (semantics/label-replace-aggregation-over-transform). The resolver decides the route
// (queryplan.RouteFoldOverLabelReplace); this reads the expressions the route evaluates from the parsed tree.
func labelReplaceAggregationChain(expr logqlpkg.Expr) ([]*logqlpkg.VectorAggregation, *logqlpkg.OpaqueMetricExpr, bool) {
	// A first walk decides without allocating.
	depth, x := 0, expr
	for {
		agg, ok := x.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		depth, x = depth+1, agg.Inner
	}
	call, ok := x.(*logqlpkg.OpaqueMetricExpr)
	if !ok || call.Func != "label_replace" || call.Inner == nil || depth == 0 {
		return nil, nil, false
	}
	chain := make([]*logqlpkg.VectorAggregation, depth)
	for i := depth - 1; i >= 0; i-- {
		agg := expr.(*logqlpkg.VectorAggregation)
		chain[i], expr = agg, agg.Inner
	}
	return chain, call, true
}

// proxyFoldedAggregation answers a vector aggregation whose operand the proxy evaluates as a query of its own and folds
// per step, and reports whether it did: one over a binary operation (proxyBinaryAggregation) or over a label_replace
// call (proxyLabelReplaceAggregation, when the resolver routes the query there). query is the routed query's text.
func (p *Proxy) proxyFoldedAggregation(w http.ResponseWriter, r *http.Request, query string, routed logqlpkg.Expr, resultType string) bool {
	return p.proxyBinaryAggregation(w, r, routed, resultType) || p.proxyLabelReplaceAggregation(w, r, resolvedPlan(query), routed, resultType)
}

// answerRefusedFold answers a query the translation refuses when the resolver routes it to the fold over a label_replace
// call (`sum(label_replace(vector(1), ...))`: the translation has no text for an aggregation over a constant), and
// reports whether it did, with the status written.
func (p *Proxy) answerRefusedFold(w http.ResponseWriter, r *http.Request, query, resultType string) (int, bool) {
	plan, parsed := resolvedPlanExpr(query)
	if plan == nil || plan.Sem.Route != queryplan.RouteFoldOverLabelReplace {
		return 0, false
	}
	sc := &statusCapture{ResponseWriter: w, code: http.StatusOK}
	if !p.proxyLabelReplaceAggregation(sc, r, plan, parsed, resultType) {
		return 0, false
	}
	return sc.code, true
}

// proxyLabelReplaceAggregation answers a vector aggregation over a label_replace call when the resolver routes plan
// there (queryplan.RouteFoldOverLabelReplace) and reports whether it did: the call is a query of its own through the
// query handlers (evaluateBinaryLogQLOperand: the request's bounds and tenant, the shared evaluation budget, the call's
// own response cache), whose answer the aggregations fold per step (foldBinaryAggregation), as the aggregations over a
// binary operation are folded. Loki counts max_query_series on the answer of the whole query: the call's answer is read
// as a stddev's operand is (foldIntoGroups: bounded by foldedGroupsSeriesCeiling, withFoldedSeries; the evaluation
// budget bounds the bytes it holds), and the folded answer is held to the limit. A failure of the call is the query's
// answer: the call's own handler wrote it through the error layer (writeFailure), and it is replayed with its status
// and text, never written or counted twice.
func (p *Proxy) proxyLabelReplaceAggregation(w http.ResponseWriter, r *http.Request, plan *queryplan.Plan, routed logqlpkg.Expr, resultType string) bool {
	if plan == nil || plan.Sem.Route != queryplan.RouteFoldOverLabelReplace {
		return false
	}
	chain, call, ok := labelReplaceAggregationChain(routed)
	if !ok {
		return false
	}
	if offGridBinaryOperand(r, plan) {
		p.writeErr(w, r.Context(), unservedMetricAnswer(plan, resultType != "matrix"))
		return true
	}
	response := p.evaluateBinaryLogQLOperand(withFoldedSeries(foldIntoGroups(r)), call, resultType)
	if response.status >= http.StatusBadRequest {
		p.writeBinaryOperandFailure(w, response)
		return true
	}
	body := response.body.Bytes()
	for _, agg := range chain {
		body = foldBinaryAggregation(body, agg)
	}
	body, err := capSeriesToLimit(r.Context(), body, p.resolvedMaxStatsQuerySeries(r.Context()))
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the folded JSON of the call's own answer
	return true
}

// offGridBinaryOperand reports a fold of the plan evaluated under a join of two vector operands on query_range whose
// bounds handleQueryRange moved back by an offset that is no multiple of the step (offGridJoinKey), at a step longer
// than the range of its range aggregation. The binary route aligns the moved bounds to multiples of the step, one point off the grid
// Loki evaluates the operands on (semantics/binary-offset-step-over-range-grid, open, and the same for the operation
// without the label_replace calls, which main answers): the fold answers Loki's 500 for a query the proxy does not
// serve, as main does, instead of points that are not Loki's.
func offGridBinaryOperand(r *http.Request, plan *queryplan.Plan) bool {
	offGrid, _ := r.Context().Value(offGridJoinKey{}).(bool)
	step, ok := parsePositiveStepDuration(r.FormValue("step"))
	if !offGrid || !ok {
		return false
	}
	n := plan.Root
	for {
		switch v := n.(type) {
		case *queryplan.VectorAgg:
			n = v.In
		case *queryplan.LabelReplace:
			n = v.In
		case *queryplan.RangeAgg:
			return step > v.Range
		default:
			return false
		}
	}
}

// answerUntranslated answers a query whose translation is no VictoriaLogs stats query, from the resolver's attributes
// of query (the routed query's text), and reports whether it did: a constant (queryplan.RouteConstant, serveConstant),
// else unservedMetricAnswer's error. It reports false only for a log query on query_range (resultType matrix), which
// the caller sends as the log query it is.
func (p *Proxy) answerUntranslated(w http.ResponseWriter, r *http.Request, query string, routed logqlpkg.Expr, resultType string) bool {
	plan := resolvedPlan(query)
	if plan != nil && plan.Sem.Route == queryplan.RouteConstant && p.serveConstant(w, r, routed, resultType) {
		return true
	}
	if err := unservedMetricAnswer(plan, resultType != "matrix"); err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	return false
}

// serveConstant answers a constant the resolver routes from the tree (queryplan.RouteConstant), and reports whether it
// did: a number on query_range, and vector(n) on either endpoint (under label_replace calls at the root, which the
// handler applies to the answer; an instant vector(n) alone is answered before, evaluateConstantInstantQuery), as the
// binary evaluator answers a constant operand: one series without labels, n at every step (binaryConstantResponse,
// evaluateBinaryLogQLOperand).
func (p *Proxy) serveConstant(w http.ResponseWriter, r *http.Request, routed logqlpkg.Expr, resultType string) bool {
	if lit, ok := routed.(*logqlpkg.LiteralExpr); ok && resultType == "matrix" {
		body, err := binaryConstantResponse(r, lit.Value, resultType)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the constant's own JSON
		return true
	}
	call, ok := routed.(*logqlpkg.OpaqueMetricExpr)
	if !ok || !call.Typed || call.Func != "vector" {
		return false
	}
	if _, constant := binaryVectorLiteral(call.String()); !constant {
		return false
	}
	p.serveOperandAsQuery(w, r, call, resultType)
	return true
}

// answerError is Loki's error for the resolver's answer class on an endpoint (instant or query_range): its status,
// errorType and text are lokierr's. nil means Loki answers data. A plan is shared by both endpoints, so it holds the
// class and the endpoint picks the error.
func answerError(a queryplan.Answer, instant bool) *lokierr.Error {
	if a == queryplan.AnswerLogQuery && instant {
		return lokierr.InstantLogQuery()
	}
	return nil
}

// unservedMetricAnswer is the answer of a query the routes did not serve and whose translation is no VictoriaLogs stats
// query, from the resolver's attributes (never from the translation's text): Loki's error for the answer class on the
// endpoint (answerError: a log query on the instant endpoint is Loki's 400); nil for a log query on
// query_range (the caller sends it as the log query it is); for a metric expression, which is never a log query, Loki's
// 500 for an accepted query the proxy cannot serve, with no VictoriaLogs request. A query with no plan keeps the log
// query's answer.
func unservedMetricAnswer(plan *queryplan.Plan, instant bool) *lokierr.Error {
	answer := queryplan.AnswerLogQuery
	if plan != nil {
		answer = plan.Sem.Answer
	}
	if err := answerError(answer, instant); err != nil {
		return err
	}
	if answer == queryplan.AnswerLogQuery {
		return nil
	}
	return notServed("metric-without-stats-translation", nil)
}

// untranslatedMetricResponseVersion fences the answers cached before a metric expression the translation does not
// write as a VictoriaLogs stats query was evaluated from the tree (semantics/label-replace-aggregation-over-transform):
// a vector aggregation over a label_replace call and a constant on query_range, answered now; label_replace calls around
// a ranking of a stddev or stdvar, answered with Loki's 500 for a query the proxy does not serve
// (semantics/stddev-stdvar-nested-or-binary). The range handler sent the string translator's text of the expression, a
// phrase filter VictoriaLogs reads as a log query, and answered its lines as a streams answer. An instant answer was a
// 400 and an operand's a 500, which are never cached.
const untranslatedMetricResponseVersion = "@untranslated-metric-v1:"

// untranslatedMetricResponseKeyVersion is that fence of a query whose plan holds such an expression (untranslatedMetric).
// A text screen comes first: the label_replace word in every spelling the parser reads (labelReplaceWord, read by the
// chain's one scan of the words, scanFenceWords), or no stream selector at all (a constant expression: no `{`, or a
// `#` comment that may hold the only one); a query that passes neither reads no plan here, and no other query's key
// changes. The query's shared plan decides.
func untranslatedMetricResponseKeyVersion(query string, labelReplaceWord bool) string {
	return untranslatedMetricFenceOf(&fencePlan{query: query}, labelReplaceWord)
}

// untranslatedMetricFenceOf is untranslatedMetricResponseKeyVersion reading the plan of the key's other fences
// (fencePlan).
func untranslatedMetricFenceOf(fp *fencePlan, labelReplaceWord bool) string {
	if !labelReplaceWord && strings.IndexByte(fp.query, '{') >= 0 && strings.IndexByte(fp.query, '#') < 0 {
		return ""
	}
	if plan := fp.get(); plan != nil && untranslatedMetric(plan.Root) {
		return untranslatedMetricResponseVersion
	}
	return ""
}

// deviationOperandResponseVersion fences the answers cached before a ranking, stddev or stdvar whose operand is a
// stddev or stdvar evaluated that operand as a query of its own (semantics/ranking-over-stddev-stdvar,
// queryplan.RuleDeviationOperand): the route sent the translation of the operand, which drops the inner stddev, and
// ranked or folded the group line counts, on query and query_range alike.
const deviationOperandResponseVersion = "@deviation-operand-v1:"

// deviationOperandFenceOf is that fence of a query whose plan holds such a level (queryplan PlanSem.DeviationOperand),
// read from the key's shared plan (fencePlan). A text screen comes first: the word stddev or stdvar in any case
// (scanFenceWords); a query without one reads no plan here, and no other query's key changes.
func deviationOperandFenceOf(fp *fencePlan, stddevWord bool) string {
	if !stddevWord {
		return ""
	}
	if plan := fp.get(); plan != nil && plan.Sem.DeviationOperand {
		return deviationOperandResponseVersion
	}
	return ""
}

// untranslatedMetric reports a plan whose root, or an operand the handlers evaluate as a query of its own, the
// translation does not write as a stats query: a sum, avg, min, max or count over a label_replace call at any depth
// (labelReplaceUnderAggregation); a constant at the root, alone or under label_replace calls; label_replace calls at the
// root around a chain of rankings and vector aggregations that holds a ranking and a stddev or stdvar (the ranking route
// reads no such chain under the calls, rankingUnderLabelReplace).
func untranslatedMetric(root queryplan.Node) bool {
	if labelReplaceUnderAggregation(root) {
		return true
	}
	operand := lower.LabelReplaceOperand(root)
	switch operand.(type) {
	case *queryplan.Scalar, *queryplan.VectorLit:
		return true
	}
	_, relabelled := root.(*queryplan.LabelReplace)
	return relabelled && rankedDeviation(operand)
}

// rankedDeviation reports a chain of rankings and vector aggregations from n that holds a ranking and a stddev or
// stdvar.
func rankedDeviation(n queryplan.Node) bool {
	ranked, deviation := false, false
	for {
		switch v := n.(type) {
		case *queryplan.Rank:
			ranked, n = true, v.In
			continue
		case *queryplan.VectorAgg:
			deviation = deviation || v.Op == logqlpkg.VectorStddev || v.Op == logqlpkg.VectorStdvar
			n = v.In
			continue
		}
		return ranked && deviation
	}
}

// labelReplaceUnderAggregation reports a sum, avg, min, max or count whose operand is a label_replace call, typed or
// one the parser kept as text (queryplan.Opaque), anywhere in n.
func labelReplaceUnderAggregation(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.VectorAgg:
		switch v.Op {
		case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount:
			if labelReplaceNode(v.In) {
				return true
			}
		}
		return labelReplaceUnderAggregation(v.In)
	case *queryplan.Rank:
		return labelReplaceUnderAggregation(v.In)
	case *queryplan.LabelReplace:
		return labelReplaceUnderAggregation(v.In)
	case *queryplan.BinOp:
		return labelReplaceUnderAggregation(v.L) || labelReplaceUnderAggregation(v.R)
	}
	return false
}

// labelReplaceNode reports a label_replace call: typed, or kept as text and named by the plan.
func labelReplaceNode(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.LabelReplace:
		return true
	case *queryplan.Opaque:
		return v.Func == "label_replace"
	}
	return false
}
