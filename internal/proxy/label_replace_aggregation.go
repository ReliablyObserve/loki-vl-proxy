package proxy

import (
	"net/http"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// serveAggregatedLabelReplace answers vector aggregations over a label_replace call (lower.AggregatedLabelReplace):
// Loki groups the series the call yields. The call is asked alone through the handlers, a nested request with the
// parent's context and parameters (the call's own route answers it: its operand, then the call applied to the
// answer, its regexp error included), and the aggregations are applied to its answer, innermost first. The nested
// request decides the template refusal for the call itself: the aggregations around it keep none of its labels the
// call does not keep. One VictoriaLogs read, the call's, which the response cache keeps on its own key. Reports
// whether it answered, with the status.
func (p *Proxy) serveAggregatedLabelReplace(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	plan := resolvedPlan(query)
	if plan == nil {
		return 0, false
	}
	levels, ok := lower.AggregatedLabelReplace(plan.Root)
	if !ok {
		return 0, false
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return 0, false
	}
	aggs := make([]*logqlpkg.VectorAggregation, 0, levels)
	for range levels {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok || !templateAggregationRuns(agg) {
			return 0, false
		}
		aggs = append(aggs, agg)
		expr = agg.Inner
	}
	call, ok := expr.(*logqlpkg.OpaqueMetricExpr)
	if !ok || call.Func != "label_replace" {
		return 0, false
	}
	markQueryStepsRoute(r.Context(), "aggregated-label-replace")
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	child := cloneMetricQueryRequest(r, call.String())
	if instant {
		p.handleQuery(buffered, child)
	} else {
		p.handleQueryRange(buffered, child)
	}
	status, body := buffered.code, buffered.body
	if status == 0 {
		status = http.StatusOK
	}
	if status == http.StatusOK {
		for i := len(aggs) - 1; i >= 0; i-- {
			body = applyTemplateAggregation(body, aggs[i], !instant)
		}
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, status)
	if status == http.StatusOK {
		// Said where the body is written too: a static analyzer reads the type of this response here.
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the handlers' own JSON or error, Content-Type copied above
	return status, true
}
