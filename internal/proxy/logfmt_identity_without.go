package proxy

import (
	"net/http"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// serveLogfmtIdentityWithout answers vector aggregations whose innermost one has a `without` clause over a bare
// `| logfmt` range function of the identity's shape (lower.WithoutOverLogfmtIdentity). Loki groups such a clause by every label of the
// operand's series but the excluded ones, the keys the parser extracts included; the handlers' stats read groups by
// the stream alone, so the extracted keys never reached a series. The range function is asked alone through the
// identity route (askIdentityLeaf: its stats reads, settled steps and caches, as the function asked by a client) under
// the folded operands' ceiling, the aggregations run on its answer here (aggregateIdentityLeaf), and the request's
// series limit is held on the aggregation's own series (holdWrappedSeriesLimit), as Loki counts it. A request that
// keeps partial series (Logs Drilldown), a range function with an offset, and a leaf the identity route turns away or
// refuses are left to the handlers.
func (p *Proxy) serveLogfmtIdentityWithout(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	if !p.lokiCompatibleProfile() || requestKeepsPartialSeries(r.Context()) || sentParserFlagsText(r.Context()) != "" {
		return 0, false
	}
	if !lower.WithoutOverLogfmtIdentity(resolvedPlan(query)) {
		return 0, false
	}
	expr, ok := sharedLogQLExpr(query) // read only
	if !ok {
		return 0, false
	}
	tp := logfmtFlaggedPlan(r.Context(), expr, instant, false)
	if tp == nil || len(tp.aggs) == 0 {
		return 0, false
	}
	leaf := expr
	for {
		agg, ok := leaf.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		leaf = agg.Inner
	}
	ra, ok := leaf.(*logqlpkg.RangeAggregation)
	if !ok || ra.Offset != "" {
		return 0, false
	}
	text := leaf.String()
	if p.logfmtIdentityPlan(text) == nil {
		return 0, false
	}
	started := time.Now()
	folded := wrappedReducesSeries(tp)
	answer := func(endNs int64) *bufferedResponseWriter {
		child := p.askIdentityLeaf(r, text, instant, endNs, folded)
		if child.code == http.StatusOK {
			child.body = aggregateIdentityLeaf(child.body, tp, !instant)
		}
		return child
	}
	res := answer(0)
	switch {
	case res.code == http.StatusOK:
	case !folded && res.code == http.StatusBadRequest:
		// The range function's own error (its series limit) is the query's: nothing above it reduces its series.
	default:
		p.recordLogfmtIdentityLine("wrapped_without_refused", started)
		return 0, false
	}
	p.recordLogfmtIdentityLine("wrapped_without", started)
	if folded {
		res = p.holdWrappedSeriesLimit(r, res, answer, instant)
	}
	return writeLabelReplaced(w, res, labelTransforms{}), true
}
