package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// The route of a nest of levels the proxy evaluates (semantics/stddev-stdvar-nested-or-binary). The evaluated route
// (proxy parseInstantMetricPostAggQuery) takes one level the proxy evaluates itself, a ranking, stddev or stdvar, with
// the sum, avg, min, max, count and rankings above the deepest ranking. Any other nest holds a level below the one the
// route takes, or under an aggregation or a label_replace it does not take: `sum(stddev by (app) (X))`,
// `topk(2, stddev by (app) (X))`, `stddev(topk(3, X))`, `label_replace(stddev by (app) (X), ...)`. Loki evaluates each
// level over the vector of one step that the level below yields, so the proxy asks the expression at the deepest level
// on its own (the route answers it as one evaluation) and applies every node above it to that answer, innermost first:
// the vector aggregations and rankings per step, the label_replace calls to the labels.

// NestedEvaluated reports a root the proxy serves as a nest of evaluated levels, and how many nodes stand above the
// expression it asks on its own: the label_replace calls at the root when the chain under them holds a stddev or
// stdvar, or else the rankings and vector aggregations above the deepest level the proxy evaluates, when the
// evaluated route does not take that level as one evaluation.
//
// Left to the routes they have, and false here: a chain the route takes whole, a label_replace around a chain with
// no stddev or stdvar (the ranking route applies the calls), a sort or sort_desc with a clause, an operand under the
// deepest level that is not a range aggregation, a vector aggregation or a label_replace (a binary operation keeps the
// route of its own operands), and a stddev or stdvar by labels over an operand with a parser, whose route rewrites the
// operand (semantics/stddev-stdvar-parsed-label-series-identity).
func NestedEvaluated(n queryplan.Node) (above int, ok bool) {
	calls := 0
	for {
		lr, isCall := n.(*queryplan.LabelReplace)
		if !isCall {
			break
		}
		calls, n = calls+1, lr.In
	}
	var buf [8]queryplan.Node
	chain := buf[:0]
	for x := n; ; {
		next := levelInput(x)
		if next == nil {
			break
		}
		chain, x = append(chain, x), next
	}
	deepest, lastRank, seriesAgg := -1, -1, false
	for i, layer := range chain {
		if isEvaluated(layer) {
			deepest = i
		}
		switch v := layer.(type) {
		case *queryplan.Rank:
			lastRank = i
			if (v.Op == logql.VectorSort || v.Op == logql.VectorSortDesc) && v.By != nil {
				return 0, false
			}
		case *queryplan.VectorAgg:
			if v.Op == logql.VectorStddev || v.Op == logql.VectorStdvar {
				seriesAgg = true
			} else if !routeOps[v.Op] {
				return 0, false
			}
		}
	}
	if deepest < 0 || !seriesAgg {
		return 0, false
	}
	operand := levelInput(chain[deepest])
	switch operand.(type) {
	case *queryplan.RangeAgg, *queryplan.VectorAgg, *queryplan.LabelReplace:
	default:
		return 0, false
	}
	if hasParserStage(operand) {
		for _, layer := range chain[:deepest+1] {
			if parsedLabelFold(layer) {
				return 0, false
			}
		}
	}
	if calls > 0 {
		return calls, true
	}
	top := -1
	switch {
	case lastRank >= 1 && !holdsSeriesAgg(chain[:lastRank]):
		top = lastRank
	case isEvaluated(chain[0]):
		top = 0
	}
	if top == deepest {
		return 0, false
	}
	return deepest, true
}

// holdsSeriesAgg reports a stddev or stdvar among the layers.
func holdsSeriesAgg(layers []queryplan.Node) bool {
	for _, n := range layers {
		if v, ok := n.(*queryplan.VectorAgg); ok && (v.Op == logql.VectorStddev || v.Op == logql.VectorStdvar) {
			return true
		}
	}
	return false
}

// HoldsNestedEvaluated reports a plan with a nest NestedEvaluated takes anywhere in it: at the root, or under a
// binary operation, whose operands the handlers ask as requests of their own, and under the levels above one. A
// cache key of such a query holds the answer the nest moves.
func HoldsNestedEvaluated(n queryplan.Node) bool {
	if _, ok := NestedEvaluated(n); ok {
		return true
	}
	switch v := n.(type) {
	case *queryplan.VectorAgg:
		return HoldsNestedEvaluated(v.In)
	case *queryplan.Rank:
		return HoldsNestedEvaluated(v.In)
	case *queryplan.LabelReplace:
		return HoldsNestedEvaluated(v.In)
	case *queryplan.BinOp:
		return HoldsNestedEvaluated(v.L) || HoldsNestedEvaluated(v.R)
	}
	return false
}
