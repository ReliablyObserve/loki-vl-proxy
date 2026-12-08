package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// VectorChain is a query the proxy answers by evaluating the range aggregation at the bottom of its root's vector
// aggregations as a request of its own, through the handlers that answer that range aggregation at the root, and
// folding every vector aggregation above it over that answer itself, innermost first, at each step (the levels Loki
// evaluates over the range aggregation's series). The string translator writes these chains as one LogsQL query whose
// series are not Loki's on most request kinds; the range aggregations at the bottom answer Loki's series at the root
// (internal/querycorpus TestVectorChainsMatchLoki holds the chains, its control shapes their operands). The operand is
// a range function taken per series of an unwrapped label (chainOperandFunc). The chains:
//   - a range aggregation with a `by` clause of its own under one or more sum, avg, min, max and count levels (the
//     range `by` pools the samples of each group, and the levels fold its groups); without the route the translator
//     reads only the outer clause;
//   - two or more sum, avg, min, max and count levels over a range aggregation (a nest of over-time values the
//     translator folds per stream before the levels);
//   - a stddev or stdvar by labels over a range aggregation after a parser (the route reads a parsed label's series,
//     which the post-aggregation route's rewrite of the operand reads per stream).
//
// Levels holds the vector aggregations innermost first; Operand is the range aggregation they read.
type VectorChain struct {
	Levels  []*queryplan.VectorAgg
	Operand *queryplan.RangeAgg
}

// VectorChainOf is the vector chain of a plan's root, and false for any other plan (a label_replace, a ranking or a
// binary operation anywhere in the chain, a level that is not one of the seven aggregations, an operand that is not a
// range aggregation of an unwrapped label, or a chain outside the three shapes VectorChain names).
func VectorChainOf(p *queryplan.Plan) (VectorChain, bool) {
	if p == nil {
		return VectorChain{}, false
	}
	return vectorChainOf(p.Root)
}

func vectorChainOf(root queryplan.Node) (VectorChain, bool) {
	top, ok := root.(*queryplan.VectorAgg)
	if !ok {
		return VectorChain{}, false
	}
	var buf [4]*queryplan.VectorAgg
	outer := buf[:0] // outermost first
	deviation := false
	var node queryplan.Node = top
	for {
		va, ok := node.(*queryplan.VectorAgg)
		if !ok {
			break
		}
		switch va.Op {
		case logql.VectorSum, logql.VectorAvg, logql.VectorMin, logql.VectorMax, logql.VectorCount:
		case logql.VectorStddev, logql.VectorStdvar:
			deviation = true
		default:
			return VectorChain{}, false
		}
		outer = append(outer, va)
		node = va.In
	}
	ra, ok := node.(*queryplan.RangeAgg)
	if !ok || ra.In == nil || unwrapStage(ra.In) == nil || !chainOperandFunc(ra.Op) {
		return VectorChain{}, false
	}
	switch {
	case deviation:
		// A lone stddev or stdvar by labels over a parser's unwrapped label; a deviation in a nest is another case
		// (semantics/stddev-stdvar-nested-or-binary).
		if len(outer) != 1 || !parsedLabelFold(top) || !hasParserStage(ra) {
			return VectorChain{}, false
		}
	case ra.By != nil:
		if ra.By.Without {
			return VectorChain{}, false
		}
	case len(outer) < 2:
		return VectorChain{}, false
	}
	levels := make([]*queryplan.VectorAgg, len(outer))
	for i, va := range outer {
		levels[len(outer)-1-i] = va
	}
	return VectorChain{Levels: levels, Operand: ra}, true
}

// vectorChain lowers a vector chain as the proxy runs it: the range aggregation's own operators (rangeAgg, the request
// the handlers answer it with at the root), under one SeriesAgg for each level, innermost first. A range aggregation
// the lowering leaves to the translator keeps its construct name under SeriesAgg, as the other evaluated operands do.
func vectorChain(c VectorChain, prof Profile) (physical.Op, error) {
	op, err := rangeAgg(c.Operand, prof)
	if err != nil {
		return nil, operandError(err, errSeriesOperandRange)
	}
	for _, va := range c.Levels {
		op = evaluatedLevel(va, op)
	}
	return op, nil
}

// chainOperandFunc reports a range function a chain reads: one taken per series (avg, max, min, stddev, stdvar,
// first and last over time), whose answer at the root, by its own labels or by every label its series carry, is
// Loki's (the control operands of TestVectorChainsMatchLoki). The others stay with the routes that answer them now:
// a sum, a count or a rate of an unwrapped label after a parser reads the stream's series at the root on a range,
// not the parsed ones (semantics/unwrap-per-series-identity-raw-rows), and quantile_over_time and rate_counter are
// not recorded.
func chainOperandFunc(op logql.RangeOp) bool {
	switch op {
	case logql.RangeAvgOverTime, logql.RangeMaxOverTime, logql.RangeMinOverTime, logql.RangeStddevOverTime,
		logql.RangeStdvarOverTime, logql.RangeFirstOverTime, logql.RangeLastOverTime:
		return true
	}
	return false
}
