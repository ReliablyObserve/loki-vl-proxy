package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// VectorChain is a query the proxy answers by evaluating the operand at the bottom of its root's vector aggregations
// as a request of its own, through the handler that answers that operand at the root, and folding every level above
// it over that answer itself, innermost first, at each step (the levels Loki evaluates over the operand's series). The
// string translator writes these chains as one LogsQL query whose series are not Loki's on most request kinds; the
// operands answer Loki's series at the root, from VictoriaLogs stats (internal/querycorpus TestVectorChainsMatchLoki
// holds the chains, its control shapes their operands). The range aggregation is a function taken per series of a
// label unwrapped after a json or logfmt parser (chainOperandFunc, chainOperandPipeline). The chains:
//   - a range aggregation with a `by` clause of its own under one or more sum, avg, min, max and count levels: the
//     operand is the range aggregation (its `by` pools the samples of each group, and the levels fold its groups);
//     without the route the translator reads only the outer clause;
//   - two or more sum, avg, min, max and count levels over a range aggregation: the operand is the innermost level
//     with the range aggregation it reads (a nest of over-time values the translator folds per stream before the
//     outer levels).
//
// A stddev or stdvar at any level is not a chain: over the range aggregation alone its operand would read every
// row on some request kinds where the post-aggregation route reads stats (semantics/stddev-stdvar-parsed-label-series-identity).
// A range aggregation with no parser is not one either: its series also split by structured metadata
// (metric-identity/structured-metadata-splits-series), which its answer at the root does not read on every kind.
//
// Levels holds the vector aggregations the proxy folds, innermost first; Operand is the node they read (a RangeAgg
// or a VectorAgg over one) and Range the range aggregation at the bottom.
type VectorChain struct {
	Levels  []*queryplan.VectorAgg
	Operand queryplan.Node
	Range   *queryplan.RangeAgg
}

// VectorChainOf is the vector chain of a plan's root, and false for any other plan (a label_replace, a ranking or a
// binary operation anywhere in the chain, a level that is not a sum, avg, min, max or count, an operand that is not a
// range function taken per series of a label unwrapped after a json or logfmt parser (chainOperandPipeline), or a chain outside the two shapes VectorChain
// names).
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
	var node queryplan.Node = top
	for {
		va, ok := node.(*queryplan.VectorAgg)
		if !ok {
			break
		}
		switch va.Op {
		case logql.VectorSum, logql.VectorAvg, logql.VectorMin, logql.VectorMax, logql.VectorCount:
		default:
			return VectorChain{}, false
		}
		outer = append(outer, va)
		node = va.In
	}
	ra, ok := node.(*queryplan.RangeAgg)
	if !ok || ra.In == nil || !chainOperandFunc(ra.Op) || !chainOperandPipeline(ra.In) {
		return VectorChain{}, false
	}
	var operand queryplan.Node = ra
	switch {
	case ra.By != nil:
		if ra.By.Without {
			return VectorChain{}, false
		}
	case len(outer) < 2:
		return VectorChain{}, false
	default:
		// The innermost level is answered with its range aggregation at the root.
		operand = outer[len(outer)-1]
		outer = outer[:len(outer)-1]
	}
	levels := make([]*queryplan.VectorAgg, len(outer))
	for i, va := range outer {
		levels[len(outer)-1-i] = va
	}
	return VectorChain{Levels: levels, Operand: operand, Range: ra}, true
}

// vectorChain lowers a vector chain as the proxy runs it: the operand's own operators (the request the handlers answer
// it with at the root), under one SeriesAgg for each level, innermost first. An operand the lowering leaves to the
// translator keeps its construct name under SeriesAgg, as the other evaluated operands do.
func vectorChain(c VectorChain, prof Profile) (physical.Op, error) {
	op, err := evaluatedOperand(c.Operand, prof, c.Levels[len(c.Levels)-1])
	if err != nil {
		return nil, err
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

// chainOperandPipeline reports a pipeline a chain reads, the ones TestVectorChainsMatchLoki records: one json or
// logfmt parser (logfmt with neither flag; an extraction list or none), line filters and typed label filters, and one
// unwrap of a label with no conversion, then label filters. Every other stage keeps the routes that answer it now: a
// keep, drop or label_format before the unwrap changes the series the operand's answer at the root carries
// (semantics/drop-before-unwrap-stream-label, semantics/keep-identity-outer-by-drops-kept-label), and regexp, pattern
// and unpack parsers, several parsers, line_format, decolorize and conversions are not recorded.
func chainOperandPipeline(sel *queryplan.LogSelect) bool {
	parsers, unwraps := 0, 0
	for _, st := range sel.Stages {
		switch v := st.(type) {
		case *queryplan.LineFilter:
			if unwraps > 0 {
				return false
			}
		case *queryplan.LabelFilter:
			if v.Expr == nil {
				return false
			}
		case *queryplan.Parse:
			if unwraps > 0 || (v.Type != logql.ParserJSON && v.Type != logql.ParserLogfmt) || v.Strict || v.KeepEmpty {
				return false
			}
			parsers++
		case *queryplan.Unwrap:
			if v.Converter != "" {
				return false
			}
			unwraps++
		default:
			return false
		}
	}
	return parsers == 1 && unwraps == 1
}

// HoldsVectorChain reports a plan with a vector chain at its root or under it, in an operand of a binary operation, a
// ranking, a label_replace or a vector aggregation: the handlers serve a chain they are asked for as a request of its
// own (a root, a binary operand), so the answers of the queries that hold one can change. The response key fence reads
// it; a chain the handlers do not evaluate alone (under a ranking) costs that fence one more cache miss.
func HoldsVectorChain(p *queryplan.Plan) bool {
	return p != nil && holdsVectorChain(p.Root)
}

func holdsVectorChain(n queryplan.Node) bool {
	if _, ok := vectorChainOf(n); ok {
		return true
	}
	switch v := n.(type) {
	case *queryplan.BinOp:
		return holdsVectorChain(v.L) || holdsVectorChain(v.R)
	case *queryplan.VectorAgg:
		return holdsVectorChain(v.In)
	case *queryplan.Rank:
		return holdsVectorChain(v.In)
	case *queryplan.LabelReplace:
		return holdsVectorChain(v.In)
	}
	return false
}
