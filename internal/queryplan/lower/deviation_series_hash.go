package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// HoldsParsedLabelDeviation reports a plan with a stddev or stdvar by labels over a range aggregation (at any depth) of a
// label unwrapped after a parser, at its root or under a binary operation, a ranking, a label_replace or a vector
// aggregation. The post-aggregation route reads that operand as its stats form grouped by the series hash (a min by
// over max_over_time, the hash written ahead of the unwrap gate on a range longer than the step), so the answers of
// the queries that hold one can change. The response key fence reads it; a query whose answer did not change (a
// range no longer than the step over another function) costs that fence one more cache miss.
func HoldsParsedLabelDeviation(p *queryplan.Plan) bool {
	return p != nil && holdsParsedLabelDeviation(p.Root)
}

func holdsParsedLabelDeviation(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.VectorAgg:
		if (v.Op == logql.VectorStddev || v.Op == logql.VectorStdvar) && v.By != nil && !v.By.Without && len(v.By.Labels) > 0 {
			if parsedUnwrapUnder(v.In) {
				return true
			}
		}
		return holdsParsedLabelDeviation(v.In)
	case *queryplan.BinOp:
		return holdsParsedLabelDeviation(v.L) || holdsParsedLabelDeviation(v.R)
	case *queryplan.Rank:
		return holdsParsedLabelDeviation(v.In)
	case *queryplan.LabelReplace:
		return holdsParsedLabelDeviation(v.In)
	}
	return false
}

// parsedUnwrapUnder reports a range aggregation of a label unwrapped after a parser at n or under it.
func parsedUnwrapUnder(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.RangeAgg:
		return v.In != nil && unwrapAfterParser(v.In)
	case *queryplan.VectorAgg:
		return parsedUnwrapUnder(v.In)
	case *queryplan.BinOp:
		return parsedUnwrapUnder(v.L) || parsedUnwrapUnder(v.R)
	case *queryplan.Rank:
		return parsedUnwrapUnder(v.In)
	case *queryplan.LabelReplace:
		return parsedUnwrapUnder(v.In)
	}
	return false
}

// unwrapAfterParser reports an unwrap stage after a parser stage of any kind.
func unwrapAfterParser(sel *queryplan.LogSelect) bool {
	parsed := false
	for _, st := range sel.Stages {
		switch st.(type) {
		case *queryplan.Parse:
			parsed = true
		case *queryplan.Unwrap:
			return parsed
		}
	}
	return false
}
