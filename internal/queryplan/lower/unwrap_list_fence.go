package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// UnwrapAfterExtractionList reports a plan with, at any depth, a range aggregation whose pipeline unwraps a label after
// a json or logfmt parser that names its keys (`| logfmt duration_ms | unwrap duration_ms`, `| json d="duration_ms" |
// unwrap d`). The proxy replays the lines such a read flags as Loki's pipeline does, so a line Loki fails to convert
// answers Loki's error (semantics/unwrap-extraction-list-conversion-error); the answers cached before are fenced by it.
func UnwrapAfterExtractionList(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node) bool
	walk = func(n queryplan.Node) bool {
		switch n := n.(type) {
		case *queryplan.RangeAgg:
			return n.In != nil && listBeforeUnwrap(n.In.Stages)
		case *queryplan.VectorAgg:
			return walk(n.In)
		case *queryplan.Rank:
			return walk(n.In)
		case *queryplan.LabelReplace:
			return walk(n.In)
		case *queryplan.BinOp:
			return walk(n.L) || walk(n.R)
		}
		return false
	}
	return p != nil && walk(p.Root)
}

// listBeforeUnwrap reports an unwrap stage after a json or logfmt parser with an extraction list.
func listBeforeUnwrap(stages []queryplan.Stage) bool {
	list := false
	for _, st := range stages {
		switch st := st.(type) {
		case *queryplan.Parse:
			list = list || len(st.Fields) > 0 && (st.Type == logql.ParserJSON || st.Type == logql.ParserLogfmt)
		case *queryplan.Unwrap:
			if list {
				return true
			}
		}
	}
	return false
}
