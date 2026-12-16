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

// ListedLogfmtRowRead reports a plan whose answer the listed logfmt row read now gives where it did not before
// (semantics/unwrap-extraction-list-grouped-and-wide): a range aggregation over line filters, a logfmt list without
// flags and an unwrap of a label the list does not name as a plain key (an alias, or a label it leaves out), with two
// or more keys, an offset, or a vector aggregation, a ranking or a label_replace right around it. A single key at the
// root of a request (a binary operation asks each operand as one) without an offset kept its read, and its key.
func ListedLogfmtRowRead(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node, wrapped bool) bool
	walk = func(n queryplan.Node, wrapped bool) bool {
		switch n := n.(type) {
		case *queryplan.RangeAgg:
			fields, ok := listedLogfmtUnwrap(n.In)
			return ok && (wrapped || n.HasOffset || fields > 1)
		case *queryplan.VectorAgg:
			return walk(n.In, true)
		case *queryplan.Rank:
			return walk(n.In, true)
		case *queryplan.LabelReplace:
			return walk(n.In, true)
		case *queryplan.BinOp:
			return walk(n.L, false) || walk(n.R, false)
		}
		return false
	}
	return p != nil && walk(p.Root, false)
}

// listedLogfmtUnwrap reports how many keys the logfmt list of in names, when in is line filters, a logfmt list without
// flags and an unwrap of a label the list does not name as a plain key.
func listedLogfmtUnwrap(in *queryplan.LogSelect) (int, bool) {
	if in == nil {
		return 0, false
	}
	for i, st := range in.Stages {
		switch st := st.(type) {
		case *queryplan.LineFilter:
			continue
		case *queryplan.Parse:
			if st.Type != logql.ParserLogfmt || len(st.Fields) == 0 || st.Strict || st.KeepEmpty || i+1 >= len(in.Stages) {
				return 0, false
			}
			uw, ok := in.Stages[i+1].(*queryplan.Unwrap)
			if !ok {
				return 0, false
			}
			for _, f := range st.Fields {
				if f.Name == uw.Label && f.Expression == f.Name {
					return 0, false
				}
			}
			return len(st.Fields), true
		}
		return 0, false
	}
	return 0, false
}
