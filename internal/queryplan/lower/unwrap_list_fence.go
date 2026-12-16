package lower

import (
	"slices"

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
// flags whose names and keys are all distinct and none the key of another field's name, and an unwrap of a label the
// list does not name as a plain key (an alias, or a label it leaves out), without a grouping of the range function's
// own by another listed label, with two or more keys, an offset, or a vector aggregation, a ranking of at least one or
// a label_replace right around it. A single key at the root of a request (a binary operation asks each operand as
// one) without an offset kept its read, and its key.
func ListedLogfmtRowRead(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node, wrapped bool) bool
	walk = func(n queryplan.Node, wrapped bool) bool {
		switch n := n.(type) {
		case *queryplan.RangeAgg:
			fields, ok := listedLogfmtUnwrap(n)
			return ok && (wrapped || n.HasOffset || fields > 1)
		case *queryplan.VectorAgg:
			return walk(n.In, true)
		case *queryplan.Rank:
			return (n.K >= 1 || n.Op == logql.VectorSort || n.Op == logql.VectorSortDesc) && walk(n.In, true)
		case *queryplan.LabelReplace:
			return walk(n.In, true)
		case *queryplan.BinOp:
			return walk(n.L, false) || walk(n.R, false)
		}
		return false
	}
	return p != nil && walk(p.Root, false)
}

// listedLogfmtUnwrap reports how many keys the logfmt list under ra names, when ra reads line filters, the list and an
// unwrap as ListedLogfmtRowRead describes.
func listedLogfmtUnwrap(ra *queryplan.RangeAgg) (int, bool) {
	if ra.In == nil {
		return 0, false
	}
	for i, st := range ra.In.Stages {
		switch st := st.(type) {
		case *queryplan.LineFilter:
			continue
		case *queryplan.Parse:
			if st.Type != logql.ParserLogfmt || len(st.Fields) == 0 || st.Strict || st.KeepEmpty || i+1 >= len(ra.In.Stages) {
				return 0, false
			}
			uw, ok := ra.In.Stages[i+1].(*queryplan.Unwrap)
			if !ok || !listedFieldsDistinct(st.Fields, uw.Label) {
				return 0, false
			}
			if ra.By != nil && !ra.By.Without {
				for _, f := range st.Fields {
					if f.Name != uw.Label && (slices.Contains(ra.By.Labels, f.Name) || slices.Contains(ra.By.Labels, f.Name+"_extracted")) {
						return 0, false
					}
				}
			}
			return len(st.Fields), true
		}
		return 0, false
	}
	return 0, false
}

// listedFieldsDistinct is a list whose names and keys are all distinct, whose aliases do not take another field's key
// or name, and that does not name label as a plain key.
func listedFieldsDistinct(fields []logql.ExtractionField, label string) bool {
	names := make(map[string]bool, len(fields))
	keys := make(map[string]bool, len(fields))
	for _, f := range fields {
		if f.Name == label && f.Expression == f.Name || names[f.Name] || keys[f.Expression] {
			return false
		}
		names[f.Name], keys[f.Expression] = true, true
	}
	for _, f := range fields {
		if f.Expression != f.Name && (keys[f.Name] || names[f.Expression]) {
			return false
		}
	}
	return true
}
