package lower

import (
	"slices"
	"strings"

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
// (semantics/unwrap-extraction-list-grouped-and-wide, semantics/unwrap-extraction-list-range-grouping-hints): a range
// aggregation over line filters, a logfmt list without flags whose names and keys are all distinct and none the key
// of another field's name, and an unwrap of a label the list does not name as a plain key (an alias, or a label it
// leaves out), with two or more keys, an offset, Loki's parser hints (ParserHints), or a vector aggregation, a ranking
// of at least one or a label_replace right around it; and a plain key read alone at the root (a binary operation asks
// each operand as one) whose parser hints require only it, so that the first of its pairs wins. A single key at the
// root of a request without an offset or parser hints kept its read, and its key.
func ListedLogfmtRowRead(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node, wrapped bool, parent *queryplan.VectorAgg) bool
	walk = func(n queryplan.Node, wrapped bool, parent *queryplan.VectorAgg) bool {
		switch n := n.(type) {
		case *queryplan.RangeAgg:
			return listedLogfmtRowMoved(n, wrapped, parent)
		case *queryplan.VectorAgg:
			return walk(n.In, true, n)
		case *queryplan.Rank:
			return (n.K >= 1 || n.Op == logql.VectorSort || n.Op == logql.VectorSortDesc) && walk(n.In, true, nil)
		case *queryplan.LabelReplace:
			return walk(n.In, true, nil)
		case *queryplan.BinOp:
			return walk(n.L, false, nil) || walk(n.R, false, nil)
		}
		return false
	}
	return p != nil && walk(p.Root, false, nil)
}

// listedLogfmtRowMoved is ListedLogfmtRowRead of one range aggregation, wrapped when an aggregation, a ranking or a
// label_replace is around it, parent the vector aggregation right around it.
func listedLogfmtRowMoved(ra *queryplan.RangeAgg, wrapped bool, parent *queryplan.VectorAgg) bool {
	if ra.In == nil {
		return false
	}
	i := slices.IndexFunc(ra.In.Stages, func(st queryplan.Stage) bool {
		_, line := st.(*queryplan.LineFilter)
		return !line
	})
	if i < 0 || i+1 >= len(ra.In.Stages) {
		return false
	}
	ps, ok := ra.In.Stages[i].(*queryplan.Parse)
	if !ok || ps.Type != logql.ParserLogfmt || len(ps.Fields) == 0 || ps.Strict || ps.KeepEmpty {
		return false
	}
	uw, ok := ra.In.Stages[i+1].(*queryplan.Unwrap)
	if !ok {
		return false
	}
	var parentOp logql.VectorOp
	var parentBy *queryplan.Grouping
	if parent != nil {
		parentOp, parentBy = parent.Op, parent.By
	}
	hints := ParserHints(ra.Op, ra.By, parentOp, parentBy, uw.Label, ra.In.Stages[i+2:])
	f := ps.Fields[0]
	if len(ps.Fields) == 1 && f.Name == uw.Label && f.Expression == f.Name {
		// A plain key: the listed read takes it alone at the root without an offset, where the stats path does not.
		plainRead := !wrapped && !ra.HasOffset && ra.Op != logql.RangeSumOverTime && ra.Op != logql.RangeMaxOverTime && ra.Op != logql.RangeMinOverTime
		return plainRead && len(hints) == 1 && hints[uw.Label]
	}
	if !listedFieldsDistinct(ps.Fields, uw.Label) {
		return false
	}
	return wrapped || ra.HasOffset || len(ps.Fields) > 1 || hints != nil
}

// ParserHints are the labels Loki's parser hints require of a range function op over an unwrap of label, with its
// own grouping by, the stages post after the unwrap, and the vector aggregation parentOp with grouping parentBy right
// around it (parentOp empty without one); nil when Loki has none. The hints read the range function's own grouping,
// or, when it has none and its parent is a sum of sum_over_time or rate, the sum's (`sum(...)` groups by no label). A
// grouping by labels or by none has hints, a `without` or no grouping none. The hints are the grouping's labels, the
// unwrapped label and the labels of the filters after the unwrap, each name ending in _extracted also without it.
// Under hints Loki's parser reads a key only when it is a listed label or a hinted one, and stops once it has written
// every hinted label (recorded: TestUnwrapExtractionListWideMatchesLoki).
func ParserHints(op logql.RangeOp, by *queryplan.Grouping, parentOp logql.VectorOp, parentBy *queryplan.Grouping, label string, post []queryplan.Stage) map[string]bool {
	g := by
	if g == nil && parentOp == logql.VectorSum && (op == logql.RangeSumOverTime || op == logql.RangeRate) {
		g = parentBy
		if g == nil {
			g = &queryplan.Grouping{}
		}
	}
	if g == nil || g.Without {
		return nil
	}
	required := map[string]bool{}
	add := func(name string) {
		required[name] = true
		if trimmed, ok := strings.CutSuffix(name, "_extracted"); ok {
			required[trimmed] = true
		}
	}
	for _, name := range g.Labels {
		add(name)
	}
	add(label)
	for _, st := range post {
		if lf, ok := st.(*queryplan.LabelFilter); ok && lf.Expr != nil {
			filterLabels(lf.Expr, add)
		}
	}
	return required
}

// filterLabels calls add with the label of every leaf of a label filter.
func filterLabels(e *logql.LabelFilterExpr, add func(string)) {
	if e == nil {
		return
	}
	if e.IsLeaf() {
		if e.Name != "" {
			add(e.Name)
		}
		return
	}
	filterLabels(e.Left, add)
	filterLabels(e.Right, add)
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
