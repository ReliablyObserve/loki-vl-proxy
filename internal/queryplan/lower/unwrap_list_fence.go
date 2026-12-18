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

// ListedLogfmtRowRead reports a plan holding, at any depth, a range aggregation the listed logfmt row read answers
// (semantics/unwrap-extraction-list-grouped-and-wide, semantics/unwrap-extraction-list-range-grouping-hints): a range
// aggregation over line filters, a logfmt list without flags right before the unwrap, and either a list whose names
// and keys are all distinct and none the key of another field's name that does not name the unwrapped label as a
// plain key (under any vector aggregation, ranking or label_replace the evaluator applies, with or without an offset),
// or a plain key read alone at the root (a binary operation asks each operand as one) without an offset by a function
// the stats path does not answer. Every such read runs Loki's parser as the listed read does (listedLogfmtParse: keys
// sanitized, a value that is not valid UTF-8 written empty, parser hints), so no answer cached before is served.
func ListedLogfmtRowRead(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node, wrapped bool) bool
	walk = func(n queryplan.Node, wrapped bool) bool {
		switch n := n.(type) {
		case *queryplan.RangeAgg:
			return listedLogfmtRowMoved(n, wrapped)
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

// listedLogfmtRowMoved is ListedLogfmtRowRead of one range aggregation, wrapped when an aggregation, a ranking or a
// label_replace is around it.
func listedLogfmtRowMoved(ra *queryplan.RangeAgg, wrapped bool) bool {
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
	f := ps.Fields[0]
	if len(ps.Fields) == 1 && f.Name == uw.Label && f.Expression == f.Name {
		// A plain key: the listed read takes it alone at the root without an offset, where the stats path does not.
		return !wrapped && !ra.HasOffset && ra.Op != logql.RangeSumOverTime && ra.Op != logql.RangeMaxOverTime && ra.Op != logql.RangeMinOverTime
	}
	return ListedFieldsDistinct(ps.Fields, uw.Label)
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

// ListedFieldsDistinct is a list the listed row read takes before `| unwrap label`: its names are distinct, it does not
// name label as a plain key unless an alias shares that key, and each key writes one label, except that one key may be listed both plain and under one
// alias (`| logfmt d="duration_ms", duration_ms`), where Loki writes the key's value to the name listed first and the
// other name empty (recorded: TestUnwrapErrorAfterExtractionListMatchesLoki). Two aliases of one key, an alias of
// another alias's key or named after another field's key keep their routes.
func ListedFieldsDistinct(fields []logql.ExtractionField, label string) bool {
	names := make(map[string]string, len(fields))
	keys := make(map[string]int, len(fields))
	for _, f := range fields {
		if _, ok := names[f.Name]; ok {
			return false
		}
		names[f.Name] = f.Expression
		keys[f.Expression]++
	}
	// A plain unwrapped key keeps the stats path unless an alias shares it.
	if names[label] == label && keys[label] == 1 {
		return false
	}
	for _, f := range fields {
		if f.Expression == f.Name {
			continue
		}
		if _, ok := keys[f.Name]; ok {
			return false
		}
		// A shared key: this alias and the plain field of its key, nothing else.
		if expr, ok := names[f.Expression]; ok && expr != f.Expression || keys[f.Expression] > 1 && !ok || keys[f.Expression] > 2 {
			return false
		}
	}
	return true
}
