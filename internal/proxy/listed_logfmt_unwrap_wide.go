package proxy

import (
	"slices"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// templateAggregationsOf peels the vector aggregations the template evaluator applies (templateAggregationRuns) off
// expr: they are returned innermost first, with the expression under them; nil aggregations and a nil expression when
// one of them is not one the evaluator applies.
func templateAggregationsOf(expr logqlpkg.Expr) ([]*logqlpkg.VectorAggregation, logqlpkg.Expr) {
	var aggs []*logqlpkg.VectorAggregation
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		if !templateAggregationRuns(agg) {
			return nil, nil
		}
		aggs = append(aggs, agg)
		expr = agg.Inner
	}
	slices.Reverse(aggs)
	return aggs, expr
}

// listedLogfmtFields are the fields the evaluator's logfmt stage reads for a list before `| unwrap label`
// (listedLogfmtUnwrapPlan), and whether the evaluator reads it: a list whose unwrapped label is a plain listed key
// (`| logfmt k | unwrap k`) keeps the stats path, which reads it as Loki does.
//
// Loki writes a listed label from two keys of the line: its source key and a key named like the label, the last such
// pair of the line winning (recorded: TestUnwrapErrorAfterExtractionListMatchesLoki), so every alias also reads the
// key of its own name. A list whose names or keys repeat, or that names a label after another field's key, maps one
// key to several labels; it keeps the routes it had.
func listedLogfmtFields(fields []logqlpkg.ExtractionField, label string) ([]logqlpkg.ExtractionField, bool) {
	if len(fields) == 0 {
		return nil, false
	}
	names := make(map[string]bool, len(fields))
	keys := make(map[string]bool, len(fields))
	for _, f := range fields {
		if f.Name == label && f.Expression == f.Name {
			return nil, false
		}
		if names[f.Name] || keys[f.Expression] {
			return nil, false
		}
		names[f.Name], keys[f.Expression] = true, true
	}
	out := slices.Clip(slices.Clone(fields))
	for _, f := range fields {
		if f.Expression == f.Name {
			continue
		}
		if keys[f.Name] || names[f.Expression] {
			return nil, false
		}
		out = append(out, logqlpkg.ExtractionField{Name: f.Name, Expression: f.Name})
	}
	return out, true
}

// listedRangeGroupingHinted reports a grouping of the range function's own (`max_over_time(...) by (msg)`) that names a
// label the list writes besides the unwrapped one. Under such a grouping Loki's parser reads only the labels the grouping and the unwrap need and
// stops once it holds them, so the pair it keeps depends on the order of the line's keys (recorded:
// TestUnwrapExtractionListWideMatchesLoki, semantics/unwrap-extraction-list-range-grouping-hints); the evaluator reads
// every pair, so the read keeps the routes it had.
func listedRangeGroupingHinted(g *logqlpkg.Grouping, fields []logqlpkg.ExtractionField, label string) bool {
	if g == nil || g.Without {
		return false
	}
	return slices.ContainsFunc(fields, func(f logqlpkg.ExtractionField) bool {
		return f.Name != label && (slices.Contains(g.Labels, f.Name) || slices.Contains(g.Labels, f.Name+"_extracted"))
	})
}

// listedLogfmtLabelReplace reports whether query is label_replace calls over a query the listed logfmt read answers
// (listedLogfmtUnwrapPlan): serveTemplateLabelReplace asks the expression under the calls alone through the handlers,
// where that read answers it (its error included), and applies the calls to its answer.
func listedLogfmtLabelReplace(query string) bool {
	if !strings.Contains(query, "label_replace") {
		return false
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return false
	}
	inner := expr
	for {
		call, ok := inner.(*logqlpkg.OpaqueMetricExpr)
		if !ok || call.Func != "label_replace" || call.Inner == nil {
			break
		}
		inner = call.Inner
	}
	return inner != expr && listedLogfmtUnwrapPlan(inner.String()) != nil
}

// listedPlanFields is the extraction list the listed read evaluates for a logfmt stage ps before an unwrap of label,
// under aggs vector aggregations of the range function ra, or false when the read does not take it. A plain key keeps
// the stats path for the functions whose buckets compose (tryUnwrapViaStatsFastPath) and is read here only alone, at the
// root and without an offset (semantics/unwrap-listed-plain-key-long-window); any other list is listedLogfmtFields',
// except under a grouping of the range function's own that names another listed label
// (semantics/unwrap-extraction-list-range-grouping-hints).
func listedPlanFields(ra *logqlpkg.RangeAggregation, aggs int, ps *logqlpkg.ParserStage, label string) ([]logqlpkg.ExtractionField, bool) {
	field := ps.Fields[0]
	if field.Name == label && field.Expression == field.Name && listedStatsFuncs[ra.Op] {
		return nil, false
	}
	if len(ps.Fields) == 1 && field.Name == label && field.Expression == field.Name {
		return ps.Fields, aggs == 0 && !ra.HasOffset()
	}
	fields, ok := listedLogfmtFields(ps.Fields, label)
	return fields, ok && !listedRangeGroupingHinted(ra.Grouping, ps.Fields, label)
}
