package proxy

import (
	"slices"
	"strings"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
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

// listedLogfmtParse is Loki's logfmt parser with an extraction list (`| logfmt d="duration_ms", msg`) as the listed
// read runs it, recorded from Loki's engine (TestUnwrapExtractionListWideMatchesLoki):
//   - every listed label a stored label does not hold is written empty first;
//   - a pair of the line is read when its key (sanitized as a label name) is a listed label, or, under parser hints, a
//     required label (with no hints, every key);
//   - a key that is the source key of a listed label writes that label; a listed label a stored label holds is
//     written with the _extracted suffix, and when that name was already written, or the hints do not require it,
//     the parser stops reading the line;
//   - a value that is not valid UTF-8 writes an empty label;
//   - under hints, the parser stops once every required label is written.
//
// So with no hints the last pair of a label's keys wins; under hints a source key the query does not name is not
// read, and the first pairs that complete the required labels win.
type listedLogfmtParse struct {
	fields []logqlpkg.ExtractionField
	// required are the labels of the query's parser hints (listedParserHints), nil when Loki has none.
	required map[string]bool
}

// should is whether the hints let the parser read key.
func (lp *listedLogfmtParse) should(key string) bool {
	return lp.required == nil || lp.required[key]
}

// listed is the listed label of name, or false.
func (lp *listedLogfmtParse) listed(name string) bool {
	return slices.ContainsFunc(lp.fields, func(f logqlpkg.ExtractionField) bool { return f.Name == name })
}

// parse runs the list over line: labels are the entry's labels, parsed marks the ones a parser wrote.
func (lp *listedLogfmtParse) parse(line string, labels map[string]string, parsed map[string]bool) {
	extracted := make(map[string]bool, len(lp.fields)+1)
	stored := func(name string) bool {
		_, ok := labels[name]
		return ok && !parsed[name]
	}
	set := func(name, value string) {
		labels[name], parsed[name], extracted[name] = value, true, true
	}
	for _, f := range lp.fields {
		if !stored(f.Name) {
			set(f.Name, "")
		}
	}
	done := false
	lokiLogfmtPairs(line, func(key, value string) {
		if done {
			return
		}
		key = orderedJSONLabelName(key, true)
		if key == "" {
			return
		}
		if !lp.listed(key) && (!lp.should(key) || extracted[key]) {
			return
		}
		for _, f := range lp.fields {
			if key == f.Expression {
				key = f.Name
				break
			}
		}
		if !lp.listed(key) {
			return
		}
		if stored(key) {
			key += extractedSuffix
			if extracted[key] || !lp.should(key) {
				done = true
				return
			}
		}
		if !utf8.ValidString(value) || strings.ContainsRune(value, utf8.RuneError) {
			value = ""
		}
		set(key, value)
		done = lp.allRequired(extracted)
	})
}

// allRequired is whether every label the hints require is written.
func (lp *listedLogfmtParse) allRequired(extracted map[string]bool) bool {
	if len(lp.required) == 0 || len(extracted) < len(lp.required) {
		return false
	}
	for name := range lp.required {
		if !extracted[name] {
			return false
		}
	}
	return true
}

// listedParserHints are the labels Loki's parser hints require of the range function ra over an unwrap of label,
// under aggs vector aggregations (innermost first), with post the stages after the unwrap; nil when Loki has none
// (lower.ParserHints, which the response key fence reads too).
func listedParserHints(aggs []*logqlpkg.VectorAggregation, ra *logqlpkg.RangeAggregation, label string, post []logqlpkg.Stage) map[string]bool {
	var parentOp logqlpkg.VectorOp
	var parentBy *logqlpkg.Grouping
	if len(aggs) > 0 {
		parentOp, parentBy = aggs[0].Op, aggs[0].Grouping
	}
	return lower.ParserHints(ra.Op, ra.Grouping, parentOp, parentBy, label, post)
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
// root and without an offset (semantics/unwrap-listed-plain-key-long-window); any other list is listedLogfmtFields'.
func listedPlanFields(ra *logqlpkg.RangeAggregation, aggs int, ps *logqlpkg.ParserStage, label string) ([]logqlpkg.ExtractionField, bool) {
	field := ps.Fields[0]
	if field.Name == label && field.Expression == field.Name && listedStatsFuncs[ra.Op] {
		return nil, false
	}
	if len(ps.Fields) == 1 && field.Name == label && field.Expression == field.Name {
		return ps.Fields, aggs == 0 && !ra.HasOffset()
	}
	return listedLogfmtFields(ps.Fields, label)
}
