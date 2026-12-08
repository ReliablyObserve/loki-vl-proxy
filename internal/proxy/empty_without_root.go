package proxy

import (
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// servedAsEmptyWithoutOperand is the request text of a query the request rewrite left as text (lowercaseQueryKeywords,
// with -query-plan-lowering on): the operand's text for a query the validation accepts whose root is an empty
// `without` level (emptyWithoutRootOperand), else text. A query Loki rejects keeps its text for Loki's error.
func servedAsEmptyWithoutOperand(text string) string {
	if !emptyWithoutClauseIn(text) || cachedQueryValidation(text).msg != "" {
		return text
	}
	if operand, ok := emptyWithoutRootOperand(text); ok {
		return operand
	}
	return text
}

// emptyWithoutRootOperand is the text of the query a valid query answers as when its root is a sum, avg, min or max
// with a `without` clause of no label (emptyWithoutOperand: such a level drops no label, so each series of its operand
// is a group of its own, and the level answers it unchanged with every label it has), and false for any other query.
// Loki's answer for the level is its operand's, so the request is served as the operand
// (semantics/without-empty-grouping-range-collapses): the handlers, the translation and the response key read the
// operand's text, which reads the series as Loki does on every request kind. The operand is the query's own text, cut
// at each level's parentheses and respelled (logql.CanonicalSpelling), and is used only when it parses to the
// operand the tree holds. A count, stddev or stdvar under the clause (each series answers 1 or 0) keeps the query.
// A query with no empty `without` clause pays one scan of its text (emptyWithoutClauseIn). An operand that counts the
// lines of a json or logfmt parser of every key (everyKeyLogRange) keeps the query: its series are every parsed label,
// which its answer at the root does not read on every request kind and reads from rows on some
// (semantics/extracted-ungrouped-metric-raw-rows).
func emptyWithoutRootOperand(query string) (string, bool) {
	if !emptyWithoutClauseIn(query) {
		return "", false
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return "", false
	}
	operand := emptyWithoutOperand(expr)
	switch operand.(type) {
	case *logqlpkg.RangeAggregation, *logqlpkg.VectorAggregation:
	default:
		// A binary operation, a literal or a label_replace keeps the query: an operation of numbers alone answers a
		// scalar, not the vector the level answers.
		return "", false
	}
	if operand == expr || everyKeyLogRange(operand) {
		return "", false
	}
	text := query
	for e := expr; e != operand; {
		agg := e.(*logqlpkg.VectorAggregation)
		inner, ok := logqlpkg.SeriesFoldOperand(text, string(agg.Op))
		if !ok {
			return "", false
		}
		text, e = inner, agg.Inner
	}
	text = logqlpkg.CanonicalSpelling(strings.TrimSpace(text))
	// The shared parse: the handlers read the operand's text next, from the same memo.
	parsed, ok := sharedLogQLExpr(text)
	if !ok || parsed.String() != operand.String() {
		return "", false
	}
	return text, true
}

// everyKeyLogRange reports a range aggregation of lines (no unwrap) after a json or logfmt parser of every key.
func everyKeyLogRange(expr logqlpkg.Expr) bool {
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok {
		return false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	everyKey := false
	for _, st := range lq.Pipeline {
		switch v := st.(type) {
		case *logqlpkg.UnwrapStage:
			return false
		case *logqlpkg.ParserStage:
			if (v.Type == logqlpkg.ParserJSON || v.Type == logqlpkg.ParserLogfmt) && v.Fields == nil && v.Param == "" {
				everyKey = true
			}
		}
	}
	return everyKey
}
