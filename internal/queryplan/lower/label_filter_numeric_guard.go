package lower

import (
	"strconv"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// A numeric, duration or size comparison (==, !=, >, >=, <, <=) after a json or logfmt parser, in a pipeline whose
// conversion errors fail a metric query (NumericEqualityErrorPipeline), is written in the guarded exact form: the
// value Loki reads and the rows Loki marks with __error__ are decided by VictoriaLogs in the metric's own read.
//
// A cheap guard first flags the rows where VictoriaLogs' range filter may read the value otherwise than Loki: a
// present value VictoriaLogs reads as no number, or one whose spelling is outside the kind's plain form (a plain
// decimal for a number; a sign, digits and the units VictoriaLogs reads for a duration; digits and an upper case unit
// for a size), or one past the kind's range. Every row the guard leaves is compared by VictoriaLogs as Loki compares
// it (TestNumericGuardSweepMatchesGo, recorded on v1.49.0 and v1.54.0). Only the flagged rows are read the long way:
// Loki's syntax for the kind guards the comparison, the infinities and NaN VictoriaLogs does not read are spelled out,
// and a value Loki fails to convert is kept and marked, as Loki keeps and marks it. The guard is one anchored run of a
// small alphabet, negated: a negated class that covers most of Unicode costs VictoriaLogs about 4 ms on every query
// parse (TestNumericFilterVictoriaLogsCost).

// numericFlagField is the scratch field that holds the guard of the label filter stage at index i.
func numericFlagField(i int) string { return "__lvp_nc" + strconv.Itoa(i) }

// The plain forms of each kind: a value whose spelling is one of them, and which VictoriaLogs reads as a number within
// the kind's range, is compared by VictoriaLogs as Loki compares it.
const (
	numberPlainForm   = `^[-+.eE]*[0-9][-+.0-9eE]*$`
	durationPlainForm = `^-?(?:[0-9]+(?:\.[0-9]+)?(?:ns|µs|ms|s|m|h))+$`
	sizePlainForm     = `^[0-9]+(?:[KMGTP]i?B?|B)?$`
	// sizeErrorFreeSyntax is sizeSyntax with the exa units Loki's size parser reads too.
	sizeErrorFreeSyntax = `^,*(?:[0-9][0-9,]*(?:\.[0-9,]*)?|\.,*[0-9][0-9,]*)` + sizeBlanks + `(?i:(?:[kmgtpe]i?)?b?)` + sizeBlanks + `$`
	// numberWords are the infinities and NaN Go's float parsing reads and VictoriaLogs does not.
	numberWords = `^(?i:[+-]?infinity|nan)$`
	// numberSyntaxInf is Loki's number syntax with the infinities VictoriaLogs reads as numbers.
	numberSyntaxInf = numberSyntax + `|^(?i:[+-]?inf)$`
)

// The bounds past which a value VictoriaLogs reads is out of the kind's range for Loki: a duration of more than
// 2^63-1 nanoseconds either way, a size of 2^64 bytes or more.
const (
	durationMaxBound = "9.223372036854775e18"
	durationMinBound = "-9.223372036854775e18"
	sizeMaxBound     = "18446744073709551615"
)

func fieldFilter(field string, op logsql.FieldOp, value string) logsql.FieldFilter {
	return logsql.FieldFilter{Field: field, Op: op, Value: value}
}

// numericGuard is the guard of a comparison of e's kind on field.
func numericGuard(field string, kind logql.LabelFilterValueKind) logsql.FilterExpr {
	any := logsql.AnyOf{
		logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRange, "-inf, inf")},
	}
	switch kind {
	case logql.LabelFilterValueDuration:
		any = append(any, logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, durationPlainForm)},
			fieldFilter(field, logsql.FieldOpGTE, durationMaxBound), fieldFilter(field, logsql.FieldOpLTE, durationMinBound))
	case logql.LabelFilterValueBytes:
		any = append(any, logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, sizePlainForm)},
			fieldFilter(field, logsql.FieldOpGTE, sizeMaxBound))
	default:
		any = append(any, logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, numberPlainForm)})
	}
	return logsql.AllOf{logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpExact, "")}, logsql.Group{Expr: any}}
}

// numericConversionFailure is, among the guarded rows, a value Loki fails to convert to e's kind.
func numericConversionFailure(field string, kind logql.LabelFilterValueKind) logsql.FilterExpr {
	switch kind {
	case logql.LabelFilterValueDuration:
		return logsql.Group{Expr: logsql.AnyOf{
			logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, durationSyntax)},
			fieldFilter(field, logsql.FieldOpGT, durationMaxBound), fieldFilter(field, logsql.FieldOpLT, durationMinBound),
		}}
	case logql.LabelFilterValueBytes:
		return logsql.Group{Expr: logsql.AnyOf{
			logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, sizeErrorFreeSyntax)},
			fieldFilter(field, logsql.FieldOpGTE, sizeMaxBound),
		}}
	}
	// A number Go's float parsing rejects by its syntax, or one past float64's range: Loki's syntax holds it and
	// VictoriaLogs reads no number (an overflow), the infinity and NaN words aside.
	return logsql.Group{Expr: logsql.AnyOf{
		logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, numberErrorFreeSyntax)},
		logsql.AllOf{
			logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRange, "-inf, inf")},
			logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, numberWords)},
		},
	}}
}

// numericCompare is VictoriaLogs' comparison of field with the bound of e: the range pair for an equality, the pair
// negated on the rows with a value for !=, one range filter for an ordering.
func numericCompare(field, bound string, cmp string) logsql.FilterExpr {
	pair := logsql.AllOf{fieldFilter(field, logsql.FieldOpGTE, bound), fieldFilter(field, logsql.FieldOpLTE, bound)}
	switch cmp {
	case "!=":
		return logsql.AllOf{fieldFilter(field, logsql.FieldOpAny, ""), logsql.Exclude{Expr: logsql.Group{Expr: pair}}}
	case ">":
		return fieldFilter(field, logsql.FieldOpGT, bound)
	case ">=":
		return fieldFilter(field, logsql.FieldOpGTE, bound)
	case "<":
		return fieldFilter(field, logsql.FieldOpLT, bound)
	case "<=":
		return fieldFilter(field, logsql.FieldOpLTE, bound)
	}
	return pair
}

// numberWordsKept is the regexp of the infinities and NaN that pass e's comparison with its finite bound, "" when none
// does: +Inf passes >, >= and !=, -Inf passes <, <= and !=, NaN passes only !=.
func numberWordsKept(cmp string) string {
	switch cmp {
	case ">", ">=":
		return `^\+?(?i:infinity)$`
	case "<", "<=":
		return `^-(?i:infinity)$`
	case "!=":
		return `^(?i:[+-]?infinity|nan)$`
	}
	return ""
}

// numericGuardedKeep is what Loki keeps of a guarded row: a value of the kind's syntax that passes the comparison (the
// one-unit spellings of an equal duration or size VictoriaLogs does not read included), and a number word that does.
func numericGuardedKeep(field, bound string, e *logql.LabelFilterExpr) logsql.FilterExpr {
	syntax := numericSyntaxPattern(e)
	if e.Kind == logql.LabelFilterValueNumber {
		syntax = numberSyntaxInf
	}
	equal := logsql.FilterExpr(logsql.AllOf{fieldFilter(field, logsql.FieldOpGTE, bound), fieldFilter(field, logsql.FieldOpLTE, bound)})
	if spellings := exactSpellingsPattern(e); spellings != "" {
		equal = logsql.AnyOf{logsql.Group{Expr: equal}, fieldFilter(field, logsql.FieldOpRegexp, spellings)}
	}
	var keep logsql.AnyOf
	switch e.Cmp {
	case "=", "==":
		keep = logsql.AnyOf{logsql.AllOf{fieldFilter(field, logsql.FieldOpRegexp, syntax), logsql.Group{Expr: equal}}}
	case "!=":
		keep = logsql.AnyOf{logsql.AllOf{fieldFilter(field, logsql.FieldOpRegexp, syntax), logsql.Exclude{Expr: logsql.Group{Expr: equal}}}}
	default:
		keep = logsql.AnyOf{logsql.AllOf{numericCompare(field, bound, e.Cmp), fieldFilter(field, logsql.FieldOpRegexp, syntax)}}
	}
	if e.Kind == logql.LabelFilterValueNumber {
		if words := numberWordsKept(e.Cmp); words != "" {
			keep = append(keep, fieldFilter(field, logsql.FieldOpRegexp, words))
		}
	}
	return keep
}

// numericGuardedFilters are the pipe that flags the guarded rows into flag, the filter of the comparison and the
// rows Loki fails to convert among the flagged ones (which the filter keeps), for a comparison bound accepted.
func numericGuardedFilters(field, flag string, e *logql.LabelFilterExpr) (guard logsql.Pipe, filter, failure logsql.FilterExpr) {
	bound, _ := numericEqualityBound(e)
	flagged := fieldFilter(flag, logsql.FieldOpExact, "1")
	failure = logsql.AllOf{flagged, numericConversionFailure(field, e.Kind)}
	filter = logsql.Group{Expr: logsql.AnyOf{
		logsql.AllOf{logsql.Group{Expr: numericCompare(field, bound, e.Cmp)}, logsql.Exclude{Expr: flagged}},
		logsql.AllOf{flagged, logsql.Group{Expr: logsql.AnyOf{
			logsql.Group{Expr: numericGuardedKeep(field, bound, e)},
			numericConversionFailure(field, e.Kind),
		}}},
	}}
	return logsql.PipeFormat{Template: "1", ResultField: flag, If: numericGuard(field, e.Kind)}, filter, failure
}
