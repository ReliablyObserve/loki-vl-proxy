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
// decimal for a number; digits and an upper case unit for a size), or one past the kind's range. Every row the guard leaves is compared by VictoriaLogs as Loki compares
// it (TestNumericGuardSweepMatchesLoki and TestNumericEqualityAfterParserMatchesLoki, the Loki process oracle against
// VictoriaLogs v1.49.0 and v1.54.0). Only the flagged rows are read the long way: a second pipe marks among them the
// values Loki fails to convert (written once; the error mark and the filter read the flag), a flagged value Loki
// converts is compared with the infinities and NaN VictoriaLogs does not read spelled out (a size also with Loki's size
// syntax), and a value Loki fails to convert is kept and marked, as Loki keeps and marks it. A flagged size whose
// spelling VictoriaLogs does not read (a lower case or spaced size unit, an exa unit) still compares as text under an
// ordering, which drops it where Loki may keep it: a recorded remaining difference. The guard is one anchored run of a
// small alphabet, negated: a negated class that covers most of Unicode costs VictoriaLogs about 4 ms on every query
// parse (TestNumericFilterVictoriaLogsCost).
//
// A duration comparison has a form of its own (durationGuardedTrees): VictoriaLogs reads every value Loki converts
// as Loki does under an ordering, or not at all, so only the values Loki fails to convert need a flag, and the flag
// is the conversion failure itself, written so VictoriaLogs matches a duration's syntax only on the few values it
// cannot read (durationConversionFailure). A duration spelling VictoriaLogs does not read (a plus sign, a leading zero,
// us or μs) compares as text under an ordering, which drops it where Loki may keep it: a recorded remaining difference.

// numericFlagField is the scratch field that holds the guard of the label filter stage at index i.
func numericFlagField(i int) string {
	if i < len(numericFlagFields) {
		return numericFlagFields[i]
	}
	return "__lvp_nc" + strconv.Itoa(i)
}

var numericFlagFields = func() (out [16]string) {
	for i := range out {
		out[i] = "__lvp_nc" + strconv.Itoa(i)
	}
	return out
}()

// The plain forms of each kind: a value whose spelling is one of them, and which VictoriaLogs reads as a number within
// the kind's range, is compared by VictoriaLogs as Loki compares it.
const (
	numberPlainForm = `^[-+.eE]*[0-9][-+.0-9eE]*$`
	sizePlainForm   = `^[0-9]+(?:[KMGTP]i?B?|B)?$`
	// sizeErrorFreeSyntax is sizeSyntax with the exa units Loki's size parser reads too.
	sizeErrorFreeSyntax = `^,*(?:[0-9][0-9,]*(?:\.[0-9,]*)?|\.,*[0-9][0-9,]*)` + sizeBlanks + `(?i:(?:[kmgtpe]i?)?b?)` + sizeBlanks + `$`
	// numberWords are the infinities and NaN Go's float parsing reads and VictoriaLogs does not.
	numberWords = `^(?i:[+-]?infinity|nan)$`
)

// The bound from which the guard flags a size VictoriaLogs reads as near the end of its range (about 2^64 bytes). A
// flagged value is only read the long way.
const sizeMaxBound = "18446744073709551615"

// The bound past which a size VictoriaLogs reads is one Loki fails to convert: VictoriaLogs compares a float64, in which
// 2^64-1 rounds to 2^64, so a value is marked only when it is past the power of two itself. The sizes Loki rejects that
// round to it are left unmarked, a difference of the float64 rounding (semantics/label-filter-numeric-error-label).
const sizeFailAbove = "1.8446744073709552e19"

func fieldFilter(field string, op logsql.FieldOp, value string) logsql.FieldFilter {
	return logsql.FieldFilter{Field: field, Op: op, Value: value}
}

// numericGuard is the guard of a number or size comparison on field (a duration has its own, durationGuardedTrees).
func numericGuard(field string, kind logql.LabelFilterValueKind) logsql.FilterExpr {
	any := logsql.AnyOf{
		logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRange, "-inf, inf")},
	}
	switch kind {
	case logql.LabelFilterValueBytes:
		any = append(any, logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, sizePlainForm)},
			fieldFilter(field, logsql.FieldOpGTE, sizeMaxBound))
	default:
		any = append(any, logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, numberPlainForm)})
	}
	return logsql.AllOf{logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpExact, "")}, logsql.Group{Expr: any}}
}

// numericConversionFailure is, among the guarded rows, a number or size Loki fails to convert.
func numericConversionFailure(field string, kind logql.LabelFilterValueKind) logsql.FilterExpr {
	switch kind {
	case logql.LabelFilterValueBytes:
		return logsql.Group{Expr: logsql.AnyOf{
			logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, sizeErrorFreeSyntax)},
			fieldFilter(field, logsql.FieldOpGT, sizeFailAbove),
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

// The parts of durationConversionFailure: the unit letters every duration Loki converts holds (ns, us, µs, μs, ms,
// s, m, h) unless it is a signed or unsigned 0, and the characters VictoriaLogs reads in a duration that Loki's
// syntax lacks (the units d, w and y, and digit separators).
const (
	durationUnitLetters  = `[smh]`
	durationZero         = `^[-+]?0$`
	durationForeignChars = `[_ywd]`
)

// durationConversionFailure is a present value of field Loki fails to convert to a duration: a value outside
// durationSyntax (TestDurationConversionFailureOnVictoriaLogs holds the two to the same rows on VictoriaLogs v1.49.0
// and v1.54.0). It costs VictoriaLogs one number parse and a few substring tests on a row, not durationSyntax's
// regexp (TestNumericFilterVictoriaLogsCost):
//
//   - a value with no unit letter, other than a 0, holds no duration (a number such as "400", a size, a timestamp);
//   - a value with a character Loki's syntax lacks and VictoriaLogs reads in a duration (d, w, y, _) holds none;
//   - every other value VictoriaLogs reads as a number is a duration of Loki's syntax: VictoriaLogs reads a number
//     with a lower case s, m or h only as a duration of digits, one dot and the units ns, µs, ms, s, m, h, d, w and
//     y, after an optional minus;
//   - a value VictoriaLogs does not read (a plus sign, us or μs, a leading zero or dot, a blank, other letters) is
//     matched against durationSyntax, which is the only regexp the rows meet and only on those rows.
//
// A value past the range of a duration (2^63 ns, about 292 years), which Loki fails to convert, is read by
// VictoriaLogs as the range's end (it clamps the sum) or not at all (a number too long for it), and is not told apart
// from a duration Loki converts: it is left unmarked, a recorded remaining difference (the guarded form before this one
// left it unmarked too).
func durationConversionFailure(field string) logsql.FilterExpr {
	return logsql.AllOf{
		logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpExact, "")},
		logsql.Group{Expr: logsql.AnyOf{
			logsql.AllOf{
				logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, durationUnitLetters)},
				logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, durationZero)},
			},
			fieldFilter(field, logsql.FieldOpRegexp, durationForeignChars),
			logsql.AllOf{
				logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRange, "-inf, inf")},
				logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpRegexp, durationSyntax)},
			},
		}},
	}
}

// DurationConversionFailureFilter is the LogsQL text of durationConversionFailure on field, and DurationSyntax the
// regexp of Loki's duration syntax it stands for: the live check that VictoriaLogs still selects the same rows with
// both (TestVLCapability_DurationNumberReading, vl/capabilities/vl-duration-number-reading).
func DurationConversionFailureFilter(field string) string {
	return durationConversionFailure(field).String()
}

// DurationSyntax is the anchored regexp of Loki's duration syntax (durationSyntax).
const DurationSyntax = durationSyntax

// durationGuardedTrees are numericGuardedTrees for a duration. The guard marks the values Loki fails to convert ("2"
// in the flag field) and there is no classify pipe. Every other row is compared as VictoriaLogs compares it: under
// an ordering VictoriaLogs reads a duration Loki converts as Loki does or not at all (a spelling VictoriaLogs does
// not read, such as a plus sign or us, compares as text: a recorded remaining difference); an equality also keeps
// the exact spellings of the literal VictoriaLogs does not read, as the equality outside the guarded form does
// (numericEqualityFilterWithError).
func durationGuardedTrees(field, flag, bound, spellings, cmp string) (guard, filter, failure logsql.FilterExpr) {
	failure = fieldFilter(flag, logsql.FieldOpExact, "2")
	var plain logsql.FilterExpr
	switch cmp {
	case "=", "==", "!=":
		equal := logsql.FilterExpr(logsql.AllOf{fieldFilter(field, logsql.FieldOpGTE, bound), fieldFilter(field, logsql.FieldOpLTE, bound)})
		if spellings != "" {
			equal = logsql.AnyOf{logsql.Group{Expr: equal}, fieldFilter(field, logsql.FieldOpRegexp, spellings)}
		}
		plain = equal
		if cmp == "!=" {
			plain = logsql.AllOf{fieldFilter(field, logsql.FieldOpAny, ""), logsql.Exclude{Expr: logsql.Group{Expr: equal}}}
		}
	default:
		plain = numericCompare(field, bound, cmp)
	}
	filter = logsql.Group{Expr: logsql.AnyOf{
		logsql.AllOf{logsql.Group{Expr: plain}, fieldFilter(flag, logsql.FieldOpExact, "")},
		failure,
	}}
	return durationConversionFailure(field), filter, failure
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
func numericGuardedKeep(field, bound, spellings string, kind logql.LabelFilterValueKind, cmp string) logsql.FilterExpr {
	// A guarded row Loki converts holds a value of the kind's syntax (numericConversionFailure): for a number and a
	// duration the comparison needs no syntax check of its own. A size keeps it: the exa units Loki's conversion reads
	// are outside sizeSyntax (a recorded remaining difference).
	var syntax logsql.FilterExpr
	if kind == logql.LabelFilterValueBytes {
		syntax = fieldFilter(field, logsql.FieldOpRegexp, sizeSyntax)
	}
	withSyntax := func(f logsql.FilterExpr) logsql.FilterExpr {
		if syntax == nil {
			return f
		}
		return logsql.AllOf{f, syntax}
	}
	equal := logsql.FilterExpr(logsql.AllOf{fieldFilter(field, logsql.FieldOpGTE, bound), fieldFilter(field, logsql.FieldOpLTE, bound)})
	if spellings != "" {
		equal = logsql.AnyOf{logsql.Group{Expr: equal}, fieldFilter(field, logsql.FieldOpRegexp, spellings)}
	}
	var keep logsql.AnyOf
	switch cmp {
	case "=", "==":
		keep = logsql.AnyOf{withSyntax(logsql.Group{Expr: equal})}
	case "!=":
		keep = logsql.AnyOf{withSyntax(logsql.Exclude{Expr: logsql.Group{Expr: equal}})}
	default:
		keep = logsql.AnyOf{withSyntax(numericCompare(field, bound, cmp))}
	}
	if kind == logql.LabelFilterValueNumber {
		if words := numberWordsKept(cmp); words != "" {
			keep = append(keep, fieldFilter(field, logsql.FieldOpRegexp, words))
		}
	}
	return keep
}

// numericGuardedFilters are the pipes that flag the guarded rows into flag ("1") and then mark among them the rows
// Loki fails to convert ("2"), the filter of the comparison and the rows Loki fails to convert (which the filter
// keeps), for a comparison bound accepted. The conversion check is written once, in the second pipe: the filter and
// the error marks read the flag. Each is a Template of a tree built once for the kind and operator
// (numericTemplates), printed with the field, the flag, the bound and the exact spellings of the literal.
func numericGuardedFilters(field, flag string, e *logql.LabelFilterExpr) (guard logsql.Pipe, classify logsql.PipeFormat, filter, failure logsql.FilterExpr) {
	bound, _ := numericEqualityBound(e)
	spellings := ""
	if e.Cmp == "=" || e.Cmp == "==" || e.Cmp == "!=" {
		spellings = exactSpellingsPattern(e)
	}
	t := &numericTemplates[numericKindIndex(e.Kind)]
	args := [logsql.TemplateSlots]string{field, flag, bound, spellings}
	spelled := 0
	if spellings != "" {
		spelled = 1
	}
	filter, failure = logsql.Template{Expr: t.filter[numericCmpIndex(e.Cmp)][spelled], Args: args}, logsql.Template{Expr: t.failure, Args: args}
	if t.classify == nil {
		// A duration: the guard marks the values Loki fails to convert itself (durationGuardedTrees).
		return logsql.PipeFormat{Template: "2", ResultField: flag, If: logsql.Template{Expr: t.guard, Args: args}}, logsql.PipeFormat{}, filter, failure
	}
	return logsql.PipeFormat{Template: "1", ResultField: flag, If: logsql.Template{Expr: t.guard, Args: args}},
		logsql.PipeFormat{Template: "2", ResultField: flag, If: logsql.Template{Expr: t.classify, Args: args}},
		filter, failure
}

// numericGuardedTrees are the trees of numericGuardedFilters for one field, flag, bound and spellings: the guard's
// condition, the condition that marks a flagged row Loki fails to convert, the filter and the conversion failures.
// The flag is empty on a row the guard leaves, "1" on a flagged row Loki converts and "2" on one it fails to convert.
func numericGuardedTrees(field, flag, bound, spellings string, kind logql.LabelFilterValueKind, cmp string) (guard, classify, filter, failure logsql.FilterExpr) {
	flagged := fieldFilter(flag, logsql.FieldOpExact, "1")
	classify = logsql.AllOf{flagged, numericConversionFailure(field, kind)}
	failure = fieldFilter(flag, logsql.FieldOpExact, "2")
	filter = logsql.Group{Expr: logsql.AnyOf{
		logsql.AllOf{logsql.Group{Expr: numericCompare(field, bound, cmp)}, fieldFilter(flag, logsql.FieldOpExact, "")},
		logsql.AllOf{flagged, logsql.Group{Expr: numericGuardedKeep(field, bound, spellings, kind, cmp)}},
		failure,
	}}
	return numericGuard(field, kind), classify, filter, failure
}

// numericTemplate holds the trees of one kind, with the template's placeholders for the field, the flag, the bound
// and the spellings: the filter by operator (numericCmpIndex) and by whether the literal has exact spellings. A
// duration has no classify tree (durationGuardedTrees).
type numericTemplate struct {
	guard, classify, failure logsql.FilterExpr
	filter                   [6][2]logsql.FilterExpr
}

var numericKinds = [3]logql.LabelFilterValueKind{logql.LabelFilterValueNumber, logql.LabelFilterValueDuration, logql.LabelFilterValueBytes}

var numericCmps = [6]string{"==", "!=", ">", ">=", "<", "<="}

func numericKindIndex(k logql.LabelFilterValueKind) int {
	switch k {
	case logql.LabelFilterValueDuration:
		return 1
	case logql.LabelFilterValueBytes:
		return 2
	}
	return 0
}

func numericCmpIndex(cmp string) int {
	switch cmp {
	case "!=":
		return 1
	case ">":
		return 2
	case ">=":
		return 3
	case "<":
		return 4
	case "<=":
		return 5
	}
	return 0
}

var numericTemplates = func() (out [3]numericTemplate) {
	field, flag, bound, spellings := logsql.TemplateSlot(0), logsql.TemplateSlot(1), logsql.TemplateSlot(2), logsql.TemplateSlot(3)
	for k, kind := range numericKinds {
		for c, cmp := range numericCmps {
			for spelled, sp := range [2]string{"", spellings} {
				if kind == logql.LabelFilterValueDuration {
					guard, filter, failure := durationGuardedTrees(field, flag, bound, sp, cmp)
					out[k].guard, out[k].failure, out[k].filter[c][spelled] = guard, failure, filter
					continue
				}
				guard, classify, filter, failure := numericGuardedTrees(field, flag, bound, sp, kind, cmp)
				out[k].guard, out[k].classify, out[k].failure, out[k].filter[c][spelled] = guard, classify, failure, filter
			}
		}
	}
	return out
}()
