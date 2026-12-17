package lower

import (
	"slices"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// A numeric, duration or size comparison (==, !=, >, >=, <, <=) after a json or logfmt parser, in a pipeline whose
// conversion errors fail a metric query (NumericEqualityErrorPipeline), is written in the guarded exact form: the
// value Loki reads and the rows Loki marks with __error__ are decided by VictoriaLogs in the metric's own read.
//
// A cheap guard first flags the rows where VictoriaLogs' range filter may read the value otherwise than Loki: a
// present value VictoriaLogs reads as no number, or one whose spelling is outside the kind's plain form (a plain
// decimal for a number; a sign, digits and the units VictoriaLogs reads for a duration; digits and an upper case unit
// for a size), or one past the kind's range. Every row the guard leaves is compared by VictoriaLogs as Loki compares
// it (TestNumericGuardSweepMatchesLoki and TestNumericEqualityAfterParserMatchesLoki, the Loki process oracle against
// VictoriaLogs v1.49.0 and v1.54.0). Only the flagged rows are read the long way: a second pipe marks among them the
// values Loki fails to convert (written once; the error mark and the filter read the flag), a flagged value Loki
// converts is compared with the infinities and NaN VictoriaLogs does not read spelled out (a size also with Loki's size
// syntax), and a value Loki fails to convert is kept and marked, as Loki keeps and marks it. A flagged duration or size whose spelling VictoriaLogs does not read
// (a sign, a leading zero, us or μs, a lower case or spaced size unit, an exa unit) still compares as text under an
// ordering, which drops it where Loki may keep it: a recorded remaining difference. The guard is one anchored run of a
// small alphabet, negated: a negated class that covers most of Unicode costs VictoriaLogs about 4 ms on every query
// parse (TestNumericFilterVictoriaLogsCost).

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
	numberPlainForm   = `^[-+.eE]*[0-9][-+.0-9eE]*$`
	durationPlainForm = `^-?(?:[0-9]+(?:\.[0-9]+)?(?:ns|µs|ms|s|m|h))+$`
	sizePlainForm     = `^[0-9]+(?:[KMGTP]i?B?|B)?$`
	// sizeErrorFreeSyntax is sizeSyntax with the exa units Loki's size parser reads too.
	sizeErrorFreeSyntax = `^,*(?:[0-9][0-9,]*(?:\.[0-9,]*)?|\.,*[0-9][0-9,]*)` + sizeBlanks + `(?i:(?:[kmgtpe]i?)?b?)` + sizeBlanks + `$`
	// numberWords are the infinities and NaN Go's float parsing reads and VictoriaLogs does not.
	numberWords = `^(?i:[+-]?infinity|nan)$`
)

// The bounds from which the guard flags a value VictoriaLogs reads as near the end of the kind's range: a duration of
// about 2^63 nanoseconds either way, a size of about 2^64 bytes. A flagged value is only read the long way.
const (
	durationMaxBound = "9.223372036854775e18"
	durationMinBound = "-9.223372036854775e18"
	sizeMaxBound     = "18446744073709551615"
)

// The bounds past which a value VictoriaLogs reads is one Loki fails to convert: VictoriaLogs compares a float64, in
// which 2^63-1 and 2^64-1 round to 2^63 and 2^64, so a value is marked only when it is past the power of two itself.
// The values Loki rejects that round to the power of two (2^63 nanoseconds, 2^64 bytes) are left unmarked, a
// difference of the float64 rounding (semantics/label-filter-numeric-error-label).
const (
	durationFailAbove = "9.223372036854776e18"
	durationFailBelow = "-9.223372036854776e18"
	sizeFailAbove     = "1.8446744073709552e19"
)

func fieldFilter(field string, op logsql.FieldOp, value string) logsql.FieldFilter {
	return logsql.FieldFilter{Field: field, Op: op, Value: value}
}

// sumKeepsStoredFields reports a sum whose log query's unpack is written with keep_original_fields
// (keepStoredUnpacks): SummedNumericFilter's shape whose output cannot carry the label of a parsed key the filters
// compare, a sum with no clause or a by clause that names no compared key, with no _extracted name in a filter or the
// clause. Every other plan keeps the plain unpack: with the option a row holds the stored value under the parsed key's
// name, which a row's labels would show as the parsed key's value
// (semantics/parsed-empty-key-before-stream-label-listing).
func sumKeepsStoredFields(va *queryplan.VectorAgg) bool {
	if !errorDetailsSummedAway(va) {
		return false
	}
	sel := va.In.(*queryplan.RangeAgg).In
	if sel == nil || !numericErrorPipelineUnder(sel.Stages, true) {
		return false
	}
	var by []string
	if va.By != nil {
		by = va.By.Labels
	}
	if slices.ContainsFunc(by, isExtractedName) {
		return false
	}
	for _, st := range sel.Stages {
		if f, ok := st.(*queryplan.LabelFilter); ok && f.Expr != nil && (isExtractedName(f.Expr.Name) || slices.Contains(by, f.Expr.Name)) {
			return false
		}
	}
	return true
}

// isExtractedName reports a name Loki gives a parsed key or structured metadata that a label of its name collides with.
func isExtractedName(name string) bool { return strings.HasSuffix(name, "_extracted") }

// keepStoredUnpacks writes the unpack of each json and logfmt stage with keep_original_fields (sumKeepsStoredFields):
// a name the row already holds (a stream label, structured metadata) keeps its value over the line's key, empty or not.
// That is Loki's reading, which names the parsed key name_extracted and compares and groups by the label; without the
// option VictoriaLogs writes the line's value over the field until the proxy has listed the tenant's stream label
// names. A stage that is the bare unpack alone takes the shared slice; any other is copied, since a stage's pipes may
// be shared (jsonUnpackPipes).
func keepStoredUnpacks(sel *queryplan.LogSelect, staged [][]logsql.Pipe) {
	for i, st := range sel.Stages {
		if _, ok := st.(*queryplan.Parse); !ok || i >= len(staged) {
			continue
		}
		if shared := sharedKeepStored(staged[i]); shared != nil {
			staged[i] = shared
			continue
		}
		pipes := slices.Clone(staged[i])
		for k, pipe := range pipes {
			switch p := pipe.(type) {
			case logsql.PipeUnpackJSON:
				if p.ResultPrefix == "" && !p.SkipEmptyResults {
					p.KeepOriginalFields = true
					pipes[k] = p
				}
			case logsql.PipeUnpackLogfmt:
				if p.ResultPrefix == "" && !p.SkipEmptyResults {
					p.KeepOriginalFields = true
					pipes[k] = p
				}
			}
		}
		staged[i] = pipes
	}
}

// The pipes of a json and a logfmt stage with no extraction list that keep the stored fields. Like jsonUnpackPipes, the
// slices are shared and never written to.
var (
	jsonKeepStoredPipes   = []logsql.Pipe{logsql.PipeUnpackJSON{KeepOriginalFields: true}}[0:1:1]
	logfmtKeepStoredPipes = []logsql.Pipe{logsql.PipeUnpackLogfmt{KeepOriginalFields: true}}[0:1:1]
)

// sharedKeepStored is the shared keeping form of pipes when they are the shared bare unpack, nil otherwise.
func sharedKeepStored(pipes []logsql.Pipe) []logsql.Pipe {
	if len(pipes) != 1 {
		return nil
	}
	switch &pipes[0] {
	case &jsonUnpackPipes[0]:
		return jsonKeepStoredPipes
	case &logfmtUnpackPipes[0]:
		return logfmtKeepStoredPipes
	}
	return nil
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
			fieldFilter(field, logsql.FieldOpGT, durationFailAbove), fieldFilter(field, logsql.FieldOpLT, durationFailBelow),
		}}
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

// numericClassifier defers choosing the conversion check until the stage knows
// whether several field spellings share its flag. Both trees are immutable.
type numericClassifier struct {
	templates *numericTemplate
	args      [logsql.TemplateSlots]string
}

func (c numericClassifier) pipe(multiple bool) logsql.PipeFormat {
	condition := c.templates.classify
	if multiple {
		condition = c.templates.classifyPresent
	}
	return logsql.PipeFormat{Template: "2", ResultField: c.args[1], If: logsql.Template{Expr: condition, Args: c.args}}
}

// numericGuardedFilters are the pipes that flag the guarded rows into flag ("1") and then mark among them the rows
// Loki fails to convert ("2"), the filter of the comparison and the rows Loki fails to convert (which the filter
// keeps), for a comparison bound accepted. The conversion check is written once, in the second pipe: the filter and
// the error marks read the flag. Each is a Template of a tree built once for the kind and operator
// (numericTemplates), printed with the field, the flag, the bound and the exact spellings of the literal.
func numericGuardedFilters(field, flag string, e *logql.LabelFilterExpr) (guard logsql.Pipe, classify numericClassifier, filter, failure logsql.FilterExpr) {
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
	return logsql.PipeFormat{Template: "1", ResultField: flag, If: logsql.Template{Expr: t.guard, Args: args}},
		numericClassifier{templates: t, args: args},
		logsql.Template{Expr: t.filter[numericCmpIndex(e.Cmp)][spelled], Args: args},
		logsql.Template{Expr: t.failure, Args: args}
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
// and the spellings: the filter by operator (numericCmpIndex) and by whether the literal has exact spellings.
type numericTemplate struct {
	guard, classify, classifyPresent, failure logsql.FilterExpr
	filter                                    [6][2]logsql.FilterExpr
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
				guard, classify, filter, failure := numericGuardedTrees(field, flag, bound, sp, kind, cmp)
				out[k].guard, out[k].classify, out[k].failure, out[k].filter[c][spelled] = guard, classify, failure, filter
			}
		}
		out[k].classifyPresent = logsql.AllOf{logsql.Exclude{Expr: fieldFilter(field, logsql.FieldOpExact, "")}, out[k].classify}
	}
	return out
}()
