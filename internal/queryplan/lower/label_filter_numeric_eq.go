package lower

import (
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// Numeric, duration and bytes equality (`=`, `==`, `!=`) in a label filter after a json or logfmt parser.
//
// Loki reads the label's value as a number, a Go duration or a bytes size and compares it with the literal as
// numbers: `status == 200` keeps 200, 200.0 and 2e2. A value that is none of these is kept with an __error__
// label, and a missing or empty label is dropped under both operators. The string translator writes the exact
// text instead (`status:="200"`), which keeps 200 alone and, under `!=`, keeps the entries without the label.
//
// VictoriaLogs compares a field's value as a number in its range filters, reading a plain number, a duration
// (5s, 1m30s) or a bytes size (1KB, 1MiB) the same way, so equality is the pair `field:>=v field:<=v` and
// inequality is the same pair negated on the entries that have the field. The bound is written as the plain
// number of nanoseconds or bytes, because VictoriaLogs reads the units of a bound by its own table (it reads `us`
// as text, which turns the bound into a string range). The values VictoriaLogs reads as numbers that Loki marks
// with __error__ (0xC8, 1_000 for a bytes size), and the spellings of a duration or a size Loki reads and
// VictoriaLogs does not (100us, 1 KB, 1kb), are the difference that remains
// (semantics/label-filter-numeric-equality).
//
// The literal is written only when it has one reading in both: a plain decimal number, a duration in Go's syntax
// and a bytes size whose byte count is a whole number. Any other literal (hexadecimal, octal, separators, whole
// days, weeks or years, a fractional byte count) stays with the string translator.

// numericEqualityConstruct names the literals of a numeric equality the lowering does not write.
const numericEqualityConstruct = "LogSelect label filter numeric equality literal form"

// isNumericEquality reports a leaf that compares a number, duration or bytes size with =, == or !=.
func isNumericEquality(e *logql.LabelFilterExpr) bool {
	switch e.Kind {
	case logql.LabelFilterValueNumber, logql.LabelFilterValueDuration, logql.LabelFilterValueBytes:
		return e.Cmp == "=" || e.Cmp == "==" || e.Cmp == "!="
	}
	return false
}

// isNumericComparison reports a leaf that compares a number, duration or bytes size with any operator: an equality
// or an ordering.
func isNumericComparison(e *logql.LabelFilterExpr) bool {
	switch e.Kind {
	case logql.LabelFilterValueNumber, logql.LabelFilterValueDuration, logql.LabelFilterValueBytes:
		switch e.Cmp {
		case "=", "==", "!=", ">", ">=", "<", "<=":
			return true
		}
	}
	return false
}

// plainNumber reports a decimal number with an optional sign, fraction and exponent: the literals Go's float
// parsing and VictoriaLogs read as the same number.
func plainNumber(s string) bool {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for ; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
		digits++
	}
	if i < len(s) && s[i] == '.' {
		for i++; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
			digits++
		}
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		exp := 0
		for ; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
			exp++
		}
		if exp == 0 {
			return false
		}
	}
	return i == len(s)
}

// splitBytesLiteral splits a bytes size literal into its number (digits and at most one fraction) and its unit.
func splitBytesLiteral(s string) (number, unit string, ok bool) {
	i := 0
	for ; i < len(s) && s[i] >= '0' && s[i] <= '9'; i++ {
	}
	if i == 0 {
		return "", "", false
	}
	if i < len(s) && s[i] == '.' {
		j := i + 1
		for ; j < len(s) && s[j] >= '0' && s[j] <= '9'; j++ {
		}
		if j == i+1 {
			return "", "", false
		}
		i = j
	}
	return s[:i], s[i:], true
}

// bytesUnitSize is the size of each bytes unit by its lower case name, as Loki's size parser takes them.
var bytesUnitSize = map[string]float64{
	"": 1, "b": 1,
	"k": 1e3, "kb": 1e3, "m": 1e6, "mb": 1e6, "g": 1e9, "gb": 1e9, "t": 1e12, "tb": 1e12, "p": 1e15, "pb": 1e15,
	"ki": 1 << 10, "kib": 1 << 10, "mi": 1 << 20, "mib": 1 << 20, "gi": 1 << 30, "gib": 1 << 30,
	"ti": 1 << 40, "tib": 1 << 40, "pi": 1 << 50, "pib": 1 << 50,
}

// maxExactBound is the largest whole number a float64 holds exactly.
const maxExactBound = 1 << 53

// numericEqualityBound is the number the literal of a numeric equality compares with, as VictoriaLogs reads it: the
// plain number of the literal, of nanoseconds or of bytes. ok is false for a literal the lowering does not write.
func numericEqualityBound(e *logql.LabelFilterExpr) (bound string, ok bool) {
	switch e.Kind {
	case logql.LabelFilterValueNumber:
		if !plainNumber(e.Value) {
			return "", false
		}
		f, err := strconv.ParseFloat(e.Value, 64)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return "", false
		}
		if f == 0 {
			return "0", true // -0
		}
		// Eligibility checks need no owned string. Reuse an already canonical
		// literal; only a changed spelling (2e2, 0200) needs an allocation.
		var scratch [384]byte // the fixed representation of any finite float64
		formatted := strconv.AppendFloat(scratch[:0], f, 'f', -1, 64)
		if len(formatted) > 32 {
			return "", false
		}
		if string(formatted) == e.Value {
			return e.Value, true
		}
		return string(formatted), true
	case logql.LabelFilterValueDuration:
		d, err := time.ParseDuration(e.Value)
		if err != nil || d < 0 || d >= maxExactBound {
			return "", false
		}
		return strconv.FormatInt(int64(d), 10), true
	case logql.LabelFilterValueBytes:
		number, unit, ok := splitBytesLiteral(e.Value)
		if !ok || len(unit) > 3 {
			return "", false
		}
		var lower [3]byte
		for i := 0; i < len(unit); i++ {
			c := unit[i]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			lower[i] = c
		}
		size, known := bytesUnitSize[string(lower[:len(unit)])]
		f, err := strconv.ParseFloat(number, 64)
		if !known || err != nil {
			return "", false
		}
		n := f * size
		if n != math.Trunc(n) || n >= maxExactBound {
			return "", false // a fractional byte count: Loki and VictoriaLogs round it their own ways
		}
		return strconv.FormatInt(int64(n), 10), true
	}
	return "", false
}

// numericEqualityFilter is the filter of a numeric equality on field (translated, and quoted where LogsQL needs
// it) for a literal numericEqualityBound accepted, outside a pipeline whose conversion errors the lowering marks: the
// entries whose value equals the bound as a number, or, for !=, the entries that have a value and whose value does
// not. A number or size literal in a pipeline whose errors the lowering marks is written in the guarded exact form
// (label_filter_numeric_guard.go). A duration literal keeps main's text (owner decision 2026-12-03: VictoriaLogs'
// duration parse is the floor, and the guard cost 15-54% more than main cold): the values Loki fails to convert are
// kept by an equality, unmarked outside a marked pipeline.
func numericEqualityFilter(field string, e *logql.LabelFilterExpr) logsql.FilterExpr {
	return numericEqualityFilterMode(field, e, e.Kind == logql.LabelFilterValueDuration)
}

func numericEqualityFilterMode(field string, e *logql.LabelFilterExpr, errors bool) logsql.FilterExpr {
	var conversionError logsql.FilterExpr
	if errors && e.Cmp != "!=" {
		conversionError = numericEqualityErrors(field, e)
	}
	return numericEqualityFilterWithError(field, e, conversionError)
}

func numericEqualityFilterWithError(field string, e *logql.LabelFilterExpr, conversionError logsql.FilterExpr) logsql.FilterExpr {
	bound, _ := numericEqualityBound(e)
	// The range pair VictoriaLogs reads, kept to the values Loki reads in the literal's kind, and the spellings of the
	// value in a unit VictoriaLogs does not read (label_filter_numeric_syntax.go).
	var equal logsql.FilterExpr = logsql.Group{Expr: logsql.AllOf{
		logsql.FieldFilter{Field: field, Op: logsql.FieldOpGTE, Value: bound},
		logsql.FieldFilter{Field: field, Op: logsql.FieldOpLTE, Value: bound},
		logsql.FieldFilter{Field: field, Op: logsql.FieldOpRegexp, Value: numericSyntaxPattern(e)},
	}}
	if spellings := exactSpellingsPattern(e); spellings != "" {
		equal = logsql.Group{Expr: logsql.AnyOf{equal, logsql.FieldFilter{Field: field, Op: logsql.FieldOpRegexp, Value: spellings}}}
	}
	if e.Cmp != "!=" {
		// A conversion failure is a retained line carrying LabelFilterErr in
		// Loki, including for equality (recorded numeric-equality oracle).
		if conversionError != nil {
			return logsql.Group{Expr: logsql.OrExpr{Left: equal, Right: conversionError}}
		}
		return equal
	}
	return logsql.Group{Expr: logsql.AllOf{
		logsql.FieldFilter{Field: field, Op: logsql.FieldOpAny},
		logsql.Exclude{Expr: equal},
	}}
}

// numericEqualityErrors selects non-empty values outside the literal kind's
// conversion grammar. Non-finite floats convert successfully, so they are
// excluded from the error branch even though they cannot equal a finite bound.
// Overflow and present-empty values need separate classification. It is main's
// unguarded classification, kept for a duration equality.
func numericEqualityErrors(field string, e *logql.LabelFilterExpr) logsql.FilterExpr {
	pattern := numericSyntaxPattern(e)
	if e.Kind == logql.LabelFilterValueNumber {
		pattern = numberErrorFreeSyntax
	}
	return logsql.AllOf{
		logsql.FieldFilter{Field: field, Op: logsql.FieldOpAny},
		logsql.Exclude{Expr: logsql.FieldFilter{Field: field, Op: logsql.FieldOpRegexp, Value: pattern}},
	}
}

// numericGeneratedErrorFilter reads the conversion predicates evaluated before
// this stage. Loki filters its generated error independently of a source
// __error__ key. The supported pipeline never rewrites these fields, so the
// predicates preserve stage order without overwriting any source label.
func numericGeneratedErrorFilter(e *logql.LabelFilterExpr, seen logsql.AnyOf, alreadyFailed bool) (logsql.FilterExpr, bool, bool) {
	matches := func(value string) bool {
		switch e.Cmp {
		case "=", "==":
			return value == e.Value
		case "!=":
			return value != e.Value
		case "=~", "!~":
			matched, _ := regexp.MatchString("^(?:"+e.Value+")$", value)
			return matched == (e.Cmp == "=~")
		}
		return false
	}
	clean, failed := matches(""), matches("LabelFilterErr")
	if alreadyFailed || len(seen) == 0 {
		if alreadyFailed && failed || !alreadyFailed && clean {
			return logsql.Wildcard{}, clean, failed
		}
		return logsql.Exclude{Expr: logsql.Wildcard{}}, clean, failed
	}
	switch {
	case clean && failed:
		return logsql.Wildcard{}, clean, failed
	case failed:
		return logsql.Group{Expr: seen}, clean, failed
	case clean:
		return logsql.Exclude{Expr: logsql.Group{Expr: seen}}, clean, failed
	default:
		return logsql.Exclude{Expr: logsql.Wildcard{}}, clean, failed
	}
}

func numericPipelineFiltersError(stages []logql.Stage) bool {
	for _, stage := range stages {
		if s, ok := stage.(*logql.LabelFilterStage); ok && s.Expr != nil && s.Expr.Name == "__error__" {
			return true
		}
	}
	return false
}

// parsedFieldLeaf is the filter of one leaf on a parsed key's field: the numeric comparison for a numeric
// equality, else the filter of a leaf without a parser (translate.LabelFilterLeaf).
func (lb *leafBuilder) parsedFieldLeaf(field string, e *logql.LabelFilterExpr) logsql.FilterExpr {
	if lb.numericErrorMode && isNumericComparison(e) && e.Kind != logql.LabelFilterValueDuration {
		// The guarded exact form (label_filter_numeric_guard.go): the guard's pipe goes in front of the stage.
		guard, classify, filter, failure := numericGuardedFilters(field, lb.numericFlag, e)
		lb.numericGuards = append(lb.numericGuards, guard)
		lb.numericClassifies = append(lb.numericClassifies, classify)
		lb.numericFields = append(lb.numericFields, field)
		lb.numericError = failure
		return filter
	}
	if isNumericEquality(e) {
		if lb.numericErrorMode {
			// A duration equality: main's unguarded classification (numericEqualityFilter).
			lb.numericError = numericEqualityErrors(field, e)
			return numericEqualityFilterWithError(field, e, lb.numericError)
		}
		return numericEqualityFilter(field, e)
	}
	f, _ := translate.LabelFilterLeaf(field, e.Cmp, e.Value, e.Kind == logql.LabelFilterValueIP, lb.caps) // the operator is known
	return f
}

// numericStagePipes are the pipes of the stage's guarded comparison: every guard, then every mark. A label read from
// one field has one of each. A label read from several fields (the key alternatives of a name with an underscore,
// which Loki's parsers sanitize a dot or a hyphen to) flags a row by any field's guard into the one flag, and marks a
// flagged row only by a field the row holds, so a field the row lacks is never read as a value Loki fails to convert.
func (lb *leafBuilder) numericStagePipes() []logsql.Pipe {
	out := make([]logsql.Pipe, 0, 2*len(lb.numericGuards))
	out = append(out, lb.numericGuards...)
	for k, classify := range lb.numericClassifies {
		if len(lb.numericClassifies) > 1 {
			classify.If = logsql.AllOf{logsql.Exclude{Expr: fieldFilter(lb.numericFields[k], logsql.FieldOpExact, "")}, classify.If}
		}
		out = append(out, classify)
	}
	return out
}

// NumericEqualityErrorPipeline is the shared boundary for native error-row
// classification and stored-row replay. Compound filters, extraction aliases,
// sanitized key alternatives and formatting retain their previous path until
// their error-side effects have their own recorded proof.
func NumericEqualityErrorPipeline(stages []logql.Stage) bool {
	return NumericEqualityErrorPrefix(stages).Holds(len(stages))
}

// numericErrorPipelineUnder is NumericEqualityErrorPipeline of a select whose series a sum adds up without
// __error_details__ (detailsSummedAway): there a drop of __error__ alone answers as a drop of both error labels.
func numericErrorPipelineUnder(stages []logql.Stage, detailsSummedAway bool) bool {
	return numericErrorPrefix(stages, detailsSummedAway).Holds(len(stages))
}

// SummedNumericFilter reports a plan whose root is a sum of errorDetailsSummedAway's shape over a log query whose
// numeric filters the lowering writes in the guarded form, with or without a drop of the error labels after them:
// VictoriaLogs' stats over the lowered text answer Loki's sum, the instant one included. After a drop every line Loki
// fails to convert is kept and counted in its group. Without one such a line is marked, and the conversion check of
// the stats read answers Loki's error on the instant read as on the range read. The sum is read under the rankings
// and label_replace calls at the root: an instant ranking hands the sum to the stats routes with the whole query.
func SummedNumericFilter(p *queryplan.Plan) bool {
	if p == nil {
		return false
	}
	root := p.Root
	for {
		switch n := root.(type) {
		case *queryplan.Rank:
			root = n.In
			continue
		case *queryplan.LabelReplace:
			root = n.In
			continue
		}
		break
	}
	va, ok := root.(*queryplan.VectorAgg)
	if !ok || !errorDetailsSummedAway(va) {
		return false
	}
	sel := va.In.(*queryplan.RangeAgg).In
	return sel != nil && len(sel.Stages) > 0 && numericErrorPipelineUnder(sel.Stages, true)
}

// errorDetailsSummedAway reports a sum, with no clause or a by clause without __error_details__, of an additive count
// (count_over_time, rate, bytes_over_time, bytes_rate) over a log query. Loki keeps __error_details__ on a series
// after a drop of __error__ alone, so the lines it fails to convert make series of their own; the sum adds those
// series into its groups as it adds the ones a drop of both labels leaves, so the answers are the same. A count, avg,
// min or max of the series, a without clause and the series themselves differ, and keep the earlier path
// (semantics/label-filter-numeric-error-label).
func errorDetailsSummedAway(va *queryplan.VectorAgg) bool {
	ra, ok := va.In.(*queryplan.RangeAgg)
	if !ok || va.Op != logql.VectorSum || ra.By != nil {
		return false
	}
	switch ra.Op {
	case logql.RangeCountOverTime, logql.RangeRate, logql.RangeBytesOverTime, logql.RangeBytesRate:
	default:
		return false
	}
	if va.By == nil {
		return true
	}
	if va.By.Without {
		return false
	}
	for _, l := range va.By.Labels {
		if l == "__error_details__" {
			return false
		}
	}
	return true
}

// NumericEqualityPrefixes answers NumericEqualityErrorPipeline for every
// prefix of one pipeline (NumericEqualityErrorPrefix).
type NumericEqualityPrefixes struct {
	// accepted is the number of leading stages the walk accepts: the index of
	// the first stage that rules out every prefix holding it, or the
	// pipeline's length.
	accepted int
	// first is the index of the first numeric equality filter, or the
	// pipeline's length when there is none.
	first int
}

// Holds reports NumericEqualityErrorPipeline(stages[:n]) for the stages the
// prefixes come from: the prefix holds no ruled-out stage and holds a numeric
// equality filter.
func (p NumericEqualityPrefixes) Holds(n int) bool {
	return n <= p.accepted && p.first < n
}

// NumericEqualityErrorPrefix walks stages once and answers
// NumericEqualityErrorPipeline for each of their prefixes: a stage is judged
// only from the stages before it, so the walk of a prefix is the start of the
// walk of the whole pipeline. A caller that needs the answer for many
// prefixes (one per label filter stage) reads them all from this one walk.
func NumericEqualityErrorPrefix(stages []logql.Stage) NumericEqualityPrefixes {
	return numericErrorPrefix(stages, false)
}

// numericErrorPrefix is NumericEqualityErrorPrefix; detailsSummedAway reads a drop of __error__ alone as a drop of both
// error labels (numericErrorPipelineUnder).
func numericErrorPrefix(stages []logql.Stage, detailsSummedAway bool) NumericEqualityPrefixes {
	out := NumericEqualityPrefixes{accepted: len(stages), first: len(stages)}
	parsers, numeric := 0, false
	for i, stage := range stages {
		out.accepted = i
		switch s := stage.(type) {
		case *logql.ParserStage:
			parsers++
			if parsers != 1 || (s.Type != logql.ParserJSON && s.Type != logql.ParserLogfmt) || s.Param != "" || len(s.Fields) != 0 {
				return out
			}
		case *logql.LabelFilterStage:
			e := s.Expr
			if e == nil || !e.IsLeaf() {
				return out
			}
			if isNumericComparison(e) {
				if parsers == 0 || !numericErrorLeaf(e) {
					return out
				}
				if !numeric {
					out.first = i
				}
				numeric = true
			} else if e.Kind != logql.LabelFilterValueString || e.Name == "__error_details__" || (e.Name == "__error__" && !numeric) {
				return out
			}
		case *logql.LineFilterStage:
		case *logql.DropStage:
			// A drop of both error labels after the comparison: Loki keeps a line
			// it fails to convert, without the mark, so the guarded form keeps it and the drop takes the mark off. A drop of
			// __error__ alone leaves Loki's __error_details__ on the series (recorded), so it keeps the earlier path, unless a
			// sum adds the series up without that label (errorDetailsSummedAway).
			if !numeric || !dropTakesTheMark(s, detailsSummedAway) {
				return out
			}
		default:
			return out
		}
	}
	out.accepted = len(stages)
	return out
}

// numericErrorLeaf reports a numeric comparison after a parser whose conversion errors the lowering marks: a number or
// size comparison on a label name of letters, digits and inner underscores, or a duration equality on a plain name
// (owner decision 2026-12-03: a duration keeps main's scope, and an ordering on one is main's unmarked comparison),
// with a literal numericEqualityBound reads.
func numericErrorLeaf(e *logql.LabelFilterExpr) bool {
	if e.Kind == logql.LabelFilterValueDuration {
		if !isNumericEquality(e) || strings.ContainsAny(e.Name, "_.-") || !plainKey(e.Name) {
			return false
		}
	} else if strings.ContainsAny(e.Name, ".-") || strings.HasPrefix(e.Name, "_") || strings.HasSuffix(e.Name, "_extracted") || !plainKey(e.Name) {
		return false
	}
	_, ok := numericEqualityBound(e)
	return ok
}

// leafFilter is the filter of a leaf on one field after a parser: the numeric comparison of a numeric equality after a
// json or logfmt parser, else labelFilterLeaf's (a regexp or pattern parser's labels are text, written as the
// translator writes them).
func (lb *leafBuilder) leafFilter(e *logql.LabelFilterExpr, labelFn func(string) string) logsql.FilterExpr {
	if lb.keyParsed {
		return lb.parsedLabelLeaf(e, labelFn)
	}
	return labelFilterLeaf(e, labelFn, lb.caps)
}

// parsedLabelLeaf is labelFilterLeaf for a leaf after a json or logfmt parser: the label named like the selector
// names it, and the numeric comparison for a numeric equality.
func (lb *leafBuilder) parsedLabelLeaf(e *logql.LabelFilterExpr, labelFn func(string) string) logsql.FilterExpr {
	if !isNumericEquality(e) && (!lb.numericErrorMode || !isNumericComparison(e)) {
		return labelFilterLeaf(e, labelFn, lb.caps)
	}
	label := translate.SanitizeFieldIdentifier(e.Name)
	if labelFn != nil {
		label = translate.SanitizeFieldIdentifier(labelFn(label))
	}
	// A dot or a hyphen, a keyword, or a rune VictoriaLogs does not join into a word: quoted.
	return lb.parsedFieldLeaf(logsql.QuoteFieldName(label), e)
}

// WritesNumericEquality reports a plan with a numeric, duration or bytes equality label filter after a json or
// logfmt parser that the lowering writes as a numeric comparison, or with any numeric comparison (an ordering too)
// in a pipeline whose conversion errors the lowering marks (NumericEqualityErrorPipeline), which it writes in the
// guarded exact form (label_filter_numeric_guard.go). The string translator writes the exact text of an equality's
// literal, which VictoriaLogs compares as text, and drops the values Loki fails to convert, so the shadows do not
// hold the lowering to its text there (semantics/label-filter-numeric-equality,
// semantics/label-filter-numeric-error-label).
func WritesNumericEquality(p *queryplan.Plan) bool {
	return writesNumericEquality(p.Root)
}

func writesNumericEquality(n queryplan.Node) bool {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		return selectWritesNumericEquality(n, false)
	case *queryplan.RangeAgg:
		return n.In != nil && selectWritesNumericEquality(n.In, false)
	case *queryplan.VectorAgg:
		if ra, ok := n.In.(*queryplan.RangeAgg); ok && ra.In != nil && errorDetailsSummedAway(n) {
			return selectWritesNumericEquality(ra.In, true)
		}
		return writesNumericEquality(n.In)
	case *queryplan.Rank:
		return writesNumericEquality(n.In)
	case *queryplan.LabelReplace:
		return writesNumericEquality(n.In)
	case *queryplan.BinOp:
		return writesNumericEquality(n.L) || writesNumericEquality(n.R)
	}
	return false
}

func selectWritesNumericEquality(sel *queryplan.LogSelect, detailsSummedAway bool) bool {
	if numericErrorPipelineUnwrapped(sel.Stages, detailsSummedAway) {
		return true // every numeric comparison of the pipeline has a bound the lowering writes
	}
	keyParsed := false
	for _, st := range sel.Stages {
		switch st := st.(type) {
		case *queryplan.Parse:
			keyParsed = keyParsed || st.Type == logql.ParserJSON || st.Type == logql.ParserLogfmt
		case *queryplan.LabelFilter:
			if keyParsed && st.Expr != nil && exprWritesNumericEquality(st.Expr) {
				return true
			}
		}
	}
	return false
}

// WritesKeptUnpack reports a plan with a sum whose log query's unpack keeps the stored fields (sumKeepsStoredFields),
// at the root or under a ranking, label_replace or a binary operation: its answer cached before the unpack changed must
// not be served.
func WritesKeptUnpack(p *queryplan.Plan) bool {
	return p != nil && holdsKeepingSum(p.Root)
}

func holdsKeepingSum(n queryplan.Node) bool {
	switch n := n.(type) {
	case *queryplan.VectorAgg:
		return sumKeepsStoredFields(n) || holdsKeepingSum(n.In)
	case *queryplan.Rank:
		return holdsKeepingSum(n.In)
	case *queryplan.LabelReplace:
		return holdsKeepingSum(n.In)
	case *queryplan.BinOp:
		return holdsKeepingSum(n.L) || holdsKeepingSum(n.R)
	}
	return false
}

// numericErrorPipelineUnwrapped is NumericEqualityErrorPipeline of the stages without their unwrap stage, as the
// lowering reads them (stripUnwrap).
func numericErrorPipelineUnwrapped(stages []logql.Stage, detailsSummedAway bool) bool {
	for i, st := range stages {
		if _, ok := st.(*queryplan.Unwrap); ok {
			var buf [16]logql.Stage
			return numericErrorPipelineUnder(append(append(buf[:0], stages[:i]...), stages[i+1:]...), detailsSummedAway)
		}
	}
	return numericErrorPipelineUnder(stages, detailsSummedAway)
}

func exprWritesNumericEquality(e *logql.LabelFilterExpr) bool {
	if !e.IsLeaf() {
		return exprWritesNumericEquality(e.Left) || exprWritesNumericEquality(e.Right)
	}
	if !isNumericEquality(e) {
		return false
	}
	_, ok := numericEqualityBound(e)
	return ok
}

// dropTakesTheMark reports a drop after a numeric comparison that answers as Loki's for the guarded form: both error
// labels, or __error__ alone under a sum that adds up the series of __error_details__ (errorDetailsSummedAway).
func dropTakesTheMark(d *logql.DropStage, detailsSummedAway bool) bool {
	if dropsBothErrorLabels(d) {
		return true
	}
	return detailsSummedAway && dropsErrorLabel(d)
}

// dropsErrorLabel reports whether a drop stage removes __error__ by name, with or without __error_details__, and
// nothing else.
func dropsErrorLabel(d *logql.DropStage) bool {
	return dropsOnlyErrorLabels(d) && slices.Contains(d.Labels, "__error__")
}

// dropsBothErrorLabels reports whether a drop stage removes __error__ and __error_details__ by name and nothing else.
func dropsBothErrorLabels(d *logql.DropStage) bool {
	if !dropsOnlyErrorLabels(d) {
		return false
	}
	var errLabel, details bool
	for _, l := range d.Labels {
		errLabel = errLabel || l == "__error__"
		details = details || l == "__error_details__"
	}
	return errLabel && details
}
