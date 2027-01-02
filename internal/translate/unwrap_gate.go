package translate

import (
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// Unwrap sample validity (Loki v3.7.7; registry semantics/unwrap-sample-validity): a line whose unwrapped label is absent
// or empty makes no sample, and a value its conversion rejects makes a sample
// marked __error__="SampleExtractionErr". VictoriaLogs' stats functions parse
// values leniently (a unit such as "86282s" or "1KiB" becomes a number, min and
// max compare strings, a group without a value answers "" or NaN), so every stats
// pipe over an unwrapped label first keeps the rows whose value converts in
// Loki's own syntax, with the value converted into UnwrapValueAlias by the math
// pipe (which parses each row the same way whatever the other rows hold):
//
//   - plain: strconv.ParseFloat's decimal syntax;
//   - duration(): time.ParseDuration's syntax, in seconds;
//   - bytes(): humanize.ParseBytes's syntax (case-insensitive SI and IEC units,
//     an optional space, commas in the number), in bytes.
//
// The filter is one regular-expression test of the field per row.

const (
	// UnwrapValueAlias is the field holding the converted unwrapped value.
	UnwrapValueAlias = "__lvp_v"
	// UnwrapNumberPattern is the syntax of strconv.ParseFloat: decimal floats (digits
	// with underscores between them, an optional point, an optional sign, an
	// exponent whose digits may carry underscores) and hexadecimal floats (0x, hex
	// digits with an optional point and underscores, the mandatory p exponent), plus
	// the case-insensitive inf and infinity words. The expression is
	// syntactic: a value ParseFloat reports as out of range (1e309, 1000e307, 0x1p2000)
	// matches it and is dropped by the range filter after the math pipe, which
	// VictoriaLogs answers NaN for. The math pipe does not read "infinity", so
	// UnwrapGateFor spells it inf. Left out (registered in
	// semantics/unwrap-gate-parsefloat-divergences): nan.
	UnwrapNumberPattern = `^[+-]?(?:` + unwrapDecimalFloat + `|` + unwrapHexFloat + `)$|^[+-]?(?i:inf(?:inity)?)$`
	// UnwrapInfinityPattern is the word the math pipe does not read; the counting
	// gate classifies it, on the rows the rest of the grammar refused.
	UnwrapInfinityPattern = `^[+-]?(?i:infinity)$`
	unwrapFiniteNumber    = `^[+-]?(?:` + unwrapDecimalFloat + `|` + unwrapHexFloat + `)$|^[+-]?(?i:inf)$`
	unwrapDecimalFloat    = `(?:[0-9]+(?:_[0-9]+)*(?:[.](?:[0-9]+(?:_[0-9]+)*)?)?|[.][0-9]+(?:_[0-9]+)*)(?:[eE][+-]?[0-9]+(?:_[0-9]+)*)?`
	unwrapHexFloat        = `0[xX](?:_?[0-9a-fA-F]+(?:_[0-9a-fA-F]+)*(?:[.](?:[0-9a-fA-F]+(?:_[0-9a-fA-F]+)*)?)?|[.][0-9a-fA-F]+(?:_[0-9a-fA-F]+)*)[pP][+-]?[0-9]+(?:_[0-9]+)*`
	// UnwrapDurationPattern is time.ParseDuration's syntax: a sign, then "0" or
	// terms of a number and one of ns, us, µs (U+00B5 and U+03BC), ms, s, m, h. A
	// duration beyond int64 nanoseconds (2562048h) matches it and is dropped by the
	// range filter after the math pipe (VictoriaLogs saturates it).
	UnwrapDurationPattern = `^[+-]?(?:0|(?:(?:[0-9]+(?:[.][0-9]*)?|[.][0-9]+)(?:ns|us|µs|μs|ms|s|m|h))+)$`
	// UnwrapBytesPattern is humanize.ParseBytes's syntax: a number whose digit run
	// may hold commas anywhere (humanize drops them all; a leading one and one after
	// the point included) and one point, any Unicode space (strings.TrimSpace) around
	// an optional SI or IEC unit (k m g t p e, with i, and an optional b; compared
	// after strings.ToLower, so the Kelvin sign reads as k and U+0130 as i). A size
	// of 2^64 bytes or more matches it and is dropped by the range filter.
	UnwrapBytesPattern = `^,*(?:[0-9][0-9,]*(?:[.][0-9,]*)?|[.][,]*[0-9][0-9,]*)` + unwrapSpace + `*(?i:(?:[kmgtpe][iİ]?)?b?)` + unwrapSpace + `*$`
	// unwrapSpace is unicode.IsSpace: ASCII white space including the vertical
	// tab, U+0085 and every Unicode separator (RE2's \s is only ASCII, without \v).
	unwrapSpaceClass = `\t-\r\x{85}\p{Z}`
	unwrapSpace      = `[` + unwrapSpaceClass + `]`
)

// unwrapDurationLimit is the saturation value of VictoriaLogs' duration reading in
// seconds: int64 nanoseconds, where time.ParseDuration reports an overflow. The
// shortest decimal that reads back as the same float64 (written without an
// exponent) is the filter threshold.
var unwrapDurationLimit = strconv.FormatFloat(float64(math.MaxInt64)/1e9, 'f', -1, 64)

// UnwrapInRange returns the LogsQL filter a converted value (UnwrapValueAlias) of
// the unwrap conversion conv ("" a plain number, "duration" or "bytes") satisfies
// when Loki makes a sample of it. A value whose conversion overflows has no
// sample (ParseFloat's range error, ParseDuration's invalid duration,
// ParseBytes's "too large"):
//
//   - plain: the math pipe reads a number with ParseFloat and answers NaN when it
//     fails, and a range filter compares NaN false; +Inf and -Inf (inf) pass.
//   - duration: VictoriaLogs saturates at int64 nanoseconds, the largest duration
//     (and the smallest) Go converts, so a saturated value is dropped; the
//     durations within the float64 resolution of the limit (about one
//     microsecond at 292 years) cannot be told from an overflow.
//   - bytes: the size is a float64 product floored as humanize does, and
//     ParseBytes fails from 2^64 (float64(math.MaxUint64)) up.
func UnwrapInRange(conv string) string {
	switch conv {
	case "duration":
		return UnwrapValueAlias + ":>-" + unwrapDurationLimit + " " + UnwrapValueAlias + ":<" + unwrapDurationLimit
	case "bytes":
		return UnwrapValueAlias + ":<18446744073709551616"
	}
	return UnwrapValueAlias + ":<=inf"
}

// UnwrapPattern returns the expression the gate of the unwrap conversion conv
// ("" a plain number, "duration" or "bytes") keeps a row by.
func UnwrapPattern(conv string) string {
	switch conv {
	case "duration":
		return UnwrapDurationPattern
	case "bytes":
		return UnwrapBytesPattern
	}
	return UnwrapNumberPattern
}

// UnwrapGate returns the pipes that select the rows of an unwrapped field that
// make a sample and convert the value into UnwrapValueAlias. The field is quoted:
// the math pipe reads a bare name such as max, abs or rand as a function, and
// stops a bare name at a minus or a slash.
func UnwrapGate(field string) string { return UnwrapGateFor(field, "") }

// UnwrapPatternWithoutInfinity is UnwrapPattern without the word infinity, which
// the counting gate classifies apart (UnwrapInfinityPattern).
func UnwrapPatternWithoutInfinity(conv string) string {
	if conv == "" {
		return unwrapFiniteNumber
	}
	return UnwrapPattern(conv)
}

// UnwrapPlainConvert returns the pipes that convert a plain unwrapped value into
// UnwrapValueAlias. The math pipe does not read "infinity" (it reads inf): the
// word is shortened on a copy, for the rows infinityIf selects. It adds 0: Loki
// reads an unwrapped negative zero as +0, and in float64 -0 + 0 is +0, so every
// aggregation and a product computed after it (`* -1`) start from Loki's zero.
func UnwrapPlainConvert(field, infinityIf string) string {
	return " | copy " + strconv.Quote(field) + " as __lvp_n" +
		" | replace_regexp if (" + infinityIf + `) ("(?i)inity$","") at __lvp_n` +
		" | math __lvp_n + 0 as " + UnwrapValueAlias
}

// UnwrapFilterPipe is what the range filter of the gate (UnwrapInRange) follows.
const UnwrapFilterPipe = " | filter "

// UnwrapRejectedField is the flag the counting form of the gate (the proxy's unwrap conversion check) writes on each
// row it passes: 0 a value that makes a sample, 1 a value the conversion rejects, 2 nan, 3 infinity. The gate as
// written here writes none: it drops the rejected rows.
const UnwrapRejectedField = "__lvp_bad"

// UnwrapRejectedOnlyPipe follows the gate of a query with a label filter after the unwrap that keeps only the
// samples Loki marks __error__="SampleExtractionErr" (`__error__="SampleExtractionErr"`, `__error__!=""`): every
// sample that converts is dropped. It keeps the rows the counting form flags as rejected, so the gate as written
// here, which drops them, leaves no row (Loki's empty answer when no value fails) and the counting form leaves the
// rows whose value fails the query.
const UnwrapRejectedOnlyPipe = " | filter " + UnwrapRejectedField + `:="1"`

// UnwrapGateFor is UnwrapGate for the unwrap conversion conv: "" (a plain
// number), "duration" or "bytes".
func UnwrapGateFor(field, conv string) string {
	match, convert := UnwrapGateParts(field, conv)
	return match + convert + UnwrapFilterPipe + UnwrapInRange(conv)
}

// UnwrapGateForStored is UnwrapGateFor for a field the pipes before the gate leave as stored
// (UnwrapFieldIsText false): the gate classifies a text copy of the value (UnwrapStringify), since VictoriaLogs
// may hold the stored column as integers.
func UnwrapGateForStored(field, conv string) string {
	match, convert := UnwrapGatePartsStored(field, conv)
	return match + convert + UnwrapFilterPipe + UnwrapInRange(conv)
}

// UnwrapGateForBase is the gate for field appended to base: UnwrapGateFor when the pipes of base leave the field
// as text, UnwrapGateForStored otherwise.
func UnwrapGateForBase(base, field, conv string) string {
	return UnwrapGateForForm(field, conv, !UnwrapFieldIsText(base, field))
}

// UnwrapGatePartsForBase is UnwrapGateParts or UnwrapGatePartsStored as UnwrapGateForBase chooses.
func UnwrapGatePartsForBase(base, field, conv string) (match, convert string) {
	return unwrapGateParts(field, conv, !UnwrapFieldIsText(base, field))
}

// The format and extract pipes UnwrapFieldIsText reads; it reads the unpack pipes (`| unpack_json` or
// `| unpack_logfmt` followed by a word boundary, up to the next pipe) with a scan that allocates nothing, and runs
// these regexps only on a base that holds such a pipe.
var (
	unwrapTextFormatRE  = regexp.MustCompile(`^\| format (?:if \((?:[^()"]|"(?:[^"\\]|\\.)*"|\([^()]*\))*\) )?"(?:[^"\\]|\\.)*" as ("(?:[^"\\]|\\.)*"|[^ |"]+)`)
	unwrapTextExtractRE = regexp.MustCompile(`^\| extract(?:_regexp)? (?:if \((?:[^()"]|"(?:[^"\\]|\\.)*"|\([^()]*\))*\) )?("(?:[^"\\]|\\.)*")`)
)

// UnwrapFieldIsText reports whether the pipes of base, the LogsQL a gate for field follows, leave the field's
// value as text, so that the regular expressions of the gate read it. VictoriaLogs keeps a block whose values are
// all whole numbers as an integer column, and a regular expression in a pipe's if condition or in a filter pipe
// that is not the first pipe matches no row of such a column; a copy or a rename keeps the column, an extract
// of other fields leaves it, and so does a filter. An unpack_json or unpack_logfmt pipe rewrites every column
// of the block as text, a format template writes text, and an extract naming the field writes its text
// (measured on v1.49.0, v1.54.0 and v1.56.0, semantics/unwrap-stored-integer-field-gate). Anything else, a bare stored
// field above all, needs the text copy of UnwrapStringify.
func UnwrapFieldIsText(base, field string) bool {
	if !strings.Contains(base, "| unpack_") && !strings.Contains(base, "| format") && !strings.Contains(base, "| extract") {
		return false
	}
	// Only inspect real stages. A filter, template or regexp can contain the
	// same text as a parser, including a literal pipe.
	i := FirstTopLevelPipe(base)
	for i >= 0 {
		base = base[i:]
		i = FirstTopLevelPipe(base[1:])
		if i < 0 {
			return unwrapPipeWritesText(base, field)
		}
		i++ // The search skipped the leading pipe.
		if unwrapPipeWritesText(base[:i], field) {
			return true
		}
	}
	return false
}

func unwrapPipeWritesText(pipe, field string) bool {
	switch {
	case strings.HasPrefix(pipe, "| unpack_"):
		// The detected_level chain unpacks into scratch prefixes. The
		// planner's own parser prefix (__lvp_p_) still counts.
		for _, name := range []string{"| unpack_json", "| unpack_logfmt"} {
			if args, ok := strings.CutPrefix(pipe, name); ok && (args == "" || !isWordByte(args[0])) {
				return !strings.Contains(args, `result_prefix "__j_"`) && !strings.Contains(args, `result_prefix "__l_"`)
			}
		}
	case strings.HasPrefix(pipe, "| format "):
		if m := unwrapTextFormatRE.FindStringSubmatch(pipe); m != nil {
			if name, err := strconv.Unquote(m[1]); err == nil {
				return name == field
			}
			return m[1] == field
		}
	case strings.HasPrefix(pipe, "| extract"):
		if m := unwrapTextExtractRE.FindStringSubmatch(pipe); m != nil {
			pat, err := strconv.Unquote(m[1])
			if err != nil {
				return false
			}
			if strings.HasPrefix(pipe, "| extract_regexp ") {
				return slices.Contains(SharedRegexpCaptureNames(pat), field)
			}
			return strings.Contains(pat, "<"+field+">")
		}
	}
	return false
}

// UnwrapGateParts returns the pipes of the gate of UnwrapGateFor in two pieces:
// the filter that keeps the values whose syntax converts, and the pipes that
// convert the value into UnwrapValueAlias. The gate ends with the range filter
// (UnwrapInRange) that drops the values whose conversion overflows.
func UnwrapGateParts(field, conv string) (match, convert string) {
	return unwrapGateParts(field, conv, false)
}

// UnwrapGatePartsStored is UnwrapGateParts for a stored field (UnwrapGateForStored).
func UnwrapGatePartsStored(field, conv string) (match, convert string) {
	return unwrapGateParts(field, conv, true)
}

// UnwrapGateClassField is the field the gate's regular expressions read: the text copy of a stringified gate,
// the field itself otherwise.
func UnwrapGateClassField(field string, stringify bool) string {
	if stringify {
		return UnwrapStringField
	}
	return field
}

// The regexps of the two conversion conditions that read a character outside [0-9.]: a duration holding an integer
// written with a leading zero, and a size that is more than a number. Written with logsql.NotInAtEdge, as [^0-9.] costs
// VictoriaLogs milliseconds of query parse in an if condition (quality/unwrap-gate-regexp-parse-cost).
var (
	UnwrapLeadingZeroRegexp = `(^|` + logsql.NotInAtEdge(`0-9.`) + `)0[0-9]`
	UnwrapNotANumberRegexp  = logsql.NotInAtEdge(`0-9.`)

	unwrapLeadingZeroQuoted = strconv.Quote(UnwrapLeadingZeroRegexp)
	unwrapNotANumberQuoted  = strconv.Quote(UnwrapNotANumberRegexp)
)

func unwrapGateParts(field, conv string, stringify bool) (match, convert string) {
	q := strconv.Quote(field)
	// With stringify the value is classified on a text copy: VictoriaLogs keeps a block whose values are all
	// whole numbers as an integer column, and a regular expression in a pipe's if condition or filter over such
	// a column (and over a copy of it) matches no row, while a format template renders it as text
	// (semantics/unwrap-stored-integer-field-gate). UnwrapFieldIsText says when the copy can be left out.
	pattern := strconv.Quote(UnwrapPattern(conv))
	switch {
	case !stringify:
		match = " | filter " + q + ":~" + pattern
	case len(q) == len(field)+2:
		// Nothing in the name needs an escape (a LogQL label name never does): one concatenation, no more
		// allocations than the text form.
		match = ` | format "<` + field + `>" as ` + UnwrapStringField + ` | filter "` + UnwrapStringField + `":~` + pattern
	default:
		match = UnwrapStringify(field) + ` | filter "` + UnwrapStringField + `":~` + pattern
	}
	switch conv {
	case "duration":
		return match, " | copy " + q + " as __lvp_d" +
			// time.ParseDuration reads a leading plus, "us", the Greek mu, a leading point
			// (".5s"), a trailing one ("5.s") and zeros before an integer ("01m"); the math
			// pipe reads none of them.
			` | replace_regexp if (__lvp_d:~` + unwrapLeadingZeroQuoted + `) ("(^|[^0-9.])0+([0-9])","${1}${2}") at __lvp_d` +
			` | replace_regexp if (__lvp_d:~"^[+]") ("^[+]","") at __lvp_d` +
			` | replace_regexp if (__lvp_d:~"us|μ") ("([0-9.])(?:us|μs)","${1}µs") at __lvp_d` +
			` | replace_regexp if (__lvp_d:~"[.]") ("(^|[^0-9])[.]([0-9])","${1}0.${2}") at __lvp_d` +
			` | replace_regexp if (__lvp_d:~"[.]") ("([0-9])[.]([^0-9])","${1}${2}") at __lvp_d` +
			" | math __lvp_d/1000000000 as " + UnwrapValueAlias
	case "bytes":
		// The number and the unit are read apart: the unit's prefix letter is a power
		// of 1000, or of 1024 with an i, and the product is floored as ParseBytes does.
		// Commas and spaces are dropped first (ParseBytes drops the commas of the number
		// and trims the spaces around the unit).
		return match, " | copy " + q + " as __lvp_n" +
			" | replace_regexp if (__lvp_n:~" + strconv.Quote("[,"+unwrapSpaceClass+"]") + ") (" + strconv.Quote("[,"+unwrapSpaceClass+"]") + `,"") at __lvp_n` +
			` | extract_regexp if (__lvp_n:~` + unwrapNotANumberQuoted + `) "^(?P<__lvp_q>[0-9.]*)(?i:(?P<__lvp_p>[kmgtpe]?)(?P<__lvp_i>[iİ]?)b?)$" from __lvp_n` +
			` | format if (__lvp_q:*) "<__lvp_q>" as __lvp_n` +
			` | format "0" as __lvp_e` +
			` | format if (__lvp_p:~"(?i)^k$") "1" as __lvp_e` +
			` | format if (__lvp_p:~"(?i)^m$") "2" as __lvp_e` +
			` | format if (__lvp_p:~"(?i)^g$") "3" as __lvp_e` +
			` | format if (__lvp_p:~"(?i)^t$") "4" as __lvp_e` +
			` | format if (__lvp_p:~"(?i)^p$") "5" as __lvp_e` +
			` | format if (__lvp_p:~"(?i)^e$") "6" as __lvp_e` +
			` | format "1000" as __lvp_b` +
			` | format if (__lvp_i:*) "1024" as __lvp_b` +
			" | math floor(__lvp_n * (__lvp_b ^ __lvp_e)) as " + UnwrapValueAlias
	}
	// The case-insensitive phrase filter selects the word without a regular expression
	// per row; the rows that hold none (a block of numbers) pass through untouched.
	return match, UnwrapPlainConvert(field, "__lvp_n:i(infinity)")
}

// UnwrapStringField holds the text copy of the unwrapped field the gate classifies.
const UnwrapStringField = "__lvp_s"

// isWordByte reports whether c continues a word (the regexp's \b does not fall after it).
func isWordByte(c byte) bool {
	return c == '_' || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// UnwrapStringify is the pipe that renders field as text into UnwrapStringField.
func UnwrapStringify(field string) string {
	return " | format " + strconv.Quote("<"+field+">") + " as " + UnwrapStringField
}

// unwrapGateMarkerRE reads the field of the pipe that starts a gate: the format pipe of a stringified gate
// (group 1) or the filter of a text gate (group 2).
var unwrapGateMarkerRE = regexp.MustCompile(`^(?: \| format ("(?:[^"\\]|\\.)*") as ` + UnwrapStringField + ` \| filter "` + UnwrapStringField + `"| \| filter ("(?:[^"\\]|\\.)*")):~`)

// UnwrapGateMarker reads the field and form of the gate that starts tail, or ok false.
func UnwrapGateMarker(tail string) (field string, stringify, ok bool) {
	m := unwrapGateMarkerRE.FindStringSubmatch(tail)
	if m == nil {
		return "", false, false
	}
	if m[1] != "" {
		field, ok = UnwrapFieldOfStringify(m[1])
		return field, true, ok
	}
	field, err := strconv.Unquote(m[2])
	return field, false, err == nil
}

// UnwrapGateForForm is UnwrapGateForStored or UnwrapGateFor by form.
func UnwrapGateForForm(field, conv string, stringify bool) string {
	if stringify {
		return UnwrapGateForStored(field, conv)
	}
	return UnwrapGateFor(field, conv)
}

// UnwrapFieldOfStringify reads the field of a quoted UnwrapStringify template ("<field>").
func UnwrapFieldOfStringify(quoted string) (string, bool) {
	t, err := strconv.Unquote(quoted)
	if err != nil || len(t) < 2 || t[0] != '<' || t[len(t)-1] != '>' {
		return "", false
	}
	return t[1 : len(t)-1], true
}

// SplitUnwrapGate splits a translated query that ends with an unwrap gate
// (UnwrapGateFor, any conversion) into the query before it and the unwrapped
// field. ok is false for a query without the gate.
func SplitUnwrapGate(query string) (base, field string, ok bool) {
	base, field, _, ok = SplitUnwrapGateForm(query)
	return base, field, ok
}

// SplitUnwrapGateForm is SplitUnwrapGate that also reports the gate's form (stringified or text).
func SplitUnwrapGateForm(query string) (base, field string, stringify, ok bool) {
	for _, start := range []string{` | format "<`, ` | filter "`} {
		if b, f, s, ok := splitUnwrapGateAt(query, strings.LastIndex(query, start)); ok {
			return b, f, s, true
		}
	}
	return query, "", false, false
}

func splitUnwrapGateAt(query string, idx int) (base, field string, stringify, ok bool) {
	if idx < 0 {
		return query, "", false, false
	}
	tail := query[idx:]
	// A gate ends with its conversion's range filter: a query that ends otherwise (pipes after the gate) is told
	// apart before any gate is written.
	ends := false
	for _, g := range unwrapGateEnds {
		ends = ends || endsWithGate(tail, g.end)
	}
	if !ends {
		return query, "", false, false
	}
	field, stringify, ok = UnwrapGateMarker(tail)
	if !ok {
		return query, "", false, false
	}
	for _, g := range unwrapGateEnds {
		if endsWithGate(tail, g.end) && tail == UnwrapGateForForm(field, g.conv, stringify) {
			return query[:idx], field, stringify, true
		}
	}
	return query, "", false, false
}

// endsWithGate reports a tail that ends with a gate's range filter end.
func endsWithGate(tail, end string) bool {
	return len(tail) >= len(end) && tail[len(tail)-len(end):] == end
}

// unwrapGateEnds are the unwrap conversions and the range filter that ends the gate of each (UnwrapGateFor).
var unwrapGateEnds = [...]struct{ conv, end string }{
	{"", UnwrapFilterPipe + UnwrapInRange("")},
	{"duration", UnwrapFilterPipe + UnwrapInRange("duration")},
	{"bytes", UnwrapFilterPipe + UnwrapInRange("bytes")},
}

// UnwrapConversion is an unwrap conversion function: its call as written up to and including the opening
// parenthesis, and the conversion it selects.
type UnwrapConversion struct{ Call, Conv string }

// UnwrapConversions are the unwrap conversion functions and the conversion each
// selects. Loki converts duration_seconds() as duration()
// (registry semantics/unwrap-duration-seconds).
var UnwrapConversions = []UnwrapConversion{
	{Call: "duration_seconds(", Conv: "duration"},
	{Call: "duration(", Conv: "duration"},
	{Call: "bytes(", Conv: "bytes"},
}

// UnwrapConv returns the conversion ("duration" or "bytes") of the unwrap
// function converter (a LogQL parser's UnwrapStage.Converter): duration_seconds
// is converted as duration; any other function is returned unchanged.
func UnwrapConv(converter string) string {
	for _, c := range UnwrapConversions {
		if converter+"(" == c.Call {
			return c.Conv
		}
	}
	return converter
}

// UnwrapStreamLabelDrop is the pipe that removes the unwrapped label from the stream text of the rows, wherever the
// label stands in it (`{l="v",`, `,l="v"` or alone), written ahead of the unwrap gate of a log query with no parser:
// Loki's series of such an unwrap are the stream less the unwrapped label, so streams that differ only in it are one
// series, which the stats that group by the stream then merge in VictoriaLogs. One alternation pipe: it costs a
// regexp pass over the rows' stream text, and the answer shrinks to the merged series. A row whose stream lacks the
// label is left as it is (semantics/unwrap-stream-label-dropped-from-series).
func UnwrapStreamLabelDrop(label string) string {
	if v, ok := streamLabelDropMemo.Load(label); ok {
		return v.(string)
	}
	text := writeStreamLabelDrop(label)
	if streamLabelDropMemoCount.Add(1) <= maxStreamLabelDropMemo {
		streamLabelDropMemo.Store(label, text)
	}
	return text
}

// The pipes written so far, by label: the labels a deployment unwraps are few, and the memo is bounded against a
// client that names many.
var (
	streamLabelDropMemo      sync.Map
	streamLabelDropMemoCount atomic.Int64
)

const maxStreamLabelDropMemo = 1024

func writeStreamLabelDrop(label string) string {
	const value = `"(?:[^"\\]|\\.)*"`
	name := quoteRegexpName(label)
	return logsql.PipeReplaceRegexp{
		Field:       "_stream",
		Regex:       `(?:(\{)` + name + `=` + value + `,?|,` + name + `=` + value + `)`,
		Replacement: "$1",
	}.String()
}

// UnwrapStreamLabelDropMarker is the start of every UnwrapStreamLabelDrop pipe.
const UnwrapStreamLabelDropMarker = "| replace_regexp (`(?:(\\{)"

// quoteRegexpName is the label name written as a regexp literal: every character the syntax reads is escaped.
func quoteRegexpName(name string) string {
	const meta = `\.+*?()|[]{}^$`
	b := make([]byte, 0, len(name)+4)
	for i := 0; i < len(name); i++ {
		c := name[i]
		for j := 0; j < len(meta); j++ {
			if meta[j] == c {
				b = append(b, '\\')
				break
			}
		}
		b = append(b, c)
	}
	return string(b)
}
