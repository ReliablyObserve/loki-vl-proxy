package proxy

import (
	"context"
	"encoding/base64"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"reflect"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// The function set of a line_format (and label_format) template.
//
// The names a template may call are one list, logql.TemplateFunctionNames: the request validation parses a
// template with those names, and this file holds an implementation of each. An init check and
// TestLineFormatFunctionRegistry hold the two to each other, so a name cannot pass validation and then fail to
// render.
//
// Each function answers what Loki answers for the same arguments: its value, its result type (which decides how
// text/template prints it) and, for a call that fails, the error text Loki writes into __error_details__. The
// expected answers are Loki's own, recorded through the pipeline oracle (test/oracle/loki process) in
// testdata/loki_engine/line_format_functions.jsonl.gz and held by TestLineFormatFunctionsMatchRecordedLoki; the
// code is written from those answers and the public documentation
// (https://grafana.com/docs/loki/latest/query/template_functions/), never from Loki's source (AGENTS.md, "No AGPL
// code in the repository"). Some of Loki's failures are Go run-time panics that text/template turns into the call's
// error (a slice past the text, a division by zero, a negative repeat count): the functions here make the same
// operation, so the error text is the run-time's own.
//
// A call that fails keeps the entry and adds the error labels, like any other template error. A value larger than
// -template-function-max-bytes fails the request through the limit resolver (limitspec.TemplateFunctionBytes).

// templateZone is the zone Loki's template functions read as local time (__timestamp__, date, toDate, now,
// unixToTime): the zone of the process, as Loki reads the zone of its own process. Tests set it to UTC.
var templateZone = time.Local

// templateClock is the time `now` reads; tests replace it.
var templateClock = time.Now

// templateMemo is how many compiled expressions and time zones one run keeps.
const templateMemo = 16

// templateEntry is the entry a template run formats now: what __line__ and __timestamp__ read.
type templateEntry struct {
	line string
	// ts is the entry time as the tuple holds it: nanoseconds since the Unix epoch, in decimal. __timestamp__
	// reads it, so an entry whose template does not call it pays nothing.
	ts string
}

// templateBuiltinOverrides are the names text/template defines itself, which a run replaces with bounded versions
// (boundedTemplatePrintf and the others of template_budget.go).
var templateBuiltinOverrides = []string{"printf", "print", "println", "html", "js", "urlquery"}

// templateFuncs is the function set of one run of one template.
type templateFuncs struct {
	entry  *templateEntry
	bounds requestBounds
	// work is what the regular-expression functions spent so far (-template-regexp-max-work).
	work     int64
	patterns map[string]*templateRegexp
	zones    map[string]*time.Location
}

// templateRegexp is a compiled expression and its program size in instructions, what one scan step costs.
type templateRegexp struct {
	re    *regexp.Regexp
	insts int64
}

// spend charges n steps of regular-expression work to the run, before the work is done.
func (f *templateFuncs) spend(n int64) error {
	if err := f.bounds.Check(limitspec.TemplateRegexpWork, f.work+n); err != nil {
		return err
	}
	f.work += n
	return nil
}

// scan charges a scan of a text of n bytes with t: n+1 times its program size.
func (f *templateFuncs) scan(t *templateRegexp, n int) error {
	return f.spend(product(n+1, int(t.insts)))
}

// newTemplateFuncs is the function set of a run for the request ctx belongs to: its bounds are resolved once.
func newTemplateFuncs(ctx context.Context, entry *templateEntry) *templateFuncs {
	return &templateFuncs{entry: entry, bounds: requestBoundsFrom(ctx)}
}

// fits is nil when a value of n bytes is within -template-function-max-bytes, else the limit resolver's answer.
func (f *templateFuncs) fits(n int64) error {
	return f.bounds.Check(limitspec.TemplateFunctionBytes, n)
}

// text returns s when it fits.
func (f *templateFuncs) text(s string) (string, error) {
	if err := f.fits(int64(len(s))); err != nil {
		return "", err
	}
	return s, nil
}

// product is a*b, or the largest int64 when it does not fit one (a size that cannot fit any bound).
func product(a, b int) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if int64(a) > math.MaxInt64/int64(b) {
		return math.MaxInt64
	}
	return int64(a) * int64(b)
}

// compile returns the compiled expression of pattern, compiled once per run for the patterns it keeps. Compiling
// costs the pattern's length in work, charged first.
func (f *templateFuncs) compile(pattern string) (*templateRegexp, error) {
	if t, ok := f.patterns[pattern]; ok {
		return t, nil
	}
	if err := f.spend(int64(len(pattern))); err != nil {
		return nil, err
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	t := &templateRegexp{re: re, insts: 1}
	// The program size the scans are charged by: the pattern parsed and compiled as regexp.Compile does.
	if tree, err := syntax.Parse(pattern, syntax.Perl); err == nil {
		if prog, err := syntax.Compile(tree.Simplify()); err == nil {
			t.insts = int64(len(prog.Inst))
		}
	}
	if f.patterns == nil {
		f.patterns = map[string]*templateRegexp{}
	}
	if len(f.patterns) < templateMemo {
		f.patterns[pattern] = t
	}
	return t, nil
}

// location is the zone name names (an IANA name, "UTC", "" for UTC, "Local" for templateZone); a name no zone
// has is UTC, as Loki reads it.
func (f *templateFuncs) location(name string) *time.Location {
	if name == "Local" {
		return templateZone
	}
	if loc, ok := f.zones[name]; ok {
		return loc
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		loc = time.UTC
	}
	if f.zones == nil {
		f.zones = map[string]*time.Location{}
	}
	if len(f.zones) < templateMemo {
		f.zones[name] = loc
	}
	return loc
}

// A funcCtor makes the function of one name for a run: a function that reads or charges the run is a closure over
// f, the others return the same function every time. The table is built once; a run makes only the functions its
// template calls (funcsFor), so a template of fields pays for none.
type funcCtor func(f *templateFuncs) any

func pure(fn any) funcCtor { return func(*templateFuncs) any { return fn } }

// templateFuncTable holds a constructor for every name of logql.TemplateFunctionNames and for the bounded versions of
// text/template's printing functions (templateBuiltinOverrides).
var templateFuncTable = func() map[string]funcCtor {
	t := map[string]funcCtor{
		"printf": pure(boundedTemplatePrintf),
		"print": pure(func(args ...any) (string, error) {
			return boundedTemplatePrint(false, args...)
		}),
		"println": pure(func(args ...any) (string, error) {
			return boundedTemplatePrint(true, args...)
		}),
		"html":     pure(boundedTemplateEscape(template.HTMLEscapeString)),
		"js":       pure(boundedTemplateEscape(template.JSEscapeString)),
		"urlquery": pure(boundedTemplateEscape(func(s string) string { return template.URLQueryEscaper(s) })),

		// The entry: its line at this stage, and its time in the local zone.
		"__line__": func(f *templateFuncs) any { return func() string { return f.entry.line } },
		"__timestamp__": func(f *templateFuncs) any {
			return func() (time.Time, error) {
				ns, err := strconv.ParseInt(f.entry.ts, 10, 64)
				if err != nil {
					return time.Time{}, errors.New("the entry has no timestamp")
				}
				return time.Unix(0, ns).In(templateZone), nil
			}
		},
		"now": pure(func() time.Time {
			if t := templateClock(); templateZone != time.Local {
				return t.In(templateZone)
			} else {
				return t
			}
		}),
	}
	registerStrings(t)
	registerRegexps(t)
	registerEncoding(t)
	registerTime(t)
	registerMath(t)
	registerGeneric(t)
	return t
}()

// funcsFor is the functions of the run for the names a template calls; a name the table does not hold (a
// text/template builtin the run does not replace) is left to text/template.
func (f *templateFuncs) funcsFor(names []string) template.FuncMap {
	m := make(template.FuncMap, len(names))
	for _, name := range names {
		if ctor, ok := templateFuncTable[name]; ok {
			m[name] = ctor(f)
		}
	}
	return m
}

// parse parses tmplStr as the template named name ("line" or "label", as Loki names them, so the errors read the
// same). A LogQL template is client input by definition, and Loki executes it the same way (text/template, not
// HTML). It runs sandboxed: only these functions, missingkey=zero, and every execution bounded by
// instrumentTemplateBudget. The run makes the functions of the names in called; known is whether the list is the
// template's own (it parsed for the validation). A template that fails to parse with that list is parsed once more
// with every function, so a name the list missed never fails a template Loki accepts.
func (f *templateFuncs) parse(name, tmplStr string, called []string, known bool) (*template.Template, error) {
	funcs := f.funcMap
	if known {
		funcs = func() template.FuncMap { return f.funcsFor(called) }
	}
	tmpl, err := template.New(name).Option("missingkey=zero").Funcs(funcs()).Parse(tmplStr) // #nosec G708 -- LogQL templates are client input by design; sandboxed and budgeted
	if err != nil && known {
		tmpl, err = template.New(name).Option("missingkey=zero").Funcs(f.funcMap()).Parse(tmplStr) // #nosec G708 -- as above
	}
	return tmpl, err
}

// funcMap is every function of a run, for a template whose calls are not known (one that does not parse).
func (f *templateFuncs) funcMap() template.FuncMap {
	names := make([]string, 0, len(templateFuncTable))
	for name := range templateFuncTable {
		names = append(names, name)
	}
	return f.funcsFor(names)
}

// templateFuncRegistry is the names of the table; it must equal logql.TemplateFunctionNames plus
// templateBuiltinOverrides.
func templateFuncRegistry() map[string]struct{} {
	names := make(map[string]struct{}, len(templateFuncTable))
	for name := range templateFuncTable {
		names[name] = struct{}{}
	}
	return names
}

// A name the validation accepts and this file does not implement would parse and then fail to render ("function
// not defined"): refuse to start.
func init() {
	for _, name := range logqlpkg.TemplateFunctionNames() {
		if _, ok := templateFuncTable[name]; !ok {
			panic("proxy: template function " + name + " is accepted by the validation and has no implementation")
		}
	}
}

// ---- strings ----

func registerStrings(m map[string]funcCtor) {
	// A case change can grow a text (a rune of one byte may change to one of more), so its result is checked.
	mapped := func(fn func(string) string) funcCtor {
		return func(f *templateFuncs) any {
			return func(s string) (string, error) { return f.text(fn(s)) }
		}
	}

	// Go's strings package, in its own argument order (the text first).
	m["ToUpper"] = mapped(strings.ToUpper)
	m["ToLower"] = mapped(strings.ToLower)
	m["Replace"] = func(f *templateFuncs) any {
		return func(s, old, replacement string, n int) (string, error) { return f.replace(s, old, replacement, n) }
	}
	m["Trim"] = pure(func(s, cutset string) string { return strings.Trim(s, cutset) })
	m["TrimLeft"] = pure(func(s, cutset string) string { return strings.TrimLeft(s, cutset) })
	m["TrimRight"] = pure(func(s, cutset string) string { return strings.TrimRight(s, cutset) })
	m["TrimPrefix"] = pure(strings.TrimPrefix)
	m["TrimSuffix"] = pure(strings.TrimSuffix)
	m["TrimSpace"] = pure(strings.TrimSpace)

	// Sprig's string functions: the text is the last argument, so a pipeline fills it.
	m["upper"] = mapped(strings.ToUpper)
	m["lower"] = mapped(strings.ToLower)
	m["title"] = mapped(titleWords)
	m["trim"] = pure(strings.TrimSpace)
	m["trimAll"] = pure(func(cutset, s string) string { return strings.Trim(s, cutset) })
	m["trimPrefix"] = pure(func(prefix, s string) string { return strings.TrimPrefix(s, prefix) })
	m["trimSuffix"] = pure(func(suffix, s string) string { return strings.TrimSuffix(s, suffix) })
	m["contains"] = pure(func(sub, s string) bool { return strings.Contains(s, sub) })
	m["hasPrefix"] = pure(func(prefix, s string) bool { return strings.HasPrefix(s, prefix) })
	m["hasSuffix"] = pure(func(suffix, s string) bool { return strings.HasSuffix(s, suffix) })
	m["replace"] = func(f *templateFuncs) any {
		return func(old, replacement, s string) (string, error) { return f.replace(s, old, replacement, -1) }
	}
	m["trunc"] = pure(truncText)
	m["substr"] = pure(substring)
	m["repeat"] = func(f *templateFuncs) any {
		return func(count int, s string) (string, error) {
			if err := f.fits(product(count, len(s))); err != nil {
				return "", err
			}
			// A negative count fails as Loki's does, with the run-time's own text.
			return strings.Repeat(s, count), nil
		}
	}
	m["indent"] = func(f *templateFuncs) any {
		return func(spaces int, s string) (string, error) { return f.indent(spaces, s) }
	}
	m["nindent"] = func(f *templateFuncs) any {
		return func(spaces int, s string) (string, error) {
			out, err := f.indent(spaces, s)
			if err != nil {
				return "", err
			}
			return f.text("\n" + out)
		}
	}
	m["alignLeft"] = func(f *templateFuncs) any {
		return func(count int, s string) (string, error) { return f.align(count, s, false) }
	}
	m["alignRight"] = func(f *templateFuncs) any {
		return func(count int, s string) (string, error) { return f.align(count, s, true) }
	}
}

// titleWords upper-cases the first letter of every word, a word starting after anything that is not a letter, a
// digit or an underscore (Sprig's title, Go's strings.Title).
func titleWords(s string) string {
	prev := ' '
	return strings.Map(func(r rune) rune {
		start := !unicode.IsLetter(prev) && !unicode.IsDigit(prev) && prev != '_'
		prev = r
		if start {
			return unicode.ToTitle(r)
		}
		return r
	}, s)
}

// replace is strings.Replace of s, checked against the bound before the new text is built: its length is s's plus
// the growth of each replacement made.
func (f *templateFuncs) replace(s, old, replacement string, n int) (string, error) {
	count := strings.Count(s, old)
	if n >= 0 && n < count {
		count = n
	}
	if err := f.fits(int64(len(s)) + int64(count)*int64(len(replacement)-len(old))); err != nil {
		return "", err
	}
	return strings.Replace(s, old, replacement, n), nil
}

// truncText is Sprig's trunc: a count of bytes from the start, or from the end for a negative count.
func truncText(count int, s string) string {
	switch {
	case count < 0 && len(s)+count > 0:
		return s[len(s)+count:]
	case count >= 0 && len(s) > count:
		return s[:count]
	}
	return s
}

// substring is Sprig's substr: the bytes from start to end, from the start of the text when start is negative,
// to the end when end is negative or past the end. Bounds that do not fit the text fail the call with the
// run-time's slice error, as Loki's does.
func substring(start, end int, s string) string {
	if start < 0 {
		return s[:end]
	}
	if end < 0 || end > len(s) {
		return s[start:]
	}
	return s[start:end]
}

// indent puts spaces in front of every line of s; a negative count fails with the run-time's text, as Loki's does.
func (f *templateFuncs) indent(spaces int, s string) (string, error) {
	lines := strings.Count(s, "\n") + 1
	if err := f.fits(product(spaces, lines) + int64(len(s))); err != nil {
		return "", err
	}
	pad := strings.Repeat(" ", spaces)
	return pad + strings.ReplaceAll(s, "\n", "\n"+pad), nil
}

// align fits s to count characters: a longer text keeps its first (left) or last (right) count characters, a
// shorter one is padded with spaces on the right (left) or the left (right). A negative count keeps s.
func (f *templateFuncs) align(count int, s string, right bool) (string, error) {
	n := utf8.RuneCountInString(s)
	switch {
	case count < 0 || n == count:
		return s, nil
	case n > count:
		if right {
			return s[runeOffset(s, n-count):], nil
		}
		return s[:runeOffset(s, count)], nil
	}
	if err := f.fits(int64(count-n) + int64(len(s))); err != nil {
		return "", err
	}
	pad := strings.Repeat(" ", count-n)
	if right {
		return pad + s, nil
	}
	return s + pad, nil
}

// runeOffset is the byte offset of the n-th rune of s.
func runeOffset(s string, n int) int {
	for i := range s {
		if n == 0 {
			return i
		}
		n--
	}
	return len(s)
}

// ---- regular expressions ----

func registerRegexps(m map[string]funcCtor) {
	m["count"] = func(f *templateFuncs) any {
		return func(pattern, s string) (int, error) {
			t, err := f.compile(pattern)
			if err != nil {
				return 0, err
			}
			if err := f.scan(t, len(s)); err != nil {
				return 0, err
			}
			return len(t.re.FindAllStringIndex(s, -1)), nil
		}
	}
	m["regexReplaceAll"] = func(f *templateFuncs) any {
		return func(pattern, s, repl string) (string, error) { return f.regexpReplace(pattern, s, repl, false) }
	}
	m["regexReplaceAllLiteral"] = func(f *templateFuncs) any {
		return func(pattern, s, repl string) (string, error) { return f.regexpReplace(pattern, s, repl, true) }
	}
}

// regexpReplace replaces every match of pattern in s: with repl read as Regexp.Expand does ($1, ${name}), or as it
// is when literal. The output is checked against the bound as it grows, before it passes it.
func (f *templateFuncs) regexpReplace(pattern, s, repl string, literal bool) (string, error) {
	t, err := f.compile(pattern)
	if err != nil {
		return "", err
	}
	if err := f.scan(t, len(s)); err != nil {
		return "", err
	}
	re := t.re
	expand := !literal && strings.Contains(repl, "$")
	var matches [][]int
	if expand {
		matches = re.FindAllStringSubmatchIndex(s, -1)
	} else {
		matches = re.FindAllStringIndex(s, -1)
	}
	var out []byte
	last := 0
	for _, loc := range matches {
		out = append(out, s[last:loc[0]]...)
		if expand {
			out = re.ExpandString(out, repl, s, loc)
		} else {
			out = append(out, repl...)
		}
		last = loc[1]
		if err := f.fits(int64(len(out)) + int64(len(s)-last)); err != nil {
			return "", err
		}
	}
	out = append(out, s[last:]...)
	return f.text(string(out))
}

// ---- encodings, JSON, byte and duration strings ----

func registerEncoding(m map[string]funcCtor) {
	m["b64enc"] = func(f *templateFuncs) any {
		return func(s string) (string, error) {
			if err := f.fits(int64(base64.StdEncoding.EncodedLen(len(s)))); err != nil {
				return "", err
			}
			return base64.StdEncoding.EncodeToString([]byte(s)), nil
		}
	}
	// b64dec answers a text that is not Base64 with the decoder's error text, not with a failure.
	m["b64dec"] = pure(func(s string) string {
		data, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return err.Error()
		}
		return string(data)
	})
	m["urlencode"] = func(f *templateFuncs) any {
		return func(s string) (string, error) { return f.text(url.QueryEscape(s)) }
	}
	m["urldecode"] = pure(url.QueryUnescape)
	// fromJson answers a text that is not one JSON value with nothing (text/template prints "<no value>").
	m["fromJson"] = pure(func(s string) any {
		var v any
		if err := stdjson.Unmarshal([]byte(s), &v); err != nil {
			return nil
		}
		return v
	})
	// bytes is a size as a float.
	m["bytes"] = pure(func(s string) (float64, error) {
		n, err := parseHumanBytes(s)
		return float64(n), err
	})
	m["duration_seconds"] = pure(durationSeconds)
	m["duration"] = pure(durationSeconds)
}

func durationSeconds(s string) (float64, error) {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, err
	}
	return d.Seconds(), nil
}

// ---- time ----

func registerTime(m map[string]funcCtor) {
	m["unixEpoch"] = pure(func(t time.Time) string { return strconv.FormatInt(t.Unix(), 10) })
	m["unixEpochMillis"] = pure(func(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) })
	m["unixEpochNanos"] = pure(func(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) })
	// date formats a time, or a whole number of seconds, in the local zone; any other value is the time now.
	m["date"] = func(f *templateFuncs) any {
		return func(layout string, v any) (string, error) {
			var t time.Time
			switch x := v.(type) {
			case time.Time:
				t = x
			case *time.Time:
				t = *x
			case int64:
				t = time.Unix(x, 0)
			case int:
				t = time.Unix(int64(x), 0)
			case int32:
				t = time.Unix(int64(x), 0)
			default:
				t = templateClock()
			}
			return f.text(t.In(templateZone).Format(layout))
		}
	}
	// toDate and toDateInZone read a text in a layout; a text the layout does not read is the zero time.
	m["toDate"] = pure(func(layout, s string) time.Time {
		t, _ := time.ParseInLocation(layout, s, templateZone)
		return t
	})
	m["toDateInZone"] = func(f *templateFuncs) any {
		return func(layout, zone, s string) time.Time {
			t, _ := time.ParseInLocation(layout, s, f.location(zone))
			return t
		}
	}
	m["unixToTime"] = pure(unixToTime)
}

// unixToTime reads a whole number since the Unix epoch whose unit its number of characters names: 5 days, 10
// seconds, 13 milliseconds, 16 microseconds, 19 nanoseconds. Any other length fails the call with no cause, as
// Loki's does.
func unixToTime(s string) (time.Time, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, unixToTimeError(s, err)
	}
	var t time.Time
	switch len(s) {
	case 5:
		t = time.Unix(n*86400, 0)
	case 10:
		t = time.Unix(n, 0)
	case 13:
		t = time.UnixMilli(n)
	case 16:
		t = time.UnixMicro(n)
	case 19:
		t = time.Unix(0, n)
	default:
		return time.Time{}, unixToTimeError(s, nil)
	}
	return t.In(templateZone), nil
}

// unixToTimeError is Loki's error text of unixToTime; a length it does not read has no cause, which Loki's text
// writes as %!w(<nil>).
func unixToTimeError(s string, cause error) error {
	if cause == nil {
		return errors.New("unable to parse time '" + s + "': %!w(<nil>)")
	}
	return fmt.Errorf("unable to parse time '%s': %w", s, cause)
}

// ---- numbers ----

// The number functions read their arguments as the cast package of Sprig does: a number of any type, a boolean, a
// text holding a whole number (with Go's base prefixes and underscores) or a decimal number whose fraction is
// dropped; anything else is zero.

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float32:
		return int64(x)
	case float64:
		return int64(x)
	case bool:
		if x {
			return 1
		}
	case string:
		return textToInt64(x)
	case time.Duration:
		return int64(x)
	}
	return 0
}

// textToInt64 reads a text as a whole number: Go's integer syntax, or decimal digits, a dot and decimal digits (the
// fraction is dropped).
func textToInt64(s string) int64 {
	if n, err := strconv.ParseInt(s, 0, 0); err == nil {
		return n
	}
	whole, fraction, ok := strings.Cut(s, ".")
	digits := strings.TrimPrefix(strings.TrimPrefix(whole, "-"), "+")
	if !ok || digits == "" || strings.TrimLeft(digits, "0123456789") != "" || strings.TrimLeft(fraction, "0123456789") != "" {
		return 0
	}
	n, err := strconv.ParseInt(whole, 0, 64)
	if err != nil {
		return 0
	}
	return n
}

func toFloat64(v any) float64 {
	switch x := v.(type) {
	case float32:
		return float64(x)
	case float64:
		return x
	case string:
		n, err := strconv.ParseFloat(x, 64)
		if err != nil {
			return 0
		}
		return n
	case bool:
		if x {
			return 1
		}
		return 0
	}
	return float64(toInt64(v))
}

// The float functions other than maxf and minf compute in decimal: each argument is the shortest decimal that
// reads back as its float, the arithmetic is exact (a quotient is rounded half away from zero to 16 decimal
// places), and the result is the float nearest to it. So 0.1 plus 0.2 is 0.3.

// errDecimalDivision is the failure of a division by zero.
var errDecimalDivision = errors.New("decimal division by 0")

// decimalOf is v as the shortest decimal of its float; a NaN or an infinity has none.
func decimalOf(v any) (*big.Rat, error) {
	x := toFloat64(v)
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return nil, fmt.Errorf("Cannot create a Decimal from %v", x) //nolint:staticcheck // the text Loki answers
	}
	r, _ := new(big.Rat).SetString(strconv.FormatFloat(x, 'g', -1, 64))
	return r, nil
}

// decimalPlaces16 is 10^16, the scale of a decimal quotient.
var decimalPlaces16 = new(big.Int).Exp(big.NewInt(10), big.NewInt(16), nil)

// decimalQuotient is a/b rounded half away from zero to 16 decimal places.
func decimalQuotient(a, b *big.Rat) (*big.Rat, error) {
	if b.Sign() == 0 {
		return nil, errDecimalDivision
	}
	scaled := new(big.Rat).Quo(a, b)
	scaled.Mul(scaled, new(big.Rat).SetInt(decimalPlaces16))
	whole, rest := new(big.Int).QuoRem(scaled.Num(), scaled.Denom(), new(big.Int))
	// Round half away from zero: |rest| * 2 >= denominator.
	if rest.Abs(rest).Lsh(rest, 1).Cmp(scaled.Denom()) >= 0 {
		whole.Add(whole, big.NewInt(int64(scaled.Sign())))
	}
	return new(big.Rat).SetFrac(whole, decimalPlaces16), nil
}

// decimalFold runs op over first and rest in decimal and returns the nearest float.
func decimalFold(first any, rest []any, op func(a, b *big.Rat) (*big.Rat, error)) (float64, error) {
	acc, err := decimalOf(first)
	if err != nil {
		return 0, err
	}
	for _, v := range rest {
		d, err := decimalOf(v)
		if err != nil {
			return 0, err
		}
		if acc, err = op(acc, d); err != nil {
			return 0, err
		}
	}
	out, _ := acc.Float64()
	return out, nil
}

func decimalAdd(a, b *big.Rat) (*big.Rat, error) { return new(big.Rat).Add(a, b), nil }
func decimalSub(a, b *big.Rat) (*big.Rat, error) { return new(big.Rat).Sub(a, b), nil }
func decimalMul(a, b *big.Rat) (*big.Rat, error) { return new(big.Rat).Mul(a, b), nil }

// boundedInt is v as an int, held to the int range of the platform (int is 64 bits on every platform the proxy ships).
func boundedInt(v int64) int {
	if v > math.MaxInt {
		return math.MaxInt
	}
	if v < math.MinInt {
		return math.MinInt
	}
	return int(v)
}

func registerMath(m map[string]funcCtor) {
	m["int"] = pure(func(v any) int { return boundedInt(toInt64(v)) })
	m["float64"] = pure(toFloat64)
	m["add"] = pure(func(args ...any) int64 {
		var sum int64
		for _, a := range args {
			sum += toInt64(a)
		}
		return sum
	})
	m["sub"] = pure(func(a, b any) int64 { return toInt64(a) - toInt64(b) })
	m["mul"] = pure(func(a any, rest ...any) int64 {
		product := toInt64(a)
		for _, v := range rest {
			product *= toInt64(v)
		}
		return product
	})
	// A division by zero fails with the run-time's text, as Loki's does.
	m["div"] = pure(func(a, b any) int64 { return toInt64(a) / toInt64(b) })
	m["mod"] = pure(func(a, b any) int64 { return toInt64(a) % toInt64(b) })
	m["addf"] = pure(func(args ...any) (float64, error) { return decimalFold(0.0, args, decimalAdd) })
	m["subf"] = pure(func(a any, rest ...any) (float64, error) { return decimalFold(a, rest, decimalSub) })
	m["mulf"] = pure(func(a any, rest ...any) (float64, error) { return decimalFold(a, rest, decimalMul) })
	m["divf"] = pure(func(a any, rest ...any) (float64, error) { return decimalFold(a, rest, decimalQuotient) })
	m["max"] = pure(func(a any, rest ...any) int64 {
		out := toInt64(a)
		for _, v := range rest {
			if n := toInt64(v); n > out {
				out = n
			}
		}
		return out
	})
	m["min"] = pure(func(a any, rest ...any) int64 {
		out := toInt64(a)
		for _, v := range rest {
			if n := toInt64(v); n < out {
				out = n
			}
		}
		return out
	})
	m["maxf"] = pure(func(a any, rest ...any) float64 {
		out := toFloat64(a)
		for _, v := range rest {
			out = math.Max(out, toFloat64(v))
		}
		return out
	})
	m["minf"] = pure(func(a any, rest ...any) float64 {
		out := toFloat64(a)
		for _, v := range rest {
			out = math.Min(out, toFloat64(v))
		}
		return out
	})
	m["ceil"] = pure(func(a any) float64 { return math.Ceil(toFloat64(a)) })
	m["floor"] = pure(func(a any) float64 { return math.Floor(toFloat64(a)) })
	// round keeps p digits after the decimal point: the part after the last kept digit rounds up when it is at
	// least roundOn (.5 unless a third argument says otherwise).
	m["round"] = pure(func(a any, p int, roundOn ...float64) float64 {
		on := 0.5
		if len(roundOn) > 0 {
			on = roundOn[0]
		}
		pow := math.Pow(10, float64(p))
		digit := pow * toFloat64(a)
		if _, frac := math.Modf(digit); frac >= on {
			digit = math.Ceil(digit)
		} else {
			digit = math.Floor(digit)
		}
		return digit / pow
	})
}

// registerGeneric adds default: its first argument stands in for an empty value (a text of no bytes, zero, false,
// nil, an empty list or map).
func registerGeneric(m map[string]funcCtor) {
	m["default"] = pure(func(def any, given ...any) any {
		if len(given) == 0 || emptyTemplateValue(given[0]) {
			return def
		}
		return given[0]
	})
}

func emptyTemplateValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Array, reflect.Slice, reflect.Map, reflect.String:
		return rv.Len() == 0
	case reflect.Bool:
		return !rv.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return rv.Float() == 0
	case reflect.Pointer, reflect.Interface:
		return rv.IsNil()
	}
	return false
}

// templateFunctionOnVictoriaLogs is the refusal of a query whose text for VictoriaLogs holds a template that calls a
// function where the template's output can reach the answer. VictoriaLogs' format pipe has no template functions: it
// writes the template's text as the line or the label, so the answer would carry that text, or a later stage would
// read it. A line_format the proxy renders is not in that text (backendLogQuery leaves it out of a log query's). Loki
// accepts the query, so the answer is its fixed 500 (notServed) instead of a wrong one, until the proxy runs those
// stages (registry semantics/line-format-template-functions-on-victorialogs). A template whose output no answer reads
// (a line_format of a count, a label_format the aggregation drops) is sent as it is: its text changes nothing.
//
// It reads the memoised parsed tree of the text; a text without `_format` in any letter case has no template.
func templateFunctionOnVictoriaLogs(query string) error {
	if !queryTemplateFacts(query).reaches {
		return nil
	}
	return notServed(templateFunctionConstruct, errors.New("VictoriaLogs' format pipe cannot run a template function whose output the answer reads"))
}

// templatesCheckedKey marks a request whose handler decided the template refusal for the whole query.
type templatesCheckedKey struct{}

// withTemplatesChecked marks ctx: templateRootRefusal decided the whole query, so the translation of a part of it
// (a binary operand, a label_replace operand, a post-aggregation operand) does not decide again from that part alone,
// without the aggregations around it.
func withTemplatesChecked(ctx context.Context) context.Context {
	return context.WithValue(ctx, templatesCheckedKey{}, true)
}

func templatesChecked(ctx context.Context) bool {
	checked, _ := ctx.Value(templatesCheckedKey{}).(bool)
	return checked
}

// templateRootRefusal decides the template refusal for the whole query of a query or query_range request: a log query
// from the text backendLogQuery leaves for VictoriaLogs (the line_format the proxy renders taken out), a metric query
// with every aggregation around its templates. An instant log query answers Loki's instant query error first, as it
// does for every log query. A request already decided (a nested request of an operand, which the binary evaluator sends
// through the handlers with its parent's context) is not decided again.
func (p *Proxy) templateRootRefusal(ctx context.Context, query string, instant bool) error {
	if templatesChecked(ctx) || !containsFormatKeyword(query) {
		return nil
	}
	text := query
	logRoot := isLogQueryRoot(query)
	if logRoot {
		text, _ = p.backendLogQuery(query)
	}
	err := templateFunctionOnVictoriaLogs(text)
	if err != nil && instant && logRoot {
		return lokierr.InstantLogQuery()
	}
	if err != nil && absentRoot(query) {
		// The absent handlers ask whether each window holds a sample with a presence query of their own, which
		// decides for itself (presenceAnswer): the absent series' labels are the selector's, never a template's.
		return nil
	}
	if err == nil && !logRoot && queryTemplateFacts(query).seriesLabelFormat {
		// The evaluator answers it when it runs it; the native routes answer it otherwise.
		return errLabelFormatSeries
	}
	return err
}

// absentRoot is whether query is an absent_over_time under vector aggregations and label_replace calls.
func absentRoot(query string) bool {
	expr, ok := sharedLogQLExpr(query)
	for ok {
		switch v := expr.(type) {
		case *logqlpkg.OpaqueMetricExpr:
			if v.Func != "label_replace" || v.Inner == nil {
				return false
			}
			expr = v.Inner
		case *logqlpkg.VectorAggregation:
			expr = v.Inner
		case *logqlpkg.RangeAggregation:
			return v.Op == logqlpkg.RangeAbsentOverTime
		default:
			return false
		}
	}
	return false
}

// errLabelFormatSeries is templateRootRefusal's answer for a metric whose label_format without a template function
// writes a label of its series (labelFormatSeriesReaches): the handlers serve it from the template pipeline evaluator
// when it runs the query, and from their native routes otherwise. It is never answered to a client.
var errLabelFormatSeries = errors.New("a label_format label of a metric's series")

// templateFunctionConstruct names the refusal of templateFunctionOnVictoriaLogs in the log line and to the handlers.
const templateFunctionConstruct = "template-function-on-victorialogs"

// isLogQueryRoot is whether the parsed query is a log query (no metric around it).
func isLogQueryRoot(query string) bool {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return false
	}
	_, isLog := expr.(*logqlpkg.LogQuery)
	return isLog
}

// labelKept says whether a label of a log query's entries reaches the answer through the expressions around it.
type labelKept func(name string) bool

func keepAll(string) bool  { return true }
func keepNone(string) bool { return false }

// grouped is kept narrowed by a grouping: by keeps the labels it names, without the others.
func grouped(kept labelKept, g *logqlpkg.Grouping) labelKept {
	return func(name string) bool {
		return kept(name) && slices.Contains(g.Labels, name) != g.Without
	}
}

// templateOutputReaches walks e: whether a template that calls a function has an output the answer reads. kept is
// what the expressions around e keep of a log query's labels.
func templateOutputReaches(e logqlpkg.Expr, kept labelKept) bool {
	switch v := e.(type) {
	case *logqlpkg.LogQuery:
		return pipelineTemplateReaches(v.Pipeline, kept, true, false)
	case *logqlpkg.RangeAggregation:
		lq, ok := v.Inner.(*logqlpkg.LogQuery)
		if !ok {
			return templateOutputReaches(v.Inner, kept)
		}
		inner := kept
		if v.Grouping != nil {
			inner = grouped(kept, v.Grouping)
		}
		bytes := v.Op == logqlpkg.RangeBytesOverTime || v.Op == logqlpkg.RangeBytesRate
		return pipelineTemplateReaches(lq.Pipeline, inner, false, bytes)
	case *logqlpkg.VectorAggregation:
		inner := kept
		switch {
		case v.Grouping != nil && (len(v.Grouping.Labels) > 0 || v.Grouping.Without):
			if v.Op != logqlpkg.VectorTopK && v.Op != logqlpkg.VectorBottomK {
				inner = grouped(kept, v.Grouping)
			}
		case v.Op != logqlpkg.VectorTopK && v.Op != logqlpkg.VectorBottomK && v.Op != logqlpkg.VectorSort && v.Op != logqlpkg.VectorSortDesc:
			inner = keepNone // an aggregation with no grouping keeps no label
		}
		return templateOutputReaches(v.Inner, inner)
	case *logqlpkg.BinOpExpr:
		_, leftScalar := binaryScalarValue(v.Left, 0)
		_, rightScalar := binaryScalarValue(v.Right, 0)
		join := !leftScalar && !rightScalar
		return operandTemplateReaches(v.Left, kept, join, v.VectorMatching) || operandTemplateReaches(v.Right, kept, join, v.VectorMatching)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && templateOutputReaches(v.Inner, kept)
	}
	return false
}

// operandTemplateReaches is templateOutputReaches of a binary operand. A join of two vectors also reads the labels it
// matches on, but only an operand the template pipeline evaluator runs is refused for them: the binary evaluator then
// asks it alone and the evaluator answers it with every label (serveTemplateBinary). Any other operand keeps the
// decision of the labels the expressions around keep, so no query main answered is refused for its join.
func operandTemplateReaches(operand logqlpkg.Expr, kept labelKept, join bool, vm *logqlpkg.VectorMatching) bool {
	if templateOutputReaches(operand, kept) {
		return true
	}
	return join && templateOperandRuns(operand) && templateOutputReaches(operand, matchedLabels(kept, vm))
}

// templateOperandRuns is whether the template pipeline evaluator answers a binary operand asked alone: an expression
// it plans, under any label_replace calls (serveTemplateLabelReplace).
func templateOperandRuns(operand logqlpkg.Expr) bool {
	for {
		call, ok := operand.(*logqlpkg.OpaqueMetricExpr)
		if !ok || call.Func != "label_replace" || call.Inner == nil {
			break
		}
		operand = call.Inner
	}
	return templatePipelinePlanOfExpr(operand, false) != nil
}

// matchedLabels is what a join of two vector operands reads of their labels besides what the expressions around keep:
// the labels it matches on (every label, the on() list, or all but the ignoring() list).
func matchedLabels(kept labelKept, vm *logqlpkg.VectorMatching) labelKept {
	return func(name string) bool {
		if kept(name) {
			return true
		}
		if vm == nil || vm.Card == "" {
			return true
		}
		return slices.Contains(vm.MatchLabels, name) == (vm.Card == "on")
	}
}

// pipelineTemplateReaches is whether a template stage of pipeline that calls a function has an output the answer
// reads: the line of a log query (logLines), the line a later stage reads (a line filter, a parser, decolorize, a
// template that calls __line__) or measures (bytes, a bytes range function), or a label that survives the later stages
// and the aggregations around (kept) or that a later stage reads.
func pipelineTemplateReaches(pipeline []logqlpkg.Stage, kept labelKept, logLines, bytes bool) bool {
	for i, stage := range pipeline {
		switch s := stage.(type) {
		case *logqlpkg.LineFormatStage:
			if t := logqlpkg.ParseLineTemplate(s.Template); t != nil && len(t.Funcs) > 0 && (logLines || lineRead(pipeline[i+1:], bytes)) {
				return true
			}
		case *logqlpkg.LabelFormatStage:
			for _, f := range s.Formats {
				if f.Rename {
					continue
				}
				if t := logqlpkg.ParseLineTemplate(f.Value); t != nil && len(t.Funcs) > 0 && labelRead(f.Name, pipeline[i+1:], kept) {
					return true
				}
			}
		}
	}
	return false
}

// labelFormatSeriesReaches walks e: whether a label_format without a template function writes a label (or, by a
// rename, removes one) of a metric's series that reaches the answer through the series identity, which the native
// routes lose (they group the stats of such a series by its stream and level: the label is not among them). identity
// is false under a vector aggregation that groups by labels, whose stats VictoriaLogs groups by those labels, the
// written one included. A binary operation asks each operand alone (identity again), and its join reads the labels it
// matches on. kept is as in templateOutputReaches.
func labelFormatSeriesReaches(e logqlpkg.Expr, kept labelKept, identity bool) bool {
	switch v := e.(type) {
	case *logqlpkg.RangeAggregation:
		lq, ok := v.Inner.(*logqlpkg.LogQuery)
		if !ok || !identity || v.Grouping != nil {
			return false
		}
		return pipelineLabelFormatReaches(lq.Pipeline, kept)
	case *logqlpkg.VectorAggregation:
		inner, id := kept, identity
		rank := v.Op == logqlpkg.VectorTopK || v.Op == logqlpkg.VectorBottomK || v.Op == logqlpkg.VectorSort || v.Op == logqlpkg.VectorSortDesc
		switch {
		case rank:
		case v.Grouping != nil && v.Grouping.Without:
			inner = grouped(kept, v.Grouping)
		case v.Grouping != nil && len(v.Grouping.Labels) > 0:
			inner, id = grouped(kept, v.Grouping), false
		default:
			inner = keepNone // an aggregation with no grouping keeps no label
		}
		return labelFormatSeriesReaches(v.Inner, inner, id)
	case *logqlpkg.BinOpExpr:
		_, leftScalar := binaryScalarValue(v.Left, 0)
		_, rightScalar := binaryScalarValue(v.Right, 0)
		read := kept
		if !leftScalar && !rightScalar {
			read = matchedLabels(kept, v.VectorMatching)
		}
		// Only an operand the evaluator runs is answered with every label of its series (serveTemplateBinary).
		return labelFormatSeriesReaches(v.Left, read, true) && templateOperandRuns(v.Left) ||
			labelFormatSeriesReaches(v.Right, read, true) && templateOperandRuns(v.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && labelFormatSeriesReaches(v.Inner, kept, identity)
	}
	return false
}

// pipelineLabelFormatReaches is whether a label_format of pipeline without a template function writes a label that
// reaches the answer (labelRead), or renames a label away that would.
func pipelineLabelFormatReaches(pipeline []logqlpkg.Stage, kept labelKept) bool {
	for i, stage := range pipeline {
		s, ok := stage.(*logqlpkg.LabelFormatStage)
		if !ok {
			continue
		}
		for _, f := range s.Formats {
			if !f.Rename {
				if t := logqlpkg.ParseLineTemplate(f.Value); t == nil || len(t.Funcs) > 0 {
					continue // a template that calls a function is the refusal's (templateOutputReaches)
				}
			}
			if labelRead(f.Name, pipeline[i+1:], kept) || f.Rename && labelRead(f.Value, pipeline[i+1:], kept) {
				return true
			}
		}
	}
	return false
}

// lineRead is whether a stage of rest reads the line before a line_format replaces it, or the range function
// measures the line (bytes) and no later line_format replaces it.
func lineRead(rest []logqlpkg.Stage, bytes bool) bool {
	for _, stage := range rest {
		switch s := stage.(type) {
		case *logqlpkg.LineFilterStage, *logqlpkg.ParserStage, *logqlpkg.DecolorizeStage:
			return true
		case *logqlpkg.LineFormatStage:
			return templateCallsName(s.Template, "__line__")
		case *logqlpkg.LabelFormatStage:
			for _, f := range s.Formats {
				if !f.Rename && templateCallsName(f.Value, "__line__") {
					return true
				}
			}
		}
	}
	return bytes
}

// labelRead is whether the label name a label_format writes reaches the answer: a later stage reads it (a label
// filter that names it, a template that reads it, a rename of it, an unwrap of it), or it survives the later drop,
// keep and label_format stages and the aggregations around (kept). A conditional drop or keep is read as keeping it.
func labelRead(name string, rest []logqlpkg.Stage, kept labelKept) bool {
	for _, stage := range rest {
		switch s := stage.(type) {
		case *logqlpkg.LabelFilterStage:
			if strings.Contains(s.Raw, name) {
				return true
			}
		case *logqlpkg.UnwrapStage:
			if s.Label == name {
				return true
			}
		case *logqlpkg.LineFormatStage:
			if templateReadsField(s.Template, name) {
				return true
			}
		case *logqlpkg.LabelFormatStage:
			for _, f := range s.Formats {
				if f.Rename && f.Value == name || !f.Rename && templateReadsField(f.Value, name) {
					return true
				}
			}
			for _, f := range s.Formats {
				if f.Name == name {
					return false // replaced before any reader
				}
			}
		case *logqlpkg.DropStage:
			if slices.Contains(s.Labels, name) {
				return false
			}
		case *logqlpkg.KeepStage:
			named := slices.Contains(s.Labels, name)
			for _, m := range s.Matchers {
				named = named || m.Name == name
			}
			if !named && (len(s.Labels) > 0 || len(s.Matchers) > 0) {
				return false
			}
		case *logqlpkg.ParserStage:
			return true // a parser may write the name again from the line: read as reaching
		}
	}
	return kept(name)
}

// templateCallsName is whether the template text calls the function name.
func templateCallsName(text, name string) bool {
	t := logqlpkg.ParseLineTemplate(text)
	return t != nil && slices.Contains(t.Funcs, name)
}

// templateReadsField is whether the template text can read the label name (or every label).
func templateReadsField(text, name string) bool {
	t := logqlpkg.ParseLineTemplate(text)
	return t == nil || t.ReadsDot || slices.Contains(t.Fields, name)
}

// templateFacts is what the template screens read of a query's tree: whether a template calls now (the answer
// caches keep it out), and whether this change moves its answer (templateAnswerChanged, the response key fence).
type templateFacts struct {
	callsNow, answerChanged bool
	// reaches is templateOutputReaches of the text as it is: what templateFunctionOnVictoriaLogs refuses.
	reaches bool
	// seriesLabelFormat is labelFormatSeriesReaches of the text as it is: what the template pipeline evaluator
	// answers when it runs the query (the native routes leave the label out of the series).
	seriesLabelFormat bool
	// orLineFilter is whether a line filter of the query has `or` alternatives, which the evaluator runs all of since
	// the plan declares them (templateLineFiltersResponseVersion).
	orLineFilter bool
	// unpackBeforeTemplate is whether an unpack runs before a template that calls a function, which the evaluator runs
	// since the plan splits at it (templateUnpackPrefixResponseVersion).
	unpackBeforeTemplate bool
	// groupsLabels is whether a metric query groups its series by labels, relabels them or joins two vectors (a vector
	// aggregation with by or without, label_replace, a binary operation), whose answer reads the labels a stage wrote
	// empty, or sums the samples of an unwrapped label, which the evaluator adds in the order of their time
	// (templateEmptyLabelsResponseVersion).
	groupsLabels bool
}

// queryTemplateFacts is the template facts of query, computed once per memoised parse (the plan memo entry keeps
// them), so a repeat of the query pays one memo lookup. A query without `_format` in any letter case has no template
// (the keywords are read in any case and cannot be escaped); any other is read from its parsed tree, never from its
// text, so every spelling the parser reads (a keyword in another case, a comment, an escaped string) is seen.
func queryTemplateFacts(query string) templateFacts {
	if !containsFormatKeyword(query) {
		return templateFacts{}
	}
	e, ok := sharedLogQLEntry(query)
	if !ok {
		return templateFacts{}
	}
	if f := e.templates.Load(); f != nil {
		return *f
	}
	f := &templateFacts{
		callsNow:      exprCallsTemplateFunction(e.expr, []string{"now"}),
		answerChanged: templateAnswerChanged(query, e.expr),
		reaches:       templateOutputReaches(e.expr, keepAll),
		// Metric queries only: a log query's entries carry every label VictoriaLogs' format pipe writes.
		seriesLabelFormat:    labelFormatSeriesReaches(e.expr, keepAll, true),
		orLineFilter:         exprHasOrLineFilter(e.expr),
		unpackBeforeTemplate: exprUnpacksBeforeTemplate(e.expr),
		groupsLabels:         exprGroupsLabels(e.expr),
	}
	e.templates.Store(f)
	return *f
}

// queryCallsNow is whether a template of the query calls now, its Grafana variables resolved as the fences resolve
// them.
func queryCallsNow(query string) bool {
	return containsFormatKeyword(query) && queryTemplateFacts(fenceVariablesResolved(query)).callsNow
}

// requestCallsNow is queryCallsNow of a query as the client sent it: the screen first, then the handlers' text
// (RequestQueryText), so the parse is the one the handler reads from the memo.
func requestCallsNow(raw string) bool {
	return containsFormatKeyword(raw) && queryCallsNow(RequestQueryText(raw))
}

// containsFormatKeyword is whether s holds `_format` with its letters in any ASCII case: the tail every line_format
// and label_format keyword shares. It finds each `_` with a byte search, so a query without one costs a scan.
func containsFormatKeyword(s string) bool {
	const tail = "format"
	for i := 0; ; {
		j := strings.IndexByte(s[i:], '_')
		if j < 0 {
			return false
		}
		i += j + 1
		if len(s)-i < len(tail) {
			return false
		}
		k := 0
		for ; k < len(tail); k++ {
			c := s[i+k]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != tail[k] {
				break
			}
		}
		if k == len(tail) {
			return true
		}
	}
}

// exprCallsTemplateFunction walks every log query of e.
func exprCallsTemplateFunction(e logqlpkg.Expr, names []string) bool {
	switch v := e.(type) {
	case *logqlpkg.LogQuery:
		return templateCalls(v, names...)
	case *logqlpkg.RangeAggregation:
		return exprCallsTemplateFunction(v.Inner, names)
	case *logqlpkg.VectorAggregation:
		return exprCallsTemplateFunction(v.Inner, names)
	case *logqlpkg.BinOpExpr:
		return exprCallsTemplateFunction(v.Left, names) || exprCallsTemplateFunction(v.Right, names)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && exprCallsTemplateFunction(v.Inner, names)
	}
	return false
}

// templateAnswerChanged is whether this change gives the query another answer than before, so an answer cached before
// must not be served for it: a template calls default (it takes a value of any type now) or reads `._line` (a label
// now, the line before), or a template's output is refused where VictoriaLogs would print it (templateRootRefusal; a
// log query read without the line_format the proxy renders). query is the text expr was parsed from.
func templateAnswerChanged(query string, expr logqlpkg.Expr) bool {
	if exprTemplateChanged(expr) {
		return true
	}
	if lq, ok := expr.(*logqlpkg.LogQuery); ok {
		return logQueryTemplateRefused(lq)
	}
	return templateOutputReaches(expr, keepAll) || labelFormatSeriesReaches(expr, keepAll, true)
}

// logQueryTemplateRefused is templateRootRefusal's answer for a log query, read from its tree alone: a template that
// calls a function is refused unless it is the line_format the proxy renders (the only one, no later stage reads the
// line). backendLogQuery takes that line_format out of the text it sends by the same reading.
func logQueryTemplateRefused(lq *logqlpkg.LogQuery) bool {
	formats := 0
	for _, stage := range lq.Pipeline {
		if _, ok := stage.(*logqlpkg.LineFormatStage); ok {
			formats++
		}
	}
	for i, stage := range lq.Pipeline {
		switch s := stage.(type) {
		case *logqlpkg.LineFormatStage:
			if t := logqlpkg.ParseLineTemplate(s.Template); t != nil && len(t.Funcs) > 0 && (formats > 1 || lineRead(lq.Pipeline[i+1:], false)) {
				return true
			}
		case *logqlpkg.LabelFormatStage:
			for _, f := range s.Formats {
				if t := logqlpkg.ParseLineTemplate(f.Value); !f.Rename && t != nil && len(t.Funcs) > 0 && labelRead(f.Name, lq.Pipeline[i+1:], keepAll) {
					return true
				}
			}
		}
	}
	return false
}

// exprHasOrLineFilter is whether a line filter of e has `or` alternatives.
func exprHasOrLineFilter(e logqlpkg.Expr) bool {
	switch v := e.(type) {
	case *logqlpkg.LogQuery:
		return slices.ContainsFunc(v.Pipeline, func(stage logqlpkg.Stage) bool {
			s, ok := stage.(*logqlpkg.LineFilterStage)
			return ok && len(s.Or) > 0
		})
	case *logqlpkg.RangeAggregation:
		return exprHasOrLineFilter(v.Inner)
	case *logqlpkg.VectorAggregation:
		return exprHasOrLineFilter(v.Inner)
	case *logqlpkg.BinOpExpr:
		return exprHasOrLineFilter(v.Left) || exprHasOrLineFilter(v.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && exprHasOrLineFilter(v.Inner)
	}
	return false
}

// exprGroupsLabels is whether a metric expression of e groups series by labels (a vector aggregation with a by or
// without clause), relabels them (label_replace) or joins two vectors (a binary operation between two metric
// expressions, whose result Loki writes without empty labels).
func exprGroupsLabels(e logqlpkg.Expr) bool {
	switch v := e.(type) {
	case *logqlpkg.VectorAggregation:
		return v.Grouping != nil || sumsUnwrappedSamples(v) || exprGroupsLabels(v.Inner)
	case *logqlpkg.BinOpExpr:
		_, leftScalar := v.Left.(*logqlpkg.LiteralExpr)
		_, rightScalar := v.Right.(*logqlpkg.LiteralExpr)
		return !leftScalar && !rightScalar || exprGroupsLabels(v.Left) || exprGroupsLabels(v.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Func == "label_replace" || v.Inner != nil && exprGroupsLabels(v.Inner)
	}
	return false
}

// sumsUnwrappedSamples is whether v is a sum directly over sum_over_time or rate of an unwrapped label, whose samples
// the evaluator adds in the order of their time (templateSumsSamples).
func sumsUnwrappedSamples(v *logqlpkg.VectorAggregation) bool {
	ra, ok := v.Inner.(*logqlpkg.RangeAggregation)
	if !ok || v.Op != logqlpkg.VectorSum || ra.Op != logqlpkg.RangeSumOverTime && ra.Op != logqlpkg.RangeRate {
		return false
	}
	q, ok := ra.Inner.(*logqlpkg.LogQuery)
	return ok && slices.ContainsFunc(q.Pipeline, func(s logqlpkg.Stage) bool { _, unwrap := s.(*logqlpkg.UnwrapStage); return unwrap })
}

// exprUnpacksBeforeTemplate is whether a log query of e runs an unpack before a line_format or label_format whose
// template calls a function.
func exprUnpacksBeforeTemplate(e logqlpkg.Expr) bool {
	switch v := e.(type) {
	case *logqlpkg.LogQuery:
		unpack := false
		for _, stage := range v.Pipeline {
			switch s := stage.(type) {
			case *logqlpkg.ParserStage:
				unpack = unpack || s.Type == logqlpkg.ParserUnpack
			case *logqlpkg.LineFormatStage, *logqlpkg.LabelFormatStage:
				if unpack && stageCallsFunction(s) {
					return true
				}
			}
		}
	case *logqlpkg.RangeAggregation:
		return exprUnpacksBeforeTemplate(v.Inner)
	case *logqlpkg.VectorAggregation:
		return exprUnpacksBeforeTemplate(v.Inner)
	case *logqlpkg.BinOpExpr:
		return exprUnpacksBeforeTemplate(v.Left) || exprUnpacksBeforeTemplate(v.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && exprUnpacksBeforeTemplate(v.Inner)
	}
	return false
}

// stageCallsFunction is whether a line_format or label_format stage's template calls a function.
func stageCallsFunction(stage logqlpkg.Stage) bool {
	switch s := stage.(type) {
	case *logqlpkg.LineFormatStage:
		t := logqlpkg.ParseLineTemplate(s.Template)
		return t != nil && len(t.Funcs) > 0
	case *logqlpkg.LabelFormatStage:
		for _, f := range s.Formats {
			if t := logqlpkg.ParseLineTemplate(f.Value); !f.Rename && t != nil && len(t.Funcs) > 0 {
				return true
			}
		}
	}
	return false
}

// exprTemplateChanged is whether a template of e calls default or reads the field `_line`.
func exprTemplateChanged(e logqlpkg.Expr) bool {
	switch v := e.(type) {
	case *logqlpkg.LogQuery:
		if templateCalls(v, "default") {
			return true
		}
		for _, stage := range v.Pipeline {
			switch s := stage.(type) {
			case *logqlpkg.LineFormatStage:
				if t := logqlpkg.ParseLineTemplate(s.Template); t != nil && slices.Contains(t.Fields, "_line") {
					return true
				}
			case *logqlpkg.LabelFormatStage:
				for _, f := range s.Formats {
					if t := logqlpkg.ParseLineTemplate(f.Value); !f.Rename && t != nil && slices.Contains(t.Fields, "_line") {
						return true
					}
				}
			}
		}
		return false
	case *logqlpkg.RangeAggregation:
		return exprTemplateChanged(v.Inner)
	case *logqlpkg.VectorAggregation:
		return exprTemplateChanged(v.Inner)
	case *logqlpkg.BinOpExpr:
		return exprTemplateChanged(v.Left) || exprTemplateChanged(v.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && exprTemplateChanged(v.Inner)
	}
	return false
}

// templateCalls is whether a template of the log query's pipeline (a line_format, or a label_format value) calls one
// of names, or any function when names is empty.
func templateCalls(lq *logqlpkg.LogQuery, names ...string) bool {
	if lq == nil {
		return false
	}
	calls := func(tmpl string) bool {
		t := logqlpkg.ParseLineTemplate(tmpl)
		if t == nil {
			return false
		}
		if len(names) == 0 {
			return len(t.Funcs) > 0
		}
		for _, name := range names {
			if slices.Contains(t.Funcs, name) {
				return true
			}
		}
		return false
	}
	for _, stage := range lq.Pipeline {
		switch s := stage.(type) {
		case *logqlpkg.LineFormatStage:
			if calls(s.Template) {
				return true
			}
		case *logqlpkg.LabelFormatStage:
			for _, f := range s.Formats {
				if !f.Rename && calls(f.Value) {
					return true
				}
			}
		}
	}
	return false
}
