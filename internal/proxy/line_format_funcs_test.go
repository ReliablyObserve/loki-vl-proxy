package proxy

import (
	"context"
	"errors"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"text/template"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// lfRendered is what the renderer made of one entry: its line, and the error labels it gained (an entry error), or
// the error of the whole request.
type lfRendered struct {
	line, entryErr, errorType string
	reqErr                    error
}

// lfRender renders tmpl over one entry with labels, line and time (nanoseconds since the Unix epoch).
func lfRender(tmpl string, labels map[string]string, line, ts string) lfRendered {
	return lfRenderCtx(context.Background(), tmpl, labels, line, ts)
}

func lfRenderCtx(ctx context.Context, tmpl string, labels map[string]string, line, ts string) lfRendered {
	streams := []map[string]interface{}{{
		"stream": labels,
		"values": [][]string{{ts, line}},
	}}
	out, err := applyLineFormatTemplateWithContext(ctx, streams, tmpl, lineFormatAfter{})
	if err != nil {
		return lfRendered{reqErr: err}
	}
	for _, s := range out {
		values := s["values"].([][]string)
		if len(values) == 0 {
			continue
		}
		r := lfRendered{line: values[0][1]}
		if l, ok := s["stream"].(map[string]string); ok {
			r.entryErr, r.errorType = l[errorDetailsLabel], l[errorLabel]
		}
		return r
	}
	return lfRendered{reqErr: errors.New("no entry")}
}

// utcTemplates runs a test with the template functions' local zone set to UTC, the zone Loki's answers were
// recorded in.
func utcTemplates(t testing.TB) {
	t.Helper()
	saved := templateZone
	templateZone = time.UTC
	t.Cleanup(func() { templateZone = saved })
}

// The entry the recorded rows format: its labels, line and time (2023-11-14T22:13:20.123456789Z).
var lineFormatFunctionLabels = map[string]string{
	"path": "abcdefg", "ip": " 1.2.3.4 ", "foo": "2m30s", "n": "3", "f": "3.5", "empty": "",
	"duration": "3000", "queries": `[{"query":"a"},{"query":"b"}]`, "cluster": "east-cluster", "mixed": "Hello World",
}

const (
	lineFormatFunctionLine = "GET /x XYZ XYZ"
	lineFormatFunctionTS   = "1700000000123456789"
)

// `now` reads the clock the proxy holds, so a test sets it.
// conformance: semantics/line-format-template-functions
func TestLineFormatNowReadsTheClock(t *testing.T) {
	utcTemplates(t)
	saved := templateClock
	t.Cleanup(func() { templateClock = saved })
	templateClock = func() time.Time { return time.Unix(1700000000, 0).UTC() }
	got := lfRender(`{{ now | unixEpoch }}|{{ unixEpoch now }}|{{ date "2006" "not a time" }}`, nil, "x", "1")
	if got.line != "1700000000|1700000000|2023" || got.entryErr != "" {
		t.Fatalf("now: %+v", got)
	}
	templateClock = func() time.Time { return time.Unix(1700000060, 0).UTC() }
	if got := lfRender(`{{ now | unixEpoch }}`, nil, "x", "1"); got.line != "1700000060" {
		t.Fatalf("now after the clock moved: %+v", got)
	}
}

// The line and the time of an entry reach every shape of response tuple: the plain tuple of a stream, and the
// categorized one that carries structured and parsed labels.
// conformance: semantics/line-format-template-functions
func TestLineFormatEntryFunctionsOnEveryTupleShape(t *testing.T) {
	utcTemplates(t)
	const tmpl = `{{ __line__ | upper }}@{{ __timestamp__ | unixEpoch }}`
	plain := []map[string]interface{}{{
		"stream": map[string]string{"app": "api"},
		"values": [][]string{{"1700000000000000000", "one"}, {"1700000001000000000", "two"}},
	}}
	got, err := applyLineFormatTemplate(plain, tmpl)
	if err != nil {
		t.Fatal(err)
	}
	values := got[0]["values"].([][]string)
	if values[0][1] != "ONE@1700000000" || values[1][1] != "TWO@1700000001" {
		t.Errorf("plain tuples: %v", values)
	}

	meta := map[string]interface{}{"structuredMetadata": map[string]string{"trace": "t1"}, "parsed": map[string]string{"k": "v"}}
	categorized := []map[string]interface{}{{
		"stream": map[string]string{"app": "api"},
		"values": []interface{}{[]interface{}{"1700000002000000000", "three", meta}},
	}}
	got, err = applyLineFormatTemplate(categorized, `{{ __line__ }} {{ .trace }} {{ .k }} {{ __timestamp__ | unixEpoch }}`)
	if err != nil {
		t.Fatal(err)
	}
	tuple := got[0]["values"].([]interface{})[0].([]interface{})
	if tuple[1] != "three t1 v 1700000002" {
		t.Errorf("categorized tuple: %v", tuple)
	}

	// A time that is not a number of nanoseconds fails __timestamp__ for that entry only, as any template error.
	bad := []map[string]interface{}{{
		"stream": map[string]string{"app": "api"},
		"values": [][]string{{"soon", "x"}},
	}}
	got, err = applyLineFormatTemplate(bad, `{{ __timestamp__ }}`)
	if err != nil {
		t.Fatal(err)
	}
	if labels := got[0]["stream"].(map[string]string); labels[errorLabel] != lineFormatErrorType || !strings.Contains(labels[errorDetailsLabel], "no timestamp") {
		t.Errorf("bad time: %v", got[0]["stream"])
	}
}

// Loki's template data is the entry's labels: `._line`, which this proxy once filled with the line, is a label like
// any other and empty when the entry has none (the recorded rows hold Loki's empty answer).
// conformance: semantics/line-format-template-functions
func TestLineFormatHasNoLineField(t *testing.T) {
	if got := lfRender(`[{{ ._line }}]`, map[string]string{"app": "api"}, "the line", "1"); got.line != "[]" {
		t.Errorf("._line = %q, want empty", got.line)
	}
	if got := lfRender(`[{{ ._line }}]`, map[string]string{"_line": "a label"}, "the line", "1"); got.line != "[a label]" {
		t.Errorf("._line of a label named _line = %q", got.line)
	}
}

// Every name the request validation accepts has an implementation, and the renderer holds no other name than those
// and the bounded versions of text/template's printing functions: a name cannot pass validation and then fail to
// render, nor be implemented and rejected.
// conformance: semantics/line-format-template-functions
func TestLineFormatFunctionRegistry(t *testing.T) {
	names := logqlpkg.TemplateFunctionNames()
	if len(names) < 60 {
		t.Fatalf("the validation lists %d names", len(names))
	}
	have := templateFuncRegistry()
	for _, name := range names {
		if _, ok := have[name]; !ok {
			t.Errorf("%s: accepted by the validation, not implemented", name)
		}
	}
	accepted := map[string]bool{}
	for _, name := range names {
		accepted[name] = true
	}
	for name := range have {
		if !accepted[name] && !slices.Contains(templateBuiltinOverrides, name) {
			t.Errorf("%s: implemented, rejected by the validation", name)
		}
	}
	// The overrides are text/template's own names: parsing without functions knows them.
	for _, name := range templateBuiltinOverrides {
		if _, err := template.New("t").Parse("{{ " + name + " }}"); err != nil {
			t.Errorf("%s is not a text/template builtin: %v", name, err)
		}
	}
	// The validation and the renderer read the same text: the request validation accepts a template that calls the
	// name, and the renderer runs it (an argument error is the entry's, never "function not defined").
	for _, name := range names {
		tmpl := "{{ " + name + " }}"
		if msg := logqlpkg.ValidateLogQL(`{app="a"} | line_format "` + strings.ReplaceAll(tmpl, `"`, `\"`) + `"`); msg != "" {
			t.Errorf("%s: validation says %q", name, msg)
		}
		got := lfRender(tmpl, map[string]string{"a": "b"}, "x", "1")
		if got.reqErr != nil && strings.Contains(got.reqErr.Error(), "not defined") {
			t.Errorf("%s: %v", name, got.reqErr)
		}
		if strings.Contains(got.entryErr, "not defined") {
			t.Errorf("%s: %s", name, got.entryErr)
		}
	}
}

// templateFunctionBoundCtx is a request context whose -template-function-max-bytes is limit.
func templateFunctionBoundCtx(limit int) context.Context {
	l := defaultExecutionLimits()
	l.TemplateFunctionBytes = limit
	return withExecutionLimits(context.Background(), l)
}

// A function whose value can outgrow its arguments is held to -template-function-max-bytes through the limit
// resolver: past it the request answers Loki's 400 `limit reached while evaluating the query` naming the flag in the
// log line only; the size is checked before the value is built where it can be computed first, so a crafted count
// never allocates past it. At or under it every function answers.
// conformance: semantics/line-format-template-functions
func TestLineFormatFunctionBounds(t *testing.T) {
	utcTemplates(t)
	const limit = 1000
	ctx := templateFunctionBoundCtx(limit)
	long := map[string]string{"s": strings.Repeat("a", 600), "lines": strings.Repeat("x\n", 300)}
	for _, tmpl := range []string{
		`{{ repeat 1001 "a" }}`,
		`{{ repeat 9223372036854775807 "ab" }}`,
		`{{ repeat 2 .s }}`,
		`{{ indent 1001 "x" }}`,
		`{{ indent 3 .lines }}`,
		`{{ nindent 1000 "x" }}`,
		`{{ alignLeft 1001 "x" }}`,
		`{{ alignRight 9223372036854775807 "x" }}`,
		`{{ regexReplaceAll "a" .s "bb" }}`,
		`{{ regexReplaceAll "(a)" .s "$1$1" }}`,
		`{{ regexReplaceAllLiteral "a" .s "bb" }}`,
		`{{ b64enc (repeat 760 "a") }}`,
		`{{ urlencode (repeat 400 "/") }}`,
		`{{ upper (repeat 400 "ɐ") }}`,
		`{{ date (repeat 300 "Monday") 0 }}`,
		`{{ replace "a" "bbbb" (repeat 400 "a") }}`,
		`{{ Replace .s "a" "bb" -1 }}`,
	} {
		got := lfRenderCtx(ctx, tmpl, long, "x", "1700000000000000000")
		e, ok := lokierr.As(got.reqErr)
		if !ok {
			t.Errorf("%s: request error %v, entry error %q; want the limit answer", tmpl, got.reqErr, got.entryErr)
			continue
		}
		if flag, value, isLimit := e.Limit(); !isLimit || flag != "-template-function-max-bytes" || value != limit || e.Status() != 400 || !strings.Contains(e.Text(), "limit reached while evaluating the query") {
			t.Errorf("%s: %d %q flag %q %d", tmpl, e.Status(), e.Text(), flag, value)
		}
	}
	for _, tmpl := range []string{
		`{{ repeat 1000 "a" }}`, `{{ repeat 500 "ab" }}`, `{{ indent 999 "x" }}`, `{{ alignLeft 1000 "x" }}`,
		`{{ regexReplaceAll "a" .s "b" }}`, `{{ b64enc (repeat 750 "a") }}`, `{{ repeat -1 "a" }}`,
	} {
		if got := lfRenderCtx(ctx, tmpl, long, "x", "1"); got.reqErr != nil {
			t.Errorf("%s: %v", tmpl, got.reqErr)
		}
	}
	// 0 lifts the bound.
	if got := lfRenderCtx(templateFunctionBoundCtx(0), `{{ repeat 5000 "a" }}`, nil, "x", "1"); got.reqErr != nil || len(got.line) != 5000 {
		t.Errorf("unbounded: %v %d", got.reqErr, len(got.line))
	}
	// The built-in default is the line budget.
	if got := lfRender(`{{ repeat 65537 "a" }}`, nil, "x", "1"); got.reqErr == nil {
		t.Error("the default bound did not hold repeat")
	}
}

// templateRegexpBoundCtx is a request context whose -template-regexp-max-work is limit.
func templateRegexpBoundCtx(limit int) context.Context {
	l := defaultExecutionLimits()
	l.TemplateRegexpWork = limit
	return withExecutionLimits(context.Background(), l)
}

// The regular-expression functions are held to -template-regexp-max-work through the limit resolver: the work of a
// scan (its text length plus one times the pattern's program size) and of a compile (the pattern's length) is charged
// before it runs, so a crafted pattern over a long text is refused at once instead of holding a core inside one call
// that nothing can cancel. Ordinary use stays far under the default.
// conformance: semantics/line-format-template-functions
func TestLineFormatRegexpWorkIsBounded(t *testing.T) {
	limitOf := func(err error) (string, bool) {
		e, ok := lokierr.As(err)
		if !ok {
			return "", false
		}
		flag, _, isLimit := e.Limit()
		return flag, isLimit && e.Status() == 400
	}
	big := map[string]string{"s": strings.Repeat("ab", 250000), "pat": strings.Repeat("(?:a|b)", 20000)}
	start := time.Now()
	for _, tmpl := range []string{
		`{{ count .pat .s }}`,
		`{{ regexReplaceAll .pat .s "x" }}`,
		`{{ regexReplaceAllLiteral .pat .s "x" }}`,
	} {
		got := lfRender(tmpl, big, "x", "1")
		if flag, ok := limitOf(got.reqErr); !ok || flag != "-template-regexp-max-work" {
			t.Errorf("%s: %v %q, want the regexp work limit", tmpl, got.reqErr, got.entryErr)
		}
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("refusing the crafted scans took %v", d)
	}
	// Scans that each fit draw on one budget per run: a loop of them stops at the bound, between two scans.
	loop := `{{ range $i := fromJson "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20]" }}{{ $n := count "(a|b)+c" $.s }}{{ end }}`
	if flag, ok := limitOf(lfRenderCtx(templateRegexpBoundCtx(10_000_000), loop, big, "x", "1").reqErr); !ok || flag != "-template-regexp-max-work" {
		t.Errorf("a loop of scans was not stopped by the bound")
	}
	// A compile is charged its pattern's length first.
	if got := lfRenderCtx(templateRegexpBoundCtx(100), `{{ count .p "a" }}`, map[string]string{"p": strings.Repeat("a", 101)}, "x", "1"); got.reqErr == nil {
		t.Error("a pattern longer than the bound compiled")
	}
	// Every scan of a run draws on one budget: three scans of 40 bytes by a pattern of a few instructions fit 1000
	// steps, thirty do not.
	ctx := templateRegexpBoundCtx(1000)
	if got := lfRenderCtx(ctx, `{{ count "a" .t }}{{ count "a" .t }}{{ count "a" .t }}`, map[string]string{"t": strings.Repeat("a", 40)}, "x", "1"); got.reqErr != nil || got.line != "404040" {
		t.Errorf("under the bound: %v %q", got.reqErr, got.line)
	}
	if got := lfRenderCtx(ctx, `{{ range $i := fromJson "[`+strings.Repeat("1,", 29)+`1]" }}{{ count "a" $.t }}{{ end }}`, map[string]string{"t": strings.Repeat("a", 40)}, "x", "1"); got.reqErr == nil {
		t.Errorf("thirty scans fit: %q", got.line)
	}
	// Ordinary use under the default.
	if got := lfRender(`{{ regexReplaceAll "([0-9]+)ms" .t "${1} ms" }}`, map[string]string{"t": strings.Repeat("took 12ms ", 500)}, "x", "1"); got.reqErr != nil || got.entryErr != "" {
		t.Errorf("ordinary: %v %q", got.reqErr, got.entryErr)
	}
}

// A seeded random mix of calls (arguments of every kind a template may pass) never panics out of the renderer and
// never exceeds the line bound.
// conformance: semantics/line-format-template-functions
func TestLineFormatRandomTemplatesStayBounded(t *testing.T) {
	names := logqlpkg.TemplateFunctionNames()
	args := []string{
		`""`, `"a"`, `"abc"`, `"a|b"`, `"(a)"`, `"$1"`, `"2006-01-02"`, `"UTC"`, `"%s"`, `"\n"`, `"é"`,
		`0`, `1`, `-1`, `5`, `1000`, `99999999`, `-99999999`, `2.5`, `1e300`, `.a`, `.n`, `.big`, `.empty`, `.missing`,
		`__line__`, `__timestamp__`, `now`, `(fromJson "[1,2]")`, `(add 1 2)`, `(repeat 3 "x")`, `.`, `$`,
	}
	r := rand.New(rand.NewSource(7))
	labels := map[string]string{"a": "alpha", "n": "42", "big": strings.Repeat("ab", 20000), "empty": ""}
	saved := templateClock
	t.Cleanup(func() { templateClock = saved })
	templateClock = func() time.Time { return time.Unix(1700000000, 0).UTC() }
	for i := 0; i < 4000; i++ {
		var b strings.Builder
		b.WriteString("{{ ")
		for depth := r.Intn(3); depth >= 0; depth-- {
			name := names[r.Intn(len(names))]
			if depth > 0 {
				b.WriteString("(")
			}
			b.WriteString(name)
			for n := r.Intn(4); n > 0; n-- {
				b.WriteString(" " + args[r.Intn(len(args))])
			}
			if depth > 0 {
				b.WriteString(") | ")
			}
		}
		b.WriteString(" }}")
		tmpl := b.String()
		got := lfRender(tmpl, labels, "line", "1700000000000000000")
		if len(got.line) > maxFormattedLineBytes {
			t.Fatalf("%s: line of %d bytes", tmpl, len(got.line))
		}
	}
}

// FuzzLineFormatTemplateRender feeds arbitrary templates to the renderer under a small function bound: no panic
// leaves it (text/template turns a function's run-time error into the entry's error, as Loki's does), and no line
// is longer than the line budget.
// conformance: semantics/line-format-template-functions
func FuzzLineFormatTemplateRender(f *testing.F) {
	for _, seed := range []string{
		`{{ __line__ }}`, `[{{.app}}] {{__line__}}`, `{{ __timestamp__ | date "2006" }}`, `{{ repeat 3 "ab" }}`,
		`{{ regexReplaceAll "(a)" .app "$1$1" }}`, `{{ indent 2 "a\nb" }}`, `{{ substr 1 -1 .app }}`, `{{ fromJson "[1]" }}`,
		`{{ div 1 0 }}`, `{{ alignLeft 5 .app }}`, `{{ toDateInZone "2006" "UTC" "2020" }}`, `{{ round 1.5 2 }}`,
		`{{ range $i := fromJson "[1,2,3]" }}{{ add $i 1 }}{{ end }}`, `{{ if contains "a" .app }}y{{ end }}`,
		`{{ repeat 99999999999 "ab" }}`, `{{ divf 1 3 7 }}`, `{{ unixToTime "1700000000" }}`, `{{ b64enc (b64enc .app) }}`,
	} {
		f.Add(seed)
	}
	ctx := templateFunctionBoundCtx(4096)
	f.Fuzz(func(t *testing.T, tmpl string) {
		if len(tmpl) > 4096 {
			return
		}
		got := lfRenderCtx(ctx, tmpl, map[string]string{"app": "api"}, "a line", "1700000000000000000")
		if len(got.line) > maxFormattedLineBytes {
			t.Fatalf("%q: line of %d bytes", tmpl, len(got.line))
		}
	})
}

// The helpers that read numbers the way Loki's template functions do (recorded in
// TestLineFormatFunctionsMatchRecordedLoki): a decimal text keeps its whole part, an exponent or a blank reads as 0.
// conformance: semantics/line-format-template-functions
func TestLineFormatNumberConversions(t *testing.T) {
	for _, tc := range []struct {
		in   any
		want int64
	}{
		{3, 3}, {int8(-4), -4}, {uint16(9), 9}, {3.9, 3}, {-3.9, -3}, {"12", 12}, {"12.00", 12}, {"12.5", 12}, {"-3.7", -3},
		{"3.", 3}, {".5", 0}, {"1.2.3", 0}, {"1e3", 0}, {" 3", 0}, {"0x10", 16}, {"010", 8}, {"1_000", 1000}, {"abc", 0},
		{"", 0}, {true, 1}, {false, 0}, {nil, 0}, {time.Second, int64(time.Second)}, {[]int{1}, 0},
		{int16(-5), -5}, {int32(6), 6}, {int64(7), 7}, {uint(8), 8}, {uint8(9), 9}, {uint32(10), 10}, {uint64(11), 11},
		{float32(2.5), 2},
	} {
		if got := toInt64(tc.in); got != tc.want {
			t.Errorf("toInt64(%#v) = %d, want %d", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct {
		in   any
		want float64
	}{{"3.5", 3.5}, {"x", 0}, {2, 2}, {true, 1}, {float32(1.5), 1.5}} {
		if got := toFloat64(tc.in); got != tc.want {
			t.Errorf("toFloat64(%#v) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, v := range []any{nil, "", 0, 0.0, false, []int{}, map[string]int{}, (*int)(nil), uint8(0)} {
		if !emptyTemplateValue(v) {
			t.Errorf("emptyTemplateValue(%#v) = false", v)
		}
	}
	n := 1
	for _, v := range []any{"x", 1, 0.5, true, []int{1}, map[string]int{"a": 1}, &n, time.Time{}} {
		if emptyTemplateValue(v) {
			t.Errorf("emptyTemplateValue(%#v) = true", v)
		}
	}
	// A value with no decimal (NaN, an infinity) fails the decimal functions with Loki's text.
	if _, err := decimalFold("NaN", nil, decimalAdd); err == nil || err.Error() != "Cannot create a Decimal from NaN" {
		t.Errorf("NaN: %v", err)
	}
	if _, err := decimalFold(1.0, []any{0}, decimalQuotient); !errors.Is(err, errDecimalDivision) {
		t.Errorf("division by 0: %v", err)
	}
}

// A run makes only the functions its template calls (the typed template lists them); the list covers every place a
// call can stand, so a template parses with it exactly when it parses with every function, and the one that misses a
// name is parsed again with every function.
// conformance: semantics/line-format-template-functions
func TestLineFormatCalledFunctionsListIsComplete(t *testing.T) {
	templates := []string{
		`{{ lower .a }}`,
		`{{ .a | lower | trunc 3 }}`,
		`{{ if and (eq .a "x") (contains "a" .b) }}{{ upper .a }}{{ else if hasPrefix "x" .a }}{{ title .a }}{{ else }}{{ trim .a }}{{ end }}`,
		`{{ with (fromJson .j) }}{{ add 1 2 }}{{ else }}{{ sub 3 1 }}{{ end }}`,
		`{{ range $i := fromJson "[1,2]" }}{{ mul $i 2 }}{{ end }}`,
		`{{ define "t" }}{{ upper . }}{{ end }}{{ template "t" (lower .a) }}`,
		`{{ block "b" . }}{{ __line__ }}{{ end }}`,
		`{{ (fromJson "{\"a\":1}").a }}{{ printf "%s" (lower .a) }}{{ len (repeat 2 "x") }}`,
		`{{ $v := lower .a }}{{ $v }}{{ now | unixEpoch }}`,
		`{{ index (fromJson "[1,2]") 0 }}{{ html (upper .a) }}`,
		`{{ lower }}`,
		`{{ nothingLikeThis .a }}`,
		`{{`,
	}
	ctx := context.Background()
	for _, tmpl := range templates {
		lt := logqlpkg.ParseLineTemplate(tmpl)
		full, fullErr := newTemplateFuncs(ctx, &templateEntry{}).parse("line", tmpl, nil, false)
		if lt == nil {
			if fullErr == nil {
				t.Errorf("%s: the typed template does not parse, the full set does", tmpl)
			}
			continue
		}
		f := newTemplateFuncs(ctx, &templateEntry{})
		_, subsetErr := template.New("line").Option("missingkey=zero").Funcs(f.funcsFor(lt.Funcs)).Parse(tmpl)
		if (subsetErr == nil) != (fullErr == nil) || (fullErr == nil && full == nil) {
			t.Errorf("%s: parses with its called functions %v, with every function %v", tmpl, subsetErr, fullErr)
		}
	}

	// A list that misses a name: the template is parsed again with every function.
	tmpl, err := newTemplateFuncs(ctx, &templateEntry{}).parse("line", `{{ lower "A" }}`, nil, true)
	if err != nil || tmpl == nil {
		t.Fatalf("an incomplete list failed the template: %v", err)
	}
	// A list that is right keeps the parse error of an undefined name as text/template words it.
	if _, err := newTemplateFuncs(ctx, &templateEntry{}).parse("line", `{{ nothingLikeThis }}`, nil, false); err == nil || !strings.Contains(err.Error(), `function "nothingLikeThis" not defined`) {
		t.Errorf("undefined name: %v", err)
	}
}

// The screen that keeps a template that calls now out of the answer caches reads every spelling the parser reads:
// keywords in any case, comments, escaped template text, a label_format value, a metric query.
// conformance: semantics/line-format-template-functions
func TestQueryCallsTemplateFunctionReadsEverySpelling(t *testing.T) {
	for q, want := range map[string]bool{
		`{app="a"} | line_format "{{ now | unixEpoch }}"`:                           true,
		`{app="a"} | LINE_FORMAT "{{ now | unixEpoch }}"`:                           true,
		`{app="a"} | Line_Format "{{ now }}"`:                                       true,
		`{app="a"} # a comment` + "\n" + `| line_format "{{ now }}"`:                true,
		`{app="a"} | line_format "{{ now }}"`:                                       true,
		`{app="a"} | label_format t="{{ now | unixEpoch }}"`:                        true,
		`{app="a"} | LABEL_FORMAT t="{{ now }}"`:                                    true,
		`sum by (t) (count_over_time({app="a"} | label_format t="{{ now }}" [1m]))`: true,
		`{app="a"} | line_format "{{ .now }}"`:                                      false,
		`{app="a"} | line_format "now"`:                                             false,
		`{app="a"} |= "now"`:                                                        false,
		`{app="a"} | label_format t=now`:                                            false,
		`{app="a"} | line_format "{{ __line__ }}"`:                                  false,
		`not a query {{ now }} _format`:                                             false,
	} {
		if got := queryCallsNow(q); got != want {
			t.Errorf("%s: %v, want %v", q, got, want)
		}
	}
}
