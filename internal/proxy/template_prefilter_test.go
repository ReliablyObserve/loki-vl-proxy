package proxy

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The prefix of a line filter after a line_format of the line through a part of it or a case function holds the
// filter every line it keeps passes: the filter itself, or the class of every spelling the case function maps to the
// text (ı and ſ for I and S under upper, the Kelvin sign for k under lower); any other template or filter adds none.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePrefilterPrefix(t *testing.T) {
	cases := []struct{ query, prefix string }{
		{`{a="b"} | line_format "{{ __line__ | upper }}" |= "PATCH /API/USERS 204"`, `{a="b"} |~ "[Pp][Aa][Tt][Cc][Hh] /[Aa][Pp][Iiı]/[Uu][Ssſ][Ee][Rr][Ssſ] 204"`},
		{`{a="b"} | line_format "{{ substr 0 4 __line__ }}" |= "GET"`, `{a="b"} |= "GET"`},
		{`{a="b"} | line_format "{{ __line__ | trunc 3 }}" |= "GET" |= "E"`, `{a="b"} |~ "^GET" |= "E"`},
		{`{a="b"} | line_format "{{ trunc -4 __line__ }}" |= "a.b)"`, `{a="b"} |~ "a\\.b\\)$"`},
		{`{a="b"} | line_format "{{ __line__ | trunc 4 }}" |= "GET"`, `{a="b"} |= "GET"`},
		{`{a="b"} | line_format "{{ __line__ | trunc 2 }}" |= "é"`, `{a="b"} |= "é"`},
		{`{a="b"} | line_format "{{ __line__ | lower }}" |= "k"`, "{a=\"b\"} |~ \"[kK\u212a]\""},
		{`{a="b"} | line_format "{{ __line__ | upper }}" != "GET"`, `{a="b"}`},
		{`{a="b"} | line_format "{{ __line__ | upper }}" |~ "GET"`, `{a="b"}`},
		{`{a="b"} | line_format "x{{ __line__ | upper }}" |= "XG"`, `{a="b"}`},
		{`{a="b"} | line_format "{{ __line__ | upper | lower }}" |= "g"`, `{a="b"}`},
		{`{a="b"} | line_format "{{ __line__ | replace \"a\" \"b\" }}" |= "b"`, `{a="b"}`},
		{`{a="b"} | line_format "{{ .env | upper }}" |= "DEV"`, `{a="b"}`},
		{`{a="b"} | line_format "{{ __line__ | upper }}" |= "GET" or "PUT"`, `{a="b"}`},
	}
	for _, c := range cases {
		plan := templatePipelinePlanOf(c.query, false)
		if plan == nil {
			t.Fatalf("%s: no plan", c.query)
		}
		if plan.prefix != c.prefix {
			t.Errorf("%s: prefix %s, want %s", c.query, plan.prefix, c.prefix)
		}
	}
}

// templateChainRun runs a LineChain over line the way the template does (Sprig's trunc and substr, strings' case
// functions), and is the line Loki keeps when the call fails.
func templateChainRun(chain []string, args [][]int, line string) (out string) {
	defer func() {
		if recover() != nil {
			out = line
		}
	}()
	out = line
	for i, fn := range chain {
		switch fn {
		case "trunc":
			out = truncText(args[i][0], out)
		case "substr":
			out = substring(args[i][0], args[i][1], out)
		case "upper", "ToUpper":
			out = strings.ToUpper(out)
		case "lower", "ToLower":
			out = strings.ToLower(out)
		}
	}
	return out
}

// Every line a filter after the template keeps passes the prefix's filter: a necessary condition, for any line, text,
// case function and part.
func FuzzTemplatePrefilterNecessary(f *testing.F) {
	f.Add("Patch /Apı/Uſers 204", "PATCH /API/USERS", uint8(0), 0, 5)
	f.Add("KELVIN K", "kelvin k", uint8(1), 0, 3)
	f.Add("GET /x", "GET", uint8(2), 3, 0)
	f.Add("abc\xffdef", "C", uint8(0), 2, 4)
	f.Add("short", "SHORT", uint8(3), 300, 400)
	f.Fuzz(func(t *testing.T, line, text string, shape uint8, a, b int) {
		shapes := []struct {
			tmpl  string
			chain []string
			args  [][]int
		}{
			{"{{ __line__ | upper }}", []string{"upper"}, [][]int{nil}},
			{"{{ __line__ | lower }}", []string{"lower"}, [][]int{nil}},
			{"{{ __line__ | trunc %d }}", []string{"trunc"}, [][]int{{a}}},
			{"{{ substr %d %d __line__ | upper }}", []string{"substr", "upper"}, [][]int{{a, b}, nil}},
			{"{{ __line__ | lower | trunc %d }}", []string{"lower", "trunc"}, [][]int{nil, {a}}},
		}
		s := shapes[int(shape)%len(shapes)]
		tmpl := s.tmpl
		switch strings.Count(tmpl, "%d") {
		case 1:
			tmpl = strings.Replace(tmpl, "%d", strconv.Itoa(a), 1)
		case 2:
			tmpl = strings.Replace(strings.Replace(tmpl, "%d", strconv.Itoa(a), 1), "%d", strconv.Itoa(b), 1)
		}
		lf := &logqlpkg.LineFormatStage{Template: tmpl}
		pre := templatePrefilters([]logqlpkg.Stage{lf, &logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterContains, Value: text}})
		if len(pre) == 0 {
			if text != "" && utf8.ValidString(text) && !strings.ContainsRune(text, utf8.RuneError) && logqlpkg.ParseLineTemplate(tmpl) != nil {
				t.Fatalf("%q |= %q: no prefilter", tmpl, text)
			}
			return
		}
		if !strings.Contains(templateChainRun(s.chain, s.args, line), text) {
			return
		}
		filter := pre[0].(*logqlpkg.LineFilterStage)
		var keeps bool
		switch filter.Op {
		case logqlpkg.LineFilterContains:
			keeps = strings.Contains(line, filter.Value)
		case logqlpkg.LineFilterMatchRe:
			keeps = regexp.MustCompile(filter.Value).MatchString(line)
		}
		if !keeps {
			t.Fatalf("%q |= %q keeps %q, the prefilter %s does not", tmpl, text, line, filter)
		}
	})
}

// The filter a trunc and a |= of as many ASCII characters make keeps exactly the lines they keep
// (templateTruncFilter), and a line shorter than n bytes has fewer than n characters (templateTruncShortLines), for
// any line, text and n.
func FuzzTemplateTruncFilters(f *testing.F) {
	f.Add("GET /x", "GET", 3)
	f.Add("x GET", "GET", -3)
	f.Add("GE", "GE", 2)
	f.Add("éGET", "GET", 3)
	f.Add("a\xffb", "b", -1)
	f.Fuzz(func(t *testing.T, line, text string, n int) {
		n %= 2000
		tmpl := "{{ __line__ | trunc " + strconv.Itoa(n) + " }}"
		lf := &logqlpkg.LineFormatStage{Template: tmpl}
		if exact := templateTruncFilter([]logqlpkg.Stage{lf, &logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterContains, Value: text}}); exact != nil {
			want := strings.Contains(truncText(n, line), text)
			if got := regexp.MustCompile(exact.Value).MatchString(line); got != want {
				t.Fatalf("%s |= %q on %q: the filter %s keeps %v, the stages %v", tmpl, text, line, exact, got, want)
			}
		}
		if n > 0 && n <= templateTruncMaxBytes && len(line) < n && regexp.MustCompile("^(?s)."+"{"+strconv.Itoa(n)+"}").MatchString(line) {
			t.Fatalf("%q is shorter than %d bytes and holds %d characters", line, n, n)
		}
	})
}

// A byte count of a line_format that reads labels only through functions that never fail, or of the line through one
// trunc, and a count of a trunc of the line, are read as the series' counts (labelOnly), not entry by entry, and so is a
// sum of counts over a line_format of the line and a pattern whose captures it does not read (templateCountedStages); a template that reads the line otherwise or
// the entry time, or calls a function that can fail, still reads the entries.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateConstantLineReadsSeries(t *testing.T) {
	cases := []struct {
		query     string
		labelOnly bool
	}{
		{`sum by (env) (bytes_rate({a="b"} | line_format "{{ .env | upper }}" [5m]))`, true},
		{`bytes_over_time({a="b"} | line_format "{{ .env | trunc 2 | ToLower }}-{{ .x }}" [5m])`, true},
		{`bytes_over_time({a="b"} | line_format "{{ __line__ | upper }}" [5m])`, false},
		{`bytes_over_time({a="b"} | line_format "{{ __timestamp__ | unixEpoch }}" [5m])`, false},
		{`bytes_over_time({a="b"} | line_format "{{ div 1 .n }}" [5m])`, false},
		{`bytes_over_time({a="b"} | line_format "{{ __line__ | trunc 3 }}" [1h])`, true},
		{`sum(bytes_rate({a="b"} | label_format x="{{ .env | upper }}" | line_format "{{ trunc -2 __line__ }}" | x="DEV" [5m]))`, true},
		{`bytes_over_time({a="b"} | line_format "{{ __line__ | trunc 1001 }}" [1h])`, false},
		{`sum(count_over_time({a="b"} | line_format "{{ __line__ | trunc 3 }}" |= "GET" [5m]))`, true},
		{`count_over_time({a="b"} | line_format "{{ __line__ | trunc 4 }}" |= "GET" [5m])`, false},
		{`sum by (level, detected_level) (count_over_time({a="b"} | line_format "{{ __line__ | lower }}" | pattern "<_>\"method\": \"<method>\"<_>" | drop __error__ [1s]))`, true},
		{`sum(rate({a="b"} | line_format "{{ __line__ | upper }}" | pattern "<m> <_>" | label_format x="{{ .env | upper }}" [5m]))`, true},
		{`sum by (method) (count_over_time({a="b"} | line_format "{{ __line__ | lower }}" | pattern "<method> <_>" [1s]))`, false},
		{`sum by (env) (count_over_time({a="b"} | line_format "{{ __line__ | lower }}" | pattern "<env> <_>" [1s]))`, false},
		{`sum without (method) (count_over_time({a="b"} | line_format "{{ __line__ | lower }}" | pattern "<method> <_>" [1s]))`, false},
		{`avg by (env) (count_over_time({a="b"} | line_format "{{ __line__ | lower }}" | pattern "<m> <_>" [1s]))`, false},
		{`sum(count_over_time({a="b"} | line_format "{{ __line__ | lower }}" | pattern "<m> <_>" | m="get" [1s]))`, false},
		{`sum(count_over_time({a="b"} | line_format "{{ __line__ | replace \"a\" \"b\" }}" | pattern "<m> <_>" [1s]))`, false},
		{`sum by (level, detected_level) (count_over_time({a="b"} | line_format "{{ __line__ | upper }}" |= "PATCH" | drop __error__ [1s]))`, true},
		{`sum(rate({a="b"} | line_format "{{ __line__ | lower }}" |= "kelvin k" |= "get" [5m]))`, true},
		{`sum(count_over_time({a="b"} | line_format "{{ __line__ | upper }}" |= "Patch" [1s]))`, false},
		{`sum(count_over_time({a="b"} | line_format "{{ __line__ | trunc 5 | upper }}" |= "PATCH" [1s]))`, false},
		{`sum(count_over_time({a="b"} | line_format "{{ __line__ | upper }}" |= "PATCH" |~ "X" [1s]))`, false},
		{`count_over_time({a="b"} | line_format "{{ __line__ | upper }}" |= "PATCH" [1s])`, false},
		{`rate({a="b"} | line_format "{{ trunc -3 __line__ }}" |= "200" | label_format x="{{ .env | upper }}" [5m])`, true},
		{`bytes_over_time({a="b"} | line_format "{{ __line__ | trunc 3 }}" | line_format "{{ __line__ | trunc 2 }}" [1h])`, false},
		{`bytes_over_time({a="b"} | line_format "{{ __line__ | trunc 3 | upper }}" [1h])`, false},
	}
	for _, c := range cases {
		plan := templatePipelinePlanOf(c.query, false)
		if plan == nil {
			t.Fatalf("%s: no plan", c.query)
		}
		if plan.labelOnly != c.labelOnly {
			t.Errorf("%s: labelOnly %v, want %v", c.query, plan.labelOnly, c.labelOnly)
		}
	}
}

// The case inverse read from unicode.CaseRanges is the one of every rune.
func TestTemplateCaseInverseCoversEveryRune(t *testing.T) {
	for _, caseFunc := range []func(rune) rune{unicode.ToUpper, unicode.ToLower} {
		inverse := templateCaseInverse(caseFunc)
		want := map[rune][]rune{}
		for r := rune(0); r <= unicode.MaxRune; r++ {
			if m := caseFunc(r); m != r {
				want[m] = append(want[m], r)
			}
		}
		if len(want) != len(inverse) {
			t.Fatalf("%d runes with a preimage, want %d", len(inverse), len(want))
		}
		for c, pre := range want {
			if !slices.Equal(inverse[c], pre) {
				t.Errorf("%q: preimage %q, want %q", c, inverse[c], pre)
			}
		}
	}
}
