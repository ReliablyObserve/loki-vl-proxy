package proxy

import (
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A pattern parser after a template: a leading literal must start the line, a capture reads up to the next literal,
// the last one the rest, a capture whose literal is missing reads the rest and stops it, <_> keeps nothing, a stored name
// gets the _extracted suffix and a parsed name is left as it is.
//
// conformance: semantics/template-function-parsers-and-unwrap
func TestTemplatePatternParse(t *testing.T) {
	for _, c := range []struct {
		pattern, line string
		stored        map[string]string
		parsed        map[string]bool
		want          map[string]string
	}{
		{`<verb> <path> <_>`, "get /a 200 1ms", nil, nil, map[string]string{"verb": "get", "path": "/a"}},
		{`<verb> <path>`, "get /a 200", nil, nil, map[string]string{"verb": "get", "path": "/a 200"}},
		{`get <path> <_>`, "get /a 200", nil, nil, map[string]string{"path": "/a"}},
		{`get <path> <_>`, "put /a 200", nil, nil, map[string]string{}},
		{`<a> zzz <b>`, "x y", nil, nil, map[string]string{"a": "x y"}},
		{`<a> <b> zzz <c>`, "x y z", nil, nil, map[string]string{"a": "x", "b": "y z"}},
		{`<d>ms`, "12ms", nil, nil, map[string]string{"d": "12"}},
		{`<a>DEV<b>`, "DEV", nil, nil, map[string]string{"a": "", "b": ""}},
		{`<a>DEV<b>`, "PROD", nil, nil, map[string]string{"a": "PROD"}},
		{`<env> <x>`, "a b", map[string]string{"env": "dev"}, nil, map[string]string{"env": "dev", "env_extracted": "a", "x": "b"}},
		{`<x> <y>`, "a b", map[string]string{"x": "old"}, map[string]bool{"x": true}, map[string]string{"x": "old", "y": "b"}},
		{`<a><b>`, "ab", nil, nil, map[string]string{}},
		{`<a>`, "", nil, nil, map[string]string{"a": ""}},
	} {
		labels := maps.Clone(c.stored)
		if labels == nil {
			labels = map[string]string{}
		}
		parsed := maps.Clone(c.parsed)
		if parsed == nil {
			parsed = map[string]bool{}
		}
		templatePatternParse(c.pattern, c.line, labels, parsed)
		if !maps.Equal(labels, c.want) {
			t.Errorf("%q over %q: %v, want %v", c.pattern, c.line, labels, c.want)
		}
	}
}

// The regexp and unpack parsers over an entry: named groups of the first match as parsed labels (a stream label's
// name suffixed), nothing without a match; unpack's members and `_entry` as the line, nothing from an object without
// `_entry`, the error of a line that is no object.
//
// conformance: semantics/template-function-parsers-and-unwrap
func TestTemplateParseRegexpAndUnpack(t *testing.T) {
	entry := func(line string) *templatePipelineEntry {
		return &templatePipelineEntry{line: line, labels: map[string]templateLabel{"env": {value: "dev"}}}
	}
	re := regexp.MustCompile(`(?P<env>[a-z]+) (?P<path>/[a-z]*)(?P<empty>X?)`)
	e := entry("get /a")
	templateParse(&logqlpkg.ParserStage{Type: logqlpkg.ParserRegexp, Param: re.String()}, re, e)
	want := map[string]string{"env": "dev", "env_extracted": "get", "path": "/a", "empty": ""}
	if got := e.flat(); !maps.Equal(got, want) || e.labels["path"].category != categoryParsed {
		t.Errorf("regexp: %v, want %v", got, want)
	}
	e = entry("GET")
	templateParse(&logqlpkg.ParserStage{Type: logqlpkg.ParserRegexp, Param: re.String()}, re, e)
	if got := e.flat(); len(got) != 1 {
		t.Errorf("regexp without a match: %v", got)
	}
	e = entry(`{"_entry":"line","k":"v","env":"e"}`)
	templateParse(&logqlpkg.ParserStage{Type: logqlpkg.ParserUnpack}, nil, e)
	if got := e.flat(); e.line != "line" || got["k"] != "v" || got["env_extracted"] != "e" {
		t.Errorf("unpack: %q %v", e.line, got)
	}
	e = entry("not json")
	templateParse(&logqlpkg.ParserStage{Type: logqlpkg.ParserUnpack}, nil, e)
	if e.line != "not json" || !e.hasError() {
		t.Errorf("unpack of a line that is no object: %q %v", e.line, e.flat())
	}
	e = entry(`{"a":"b"}`)
	templateParse(&logqlpkg.ParserStage{Type: logqlpkg.ParserUnpack}, nil, e)
	if got := e.flat(); e.line != `{"a":"b"}` || len(got) != 1 {
		t.Errorf("unpack of an object without _entry: %q %v", e.line, got)
	}
}

// FuzzTemplatePatternParse holds that the pattern parser ends on any expression and line and adds only the names its
// captures hold.
func FuzzTemplatePatternParse(f *testing.F) {
	for _, s := range [][2]string{{`<a> <b>`, "x y"}, {`get <p> <_>`, "get /a b"}, {`<a><b>`, "ab"}, {`<d>ms`, "1ms"}, {`<_>`, ""}, {`a<é>b`, "aéb"}} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, pattern, line string) {
		labels, parsed := map[string]string{}, map[string]bool{}
		templatePatternParse(pattern, line, labels, parsed)
		names := map[string]bool{}
		for _, n := range logqlpkg.PatternNodes(pattern) {
			if n.Capture {
				names[n.Text] = true
			}
		}
		for name := range labels {
			if !names[name] || name == "_" {
				t.Fatalf("%q over %q added %q", pattern, line, name)
			}
		}
	})
}

// A metric whose series keep a label a label_format writes or renames, with no grouping that leaves it out, is turned
// to the template pipeline evaluator (errLabelFormatSeries); a grouping that leaves it out, a label_format no answer
// reads, a log query keep the native route. absent_over_time over a template is answered through its presence query.
//
// conformance: semantics/label-format-label-missing-from-metric-series, semantics/template-function-parsers-and-unwrap
func TestLabelFormatSeriesRefusal(t *testing.T) {
	p := lineFormatProxy(t, newLineFormatBackend(t), true)
	for q, want := range map[string]bool{
		`count_over_time({app="a"} | label_format x="lit" [1m])`:                                                          true,
		`count_over_time({app="a"} | label_format x="{{ .env }}" [1m])`:                                                   true,
		`count_over_time({app="a"} | label_format x=env [1m])`:                                                            true,
		`sort(count_over_time({app="a"} | label_format x="lit" [1m]))`:                                                    true,
		`sum by (x) (count_over_time({app="a"} | label_format x="lit" [1m]))`:                                             false,
		`sum by (env) (count_over_time({app="a"} | label_format x="lit" [1m]))`:                                           false,
		`count_over_time({app="a"} | label_format x="lit" [1m]) by (env)`:                                                 false,
		`count_over_time({app="a"} | label_format x="lit" | drop x [1m])`:                                                 false,
		`count_over_time({app="a"} | label_format x="lit" [1m]) / count_over_time({app="a"} [1m])`:                        true,
		`sum by (env) (count_over_time({app="a"} | label_format x="lit" [1m]) / on(env) count_over_time({app="a"} [1m]))`: false,
		`sum by (env) (count_over_time({app="a"} | label_format x="lit" [1m]) / count_over_time({app="a"} [1m]))`:         true,
		`sum_over_time({app="a"} | label_format n=env | unwrap n [1m])`:                                                   true,
		`sum_over_time({app="a"} | label_format x="lit" | unwrap d [1m])`:                                                 true,
		`{app="a"} | label_format x="lit"`:                                                                                false,
		`count_over_time({app="a"} [1m])`:                                                                                 false,
	} {
		err := p.templateRootRefusal(t.Context(), q, false)
		if got := err == errLabelFormatSeries; got != want {
			t.Errorf("%s: %v, want %v", q, err, want)
		}
	}
	// A json parser with expressions after the label_format is run by the evaluator (TestTemplateExpressionParsersMatchLoki):
	// over lines that are not JSON each entry carries JSONParserErr, and a metric over them is Loki's pipeline error.
	for _, q := range []string{`count_over_time({app="web"} | label_format x="lit" | json y="a" [1m])`} {
		for _, req := range []string{
			"/loki/api/v1/query?" + url.Values{"query": {q}, "time": {"1767225602"}}.Encode(),
			"/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {"1767225600"}, "end": {"1767225602"}, "step": {"1"}}.Encode(),
		} {
			if res := doCompatProxyRequest(p, req, nil); res.Code != http.StatusBadRequest || !strings.Contains(res.Body.String(), "pipeline error: 'JSONParserErr'") {
				t.Errorf("%s: %d %s", req, res.Code, res.Body)
			}
		}
	}
	for q, want := range map[string]bool{
		`absent_over_time({app="a"} | label_format x="{{ .env | upper }}" |= "x" [1m])`: true,
		`label_replace(absent_over_time({app="a"} [1m]), "y", "", "", "")`:              true,
		`sum(absent_over_time({app="a"} [1m]))`:                                         true,
		`count_over_time({app="a"} [1m])`:                                               false,
		`{app="a"`:                                                                      false,
	} {
		if got := absentRoot(q); got != want {
			t.Errorf("absentRoot(%s): %v, want %v", q, got, want)
		}
	}
}

// TestTemplateGroupedRead holds which label_format metrics read the prefix's series summed by the labels the stages
// and the sum read (one series per group, the stages run once per group), and which read every series.
//
// conformance: semantics/label-format-label-missing-from-metric-series
func TestTemplateGroupedRead(t *testing.T) {
	for q, want := range map[string]string{
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .level | ToUpper }}" [5m]))`:               "level",
		`sum by (x, env) (count_over_time({app="a"} | label_format x="{{ .level | ToUpper }}" [5m]))`:          "level,env",
		`sum(count_over_time({app="a"} | label_format x="{{ .env }}" | x="DEV" [1m]))`:                         "env,x",
		`sum by (y) (count_over_time({app="a"} | label_format y=env | drop z="1" [1m]))`:                       "env,z",
		`sum by (x) (bytes_over_time({app="a"} | label_format x="lit" [1m]))`:                                  "",
		`sum without (x) (count_over_time({app="a"} | label_format x="{{ .env }}" [1m]))`:                      "-",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ index . \"env\" }}" [1m]))`:                "-",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | __error__="" [1m]))`:            "-",
		`avg by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" [1m]))`:                           "-",
		`count_over_time({app="a"} | label_format x="{{ .env }}" [1m])`:                                        "-",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | keep x, env="b" [1m]))`:         "env",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | decolorize [1m]))`:              "env",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}", z=x [1m]))`:                      "env,x",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | line_format "y" [1m]))`:         "env",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | label_format y=x [1m]))`:        "env,x",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | label_format w=x [1m]))`:        "env,x",
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ .env }}" | label_format v="{{.x}}" [1m]))`: "env,x",
	} {
		plan := templatePipelinePlanOf(q, false)
		got := "-"
		if plan != nil && plan.labelOnly {
			builder := &orderedJSONMetricPlan{function: string(plan.rangeOp), window: plan.window}
			if len(plan.aggs) > 0 && plan.aggs[0].Op == logqlpkg.VectorSum {
				builder.aggregated, builder.grouping = true, plan.aggs[0].Grouping
			}
			if names, ok := templateGroupedRead(plan, builder); ok {
				got = strings.Join(names, ",")
			}
		}
		if got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}

// FuzzTemplateLogfmtStrict holds the --strict reading of logfmt on any line: it never panics, an error names a position
// on the line (1 to its length + 1), and a line it reads without an error gives the pairs the lenient reading gives
// (a --strict window none of whose lines it rejects is read as the window without the flag).
//
// conformance: semantics/template-function-parsers-and-unwrap, semantics/logfmt-flags-bare-metric-identity
func FuzzTemplateLogfmtStrict(f *testing.F) {
	for _, s := range []string{`a=1 b= c="q z" d e=1`, `a=1 b="open`, `a=1 =x`, `k"y=1`, `b=x"y`, `b=x=y`, `b="\q"`, `b="x"c=2`, "é=1 \xff=2", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, line string) {
		var strict, lenient [][2]string
		details := templateLogfmtStrictPairs(line, func(k, v string) bool { strict = append(strict, [2]string{k, v}); return true })
		if details != "" {
			var pos int
			if _, err := fmt.Sscanf(details, "logfmt syntax error at pos %d :", &pos); err != nil || pos < 1 || pos > len(line)+1 {
				t.Fatalf("%q: %q", line, details)
			}
			return
		}
		lokiLogfmtPairs(line, func(k, v string) { lenient = append(lenient, [2]string{k, v}) })
		if !slices.Equal(strict, lenient) {
			t.Fatalf("%q: strict %q, lenient %q", line, strict, lenient)
		}
	})
}

// A bare value holding '=' or '"' is Loki's strict logfmt syntax error, the character named in single quotes at its
// position (TestTemplateExpressionParsersMatchLoki records Loki's engine on the same class).
//
// conformance: semantics/template-function-parsers-and-unwrap
func TestTemplateLogfmtStrictBareValueErrors(t *testing.T) {
	for line, want := range map[string]string{
		`a=b=c`:    "logfmt syntax error at pos 4 : unexpected '='",
		`a=b"c`:    `logfmt syntax error at pos 4 : unexpected '"'`,
		`x=1 a=b=`: "logfmt syntax error at pos 8 : unexpected '='",
	} {
		if got := templateLogfmtStrictPairs(line, func(string, string) bool { return true }); got != want {
			t.Errorf("%s: %q, want %q", line, got, want)
		}
	}
}
