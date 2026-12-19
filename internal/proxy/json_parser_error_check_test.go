package proxy

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// Which range aggregations of a query fail on a line Loki's JSON parser rejects, as Loki's engine answers them
// (recorded with the Loki oracle: internal/querycorpus testdata/parser-error-wrappers-loki-diff.jsonl.gz). Every
// function keeps the error; only a sum without grouping directly over rate or count_over_time spares Loki the parse,
// and absent_over_time, a filter on __error__ and a drop of __error__ never reach it.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONErrorProbes(t *testing.T) {
	const leaf = `rate({job="sp"} | json [1m])`
	for _, tc := range []struct {
		query  string
		probes int
		offset time.Duration
	}{
		{leaf, 1, 0},
		{`sort(rate({job="sp"} | JSON [1m]))`, 1, 0},
		{`sort(rate({job="sp"} | Json [1m]))`, 1, 0},
		{`sort(sum by (detected_level) (count_over_time({job="sp"} | json [1m])))`, 1, 0},
		{`sort(` + leaf + `)`, 1, 0},
		{`sort_desc(` + leaf + `)`, 1, 0},
		{`topk(2, ` + leaf + `)`, 1, 0},
		{`bottomk(2, ` + leaf + `)`, 1, 0},
		{`sum by (app) (` + leaf + `)`, 1, 0},
		{`max by (app) (` + leaf + `)`, 1, 0},
		{`avg(` + leaf + `)`, 1, 0},
		{`count by (pod) (` + leaf + `)`, 1, 0},
		{`label_replace(` + leaf + `, "dst", "$1", "app", "(.*)")`, 1, 0},
		{leaf + ` * 2`, 1, 0},
		{`2 * ` + leaf, 1, 0},
		{leaf + ` > 0`, 1, 0},
		{leaf + ` + ` + leaf, 2, 0},
		{leaf + ` and count_over_time({job="ok"}[1m])`, 1, 0},
		{`count_over_time({job="ok"}[1m]) or ` + leaf, 1, 0},
		{`sort(sum by (app) (` + leaf + `))`, 1, 0},
		{`sum(sum by (app) (` + leaf + `))`, 1, 0},
		{`max(sort(` + leaf + `))`, 1, 0},
		{`rate({job="sp"} | json [1m] offset 40m)`, 1, 40 * time.Minute},
		{`sort(count_over_time({job="sp"} | json [5m] offset 1h))`, 1, time.Hour},
		{`sum by (app) (bytes_over_time({job="sp"} | json [1m]))`, 1, 0},
		// Loki does not parse: no label is required.
		{`sum(` + leaf + `)`, 0, 0},
		{`sort(sum(` + leaf + `))`, 0, 0},
		{`topk(1, sum(` + leaf + `))`, 0, 0},
		{`sum(` + leaf + `) + sum(` + leaf + `)`, 0, 0},
		{`sum(count_over_time({job="sp"} | json [1m]))`, 0, 0},
		// No error reaches the result.
		{`absent_over_time({job="sp"} | json [1m])`, 0, 0},
		{`rate({job="sp"} | json | __error__="" [1m])`, 0, 0},
		{`sort(rate({job="sp"} | json | __error__!="JSONParserErr" [1m]))`, 0, 0},
		{`rate({job="sp"} | json | drop __error__, __error_details__ [1m])`, 0, 0},
		{`rate({job="sp"} | logfmt [1m])`, 0, 0},
		{`rate({job="sp"} [1m])`, 0, 0},
		{`count_over_time({job="sp"} | regexp "(?P<a>x)" [1m])`, 0, 0},
		// A shape the evaluator does not compile is not checked (it answers as before).
		{`sum_over_time({job="sp"} | json | unwrap n [1m])`, 0, 0},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		probes := jsonErrorProbes(expr)
		if len(probes) != tc.probes {
			t.Errorf("%s: %d probes, want %d", tc.query, len(probes), tc.probes)
			continue
		}
		for _, p := range probes {
			if p.offset != tc.offset || p.window <= 0 {
				t.Errorf("%s: offset %s window %s, want offset %s", tc.query, p.offset, p.window, tc.offset)
			}
		}
	}
}

// A line_format or label_format that ends the pipeline neither clears nor sets __error__ on a line the parser
// rejected, so the failure is the one of the pipeline without it (recorded Loki answers:
// internal/querycorpus testdata/parser-error-failfast-loki-diff.jsonl.gz). A sum without grouping spares Loki the
// parse under a line_format, and not under a label_format, which needs every label. A stage between the parser and
// a label filter or a drop is not stripped: its labels or its line may change what they read.
//
// conformance: semantics/json-parser-error-fail-fast
func TestJSONErrorProbesFormatStages(t *testing.T) {
	for _, tc := range []struct {
		query    string
		probes   int
		noLabels bool
	}{
		{`sum by (app) (count_over_time({job="sp"} | json | line_format "{{.method}}" [1m]))`, 1, false},
		{`sum by (x) (bytes_over_time({job="sp"} | json | label_format x="{{.app}}" [1m]))`, 1, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x=app [1m]))`, 1, false},
		{`rate({job="sp"} | json | line_format "{{.a}}" [1m])`, 1, false},
		{`sum by (app) (rate({job="sp"} | json | line_format "{{.a}}" | label_format x="{{.b}}" [1m]))`, 1, false},
		{`sum by (app) (rate({job="sp"} | json | line_format "{{.a | upper}}" [1m]))`, 1, false},
		{`sum by (app) (rate({job="sp"} | json | line_format "{{ printf \"%s\" .a }}" [1m]))`, 1, false},
		{`stddev(count_over_time({job="sp"} | json [1m]))`, 1, false},
		{`topk(2, sum by (app) (rate({job="sp"} | json | line_format "{{.a}}" [1m])))`, 1, false},
		{`rate({job="sp"} | json | label_format x="{{.a}}" [1m] offset 40m)`, 1, false},
		// A sum without grouping: no label is required under a line_format, every label under a label_format.
		{`sum(count_over_time({job="sp"} | json | line_format "{{.a}}" [1m]))`, 0, true},
		{`sum(bytes_over_time({job="sp"} | json | label_format x="{{.a}}" [1m]))`, 1, false},
		{`sum(bytes_over_time({job="sp"} | json | line_format "{{.a}}" | label_format x="{{.a}}" [1m]))`, 1, false},
		// A label_format's reads join the grouping's and the filters' as the parser's hints (recorded Loki answers); a
		// template that reads no label adds none.
		{`sum(count_over_time({job="sp"} | json | label_format x="const" [1m]))`, 0, true},
		{`sum by (app) (count_over_time({job="sp"} | json | label_format x="const" [1m]))`, 1, false},
		{`sum(count_over_time({job="sp"} | json | label_format x=a, y="{{.b}}" [1m]))`, 1, false},
		{`sum(count_over_time({job="sp"} | json | label_format x="{{ . }}" [1m]))`, 1, false},
		// After a label_format, the filters, drops, keeps and format stages that follow are its tail: they run on each
		// failing row (recorded Loki answers: semantics/parser-error-label-filter-after-format). A filter or a drop of
		// __error__ in it lets Loki answer: not checked. Without a label_format, a filter after a line_format stays in
		// the plan, which does not compile it: not checked, as before.
		{`sum by (app) (rate({job="sp"} | json | line_format "{{.a}}" | a="x" [1m]))`, 0, false},
		{`sum by (app) (rate({job="sp"} | json | label_format x="{{.a}}" | x="y" [1m]))`, 1, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.a}}" | x!="y" or x=~"z.*" | keep x [1m]))`, 1, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x=a | drop b | line_format "{{.x}}" |= "q" [1m]))`, 1, false},
		{`sum(count_over_time({job="sp"} | json | label_format x="const" | x="const" [1m]))`, 1, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.a}}" | x="y" | __error__="" [1m]))`, 0, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.a}}" | __error__!="" [1m]))`, 0, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.a}}" | drop __error__, __error_details__ [1m]))`, 0, false},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.a}}" | logfmt | x="y" [1m]))`, 0, false},
		{`sum by (app) (rate({job="sp"} | json | line_format "{{.a}}" | drop __error__, __error_details__ [1m]))`, 0, false},
		{`sum by (app) (rate({job="sp"} | line_format "{{.a}}" | json [1m]))`, 0, false},
		// The error is filtered or dropped before the format stage: Loki answers.
		{`sum by (app) (rate({job="sp"} | json | __error__="" | line_format "{{.a}}" [1m]))`, 0, false},
		{`sum by (app) (rate({job="sp"} | json | drop __error__, __error_details__ | label_format x="{{.a}}" [1m]))`, 0, false},
		{`sum by (app) (rate({job="sp"} | json | a="x" | line_format "{{.a}}" [1m]))`, 1, false},
		// No parser, or one that never fails the metric.
		{`sum by (app) (rate({job="sp"} | line_format "{{.a}}" [1m]))`, 0, false},
		{`sum by (app) (rate({job="sp"} | logfmt | line_format "{{.a}}" [1m]))`, 0, false},
		// A label_format that writes an internal label replaces the error: not read as a plain rewrite.
		{`sum by (app) (rate({job="sp"} | json | label_format __error__="x" [1m]))`, 0, false},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		probes := jsonErrorProbes(expr)
		if len(probes) != tc.probes {
			t.Errorf("%s: %d probes, want %d", tc.query, len(probes), tc.probes)
			continue
		}
		for _, p := range probes {
			if p.plan.noLabels != tc.noLabels {
				t.Errorf("%s: noLabels %v, want %v", tc.query, p.plan.noLabels, tc.noLabels)
			}
		}
	}
}

// A label filter the ordered plan does not compile (a number, duration or byte size comparison, an `and` or `or` of
// filters) starts the probe's tail: the template evaluator runs it on each failing row as Loki does, so a failing
// line that parsed the label before it failed and passes the comparison fails the metric with JSONParserErr
// (recorded Loki answers: internal/querycorpus plan-loki-vl-metric-diff.jsonl.gz, `| json | status >= 500`). The
// labels it reads join the parser's hints, so a sum without grouping parses for them.
//
// conformance: semantics/delegated-metric-status-differs
func TestJSONErrorProbesNumericFilterTail(t *testing.T) {
	for _, tc := range []struct {
		query    string
		probes   int
		tail     int
		reads    []string
		noLabels bool
	}{
		{`count_over_time({app="a"} | json | status >= 500 [5m])`, 1, 1, []string{"status"}, false},
		{`sum(count_over_time({app="a"} | json | status == 200 [1m]))`, 1, 1, []string{"status"}, false},
		{`sum by (app) (count_over_time({app="a"} | json | status!=999999 [5m]))`, 1, 1, []string{"status"}, false},
		{`rate({app="a"} | json | status>=200 and status<300 [5m])`, 1, 1, []string{"status", "status"}, false},
		{`sum by (level) (count_over_time({app="a"} | json | (v=` + "`x`" + ` or p=` + "`y`" + `), level!="debug" [1m]))`, 1, 1, []string{"v", "p", "level"}, false},
		{`sum(count_over_time({app="a"} | json | d >= 1s [1m]))`, 1, 1, []string{"d"}, false},
		{`sum(count_over_time({app="a"} | json | b > 1KB [1m]))`, 1, 1, []string{"b"}, false},
		// A filter the plan compiles stays in the plan; one on __error__ lets Loki answer: not checked.
		{`count_over_time({app="a"} | json | status="500" [5m])`, 1, 0, nil, false},
		{`count_over_time({app="a"} | json | status >= 500 | __error__="" [5m])`, 0, 0, nil, false},
		// A numeric filter before the parser reads stream labels: no tail, the plan does not compile it.
		{`count_over_time({app="a"} | status >= 500 | json [5m])`, 0, 0, nil, false},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		probes := jsonErrorProbes(expr)
		if len(probes) != tc.probes {
			t.Errorf("%s: %d probes, want %d", tc.query, len(probes), tc.probes)
			continue
		}
		for _, p := range probes {
			if len(p.tail) != tc.tail || !p.tailFilters != (tc.tail == 0) || !slices.Equal(p.tailReads, tc.reads) || p.plan.noLabels != tc.noLabels {
				t.Errorf("%s: tail %d filters %v reads %v noLabels %v, want tail %d reads %v noLabels %v", tc.query,
					len(p.tail), p.tailFilters, p.tailReads, p.plan.noLabels, tc.tail, tc.reads, tc.noLabels)
			}
		}
	}
}

// The labels the probe asks the parser for are the grouping's, the filters' and a label_format's reads, not a
// line_format's.
//
// conformance: semantics/json-parser-error-fail-fast
func TestJSONErrorProbeParserHints(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []string // nil: every label
	}{
		{`sum by (method) (count_over_time({job="sp"} | json | label_format x="{{.path}}" [1m]))`, []string{"method", "path"}},
		{`sum by (x) (count_over_time({job="sp"} | json | label_format x=method [1m]))`, []string{"method", "x"}},
		{`sum(count_over_time({job="sp"} | json | label_format x=path, y="{{.method}}-{{.path}}" [1m]))`, []string{"method", "path"}},
		{`sum by (method) (count_over_time({job="sp"} | json | line_format "{{.path}}" [1m]))`, []string{"method"}},
		{`sum by (method) (count_over_time({job="sp"} | json | line_format "{{.path}}" | label_format x="{{.a}}" [1m]))`, []string{"a", "method"}},
		{`sum(count_over_time({job="sp"} | json | label_format x="{{ . }}" [1m]))`, nil},
		{`rate({job="sp"} | json | label_format x="{{.path}}" [1m])`, nil},
		{`sum without (pod) (rate({job="sp"} | json | label_format x="{{.path}}" [1m]))`, nil},
		// A filter after the label_format asks for its labels too, the one the label_format wrote included (recorded:
		// `sum(... | label_format x="{{.method}}" | x!="POST")` fails on a line cut after method, the same without the
		// filter answers); a drop, a keep and a line filter add none.
		{`sum(count_over_time({job="sp"} | json | label_format x="{{.method}}" | x!="POST" [1m]))`, []string{"method", "x"}},
		{`sum by (method) (count_over_time({job="sp"} | json | label_format x="{{.path}}" | a="1" or b=~"2" [1m]))`, []string{"a", "b", "method", "path"}},
		{`sum by (method) (count_over_time({job="sp"} | json | label_format x="{{.path}}" | drop c | keep x, method |= "q" [1m]))`, []string{"method", "path"}},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		probes := jsonErrorProbes(expr)
		if len(probes) != 1 {
			t.Errorf("%s: %d probes", tc.query, len(probes))
			continue
		}
		var got []string
		for name := range probes[0].plan.required {
			got = append(got, name)
		}
		sort.Strings(got)
		if probes[0].plan.required == nil && tc.want != nil || tc.want != nil && !slices.Equal(got, tc.want) {
			t.Errorf("%s: parser hints %v (nil %v), want %v", tc.query, got, probes[0].plan.required == nil, tc.want)
		}
		if probes[0].plan.required != nil && tc.want == nil {
			t.Errorf("%s: parser hints %v, want every label", tc.query, got)
		}
	}
}

// The proxy's mark (logsql.JSONMark: literal replacements, no regular expression on the lines) marks the lines a
// query's own unpack_json reads, and leaves alone a query it cannot follow.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONErrorMarkSpec(t *testing.T) {
	got, ok := jsonErrorMarkSpec.MarkStats(`a:=b | unpack_json | stats by (_stream) count() as c`)
	if !ok || !strings.Contains(got, "stats by (_stream, "+jsonValidField+") count() as c") || strings.Contains(got, "_msg:~") {
		t.Fatalf("the mark (with no regular expression on the lines): %v %s", ok, got)
	}
	var c *jsonErrorCheck
	if got := c.rawRowsQuery(`a:=b | unpack_json`); got != `a:=b | unpack_json` {
		t.Errorf("a nil check rewrote %q", got)
	}
	c = &jsonErrorCheck{}
	for in, marked := range map[string]bool{
		`a:=b | unpack_json`:                                   true,
		`a:=b | unpack_json | fields _time, _msg`:              true, // a keep stage keeps the mark
		`a:=b | unpack_json | stats count()`:                   false,
		`a:=b | fields _time, _stream, _msg, level, app, app*`: false,
	} {
		if got := c.rawRowsQuery(in); strings.Contains(got, jsonErrorField) != marked {
			t.Errorf("rawRowsQuery(%q) = %q, marked %v", in, got, marked)
		}
	}
	if q, ok := jsonErrorMarkSpec.Lookup(`a:=b`, DefaultJSONErrorCheckLookupRows, "__lvp_window_phase"); !ok || !strings.Contains(q, "limit 8") {
		t.Errorf("lookup %v %s", ok, q)
	}
}

// A stats query is marked in every stats pipe, and a query whose pipes after the stats could mix or drop the marked
// groups is left alone; the strip takes the marked groups out and the empty mark off the others.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONCountingStatsQuery(t *testing.T) {
	c := &jsonErrorCheck{}
	params := func(q string) map[string][]string { return map[string][]string{"query": {q}, "step": {"60s"}} }
	for in, want := range map[string]string{
		`a:=b | unpack_json | stats by (_stream) count() as i | math i/60 as r | stats by (app) sum(r)`: `| stats by (_stream, __vlp) count() as i | math i/60 as r | stats by (app, __vlp) sum(r)`,
		`a:=b | unpack_json | stats count() as c`:                                                       `| stats by (__vlp) count() as c`,
		`a:=b | unpack_json | stats by (app) count() as c | sort by (c desc) | limit 2`:                 "",
		`a:=b | unpack_json | limit 9`:                                                                  "",
	} {
		sent, strip, ok := c.jsonCountingStatsQuery(t.Context(), "/select/logsql/stats_query_range", params(in))
		if ok != (want != "") {
			t.Errorf("%s: rewritten %v", in, ok)
			continue
		}
		if !ok {
			if sent.Get("query") != in || strip != nil {
				t.Errorf("%s: changed to %q", in, sent.Get("query"))
			}
			continue
		}
		if q := sent.Get("query"); !strings.HasSuffix(q, want) || !strings.Contains(q, "replace (") {
			t.Errorf("%s:\n got %q\nwant suffix %q", in, q, want)
		}
	}
	if _, _, ok := c.jsonCountingStatsQuery(t.Context(), "/select/logsql/query", params(`a:=b | unpack_json | stats count()`)); ok {
		t.Error("a raw-row read was rewritten as a stats query")
	}
	off := context.WithValue(t.Context(), jsonErrorMarkOffKey{}, true)
	if _, _, ok := c.jsonCountingStatsQuery(off, "/select/logsql/stats_query", params(`a:=b | unpack_json | stats count()`)); ok {
		t.Error("a read the evaluator owns was rewritten")
	}
	var nilCheck *jsonErrorCheck
	if _, _, ok := nilCheck.jsonCountingStatsQuery(t.Context(), "/select/logsql/stats_query", params(`a:=b | unpack_json | stats count()`)); ok {
		t.Error("a nil check rewrote a query")
	}

	_, strip, _ := c.jsonCountingStatsQuery(t.Context(), "/select/logsql/stats_query_range", params(`a:=b | unpack_json | stats by (app) count() as c`))
	clean := []byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","app":"api","__vlp":"1"},"values":[[60,"2"]]}]}}`)
	out, hits, err := strip(clean)
	if err != nil || len(hits) != 0 || string(out) != `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","app":"api"},"values":[[60,"2"]]}]}}` {
		t.Errorf("a clean answer: %s %v %v", out, hits, err)
	}
	marked := []byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","app":"api","__vlp":"1"},"values":[[60,"2"]]},{"metric":{"__name__":"c","app":"api","__vlp":""},"values":[[120,"1"],[180,"1"]]}]}}`)
	out, hits, err = strip(marked)
	if err != nil || len(hits) != 2 {
		t.Fatalf("a marked answer: %s %v %v", out, hits, err)
	}
	var body struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(out, &body); err != nil || len(body.Data.Result) != 1 || body.Data.Result[0].Metric[jsonValidField] != "" || body.Data.Result[0].Metric["app"] != "api" {
		t.Errorf("a marked answer kept %s", out)
	}
	if got, want := hits[0], (jsonErrorHit{from: time.Unix(60, 0), to: time.Unix(240, 0)}); !got.from.Equal(want.from) || !got.to.Equal(want.to) {
		t.Errorf("first hit %v, want %v", got, want)
	}
	for _, broken := range []string{
		`{"__vlp":""`,
		`{"data":"x","__vlp":""}`,
		`{"data":{"result":"x"},"__vlp":""}`,
		`{"data":{"result":[{"metric":"x"}]},"__vlp":""}`,
	} {
		if _, _, err := strip([]byte(broken)); err == nil {
			t.Errorf("a broken body was read: %s", broken)
		}
	}
	instant := []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"c","__vlp":""},"value":[300,"1"]}]}}`)
	_, strip, _ = c.jsonCountingStatsQuery(t.Context(), "/select/logsql/stats_query", params(`a:=b | unpack_json | stats count() as c`))
	if _, hits, err := strip(instant); err != nil || len(hits) != 1 || !hits[0].from.IsZero() {
		t.Errorf("an instant marked answer: %v %v", hits, err)
	}
}

// A raw row's mark is taken off the row and its time recorded.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONTakeRawRow(t *testing.T) {
	c := &jsonErrorCheck{}
	entry := map[string]interface{}{"_msg": "x", jsonErrorField: "1"}
	c.takeRawRowEntry(entry, 5)
	c.takeRawRowEntry(map[string]interface{}{"_msg": "{}"}, 6)
	if _, ok := entry[jsonErrorField]; ok || len(c.rawHits) != 1 || c.rawHits[0].from.UnixNano() != 5 {
		t.Errorf("entry %v hits %v", entry, c.rawHits)
	}
	// A row the read's filters kept for the check only (a line cut inside its object) is a hit and counts nowhere.
	for _, tc := range []struct {
		mark           string
		marked, exempt bool
	}{{"1", true, false}, {jsonExemptMark, true, true}, {"", false, false}} {
		e := map[string]interface{}{"_msg": `{"a":"b"`}
		raw := `{"_msg":"x"}`
		if tc.marked {
			e[jsonErrorField] = tc.mark
			raw = `{"_msg":"x","` + jsonErrorField + `":"` + tc.mark + `"}`
		}
		hits := len(c.rawHits)
		marked, exempt := c.takeRawRowEntry(e, 7)
		_, left := e[jsonErrorField]
		if marked != tc.marked || exempt != tc.exempt || left || (len(c.rawHits) > hits) != tc.marked {
			t.Errorf("mark %q: marked %v exempt %v left %v hits %d -> %d", tc.mark, marked, exempt, left, hits, len(c.rawHits))
		}
		v, err := fj.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if tc.marked && (c.takeRawRowMark(v, 8) != tc.exempt || v.Exists(jsonErrorField)) {
			t.Errorf("raw mark %q: exempt not %v or the mark stays", tc.mark, tc.exempt)
		}
	}
	c.rawHits = c.rawHits[:1]
	var nilCheck *jsonErrorCheck
	nilCheck.takeRawRowEntry(entry, 1)
	for i := 0; i < DefaultJSONErrorCheckMaxHits+5; i++ {
		c.takeRawRowEntry(map[string]interface{}{jsonErrorField: "1"}, int64(i))
	}
	if len(c.rawHits) != DefaultJSONErrorCheckMaxHits {
		t.Errorf("%d hits kept, want the bound %d", len(c.rawHits), DefaultJSONErrorCheckMaxHits)
	}
}

// The one-pass read of a raw row finds the mark wherever VictoriaLogs places the field (first, middle, last,
// absent), reads the time, stream and level as the lookups do (first of a repeated key, a non-string field as
// absent, a mark of any value type), and takes the mark off the row.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONRawRowHeadFindsMarkAnywhere(t *testing.T) {
	const (
		timeField   = `"_time":"2024-01-01T00:00:00Z"`
		streamField = `"_stream":"{app=\"a\"}"`
		levelField  = `"level":"info"`
		msgField    = `"_msg":"x"`
		mark        = `"` + jsonErrorField + `":"1"`
	)
	row := func(fields ...string) string { return "{" + strings.Join(fields, ",") + "}" }
	c := &jsonErrorCheck{}
	var p fj.Parser
	for _, tc := range []struct {
		name   string
		line   string
		marked bool
		stream string
		level  string
		ts     string
	}{
		{"mark first", row(mark, timeField, streamField, levelField, msgField), true, `{app="a"}`, "info", "2024-01-01T00:00:00Z"},
		{"mark middle", row(timeField, streamField, mark, levelField, msgField), true, `{app="a"}`, "info", "2024-01-01T00:00:00Z"},
		{"mark last", row(msgField, levelField, streamField, timeField, mark), true, `{app="a"}`, "info", "2024-01-01T00:00:00Z"},
		{"mark absent", row(timeField, streamField, levelField, msgField), false, `{app="a"}`, "info", "2024-01-01T00:00:00Z"},
		{"mark of another type", row(timeField, `"`+jsonErrorField+`":true`), true, "", "", "2024-01-01T00:00:00Z"},
		{"no level, no stream", row(timeField, mark), true, "", "", "2024-01-01T00:00:00Z"},
		{"first of a repeated key wins", row(`"level":"warn"`, timeField, levelField, `"level":"error"`), false, "", "warn", "2024-01-01T00:00:00Z"},
		{"a non-string field reads as absent", row(`"level":5`, `"_time":7`, `"_stream":null`, mark), true, "", "", ""},
		{"an escaped key is read unescaped", row(`"_ti\u006de":"t"`, `"__lvp_p\u0065rr":"1"`), true, "", "", "t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := p.Parse(tc.line)
			if err != nil {
				t.Fatal(err)
			}
			gotTS, gotStream, gotLevel, marked := c.rawRowHead(v)
			if marked != tc.marked || string(gotTS) != tc.ts || string(gotStream) != tc.stream || string(gotLevel) != tc.level {
				t.Fatalf("got time %q stream %q level %q marked %v, want %q %q %q %v", gotTS, gotStream, gotLevel, marked, tc.ts, tc.stream, tc.level, tc.marked)
			}
			// The same fields read by lookup: the one-pass read changes no answer.
			if string(v.GetStringBytes("_time")) != tc.ts || string(v.GetStringBytes("_stream")) != tc.stream || string(v.GetStringBytes("level")) != tc.level || (v.Get(jsonErrorField) != nil) != tc.marked {
				t.Fatalf("the lookups read other fields than the one-pass read on %s", tc.line)
			}
			before := len(c.rawHits)
			if marked {
				c.takeRawRowMark(v, 9)
				if v.Get(jsonErrorField) != nil || len(c.rawHits) != before+1 || c.rawHits[before].from.UnixNano() != 9 {
					t.Errorf("the mark stays on the row or no hit recorded: %v", c.rawHits)
				}
			}
		})
	}
	// A request without a check reads the fields by lookup and never reports a mark.
	var none *jsonErrorCheck
	v, err := p.Parse(row(timeField, mark, levelField))
	if err != nil {
		t.Fatal(err)
	}
	if ts, _, level, marked := none.rawRowHead(v); marked || string(ts) != "2024-01-01T00:00:00Z" || string(level) != "info" {
		t.Errorf("no check: time %q level %q marked %v", ts, level, marked)
	}
	// A line that is not an object holds no field.
	v, err = p.Parse(`[1,2]`)
	if err != nil {
		t.Fatal(err)
	}
	if ts, stream, level, marked := c.rawRowHead(v); ts != nil || stream != nil || level != nil || marked {
		t.Errorf("an array line read as %q %q %q %v", ts, stream, level, marked)
	}
}

// The windows a probe reads follow Loki's evaluation: left-open, right-closed, moved back by the offset, and the
// step grid when the step is wider than the range.
//
// conformance: semantics/json-parser-error-under-wrappers
func TestJSONWindows(t *testing.T) {
	start := time.Unix(3600, 0)
	probe := &jsonErrorProbe{window: time.Minute, offset: 10 * time.Minute}
	instant := &unwrapCheck{instant: true, start: start, end: start}
	from, to, _ := instant.jsonWindows(probe)
	if want := start.Add(-11 * time.Minute).Add(time.Nanosecond); !from.Equal(want) {
		t.Errorf("from %s, want %s", from, want)
	}
	if want := start.Add(-10 * time.Minute).Add(time.Nanosecond); !to.Equal(want) {
		t.Errorf("to %s, want %s", to, want)
	}
	_, _, last := instant.jsonWindows(probe)
	for ts, visible := range map[time.Time]bool{
		start.Add(-10 * time.Minute):                      true,
		start.Add(-11 * time.Minute):                      false,
		start.Add(-11 * time.Minute).Add(time.Second):     true,
		start.Add(-10 * time.Minute).Add(time.Nanosecond): false,
	} {
		if got := instant.jsonVisible(ts.UnixNano(), probe, last); got != visible {
			t.Errorf("instant: %s visible %v, want %v", ts, got, visible)
		}
	}
	wide := &unwrapCheck{start: start, end: start.Add(10 * time.Minute), step: 3 * time.Minute}
	_, _, last = wide.jsonWindows(probe)
	if want := start.Add(9 * time.Minute); !last.Equal(want) {
		t.Errorf("last evaluation %s, want %s", last, want)
	}
	// Between two windows of a step wider than the range: no evaluation reads the line.
	if wide.jsonVisible(start.Add(-10*time.Minute).Add(90*time.Second).UnixNano(), probe, last) {
		t.Error("a line between two windows is visible")
	}
	if !wide.jsonVisible(start.Add(-10*time.Minute).Add(3*time.Minute).UnixNano(), probe, last) {
		t.Error("a line at an evaluation time is not visible")
	}
}

// A binary operation, a vector aggregation or label_replace is no bare range aggregation, whatever its text looks
// like: the text pattern read `count_over_time({job="ok"}[1m]) or rate({job="sp"} | json [1m])` as one selector
// running through the operator, and VictoriaLogs rejected the query it made (500 where Loki answers).
//
// conformance: semantics/json-parser-error-under-wrappers
func TestBareParserMetricSpecRejectsWrappedQueries(t *testing.T) {
	for _, q := range []string{
		`count_over_time({job="ok"}[1m]) or rate({job="sp", enc="json"} | json [1m])`,
		`rate({job="ok", enc="json"} | json [1m]) + rate({job="ok", enc="json"} | json [1m])`,
		`count_over_time({a="b"} | regexp "(?P<s>x)" [1m]) and count_over_time({a="b"} | regexp "(?P<s>x)" [1m])`,
		`label_replace(rate({a="b"} | json [1m]), "d", "$1", "a", "(.*)")`,
	} {
		if spec, ok := parseBareParserMetricCompatSpec(q); ok {
			t.Errorf("%s: read as a bare parser metric over %q", q, spec.baseQuery)
		}
	}
	if _, ok := parseBareParserMetricCompatSpec(`rate({a="b"} | json [1m])`); !ok {
		t.Error("a bare parser metric is no longer read")
	}
}

// FuzzJSONErrorProbesWrapperNesting nests fuzzed wrappers around error-producing and clean leaves and holds the
// decision to Loki's rule: every wrapper keeps a leaf's error, except a sum without grouping directly over a rate or
// count_over_time leaf (Loki does not parse), and the walk stays bounded.
func FuzzJSONErrorProbesWrapperNesting(f *testing.F) {
	for _, seed := range [][]byte{{0}, {1, 2, 3}, {4, 4, 4, 4}, {9, 0, 7}, {5, 6, 8, 1, 2}, make([]byte, 80)} {
		f.Add(seed, uint8(0))
		f.Add(seed, uint8(3))
	}
	leaves := []struct {
		text  string
		fails bool
		// sumFails is a leaf whose parse a sum without grouping directly over it does not spare Loki.
		sumFails bool
	}{
		{`rate({job="sp"} | json [1m])`, true, false},
		{`count_over_time({job="sp"} | json [5m] offset 10m)`, true, false},
		{`rate({job="sp"} | json | __error__="" [1m])`, false, false},
		{`absent_over_time({job="sp"} | json [1m])`, false, false},
		{`rate({job="sp"} | logfmt [1m])`, false, false},
		{`rate({job="sp"} | json | line_format "{{.a}}" [1m])`, true, false},
		{`count_over_time({job="sp"} | json | label_format x="{{.a}}" [5m] offset 10m)`, true, true},
		{`rate({job="sp"} | json | line_format "{{.a}}" | drop __error__ [1m])`, false, false},
		{`rate({job="sp"} | json | __error__="" | label_format x="{{.a}}" [1m])`, false, false},
	}
	wrappers := []string{
		`sort(%s)`, `sort_desc(%s)`, `topk(2, %s)`, `bottomk(1, %s)`, `max by (app) (%s)`, `avg(%s)`,
		`label_replace(%s, "d", "$1", "app", "(.*)")`, `%s * 2`, `2 - %s`, `%s > 0`, `sum by (app) (%s)`,
	}
	f.Fuzz(func(t *testing.T, path []byte, leafIndex uint8) {
		if len(path) > 48 {
			path = path[:48]
		}
		leaf := leaves[int(leafIndex)%len(leaves)]
		query, binary := leaf.text, 1
		sumOverLeaf := false
		for i, b := range path {
			switch {
			case b == 255 && binary < 4:
				query = "(" + query + ") + (" + query + ")"
				binary *= 2
			case b == 254 && i == 0:
				query = "sum(" + query + ")"
				sumOverLeaf = true
			default:
				query = strings.Replace(wrappers[int(b)%len(wrappers)], "%s", query, 1)
			}
		}
		expr, err := logqlpkg.Parse(query)
		if err != nil {
			t.Skip()
		}
		start := time.Now()
		probes := jsonErrorProbes(expr)
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("%s: %s", query, elapsed)
		}
		want := 0
		if leaf.fails && (!sumOverLeaf || leaf.sumFails) {
			want = binary
		}
		if want > DefaultJSONErrorCheckMaxProbes {
			want = DefaultJSONErrorCheckMaxProbes
		}
		if len(probes) != want {
			t.Fatalf("%s: %d probes, want %d", query, len(probes), want)
		}
	})
}

// TestJSONErrorCheckBoundsFollowFlags: the bounds of the JSON parser error check are the -json-error-check-* values
// of the proxy's execution limits, at the defaults the proxy held before they were flags. A lower value holds the walk
// and the memo to it, and a bound that held work back is reported.
// conformance: limits-group-d-resolver, operator-configurable-limits
func TestJSONErrorCheckBoundsFollowFlags(t *testing.T) {
	d := boundsOf(defaultExecutionLimits())
	for id, want := range map[limitspec.ID]int64{
		limitspec.JSONErrorProbes: 16, limitspec.JSONErrorProbeDepth: 64, limitspec.JSONErrorHits: 256,
		limitspec.JSONErrorLookups: 8, limitspec.JSONErrorLookupRows: 8, limitspec.JSONErrorMemoEntries: 4096,
		limitspec.JSONErrorMemoBytes: 16 << 20, limitspec.JSONErrorMemoTextBytes: 64 << 10,
	} {
		if got := d.Value(id); got != want {
			t.Errorf("%s default %d, want %d", id.Name(), got, want)
		}
	}
	cfg := ExecutionLimitsConfig{JSONErrorCheckMaxProbes: 1, JSONErrorCheckMaxHits: 2, JSONErrorCheckMemoMaxTextBytes: 8}
	l := resolveExecutionLimits(cfg)
	b := boundsOf(l)
	expr, err := logqlpkg.Parse(`rate({job="sp"} | json [1m]) + rate({job="sp"} | json [2m])`)
	if err != nil {
		t.Fatal(err)
	}
	if probes, truncated := jsonErrorProbesWithin(expr, b); len(probes) != 1 || !truncated {
		t.Errorf("with -json-error-check-max-probes=1: %d probes, truncated %v; want 1, true", len(probes), truncated)
	}
	if probes, truncated := jsonErrorProbesWithin(expr, d); len(probes) != 2 || truncated {
		t.Errorf("at the defaults: %d probes, truncated %v; want 2, false", len(probes), truncated)
	}
	var noted []limitspec.ID
	j := &jsonErrorCheck{bounds: b, onBound: func(id limitspec.ID) { noted = append(noted, id) }}
	for i := 0; i < 5; i++ {
		j.addRawHit(jsonErrorHit{})
	}
	if len(j.rawHits) != 2 || len(noted) != 1 || noted[0] != limitspec.JSONErrorHits {
		t.Errorf("%d hits kept, bounds reported %v; want 2 and the hits bound once", len(j.rawHits), noted)
	}
	m := &jsonMarkMemo{entries: map[string]jsonMarkedText{}}
	m.setBounds(b)
	calls := 0
	mark := func(q string) (string, bool) { calls++; return q, true }
	m.mark("longer than eight bytes", false, "t", mark)
	m.mark("longer than eight bytes", false, "t", mark)
	if calls != 2 {
		t.Errorf("a text above -json-error-check-memo-max-text-bytes marked %d times; want 2 (it is not kept)", calls)
	}
}

// The series a JSON parser error names carries the labels the label_format stages that end the pipeline write, as
// Loki's error does (recorded Loki answers: internal/querycorpus TestParserErrorFailFastMatchesLoki): a template
// writes its label even when it renders empty, a rename moves its source's value and writes nothing when the source
// is absent, a line_format alone adds no label. Both routes that answer such an error are held: the check's lookup
// (formatErrorLabels over the probe's trailing stages) and the template pipeline's prefix read
// (templatePrefixPipelineError over its stages).
//
// conformance: semantics/json-parser-error-fail-fast
func TestJSONErrorSeriesCarriesTrailingFormatLabels(t *testing.T) {
	failing := func() map[string]string {
		return map[string]string{"__error__": "JSONParserErr", "__error_details__": "Value looks like object, but can't find closing '}' symbol",
			"app": "worker", "env": "production", "method": "GET"}
	}
	with := func(changes map[string]string, removed ...string) map[string]string {
		out := failing()
		for _, name := range removed {
			delete(out, name)
		}
		for name, value := range changes {
			out[name] = value
		}
		return out
	}
	templateRoutes := 0
	for _, tc := range []struct {
		query string
		want  map[string]string // nil: no stage to run
	}{
		{`sum by (x) (bytes_over_time({env="production"} | json | label_format x="{{.app}}" [5m]))`, with(map[string]string{"x": "worker"})},
		{`sum by (x) (count_over_time({env="production"} | json | label_format x=app [1m]))`, with(map[string]string{"x": "worker"}, "app")},
		{`sum by (x) (count_over_time({env="production"} | json | label_format x=path [1m]))`, failing()},
		{`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.path}}" [1m]))`, with(map[string]string{"x": ""})},
		{`sum(count_over_time({env="production"} | json | label_format x=path, y=method [1m]))`, with(map[string]string{"y": "GET"}, "method")},
		{`sum by (app) (count_over_time({env="production"} | json | label_format x="const" [1m]))`, with(map[string]string{"x": "const"})},
		{`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | label_format x="{{.app}}" [1m]))`, with(map[string]string{"x": "worker"})},
		{`sum by (x, y) (count_over_time({env="production"} | json | label_format x="{{.app}}", y="{{.method | upper}}" [1m]))`, with(map[string]string{"x": "worker", "y": "GET"})},
		{`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`, nil},
		{`stddev(count_over_time({env="production"} | json [5m]))`, nil},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		probes := jsonErrorProbes(expr)
		if len(probes) != 1 {
			t.Fatalf("%s: %d probes, want 1", tc.query, len(probes))
		}
		if tc.want == nil {
			if len(probes[0].tail) != 0 {
				t.Errorf("%s: %d stages kept to run on the error's labels, want none", tc.query, len(probes[0].tail))
			}
			continue
		}
		tail, err := newTemplatePipelineRun(context.Background(), probes[0].tail)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		got, keep, err := formatErrorLabels(tail, "not json", 1, failing())
		if err != nil || !keep {
			t.Fatalf("%s: keep %v, %v", tc.query, keep, err)
		}
		if lokiSeriesString(got) != lokiSeriesString(tc.want) {
			t.Errorf("%s: the error names %s, want %s", tc.query, lokiSeriesString(got), lokiSeriesString(tc.want))
		}
		// The template pipeline's prefix read of the same pipeline names the same series.
		plan := templatePipelinePlanOf(strings.Replace(tc.query, "sum by (x) (", "(", 1), false)
		if plan == nil {
			continue
		}
		run, err := newTemplatePipelineRun(context.Background(), plan.stages)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		prefixErr, err := templatePrefixPipelineError(run, &orderedJSONMetricPlan{function: string(plan.rangeOp), window: plan.window}, lokiPipelineError(failing()))
		if err != nil || prefixErr == nil {
			t.Fatalf("%s: prefix error %v, %v", tc.query, prefixErr, err)
		}
		if prefixErr.Error() != lokiPipelineError(tc.want).Error() {
			t.Errorf("%s: the template route names %q, want %q", tc.query, prefixErr.Error(), lokiPipelineError(tc.want).Error())
		}
		templateRoutes++
	}
	if templateRoutes < 4 {
		t.Errorf("%d shapes reached the template route's prefix error, want at least 4", templateRoutes)
	}
}

// The slot of a nested prefix read keeps the pipeline error the error layer wrote under its context, and only that:
// another error, or a write outside a prefix read, leaves it as it is.
//
// conformance: semantics/json-parser-error-fail-fast
func TestTemplatePrefixErrorSlot(t *testing.T) {
	slot := &templatePrefixErrorSlot{}
	ctx := context.WithValue(context.Background(), templatePrefixErrorKey{}, slot)
	noteTemplatePrefixError(nil, lokiPipelineError(map[string]string{"__error__": "JSONParserErr"})) //nolint:staticcheck // a write without a context
	noteTemplatePrefixError(context.Background(), lokiPipelineError(map[string]string{"__error__": "JSONParserErr"}))
	noteTemplatePrefixError(ctx, &orderedJSONPipelineError{message: "no series"})
	noteTemplatePrefixError(ctx, errLabelFormatSeries)
	if slot.err.Load() != nil {
		t.Fatalf("the slot holds %v, want nothing", slot.err.Load())
	}
	want := lokiPipelineError(map[string]string{"__error__": "JSONParserErr", "app": "a"})
	noteTemplatePrefixError(ctx, want)
	if got := slot.err.Load(); got != want || got.series["app"] != "a" {
		t.Fatalf("the slot holds %v, want %v", got, want)
	}
}

// The tail of a probe (withoutFormatTail) runs on a failing row's labels and line as Loki's pipeline runs it on a line
// its parser rejected (recorded Loki answers: internal/querycorpus TestParserErrorFailFastMatchesLoki): a row a filter
// drops fails nothing, a kept row's error names the labels the tail leaves. Edge cases: an empty value, a missing
// label, a regexp, an `or`, a numeric comparison (the row keeps its parser error), an ip() filter (Loki keeps a row
// with an error), a drop and a keep (the error labels stay), a line filter (reads the stored line), a second
// label_format after the filter, and two probes of one plan with other tails (their lookups are not one).
//
// conformance: semantics/parser-error-label-filter-after-format
func TestJSONErrorTailEdgeCases(t *testing.T) {
	failing := func() map[string]string {
		return map[string]string{"__error__": "JSONParserErr", "__error_details__": "Value looks like object, but can't find closing '}' symbol",
			"app": "db", "env": "production", "empty": ""}
	}
	const line = "2026-01-01 LOG: duration: 1.5 ms"
	for _, tc := range []struct {
		pipeline string
		keep     bool
		want     map[string]string // the labels named, when kept; nil: failing() with x=db
	}{
		{`| label_format x="{{.app}}" | x="db"`, true, nil},
		{`| label_format x="{{.app}}" | x!="db"`, false, nil},
		{`| label_format x="{{.app}}" | x=~"d.*"`, true, nil},
		{`| label_format x="{{.app}}" | x="web" or x="db"`, true, nil},
		{`| label_format x="{{.app}}" | x="web" and app="db"`, false, nil},
		{`| label_format x="{{.app}}" | app="db"`, true, nil},
		{`| label_format x="{{.app}}" | method="GET"`, false, nil},
		{`| label_format x="{{.app}}" | method=""`, true, nil},
		{`| label_format x="{{.app}}" | empty=""`, true, nil},
		{`| label_format x="{{.app}}" | empty!=""`, false, nil},
		{`| label_format x="{{.method}}" | x=""`, true, map[string]string{"x": ""}},
		{`| label_format x=method | x=""`, true, map[string]string{}},
		{`| label_format x="{{.app}}" | x > 5`, true, nil},
		{`| label_format x="{{.app}}" | x = ip("10.0.0.0/8")`, true, nil},
		{`| label_format x="{{.app}}" | drop app`, true, map[string]string{"x": "db", "-app": ""}},
		{`| label_format x="{{.app}}" | keep x`, true, map[string]string{"x": "db", "-app": "", "-env": "", "-empty": ""}},
		{`| label_format x="{{.app}}" |= "duration"`, true, nil},
		{`| label_format x="{{.app}}" |= "status"`, false, nil},
		{`| label_format x="{{.app}}" | x="db" | label_format y="{{.x}}-1"`, true, map[string]string{"x": "db", "y": "db-1"}},
		{`| label_format x="{{.app}}" | x="db" | line_format "{{.x}}" |= "db"`, true, nil},
	} {
		query := `sum by (x) (count_over_time({job="sp"} | json ` + tc.pipeline + ` [1m]))`
		expr, err := logqlpkg.Parse(query)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		probes := jsonErrorProbes(expr)
		if len(probes) != 1 || len(probes[0].tail) == 0 {
			t.Fatalf("%s: %d probes, want one with a tail", query, len(probes))
		}
		run, err := newTemplatePipelineRun(context.Background(), probes[0].tail)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		got, keep, err := formatErrorLabels(run, line, 1, failing())
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if keep != tc.keep {
			t.Errorf("%s: keep %v, want %v", query, keep, tc.keep)
			continue
		}
		if !keep {
			continue
		}
		want := failing()
		changes := tc.want
		if changes == nil {
			changes = map[string]string{"x": "db"}
		}
		for name, value := range changes {
			if strings.HasPrefix(name, "-") {
				delete(want, name[1:])
				continue
			}
			want[name] = value
		}
		if lokiSeriesString(got) != lokiSeriesString(want) {
			t.Errorf("%s: the error names %s, want %s", query, lokiSeriesString(got), lokiSeriesString(want))
		}
	}
	// Two operands over one plan with other filters: other tails, other lookup keys.
	expr, err := logqlpkg.Parse(`sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.app}}" | x="a" [1m])) + sum by (x) (count_over_time({job="sp"} | json | label_format x="{{.app}}" | x="b" [1m]))`)
	if err != nil {
		t.Fatal(err)
	}
	probes := jsonErrorProbes(expr)
	if len(probes) != 2 || probes[0].plan.fetchQuery != probes[1].plan.fetchQuery || probes[0].tailText == probes[1].tailText || !probes[0].tailFilters {
		t.Fatalf("two operands: %d probes, want two of one plan with other tails", len(probes))
	}
}

// TestJSONErrorCensusReads holds the labels the census groups the failing lines that open no JSON object by
// (censusReads), and the shapes it refuses because a decision reads more than their stored fields: the line, the
// row's time, every label, the derived level, a second parser.
func TestJSONErrorCensusReads(t *testing.T) {
	for _, tc := range []struct {
		query string
		reads []string // nil: refused
	}{
		{`sum by (x) (count_over_time({app="a"} | json | label_format x="{{ .app | ToUpper }}" | x="A" [1m]))`, []string{"app", "x"}},
		{`sum by (x) (count_over_time({app="a"} | json | method="GET" | label_format x="{{.path}}" [1m]))`, []string{"path", "method"}},
		{`sum by (x) (count_over_time({app="a"} | json | drop y="1" | label_format x=app | x="a" [1m]))`, []string{"app", "x", "y"}},
		{`sum by (x) (count_over_time({app="a"} | json | label_format x="{{ .app | ToUpper }}" |= "a" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | json | label_format x="{{ __line__ }}" | x="a" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | json | label_format x="{{ __timestamp__ }}" | x="a" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | json | label_format x="{{ . }}" | x="a" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | json | label_format x="{{.app}}" | detected_level="info" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | detected_level="info" | json | label_format x="{{.app}}" | x="a" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | json | logfmt | label_format x="{{.app}}" | x="a" [1m]))`, nil},
		{`sum by (x) (count_over_time({app="a"} | json |= "a" | label_format x="{{.app}}" | x="a" [1m]))`, nil},
	} {
		expr, ok := sharedLogQLExpr(tc.query)
		if !ok {
			t.Fatalf("%s does not parse", tc.query)
		}
		probes, _ := jsonErrorProbesWithin(expr, boundsOf(defaultExecutionLimits()))
		if len(probes) != 1 {
			t.Fatalf("%s: %d probes, want 1", tc.query, len(probes))
		}
		reads, grouped := probes[0].censusReads()
		if tc.reads == nil {
			if grouped {
				t.Errorf("%s: grouped by %v, want refused", tc.query, reads)
			}
			continue
		}
		slices.Sort(reads)
		reads = slices.Compact(reads)
		want := slices.Clone(tc.reads)
		slices.Sort(want)
		if !grouped || !slices.Equal(reads, want) {
			t.Errorf("%s: reads %v grouped %v, want %v", tc.query, reads, grouped, want)
		}
	}
}
