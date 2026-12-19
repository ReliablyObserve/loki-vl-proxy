package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// conformance: semantics/unwrap-conversion-error, semantics/regexp-dot-matches-newline-on-fast-paths
func TestRegexpSelectorPreservesUnwrapCounting(t *testing.T) {
	for _, guard := range []func(string) string{logsql.GuardRegexpExact, logsql.GuardRegexpNewlines} {
		for _, conv := range []string{"", "duration", "bytes"} {
			const base = `app:~"^(?s:flat-lf-.+)$" | unpack_logfmt`
			tail := translator.UnwrapGateFor("amount", conv) + " | stats by (app) sum(__lvp_v)"
			got := guard(base + tail)
			if got == base+tail || !strings.HasSuffix(got, tail) {
				t.Fatalf("conversion %q lost selector repair or changed gate: %s", conv, got)
			}
			counted, prefix, field, kind, ok := unwrapCountingQuery(got, func(string, string) bool { return true })
			want := guard(base) + unwrapCountedGateText("amount", conv) + " | stats by (app, __lvp_bad) sum(__lvp_v)"
			if !ok || field != "amount" || kind != conv || prefix != guard(base) || counted != want {
				t.Fatalf("conversion %q: got %s, want %s", conv, counted, want)
			}
		}
	}
}

// Which unwrap range aggregations Loki v3.7.7 fails on a value its conversion
// rejects, and which the detection evaluates. The commented status is Loki
// 3.7.7's answer captured on a fixture holding such values
// (semantics/unwrap-conversion-error).
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-conversion-error-postfilter-forms, semantics/unwrap-conversion-error-rejected-only-filters, parser-error-and-label-collision
func TestUnwrapErrorProbePlans(t *testing.T) {
	const sel = `{service_name="pay"}`
	for _, tc := range []struct {
		query string
		// probes is the number of aggregations checked; 0 means the query cannot
		// fail on a conversion error (Loki 200) or is outside what the detection
		// evaluates (registered).
		probes int
		conv   string
		hints  []string
	}{
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap t [5m])`, probes: 1},                                     // 400
		{query: `rate(` + sel + ` | logfmt | unwrap v [5m])`, probes: 1},                                              // 400
		{query: `quantile_over_time(0.9, ` + sel + ` | logfmt | unwrap v [5m])`, probes: 1},                           // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error__="" [5m])`, probes: 0},                      // 200
		{query: `sum_over_time(` + sel + ` | logfmt | __error__="" | unwrap v [5m])`, probes: 1},                      // 400
		{query: `sum_over_time(` + sel + ` | logfmt | drop __error__ | unwrap v [5m])`, probes: 1},                    // 400
		{query: `sum_over_time(` + sel + ` | logfmt | drop __error__, __error_details__ | unwrap v [5m])`, probes: 1}, // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error__!="SampleExtractionErr" [5m])`, probes: 0},  // 200
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error__=~".*" [5m])`, probes: 1},
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error_details__="" [5m])`, probes: 1}, // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error_details__!="" [5m])`, probes: 0},
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | n="99" [5m])`, probes: 1},                                                      // 200: no row passes
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | n!="99" [5m])`, probes: 1},                                                     // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap duration(dur) [5m])`, probes: 1, conv: "duration"},                                 // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap duration_seconds(dur) [5m])`, probes: 1, conv: "duration"},                         // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap bytes(size) [5m])`, probes: 1, conv: "bytes"},                                      // 400
		{query: `sum_over_time(` + sel + ` | unwrap detected_level [5m])`, probes: 1},                                                           // 400
		{query: `sum by (service_name) (sum_over_time(` + sel + ` | logfmt | unwrap v [5m]))`, probes: 1, hints: []string{"service_name", "v"}}, // 400
		{query: `sum(sum_over_time(` + sel + ` | logfmt | unwrap v [5m]))`, probes: 1, hints: []string{"v"}},                                    // 400
		{query: `sum by (__error__) (sum_over_time(` + sel + ` | logfmt | unwrap v [5m]))`, probes: 1, hints: []string{"__error__", "v"}},       // 400
		{query: `max by (n) (max_over_time(` + sel + ` | logfmt | unwrap v [5m]))`, probes: 1},                                                  // 400, every label
		{query: `max_over_time(` + sel + ` | logfmt | unwrap v [5m]) by (n)`, probes: 1, hints: []string{"n", "v"}},                             // 400
		{query: `sum without (n) (sum_over_time(` + sel + ` | logfmt | unwrap v [5m]))`, probes: 1},
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v [5m]) * 2`, probes: 1}, // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v [5m]) / sum_over_time(` + sel + ` | logfmt | unwrap n [5m])`, probes: 2},
		{query: `count_over_time(` + sel + ` | logfmt [5m])`, probes: 0},
		// A filter that keeps only the rejected samples: the plan writes it after the gate, so the check counts the
		// flagged rows (semantics/unwrap-conversion-error-rejected-only-filters).
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error__="SampleExtractionErr" [5m])`, probes: 1}, // 400
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error__!="" [5m])`, probes: 1},                   // 400
		// Outside what the detection evaluates: VictoriaLogs' answer to the post
		// filter differs from Loki's for a failing row, so the query answers as
		// before (semantics/unwrap-conversion-error-postfilter-forms).
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | v > 3 [5m])`, probes: 0}, // 400 in Loki
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | n > 3 [5m])`, probes: 0},
		{query: `sum_over_time(` + sel + ` | logfmt | unwrap v | __error__="" or v="1" [5m])`, probes: 0},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr, err := logqlpkg.Parse(tc.query)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			probes := unwrapErrorProbes(expr)
			if len(probes) != tc.probes {
				t.Fatalf("got %d checked aggregations %+v, want %d", len(probes), probes, tc.probes)
			}
			if tc.probes == 0 {
				return
			}
			probe := probes[0]
			if probe.conv != tc.conv {
				t.Errorf("conv %q, want %q", probe.conv, tc.conv)
			}
			var hints []string
			for name := range probe.hints {
				if !strings.HasSuffix(name, "_extracted") {
					hints = append(hints, name)
				}
			}
			sort.Strings(hints)
			if strings.Join(hints, ",") != strings.Join(tc.hints, ",") {
				t.Errorf("hints %v, want %v", hints, tc.hints)
			}
		})
	}
}

// The detection rides on the metric's own stats query: the rejected rows are
// flagged, let through the gate with the value 0 and grouped apart in every
// stats pipe; queries it cannot rewrite exactly are sent unchanged.
// conformance: semantics/unwrap-conversion-error
func TestUnwrapCountingQuery(t *testing.T) {
	all := func(string, string) bool { return true }
	base := `app:="a" | unpack_logfmt`
	for _, tc := range []struct {
		name, query, want string
		ok                bool
	}{
		{"grouped", base + translator.UnwrapGate("v") + " | stats by (app) sum(__lvp_v) as c, count() as __sample_count",
			base + unwrapCountedGate(base, "v", "") + " | stats by (app, __lvp_bad) sum(__lvp_v) as c, count() as __sample_count", true},
		{"ungrouped", base + translator.UnwrapGate("v") + " | stats max(__lvp_v)",
			base + unwrapCountedGate(base, "v", "") + " | stats by (__lvp_bad) max(__lvp_v)", true},
		{"explicit empty grouping", base + translator.UnwrapGate("v") + " | stats by () avg(__lvp_v)",
			base + unwrapCountedGate(base, "v", "") + " | stats by (__lvp_bad) avg(__lvp_v)", true},
		{"two-level rate", base + translator.UnwrapGateFor("d", "duration") + " | stats by (app) sum(__lvp_v) as __lvp_inner | math __lvp_inner/300 as __lvp_rate | filter __lvp_rate:* | stats by (app) sum(__lvp_rate)",
			base + unwrapCountedGate(base, "d", "duration") + " | stats by (app, __lvp_bad) sum(__lvp_v) as __lvp_inner | math __lvp_inner/300 as __lvp_rate | filter __lvp_rate:* | stats by (app, __lvp_bad) sum(__lvp_rate)", true},
		{"window phase between gate and stats", base + translator.UnwrapGateFor("b", "bytes") + windowPhaseFilter(time.Unix(1700000000, 0), 5*time.Minute, time.Minute) + " | stats by (_stream) max(__lvp_v) as c",
			base + unwrapCountedGateText("b", "bytes") + windowPhaseFilter(time.Unix(1700000000, 0), 5*time.Minute, time.Minute) + " | stats by (_stream, __lvp_bad) max(__lvp_v) as c", true},
		{"first and last: the row's value is unpacked between the stats pipes", base + translator.UnwrapGate("v") + " | stats by (_stream, _msg) row_max(_time, __lvp_v) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v) | math __lvp_v as __lvp_inner | stats sum(__lvp_inner)",
			base + unwrapCountedGate(base, "v", "") + " | stats by (_stream, _msg, __lvp_bad) row_max(_time, __lvp_v) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v) | math __lvp_v as __lvp_inner | stats by (__lvp_bad) sum(__lvp_inner)", true},
		{"a pipe that could drop the flagged groups", base + translator.UnwrapGate("v") + " | stats by (app) sum(__lvp_v) as c | sort by (c) desc | limit 5", "", false},
		{"no gate", base + " | stats by (app) count()", "", false},
		{"a gate without stats", base + translator.UnwrapGate("v"), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, gotBase, _, _, ok := unwrapCountingQuery(tc.query, all)
			if ok != tc.ok {
				t.Fatalf("ok=%v, want %v (%s)", ok, tc.ok, got)
			}
			if !ok {
				if got != tc.query {
					t.Fatalf("a query the rewrite does not know must be sent unchanged: %s", got)
				}
				return
			}
			if got != tc.want || gotBase != base {
				t.Fatalf("got  %s\nwant %s\nbase %q", got, tc.want, gotBase)
			}
		})
	}
	if _, _, _, _, ok := unwrapCountingQuery(base+translator.UnwrapGate("v")+" | stats sum(__lvp_v)", func(f, c string) bool { return f != "v" }); ok {
		t.Fatal("a field no checked aggregation unwraps must not be counted")
	}
}

// The flagged groups are removed from a matrix or vector answer before any
// caller reads it, and the buckets they held are reported.
// conformance: semantics/unwrap-conversion-error
func TestStripUnwrapCounter(t *testing.T) {
	matrix := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"__name__":"c","g":"a","__lvp_bad":"1"},"values":[[1700000000,"0"],[1700000060,"0"]]},` +
		`{"metric":{"__name__":"c","g":"a","__lvp_bad":"0"},"values":[[1700000060,"4"]]},` +
		`{"metric":{"__name__":"c","g":"b"},"values":[[1700000000,"6"]]}]}}`
	out, times, err := stripUnwrapCounter([]byte(matrix))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"data":{"result":[{"metric":{"__name__":"c","g":"a"},"values":[[1700000060,"4"]]},{"metric":{"__name__":"c","g":"b"},"values":[[1700000000,"6"]]}],"resultType":"matrix"},"status":"success"}`
	if string(out) != want || len(times) != 2 || times[0] != 1700000000 || times[1] != 1700000060 {
		t.Fatalf("got %s %v", out, times)
	}
	vector := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__lvp_bad":"1"},"value":[1700000300,"0"]},{"metric":{"__lvp_bad":"0"},"value":[1700000300,"7"]}]}}`
	out, times, err = stripUnwrapCounter([]byte(vector))
	if err != nil || len(times) != 1 || !strings.Contains(string(out), `"result":[{"metric":{},"value":[1700000300,"7"]}]`) {
		t.Fatalf("got %s %v %v", out, times, err)
	}
	if out, times, err = stripUnwrapCounter([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`)); err != nil || len(times) != 0 || !strings.Contains(string(out), `"result":[]`) {
		t.Fatalf("empty answer: %s %v %v", out, times, err)
	}
	// Without a flagged group the kept rows' label goes, wherever VictoriaLogs put it.
	clean := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","__lvp_bad":"0"},"values":[[1,"2"]]},{"metric":{"__lvp_bad":"0","g":"a"},"values":[[1,"3"]]},{"metric":{"__lvp_bad":"0"},"values":[[1,"4"]]}]}}`
	out, times, err = stripUnwrapCounter([]byte(clean))
	if err != nil || len(times) != 0 || string(out) != `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c"},"values":[[1,"2"]]},{"metric":{"g":"a"},"values":[[1,"3"]]},{"metric":{},"values":[[1,"4"]]}]}}` {
		t.Fatalf("clean answer: %s %v %v", out, times, err)
	}
}

// Loki's value of the unwrapped label, re-derived from the stored line with
// Loki's parsers (the counter cannot tell VictoriaLogs' rendering of an array or
// a boolean from a string, nor a parsed key from a stored field of the same
// name). Each row is checked against Loki 3.7.7's answer on the same line.
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-conversion-error-keep-and-pattern, parser-error-and-label-collision
func TestUnwrapLokiLabels(t *testing.T) {
	jsonLine := `{"a":[1,2],"b":null,"c":true,"d":5,"e":{"x":1},"f":"[1,2]","g":"7","s":"abc"}`
	stream := map[string]string{"service_name": "pay", "detected_level": "unknown"}
	for _, tc := range []struct {
		name, query, line string
		stored            map[string]string // structured metadata
		label, want       string
		ok                bool
	}{
		{"json array is skipped", `sum_over_time({a="b"} | json | unwrap a [5m])`, jsonLine, nil, "a", "", true},                     // Loki 200
		{"json null is skipped", `sum_over_time({a="b"} | json | unwrap b [5m])`, jsonLine, nil, "b", "", true},                      // Loki 200
		{"json boolean is a value", `sum_over_time({a="b"} | json | unwrap c [5m])`, jsonLine, nil, "c", "true", true},               // Loki 400
		{"json number", `sum_over_time({a="b"} | json | unwrap d [5m])`, jsonLine, nil, "d", "5", true},                              // Loki 200
		{"json object is flattened", `sum_over_time({a="b"} | json | unwrap e [5m])`, jsonLine, nil, "e", "", true},                  // Loki 200
		{"json nested key", `sum_over_time({a="b"} | json | unwrap e_x [5m])`, jsonLine, nil, "e_x", "1", true},                      // Loki 200
		{"json string that looks like an array", `sum_over_time({a="b"} | json | unwrap f [5m])`, jsonLine, nil, "f", "[1,2]", true}, // Loki 400
		{"unpack without _entry adds nothing", `sum_over_time({a="b"} | unpack | unwrap s [5m])`, jsonLine, nil, "s", "", true},      // Loki 200
		{"unpack keeps strings of a packed entry", `sum_over_time({a="b"} | unpack | unwrap s [5m])`, `{"_entry":"x","s":"abc","d":5}`, nil, "s", "abc", true},
		{"unpack skips numbers", `sum_over_time({a="b"} | unpack | unwrap d [5m])`, `{"_entry":"x","s":"abc","d":5}`, nil, "d", "", true},
		{"logfmt", `sum_over_time({a="b"} | logfmt | unwrap y [5m])`, "x=abc y=3", nil, "y", "3", true},
		// Loki's decoder: the first non-empty value of a key wins (parser_test.go
		// "duplicate from line property"); VictoriaLogs' unpack_logfmt keeps the last.
		{"logfmt duplicate key, first wins", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, "v=5 v=abc", nil, "v", "5", true},      // Loki 200
		{"logfmt empty value, a later one wins", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, "v= v=abc", nil, "v", "abc", true}, // Loki 400
		{"logfmt bare key has no value", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, "v w=1", nil, "v", "", true},
		{"logfmt quoted value with escapes", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, `v="a\"b \u00e9"`, nil, "v", `a"b é`, true},
		{"logfmt quoted value", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, `v="12 ms"`, nil, "v", "12 ms", true},
		{"logfmt unterminated quote is skipped", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, `v="abc w=1`, nil, "v", "", true},
		{"logfmt value holding = is skipped, the next pair is read", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, `v=a=b v=7`, nil, "v", "7", true},
		{"logfmt U+FFFD becomes a space", `sum_over_time({a="b"} | logfmt | unwrap bytes(v) [1m])`, "v=5KB�", nil, "v", "5KB ", true}, // Loki 200 (humanize reads "5KB ")
		{"logfmt invalid UTF-8 becomes a space", `sum_over_time({a="b"} | logfmt | unwrap v [1m])`, "v=5\xff", nil, "v", "5 ", true},
		{"logfmt key sanitised", `sum_over_time({a="b"} | logfmt | unwrap v_w [1m])`, "v.w=abc", nil, "v_w", "abc", true},
		{"unpack, the last value of a key wins", `sum_over_time({a="b"} | unpack | unwrap s [5m])`, `{"_entry":"x","s":"1","s":"abc"}`, nil, "s", "abc", true},
		{"a parsed key named like structured metadata reads the stored value", `sum_over_time({a="b"} | logfmt | unwrap x [5m])`, "x=abc y=3", map[string]string{"x": "5"}, "x", "5", true}, // Loki 200
		{"the parsed key is x_extracted", `sum_over_time({a="b"} | logfmt | unwrap x_extracted [5m])`, "x=abc y=3", map[string]string{"x": "5"}, "x_extracted", "abc", true},                // Loki 400
		{"a parsed key named like a stream label", `sum_over_time({a="b"} | json | unwrap service_name [5m])`, `{"service_name":"x"}`, nil, "service_name", "pay", true},
		{"json on a logfmt line extracts nothing", `sum_over_time({a="b"} | json | unwrap y [5m])`, "x=abc y=3", nil, "y", "", true}, // Loki 200
		{"regexp captures", `sum_over_time({a="b"} | regexp "took (?P<ms>\\S+)" | unwrap ms [5m])`, "took 12x", nil, "ms", "12x", true},
		{"drop removes the label", `sum_over_time({a="b"} | logfmt | drop y | unwrap y [5m])`, "y=abc", nil, "y", "", true},
		{"label_format writing the label is not reproduced", `sum_over_time({a="b"} | logfmt | label_format y="{{.x}}" | unwrap y [5m])`, "x=abc", nil, "y", "", false},
		{"pattern captures", `sum_over_time({a="b"} | pattern "<_> <y>" | unwrap y [5m])`, "a abc", nil, "y", "abc", true},
		{"JSON plain list retains the unwrapped value", `sum_over_time({a="b"} | json x="x",y | unwrap y [5m])`, `{"y":"abc"}`, nil, "y", "abc", true},
		{"logfmt plain list retains the unwrapped value", `sum_over_time({a="b"} | logfmt x,y | unwrap y [5m])`, "y=abc", nil, "y", "abc", true},
		{"JSON list skips unlisted labels", `sum_over_time({a="b"} | json y | unwrap y [5m])`, `{"x":"xyz","y":"abc"}`, nil, "x", "", true},
		{"JSON list skips a stored label collision", `sum_over_time({a="b"} | json y | unwrap y [5m])`, `{"y":"abc"}`, map[string]string{"y": "3"}, "y", "", false},
		{"json list alias reads its key", `sum_over_time({a="b"} | json y="v" | unwrap y [5m])`, `{"v":"abc"}`, nil, "y", "abc", true},
		{"json list path is not reproduced", `sum_over_time({a="b"} | json y="v.w" | unwrap y [5m])`, `{"v":{"w":"abc"}}`, nil, "y", "", false},
		{"json list key holding an object is not reproduced", `sum_over_time({a="b"} | json v | unwrap v [5m])`, `{"v":{"w":"abc"}}`, nil, "v", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := logqlpkg.Parse(tc.query)
			if err != nil {
				t.Fatal(err)
			}
			probes := unwrapErrorProbes(expr)
			if len(probes) != 1 {
				t.Fatalf("%d checked aggregations", len(probes))
			}
			base := cloneStringMap(stream)
			for k, v := range tc.stored {
				base[k] = v
			}
			labels, _, ok := unwrapLokiLabels(probes[0], base, tc.line, tc.line)
			if ok != tc.ok {
				t.Fatalf("ok=%v, want %v", ok, tc.ok)
			}
			if ok && labels[tc.label] != tc.want {
				t.Fatalf("%s=%q, want %q (labels %v)", tc.label, labels[tc.label], tc.want, labels)
			}
		})
	}
	// A JSON parser error on a line, with __error__ among the parser hints,
	// preserves the error: Loki does not fail the query on that line.
	expr, _ := logqlpkg.Parse(`sum by (__error__) (sum_over_time({a="b"} | json | unwrap v [5m]))`)
	labels, _, ok := unwrapLokiLabels(unwrapErrorProbes(expr)[0], cloneStringMap(stream), `{"v":"abc", broken`, "")
	if !ok || labels["__preserve_error__"] != "true" {
		t.Fatalf("expected a preserved parser error: %v %v", labels, ok)
	}
}

// conformance: semantics/unwrap-bare-root-sum-series, semantics/unwrap-conversion-error
func TestListedRootSumConversionErrorSeries(t *testing.T) {
	for _, tc := range []struct{ query, line string }{
		{`sum_over_time({app="x"} | json n="n",method="method" | unwrap n [5m])`, `{"n":"abc","extra":"hidden"}`},
		{`topk(2, sum_over_time({app="x"} | logfmt method,n | unwrap n [5m]))`, "extra=hidden n=abc"},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			t.Fatal(err)
		}
		probes := unwrapErrorProbes(expr)
		if len(probes) != 1 {
			t.Fatalf("%s: %d conversion probes, want one", tc.query, len(probes))
		}
		got := unwrapLokiError(probes[0], map[string]string{"app": "x"}, tc.line, tc.line)
		want := map[string]string{"app": "x", "method": "", "n": "abc", errorLabel: "SampleExtractionErr", errorDetailsLabel: `strconv.ParseFloat: parsing "abc": invalid syntax`}
		if got == nil || !maps.Equal(got.series, want) {
			t.Fatalf("%s: error %v, want series %v", tc.query, got, want)
		}
	}
}

// requestsRecorded reads loki_vl_proxy_requests_total for an endpoint and status.
func requestsRecorded(p *Proxy, endpoint, status string) int {
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	total := 0
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, "loki_vl_proxy_requests_total{") && strings.Contains(line, `direction="downstream"`) &&
			strings.Contains(line, `endpoint="`+endpoint+`"`) && strings.Contains(line, `status="`+status+`"`) {
			n, _ := strconv.Atoi(line[strings.LastIndex(line, " ")+1:])
			total += n
		}
	}
	return total
}

// conversionFakeVL plays VictoriaLogs for the detection: the stats query answers
// a matrix with a flagged group when the counted query is sent and the fixture
// says the bucket held a rejected value; the lookup answers the rows of the
// fixture whose field is present and rejected; the stored-row read answers by
// stream id and time.
type conversionFakeVL struct {
	mu        sync.Mutex
	rows      []map[string]string // as VictoriaLogs returns them after the pipeline
	stored    []map[string]string // as stored
	badBucket int64               // seconds; 0: no flagged group
	stats     []string
	lookups   []url.Values
	reads     int
}

// lookupKeptFields are the fields a lookup's fields pipe keeps (a keep stage's), as VictoriaLogs answers them; nil
// when the lookup has none.
func lookupKeptFields(query string) map[string]bool {
	q, err := logsql.Parse(query)
	if err != nil {
		return nil
	}
	var kept map[string]bool
	for _, p := range q.Pipes {
		if f, ok := p.(logsql.PipeFields); ok {
			kept = map[string]bool{}
			for _, l := range f.Labels {
				kept[l] = true
			}
		}
	}
	return kept
}

// projectRow is row with only the kept fields and the gate's own (__lvp_*), all of it when kept is nil.
func projectRow(row map[string]string, kept map[string]bool) map[string]string {
	if kept == nil {
		return row
	}
	out := map[string]string{}
	for k, v := range row {
		if kept[k] || strings.HasPrefix(k, "__lvp_") {
			out[k] = v
		}
	}
	return out
}

func newConversionFakeVL(t *testing.T, fake *conversionFakeVL) *httptest.Server {
	t.Helper()
	// The lookup is the counting gate with the flagged rows kept: the format that opens the gate names the
	// field (as the text copy __lvp_s) and the first format if the syntax the gate keeps, which tells the
	// conversion.
	lookupRE := regexp.MustCompile(`(?:\| format ("(?:[^"\\]|\\.)*") as __lvp_s \| format if \("__lvp_s"|\| format if \(("(?:[^"\\]|\\.)*")):~("(?:[^"\\]|\\.)*")\) "0" as __lvp_bad.* \| filter __lvp_bad:="1"(?: .*)? \| limit 3$`)
	srv := httptest.NewServer(vlemu.FoldOverStats(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		fake.mu.Lock()
		defer fake.mu.Unlock()
		switch r.URL.Path {
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			fake.stats = append(fake.stats, query)
			kind, point := "matrix", `"values":[[%d,"1"]]`
			if r.URL.Path == "/select/logsql/stats_query" {
				kind, point = "vector", `"value":[%d,"1"]`
			}
			result := ""
			if fake.badBucket != 0 && strings.Contains(query, unwrapBadField) {
				result = `{"metric":{"__name__":"c","app":"pay","__lvp_bad":"1"},` + strings.Replace(point, "%d", strconv.FormatInt(fake.badBucket, 10), 1) + `}`
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"` + kind + `","result":[` + result + `]}}`))
		case "/select/logsql/query":
			if strings.HasPrefix(query, "_stream_id:") {
				fake.reads++
				for _, row := range fake.stored {
					if strings.Contains(query, row["_stream_id"]) {
						b, _ := json.Marshal(row)
						_, _ = w.Write(append(b, '\n'))
					}
				}
				return
			}
			if m := lookupRE.FindStringSubmatch(query); m != nil {
				fake.lookups = append(fake.lookups, r.Form)
				field, _ := translator.UnwrapFieldOfStringify(m[1])
				if m[1] == "" {
					field, _ = strconv.Unquote(m[2])
				}
				pattern, _ := strconv.Unquote(m[3])
				conv := ""
				for _, c := range []string{"duration", "bytes"} {
					if pattern == translator.UnwrapPattern(c) {
						conv = c
					}
				}
				kept := lookupKeptFields(query)
				for _, row := range fake.rows {
					// the conversion's own verdict: a value outside the syntax, or one that overflows
					if v := row[field]; v != "" {
						if _, err := convertUnwrap(v, conv); err == nil {
							continue
						}
						b, _ := json.Marshal(projectRow(row, kept))
						_, _ = w.Write(append(b, '\n'))
					}
				}
			}
		}
	})))
	t.Cleanup(srv.Close)
	return srv
}

// End to end through the handlers: a clean metric sends its stats query with
// the counter and reads no row; a flagged bucket costs one bounded lookup and
// one stored-row read and answers Loki's 400 as text/plain, unless Loki's
// parser gives the line another value (an array, a key named like stored
// metadata), where the metric's answer stands. The status the route records is
// the status sent.
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-conversion-error-keep-and-pattern, semantics/unwrap-conversion-error-rejected-only-filters, status-400, parser-error-and-label-collision, loki_api_v1_query_range, loki_api_v1_query
func TestUnwrapConversionErrorAnswersLokiText(t *testing.T) {
	at := time.Unix(1700000000, 0)
	stream := `{detected_level="unknown",service_name="pay"}`
	row := func(ts time.Time, msg string, fields map[string]string) map[string]string {
		out := map[string]string{"_time": ts.UTC().Format(time.RFC3339Nano), "_stream": stream, "_stream_id": "s1", "_msg": msg, "service_name": "pay", "detected_level": "unknown"}
		for k, v := range fields {
			out[k] = v
		}
		return out
	}
	tail := "Use a label filter to intentionally skip this error. (e.g | __error__!=\"SampleExtractionErr\").\n" +
		"To skip all potential errors you can match empty errors.(e.g __error__=\"\")\n" +
		"The label filter can also be specified after unwrap. (e.g | unwrap latency | __error__=\"\" )\n"
	run := func(p *Proxy, path string, params url.Values) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path+"?"+params.Encode(), nil)
		if strings.HasSuffix(path, "query_range") {
			p.handleQueryRange(rec, req)
		} else {
			p.handleQuery(rec, req)
		}
		return rec
	}
	rangeParams := func(q string) url.Values {
		return url.Values{"query": {q}, "start": {strconv.FormatInt(at.UnixNano(), 10)}, "end": {strconv.FormatInt(at.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
	}
	badTS := at.Add(3*time.Minute + 7*time.Second)
	logfmtBad := row(badTS, "n=1 v=x7 t=abc", map[string]string{"n": "1", "v": "x7", "t": "abc"})
	storedLogfmt := row(badTS, "n=1 v=x7 t=abc", nil)
	// A value that is a number by syntax and overflows is no sample for Loki either
	// (ParseFloat's range error, ParseDuration's overflow, ParseBytes's "too large").
	overflow := func(label, value string) (rows, stored []map[string]string) {
		msg := "n=1 " + label + "=" + value + " t=abc"
		return []map[string]string{row(badTS, msg, map[string]string{"n": "1", label: value, "t": "abc"})}, []map[string]string{row(badTS, msg, nil)}
	}
	ovRows, ovStored := overflow("v", "1e309")
	ovDurRows, ovDurStored := overflow("d", "2562048h")
	ovBytesRows, ovBytesStored := overflow("b", "19EB")
	for _, tc := range []struct {
		name, path   string
		params       url.Values
		rows, stored []map[string]string
		series       string // "": the metric's 200
	}{
		{"range, every label", "/loki/api/v1/query_range", rangeParams(`sum_over_time({service_name="pay"} | logfmt | unwrap v [5m])`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", n="1", service_name="pay", t="abc", v="x7"}`},
		{"range, sum pushes its grouping into the parser hints", "/loki/api/v1/query_range", rangeParams(`sum by (service_name) (sum_over_time({service_name="pay"} | logfmt | unwrap v [5m]))`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", service_name="pay", v="x7"}`},
		{"duration conversion", "/loki/api/v1/query_range", rangeParams(`sum by (service_name) (max_over_time({service_name="pay"} | logfmt | unwrap duration(t) [5m]))`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			// max_over_time takes no grouping from the outer sum: every label.
			`{__error__="SampleExtractionErr", __error_details__="time: invalid duration \"abc\"", detected_level="unknown", n="1", service_name="pay", t="abc", v="x7"}`},
		// duration_seconds is converted, so counted and failed, as duration().
		{"duration_seconds conversion", "/loki/api/v1/query_range", rangeParams(`sum by (service_name) (max_over_time({service_name="pay"} | logfmt | unwrap duration_seconds(t) [5m]))`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="time: invalid duration \"abc\"", detected_level="unknown", n="1", service_name="pay", t="abc", v="x7"}`},
		// first_over_time and last_over_time read the sample's row through row_min and
		// row_max and unpack its value: the counter rides on that chain too, and Loki
		// extracts every label for them (no grouping is pushed down).
		{"last_over_time under a sum", "/loki/api/v1/query_range", rangeParams(`sum(last_over_time({service_name="pay"} | logfmt | unwrap v [5m]))`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", n="1", service_name="pay", t="abc", v="x7"}`},
		{"first_over_time under a grouped max, instant", "/loki/api/v1/query", url.Values{"query": {`max by (service_name) (first_over_time({service_name="pay"} | logfmt | unwrap v [5m]))`}, "time": {strconv.FormatInt(badTS.Add(time.Minute).UnixNano(), 10)}},
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", n="1", service_name="pay", t="abc", v="x7"}`},
		{"instant", "/loki/api/v1/query", url.Values{"query": {`sum by (service_name) (sum_over_time({service_name="pay"} | logfmt | unwrap v [5m]))`}, "time": {strconv.FormatInt(badTS.Add(time.Minute).UnixNano(), 10)}},
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", service_name="pay", v="x7"}`},
		{"a float that overflows", "/loki/api/v1/query_range", rangeParams(`sum_over_time({service_name="pay"} | logfmt | unwrap v [5m])`),
			ovRows, ovStored,
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"1e309\": value out of range", detected_level="unknown", n="1", service_name="pay", t="abc", v="1e309"}`},
		{"a duration beyond int64 nanoseconds", "/loki/api/v1/query_range", rangeParams(`max_over_time({service_name="pay"} | logfmt | unwrap duration(d) [5m])`),
			ovDurRows, ovDurStored,
			`{__error__="SampleExtractionErr", __error_details__="time: invalid duration \"2562048h\"", d="2562048h", detected_level="unknown", n="1", service_name="pay", t="abc"}`},
		{"a byte size of 2^64 or more", "/loki/api/v1/query_range", rangeParams(`max_over_time({service_name="pay"} | logfmt | unwrap bytes(b) [5m])`),
			ovBytesRows, ovBytesStored,
			`{__error__="SampleExtractionErr", __error_details__="too large: 19EB", b="19EB", detected_level="unknown", n="1", service_name="pay", t="abc"}`},
		// absent_over_time keeps no labels, so only the unwrapped one is a parser
		// hint (syntax/extractor.go:44-48); its presence query is a rate over the
		// same unwrap, which carries the counter. One 400, not a doubled body.
		{"absent_over_time", "/loki/api/v1/query_range", rangeParams(`absent_over_time({service_name="pay"} | logfmt | unwrap v [5m])`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", service_name="pay", v="x7"}`},
		{"absent_over_time, instant", "/loki/api/v1/query", url.Values{"query": {`absent_over_time({service_name="pay"} | logfmt | unwrap v [5m])`}, "time": {strconv.FormatInt(badTS.Add(time.Minute).UnixNano(), 10)}},
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", service_name="pay", v="x7"}`},
		{"sum of absent_over_time", "/loki/api/v1/query_range", rangeParams(`sum(absent_over_time({service_name="pay"} | logfmt | unwrap v [5m]))`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", service_name="pay", v="x7"}`},
		// A keep before the unwrap lowers to a fields pipe; the lookup keeps _stream_id past it, so the flagged row is
		// read again as stored and Loki's error names the kept labels.
		{"a keep before the unwrap", "/loki/api/v1/query_range", rangeParams(`first_over_time({service_name="pay"} | logfmt | keep service_name, v | unwrap v [5m])`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", service_name="pay", v="x7"}`},
		{"a keep before the unwrap under a sum, instant", "/loki/api/v1/query", url.Values{"query": {`sum(stddev_over_time({service_name="pay"} | logfmt | keep service_name, v | unwrap v [5m]))`}, "time": {strconv.FormatInt(badTS.Add(time.Minute).UnixNano(), 10)}},
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", service_name="pay", v="x7"}`},
		// A pattern parser's capture: Loki's pattern parser reads "v=x7 t=abc" into y after the first space.
		{"a pattern parser's capture", "/loki/api/v1/query_range", rangeParams(`sum_over_time({service_name="pay"} | pattern "<_> <y>" | unwrap y [5m])`),
			[]map[string]string{row(badTS, "n=1 v=x7 t=abc", map[string]string{"y": "v=x7 t=abc"})}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"v=x7 t=abc\": invalid syntax", detected_level="unknown", service_name="pay", y="v=x7 t=abc"}`},
		// A filter after the unwrap that keeps only the rejected samples follows the gate: the flagged row reaches the
		// counter, and Loki fails on it.
		{"a filter after the unwrap that keeps only the rejected samples", "/loki/api/v1/query_range", rangeParams(`sum_over_time({service_name="pay"} | logfmt | unwrap v | __error__="SampleExtractionErr" [5m])`),
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", n="1", service_name="pay", t="abc", v="x7"}`},
		{"a non-empty error filter after the unwrap, instant", "/loki/api/v1/query", url.Values{"query": {`sum(sum_over_time({service_name="pay"} | logfmt | unwrap v | __error__!="" [5m]))`}, "time": {strconv.FormatInt(badTS.Add(time.Minute).UnixNano(), 10)}},
			[]map[string]string{logfmtBad}, []map[string]string{storedLogfmt},
			`{__error__="SampleExtractionErr", __error_details__="strconv.ParseFloat: parsing \"x7\": invalid syntax", detected_level="unknown", service_name="pay", v="x7"}`},
		// Every value converts: Loki's filter drops each sample and answers no series.
		{"a filter after the unwrap that keeps only the rejected samples, every value converts", "/loki/api/v1/query_range", rangeParams(`sum_over_time({service_name="pay"} | logfmt | unwrap v | __error__="SampleExtractionErr" [5m])`),
			[]map[string]string{row(badTS, "n=1 v=5 t=abc", map[string]string{"n": "1", "v": "5", "t": "abc"})}, []map[string]string{row(badTS, "n=1 v=5 t=abc", nil)}, ""},
		{"a JSON array VictoriaLogs renders as a string", "/loki/api/v1/query_range", rangeParams(`sum by (service_name) (sum_over_time({service_name="pay"} | json | unwrap v [5m]))`),
			[]map[string]string{row(badTS, `{"v":[1,2]}`, map[string]string{"v": "[1,2]"})}, []map[string]string{row(badTS, `{"v":[1,2]}`, nil)}, ""},
		{"a parsed key named like stored metadata", "/loki/api/v1/query_range", rangeParams(`sum by (service_name) (sum_over_time({service_name="pay"} | logfmt | unwrap x [5m]))`),
			[]map[string]string{row(badTS, "x=abc", map[string]string{"x": "abc"})}, []map[string]string{row(badTS, "x=abc", map[string]string{"x": "5"})}, ""},
		{"a line outside every window", "/loki/api/v1/query_range", rangeParams(`sum by (service_name) (sum_over_time({service_name="pay"} | logfmt | unwrap v [1m]))`),
			[]map[string]string{row(at.Add(-2*time.Minute), "v=x", map[string]string{"v": "x"})}, []map[string]string{row(at.Add(-2*time.Minute), "v=x", nil)}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &conversionFakeVL{rows: tc.rows, stored: tc.stored, badBucket: badTS.Truncate(time.Minute).Unix()}
			p := newTestProxy(t, newConversionFakeVL(t, fake).URL)
			rec := run(p, tc.path, tc.params)
			if tc.series == "" {
				if rec.Code != http.StatusOK {
					t.Fatalf("Loki answers this line with the metric: got %d %s", rec.Code, rec.Body)
				}
				if strings.Contains(tc.params.Get("query"), `__error__="SampleExtractionErr"`) && !strings.Contains(rec.Body.String(), `"result":[]`) {
					t.Fatalf("a filter that keeps only the rejected samples leaves Loki no series: %s", rec.Body)
				}
				return
			}
			want := "pipeline error: 'SampleExtractionErr' for series: '" + tc.series + "'.\n" + tail
			if rec.Code != http.StatusBadRequest || rec.Body.String() != want {
				t.Fatalf("got %d %q\nwant 400 %q", rec.Code, rec.Body.String(), want)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "text/plain; charset=utf-8" {
				t.Fatalf("content type %q, Loki answers text/plain; charset=utf-8", ct)
			}
			// The request is recorded once, with the status sent.
			endpoint := "query_range"
			if strings.HasSuffix(tc.path, "/query") {
				endpoint = "query"
			}
			if ok, bad := requestsRecorded(p, endpoint, "200"), requestsRecorded(p, endpoint, "400"); ok != 0 || bad != 1 {
				t.Fatalf("requests recorded: %d with 200, %d with 400; want only one 400", ok, bad)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if len(fake.lookups) != 1 || fake.reads != 1 || len(fake.stats) == 0 || !strings.Contains(fake.stats[0], unwrapBadField) {
				t.Fatalf("want the counter in the stats query, one lookup and one stored-row read: stats=%q lookups=%d reads=%d", fake.stats, len(fake.lookups), fake.reads)
			}
			// The lookup reads only the flagged bucket's span (a step on either
			// side) inside Loki's windows; an instant query has one window.
			from, _ := time.Parse(time.RFC3339Nano, fake.lookups[0].Get("start"))
			to, _ := time.Parse(time.RFC3339Nano, fake.lookups[0].Get("end"))
			if to.Sub(from) > 5*time.Minute {
				t.Fatalf("the lookup must stay inside the flagged bucket: %s..%s", from, to)
			}
		})
	}

	// A clean metric (no flagged group) reads no row, and an intercepted one is
	// sent without the counter.
	for _, q := range []string{
		`sum by (service_name) (sum_over_time({service_name="pay"} | logfmt | unwrap v [5m]))`,
		`sum by (service_name) (sum_over_time({service_name="pay"} | logfmt | unwrap v | __error__="" [5m]))`,
	} {
		fake := &conversionFakeVL{rows: []map[string]string{logfmtBad}, stored: []map[string]string{storedLogfmt}}
		p := newTestProxy(t, newConversionFakeVL(t, fake).URL)
		if rec := run(p, "/loki/api/v1/query_range", rangeParams(q)); rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", q, rec.Code, rec.Body)
		}
		fake.mu.Lock()
		// Without a filter the gate counts the rejected values and the nan values; with one, only the nan values.
		if len(fake.lookups) != 0 || fake.reads != 0 || len(fake.stats) == 0 || !strings.Contains(fake.stats[0], unwrapCountedGateMode("v", "", !strings.Contains(q, "__error__"), false)) {
			t.Fatalf("%s: stats=%q lookups=%d reads=%d", q, fake.stats, len(fake.lookups), fake.reads)
		}
		fake.mu.Unlock()
	}
}

// Every value a conversion accepts is one of the forms the detection skips, so a
// row it counts always fails the conversion (Loki's SampleExtractionErr).
// The forms the lookup skips but Loki rejects are the overflowing ones,
// registered in semantics/unwrap-gate-parsefloat-divergences.
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-gate-parsefloat-divergences
func TestUnwrapAcceptablePatternCoversConversions(t *testing.T) {
	alphabets := map[string]string{
		"":         "0123456789.+-eExXpP_aAfFinINty ",
		"duration": "0123456789.+-nsuµμmh d",
		"bytes":    "0123456789., kKmMgGiIbBtTpPeE ",
	}
	for conv, alphabet := range alphabets {
		re := regexp.MustCompile(unwrapAcceptablePattern(conv))
		letters := []rune(alphabet)
		seed := uint64(1)
		next := func() uint64 {
			seed ^= seed << 13
			seed ^= seed >> 7
			seed ^= seed << 17
			return seed
		}
		accepted := 0
		for i := 0; i < 400000; i++ {
			n := int(next()%7) + 1
			var b strings.Builder
			for j := 0; j < n; j++ {
				b.WriteRune(letters[next()%uint64(len(letters))])
			}
			v := b.String()
			if _, err := convertUnwrap(v, conv); err == nil {
				accepted++
				if !re.MatchString(v) {
					t.Fatalf("conv %q accepts %q but the detection would report it", conv, v)
				}
			}
		}
		if accepted < 1000 {
			t.Fatalf("conv %q: only %d accepted values generated", conv, accepted)
		}
	}
	for conv, values := range map[string][]string{
		"":         {"1e308", "0x1p4", "infinity", "NaN", "nan", "1e1_0", "1_000", "+Inf", "1.", ".5", "0x1p-2", "1.7976931348623157e308"},
		"duration": {"1.5s", "250ms", "-.5ms", "5.s", "100µs", "100μs", "1h2m3s", "+0"},
		"bytes":    {"2KiB", "1kb", "5 kB", ",5", "1.5,0", "1 KB", "1EiB", "42"},
	} {
		re := regexp.MustCompile(unwrapAcceptablePattern(conv))
		for _, v := range values {
			if _, err := convertUnwrap(v, conv); err != nil {
				t.Fatalf("%q must convert with %q: %v", v, conv, err)
			}
			if !re.MatchString(v) {
				t.Errorf("conv %q: the detection would report %q, which converts", conv, v)
			}
		}
	}
	for conv, values := range map[string][]string{
		"":         {"abc", "x7", "1.2.3", "1.2.3e4", "250ms", "86282s", "1d", " 1", "1 ", "true", "0x1", "+nan", "-nan", ""},
		"duration": {"1d", "42", "abc", "1.5", "s"},
		"bytes":    {"lots", "1.5x", " 5", "-1", "1KBs", "1.2.3", "1.2KB.", "ib"},
	} {
		re := regexp.MustCompile(unwrapAcceptablePattern(conv))
		for _, v := range values {
			if v != "" && re.MatchString(v) {
				t.Errorf("conv %q: the detection skips %q, which Loki rejects", conv, v)
			}
		}
	}
}

// A name `| json` extracted counts as parsed for the stages after it, so a
// later parser neither replaces it nor adds it again with the _extracted
// suffix, which is kept for stream labels.
func TestUnwrapParseLineJSONNamesStayParsedForLaterStages(t *testing.T) {
	line := `{"level":"info"}`
	labels := map[string]string{"app": "x"}
	parsed := map[string]bool{}
	stages := []*logqlpkg.ParserStage{
		{Type: logqlpkg.ParserJSON},
		{Type: logqlpkg.ParserRegexp, Param: `"(?P<level>l[a-z]+)"`},
	}
	for _, stage := range stages {
		if !unwrapParseLine(stage, line, labels, parsed, false, false, nil) {
			t.Fatalf("stage %v was not reproduced", stage.Type)
		}
	}
	want := map[string]string{"app": "x", "level": "info"}
	if !maps.Equal(labels, want) {
		t.Fatalf("labels = %v, want %v", labels, want)
	}
}

// A value that is a number by syntax and overflows (ParseFloat's range error,
// ParseDuration's overflow, ParseBytes's "too large") passes the gate's syntax
// test, so the counting gate flags it by the range filter after the math pipe
// (VictoriaLogs answers NaN for an overflowing float, saturates a duration and
// computes a size in float64: checked against VictoriaLogs v1.43.1 and v1.50.0,
// every value of these lists in both block layouts). Loki fails the query on each.
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-gate-parsefloat-divergences
func TestUnwrapCountedGateFlagsOverflow(t *testing.T) {
	for conv, values := range map[string][]string{
		"":         {"1e309", "1.8e308", "1000e307", "1e400", "1e1_000", "0x1p2000", "0x1p1024", "-0x1p1024", "1" + strings.Repeat("0", 309)},
		"duration": {"2562048h", "-2562048h", "9223372036854775808ns", "2562047h2562047h", "9223372036.854775808s", "99999999999999999999s"},
		"bytes":    {"19EB", "16EiB", "18446744073709551616", "1,000,000,000,000 EB", "18.446744073709552EB"},
	} {
		match := regexp.MustCompile(translator.UnwrapPattern(conv))
		gate := unwrapCountedGateStored("v", conv)
		flag := ` | format if (` + unwrapBadField + `:="0" -(` + translator.UnwrapInRange(conv) + `)) "1" as ` + unwrapBadField
		if !strings.Contains(gate, flag) || !strings.HasSuffix(gate, ` | math __lvp_v default 0 as __lvp_v`) {
			t.Errorf("conv %q: the counting gate must flag a value out of range and read its NaN as 0: %s", conv, gate)
		}
		_, convert := translator.UnwrapGateParts("v", conv)
		if conv == "" {
			// The plain conversion shortens infinity for the rows classified as it.
			convert = translator.UnwrapPlainConvert("v", unwrapBadField+`:="`+unwrapInfinityFlag+`"`)
		}
		if !strings.Contains(gate, convert) {
			t.Errorf("conv %q: the counting gate must convert as the gate does", conv)
		}
		for _, v := range values {
			if _, err := convertUnwrap(v, conv); err == nil {
				t.Errorf("conv %q: fixture %q converts in Go", conv, v)
			}
			if !match.MatchString(v) {
				t.Errorf("conv %q: %q is a number by syntax and must reach the range filter", conv, v)
			}
		}
	}
	// The lookup finds the flagged rows, the out-of-syntax ones and the overflowing ones.
	if q := unwrapLookupQuery("base", "v", ""); !strings.HasSuffix(q, ` | filter `+unwrapBadField+`:="1"`) || !strings.Contains(q, unwrapCountedGateStored("v", "")) {
		t.Errorf("lookup query: %s", q)
	}
}

// A nan value is a sample for Loki (strconv.ParseFloat reads it): sum_over_time,
// avg_over_time, stddev_over_time and rate over a window that holds one are NaN,
// and so is the sum of such series; max_over_time and min_over_time ignore it. VictoriaLogs' sum restarts at a NaN, so the gate
// counts the nan rows apart (flag 2) and the proxy applies them to the answer:
// when every function of the query poisons its result, the value is NaN where a
// nan group sits (a series made only of nan rows included) and a count series
// (the presence of the sample) adds the group's rows; otherwise the group is
// dropped, as the max and min ignore it.
// conformance: semantics/unwrap-gate-parsefloat-divergences
func TestUnwrapNaNGroupsReachTheAnswer(t *testing.T) {
	for _, tc := range []struct {
		name, query, answer, want string
	}{
		{"sum, matrix",
			`app:="a" | stats by (app, __lvp_bad) sum(__lvp_v) as c`,
			`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"0"},"values":[[60,"5"],[120,"7"]]},` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"2"},"values":[[120,"0"]]},` +
				`{"metric":{"__name__":"c","app":"b","__lvp_bad":"2"},"values":[[60,"0"]]}]}}`,
			`a|c=60:5,120:NaN;b|c=60:NaN`},
		{"sum with its sample count",
			`app:="a" | stats by (app, __lvp_bad) sum(__lvp_v) as c, count() as __sample_count`,
			`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"0"},"values":[[60,"5"]]},` +
				`{"metric":{"__name__":"__sample_count","app":"a","__lvp_bad":"0"},"values":[[60,"2"]]},` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"2"},"values":[[60,"0"]]},` +
				`{"metric":{"__name__":"__sample_count","app":"a","__lvp_bad":"2"},"values":[[60,"3"]]}]}}`,
			`a|__sample_count=60:5;a|c=60:NaN`},
		{"two stages of sum, vector",
			`app:="a" | stats by (_stream, __lvp_bad) sum(__lvp_v) as __lvp_inner | math __lvp_inner/60 as __lvp_rate | stats by (app, __lvp_bad) sum(__lvp_rate)`,
			`{"status":"success","data":{"resultType":"vector","result":[` +
				`{"metric":{"__name__":"sum(__lvp_rate)","app":"a","__lvp_bad":"0"},"value":[120,"1"]},` +
				`{"metric":{"__name__":"sum(__lvp_rate)","app":"a","__lvp_bad":"2"},"value":[120,"0"]}]}}`,
			`a|sum(__lvp_rate)=120:NaN`},
		{"avg and stddev poison too", `app:="a" | stats by (app, __lvp_bad) avg(__lvp_v) as c`,
			`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","app":"a","__lvp_bad":"2"},"values":[[60,"0"]]}]}}`,
			`a|c=60:NaN`},
		{"max ignores the nan values", `app:="a" | stats by (app, __lvp_bad) max(__lvp_v) as c`,
			`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"0"},"values":[[60,"5"]]},` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"2"},"values":[[60,"0"]]}]}}`,
			`a|c=60:5`},
		{"a count of series is not changed", `app:="a" | stats by (_stream, __lvp_bad) sum(__lvp_v) as __lvp_inner | stats by (app, __lvp_bad) count() as c`,
			`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"0"},"values":[[60,"2"]]},` +
				`{"metric":{"__name__":"c","app":"a","__lvp_bad":"2"},"values":[[60,"1"]]}]}}`,
			`a|c=60:2`},
		{"a sum of series under a max does not poison", `app:="a" | stats by (_stream, __lvp_bad) sum(__lvp_v) as __lvp_inner | stats by (app, __lvp_bad) max(__lvp_inner)`,
			`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"max(__lvp_inner)","app":"a","__lvp_bad":"2"},"values":[[60,"0"]]}]}}`,
			``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, times, err := stripUnwrapFlags([]byte(tc.answer), unwrapNaNFor(tc.query))
			if err != nil || len(times) != 0 {
				t.Fatalf("err=%v times=%v", err, times)
			}
			var got struct {
				Data struct {
					Result []struct {
						Metric map[string]string `json:"metric"`
						Values [][]any           `json:"values"`
						Value  []any             `json:"value"`
					} `json:"result"`
				} `json:"data"`
			}
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, s := range got.Data.Result {
				if _, left := s.Metric[unwrapBadField]; left {
					t.Fatalf("the flag stays on a series: %s", out)
				}
				points := s.Values
				if s.Value != nil {
					points = [][]any{s.Value}
				}
				var pts []string
				for _, p := range points {
					pts = append(pts, fmt.Sprintf("%v:%v", p[0], p[1]))
				}
				parts = append(parts, s.Metric["app"]+"|"+s.Metric["__name__"]+"="+strings.Join(pts, ","))
			}
			sort.Strings(parts)
			if g := strings.Join(parts, ";"); g != tc.want {
				t.Fatalf("got %s\nwant %s\nbody %s", g, tc.want, out)
			}
		})
	}
}

// Through the handlers: a nan group in the stats answer makes the windows that
// hold it NaN, in the native tumbling window and in the sliding window the proxy
// folds from buckets; a max_over_time ignores it. The fake plays VictoriaLogs'
// answer of the counting gate: every bucket holds a clean row of value 1 and the
// bucket at nanAt a nan row too.
// conformance: semantics/unwrap-gate-parsefloat-divergences, loki_api_v1_query_range
func TestUnwrapNaNReachesTheLokiAnswer(t *testing.T) {
	at := time.Unix(1700000040, 0)
	nanAt := at.Add(5 * time.Minute)
	var sent []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			sent = append(sent, query)
			start, _ := parseFlexibleUnixNanos(r.Form.Get("start"))
			end, _ := parseFlexibleUnixNanos(r.Form.Get("end"))
			step := parseVLStepParam(r.Form.Get("step"))
			var clean, nan []string
			for ts := start - start%int64(step); ts < end; ts += int64(step) {
				sec := ts / int64(time.Second)
				if sec < start/int64(time.Second) {
					continue
				}
				clean = append(clean, fmt.Sprintf(`[%d,"1"]`, sec))
				if ts == nanAt.UnixNano() {
					nan = append(nan, fmt.Sprintf(`[%d,"0"]`, sec))
				}
			}
			name := "c"
			if !strings.Contains(query, "as c") {
				name = "sum(__lvp_v)"
			}
			result := `{"metric":{"__name__":"` + name + `","app":"x","__lvp_bad":"0"},"values":[` + strings.Join(clean, ",") + `]}`
			if len(nan) > 0 && strings.Contains(query, `:="2"`) {
				result += `,{"metric":{"__name__":"` + name + `","app":"x","__lvp_bad":"2"},"values":[` + strings.Join(nan, ",") + `]}`
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` + result + `]}}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}
	}))
	t.Cleanup(srv.Close)
	for _, tc := range []struct {
		name, query string
		nan         bool
	}{
		{"sum_over_time, no error filter", `sum_over_time({app="x"} | logfmt | unwrap b [5m])`, true},
		{"sum_over_time, errors dropped", `sum_over_time({app="x"} | logfmt | unwrap b | __error__="" [5m])`, true},
		{"sum by over sum_over_time tumbling", `sum by (app) (sum_over_time({app="x"} | unwrap b | __error__="" [1m]))`, true},
		{"max_over_time ignores nan", `max_over_time({app="x"} | logfmt | unwrap b | __error__="" [5m])`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newSlidingTestProxy(t, srv.URL)
			params := url.Values{"query": {tc.query}, "start": {strconv.FormatInt(at.UnixNano(), 10)}, "end": {strconv.FormatInt(at.Add(12*time.Minute).UnixNano(), 10)}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body)
			}
			if got := strings.Contains(rec.Body.String(), `"NaN"`); got != tc.nan {
				t.Fatalf("NaN in the answer = %v, want %v: %s", got, tc.nan, rec.Body)
			}
			if tc.nan && !strings.Contains(strings.Join(sent, "\n"), `:="2"`) {
				t.Fatalf("the nan group was not asked for: %q", sent)
			}
		})
	}
}

// An infinite sum reaches a sliding window (the bucket reader used to skip it)
// and a nan group reaches an instant answer. The fake answers the stats queries
// of the counting gate.
// conformance: semantics/unwrap-gate-parsefloat-divergences, loki_api_v1_query_range, loki_api_v1_query
func TestUnwrapInfinityAndInstantNaNReachTheAnswer(t *testing.T) {
	at := time.Unix(1700000040, 0)
	infAt := at.Add(5 * time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			start, _ := parseFlexibleUnixNanos(r.Form.Get("start"))
			end, _ := parseFlexibleUnixNanos(r.Form.Get("end"))
			step := parseVLStepParam(r.Form.Get("step"))
			var clean []string
			for ts := start - start%int64(step); ts < end; ts += int64(step) {
				if ts < start {
					continue
				}
				value := "1"
				if ts == infAt.UnixNano() {
					value = "+Inf"
				}
				clean = append(clean, fmt.Sprintf(`[%d,"%s"]`, ts/int64(time.Second), value))
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","app":"x","__lvp_bad":"0"},"values":[` + strings.Join(clean, ",") + `]}]}}`))
		case "/select/logsql/stats_query":
			result := `{"metric":{"__name__":"sum(__lvp_v)","app":"x","__lvp_bad":"0"},"value":[1700000100,"4"]}`
			if strings.Contains(query, `:="2"`) {
				result += `,{"metric":{"__name__":"sum(__lvp_v)","app":"x","__lvp_bad":"2"},"value":[1700000100,"0"]}`
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[` + result + `]}}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}
	}))
	t.Cleanup(srv.Close)

	p := newSlidingTestProxy(t, srv.URL)
	params := url.Values{"query": {`sum_over_time({app="x"} | logfmt | unwrap b [5m])`}, "start": {strconv.FormatInt(at.UnixNano(), 10)}, "end": {strconv.FormatInt(at.Add(12*time.Minute).UnixNano(), 10)}, "step": {"60"}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"+Inf"`) {
		t.Fatalf("a window holding an infinite sum must be +Inf: %d %s", rec.Code, rec.Body)
	}

	for _, q := range []string{
		`sum by (app) (sum_over_time({app="x"} | unwrap b | __error__="" [1m]))`,
		`sum by (app) (sum_over_time({app="x"} | unwrap b [1m]))`,
	} {
		rec = httptest.NewRecorder()
		p.handleQuery(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+url.Values{"query": {q}, "time": {"1700000100"}}.Encode(), nil))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"NaN"`) {
			t.Fatalf("%s: an instant window holding a nan must be NaN: %d %s", q, rec.Code, rec.Body)
		}
	}
}

// A check that only counts the nan values records nothing, so identical concurrent
// stats calls of two requests share one backend call and both read the stripped
// answer; a check with a probe reports hits to its own request and keeps its own.
// conformance: semantics/unwrap-gate-parsefloat-divergences
func TestUnwrapNaNOnlyChecksShareTheBackendCall(t *testing.T) {
	for _, tc := range []struct {
		name      string
		check     func() *unwrapCheck
		wantCalls int32
	}{
		{"no probe", func() *unwrapCheck { return &unwrapCheck{} }, 1},
		{"a probe", func() *unwrapCheck { return &unwrapCheck{probes: []unwrapErrorProbe{{label: "v"}}} }, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				<-release
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"c","app":"a","__lvp_bad":"0"},"value":[100,"5"]}]}}`))
			}))
			t.Cleanup(srv.Close)
			p := newTestProxy(t, srv.URL)
			query := `app:="a"` + translator.UnwrapGate("v") + " | stats by (app) sum(__lvp_v) as c"
			bodies := make([]string, 2)
			var wg sync.WaitGroup
			for i := range bodies {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ctx := context.WithValue(context.Background(), unwrapCheckKey{}, tc.check())
					_, body, err := p.vlPostCoalesced(ctx, "k", "/select/logsql/stats_query", url.Values{"query": {query}})
					if err != nil {
						t.Error(err)
					}
					bodies[i] = string(body)
				}()
			}
			time.Sleep(300 * time.Millisecond)
			close(release)
			wg.Wait()
			if got := calls.Load(); got != tc.wantCalls {
				t.Fatalf("backend calls = %d, want %d", got, tc.wantCalls)
			}
			for i, body := range bodies {
				if strings.Contains(body, unwrapBadField) || !strings.Contains(body, `"app":"a"`) {
					t.Fatalf("request %d did not read the stripped answer: %s", i, body)
				}
			}
		})
	}
}

// A binary operation's operands are evaluated on the step-aligned axis (alignBinaryRangeRequest), so the conversion
// check of a binary range query reads its windows from the aligned start and end, as the JSON parser error check
// does; an unaligned start would put the evaluated windows off the operands' axis and miss their hits (step >
// range with an offset: TestParserErrorsUnderWrappersMatchLoki). A single aggregation keeps the request's bounds.
//
// conformance: semantics/json-parser-error-under-wrappers, semantics/unwrap-conversion-error
func TestUnwrapConversionCheckAlignsBinaryOperands(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	start, end := time.Unix(1700000017, 0), time.Unix(1700003617, 0)
	for q, aligned := range map[string]bool{
		`sum by (app) (sum_over_time({a="b"} | logfmt | unwrap n [1m] offset 40m)) / on (app) sum by (app) (sum_over_time({a="b"} | logfmt | unwrap n [1m] offset 40m))`: true,
		`sum by (app) (sum_over_time({a="b"} | logfmt | unwrap n [1m] offset 40m))`:                                                                                      false,
	} {
		v := url.Values{"query": {q}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"300"}}
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
		r, l := p.startUnwrapConversionCheck(httptest.NewRecorder(), r, q, true)
		c := unwrapCheckFrom(r.Context())
		if c == nil {
			t.Fatalf("%s: no check", q)
		}
		wantStart, wantEnd := start, end
		if aligned {
			wantStart, wantEnd = time.Unix(1700000000-1700000000%300, 0), time.Unix(1700003617-1700003617%300, 0)
		}
		if !c.start.Equal(wantStart) || !c.end.Equal(wantEnd) {
			t.Errorf("%s: check bounds %v..%v, want %v..%v", q, c.start, c.end, wantStart, wantEnd)
		}
		if l != nil && l.check.cancel != nil {
			l.check.cancel()
		}
	}
}

func TestLegacyNumericSumFilterScope(t *testing.T) {
	const q = `sum_over_time({app="api"} | json | duration>=3 | unwrap duration [5m])`
	const raw = `app:="api" | unpack_json`
	const base = raw + " | filter duration:>=3"
	for _, tc := range []struct {
		name, query, base string
		lowering, want    bool
	}{
		{"numeric", q, base, false, true},
		{"lowered", q, base, true, false},
		{"threshold", q, base + "0", false, false},
		{"tail", q, base + " | limit 2", false, false},
		{"field", strings.Replace(q, "duration>", "other>", 1), base, false, false},
		{"parser", strings.Replace(q, "json", "logfmt", 1), base, false, false},
		{"aggregate", strings.Replace(q, "sum_", "avg_", 1), base, false, false},
		{"filtered", strings.Replace(q, "duration [", `duration | __error__="" [`, 1), base, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, ok := sharedLogQLExpr(tc.query)
			if !ok {
				t.Fatal(tc.query)
			}
			c := &unwrapCheck{legacyTranslation: !tc.lowering, probes: unwrapErrorProbes(expr)}
			rows := c.legacyNumericSumRows(tc.base)
			rewritten := tc.base + unwrapCountedGate(tc.base, "duration", "") + " | stats count()"
			got, lookup := c.legacyNumericSumGate(rewritten, tc.base, "duration")
			if !tc.want {
				if rows != tc.base || got != rewritten || lookup != tc.base {
					t.Fatalf("unexpected rewrite: %q, %q, %q", rows, got, lookup)
				}
				return
			}
			if lookup != raw || got == rewritten || rows == tc.base || !strings.Contains(rows, "duration:>=3") || !strings.Contains(got, "duration:>=3") || !strings.Contains(got, unwrapBadField) || !strings.HasSuffix(got, " | stats count()") {
				t.Fatalf("incomplete rewrite: %q, %q, %q", rows, got, lookup)
			}
		})
	}
}

// An extraction list (`| logfmt a, b="key"`, `| json a, b="key"`) reads the listed keys alone, each under the label it
// names, and a listed key the line does not hold is that label empty: the series of the error Loki answers names it
// (semantics/extraction-list-empty-label; recorded: TestUnwrapErrorAfterExtractionListMatchesLoki).
// conformance: semantics/unwrap-extraction-list-conversion-error, semantics/extraction-list-empty-label
func TestUnwrapLokiLabelsExtractionList(t *testing.T) {
	stream := map[string]string{"service_name": "pay", "detected_level": "unknown"}
	with := func(extra map[string]string) map[string]string {
		out := cloneStringMap(stream)
		for k, v := range extra {
			out[k] = v
		}
		return out
	}
	for _, tc := range []struct {
		name, parser, line string
		want               map[string]string // nil: not reproduced
	}{
		{"logfmt one key", `logfmt y`, "x=abc y=3", with(map[string]string{"y": "3"})},
		{"logfmt two keys, the second missing", `logfmt y, route`, "x=abc y=3", with(map[string]string{"y": "3", "route": ""})},
		{"logfmt two keys, the second empty", `logfmt y, route`, "y=3 route=", with(map[string]string{"y": "3", "route": ""})},
		{"logfmt alias", `logfmt y="x"`, "x=abc y=3", with(map[string]string{"y": "abc"})},
		{"logfmt quoted value", `logfmt y`, `x=1 y="a b"`, with(map[string]string{"y": "a b"})},
		{"logfmt first non-empty value wins", `logfmt y`, "y=1 y=2", with(map[string]string{"y": "1"})},
		{"logfmt name of a stored label gets the suffix", `logfmt service_name`, "service_name=zz", with(map[string]string{"service_name_extracted": "zz"})},
		{"logfmt missing key named like a stored label is left alone", `logfmt service_name`, "x=1", with(nil)},
		{"logfmt flags are not reproduced", `logfmt --strict y`, "y=3", nil},
		{"json one key", `json y`, `{"x":"abc","y":3}`, with(map[string]string{"y": "3"})},
		{"json alias and a missing key", `json y="x", route`, `{"x":"abc","y":3}`, with(map[string]string{"y": "abc", "route": ""})},
		{"json null is empty", `json y`, `{"y":null}`, with(map[string]string{"y": ""})},
		{"json line that is not json marks the parser error, with no details", `json y`, "x=abc y=3",
			with(map[string]string{"__error__": "JSONParserErr"})},
		{"json path is not reproduced", `json y="x.z"`, `{"x":{"z":"1"}}`, nil},
		{"json key holding an array is not reproduced", `json y`, `{"y":[1,2]}`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := logqlpkg.Parse(`sum_over_time({a="b"} | ` + tc.parser + ` | unwrap y [5m])`)
			if err != nil {
				t.Fatal(err)
			}
			probes := unwrapErrorProbes(expr)
			if len(probes) != 1 {
				t.Fatalf("%d checked aggregations", len(probes))
			}
			labels, _, ok := unwrapLokiLabels(probes[0], cloneStringMap(stream), tc.line, tc.line)
			if ok != (tc.want != nil) {
				t.Fatalf("ok=%v, want %v", ok, tc.want != nil)
			}
			if ok && !maps.Equal(labels, tc.want) {
				t.Fatalf("labels %v, want %v", labels, tc.want)
			}
		})
	}
}

// BenchmarkUnwrapParseLineExtractionList is the cost the replay of a flagged row adds for an extraction list: one line
// read by the list, against the same line read by the parser without one (a row is replayed only after the unwrap gate
// flagged it, so a clean read pays nothing).
func BenchmarkUnwrapParseLineExtractionList(b *testing.B) {
	list := []logqlpkg.ExtractionField{{Name: "duration_ms", Expression: "duration_ms"}, {Name: "route", Expression: "route"}}
	for _, tc := range []struct {
		name string
		typ  logqlpkg.ParserType
		line string
		list bool
	}{
		{"logfmt list", logqlpkg.ParserLogfmt, `level=info id=r6-346 duration_ms=abc msg=paid route=/z caller=handler.go:486`, true},
		{"logfmt all keys", logqlpkg.ParserLogfmt, `level=info id=r6-346 duration_ms=abc msg=paid route=/z caller=handler.go:486`, false},
		{"json list", logqlpkg.ParserJSON, `{"level":"info","id":"r6-346","duration_ms":"abc","msg":"paid","route":"/z","caller":"handler.go:486"}`, true},
		{"json all keys", logqlpkg.ParserJSON, `{"level":"info","id":"r6-346","duration_ms":"abc","msg":"paid","route":"/z","caller":"handler.go:486"}`, false},
	} {
		stage := &logqlpkg.ParserStage{Type: tc.typ}
		if tc.list {
			stage.Param, stage.Fields = "duration_ms, route", list
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				labels, parsed := map[string]string{"app": "x"}, map[string]bool{}
				if !unwrapParseLine(stage, tc.line, labels, parsed, false, false, nil) {
					b.Fatal("not reproduced")
				}
			}
		})
	}
}

// conformance: semantics/unwrap-extraction-list-alias-and-unnamed-label, semantics/unwrap-extraction-list-route-open, semantics/unwrap-listed-plain-key-long-window
func TestListedLogfmtUnwrapPlan(t *testing.T) {
	for _, tc := range []struct {
		pipeline string
		want     bool
	}{
		{`| logfmt d="duration_ms"`, true},
		{`!= "bad" | logfmt msg`, true},
		{`| logfmt d`, true}, // avg: the stats path answers sum, max and min only (listedStatsFuncs)
		{`| logfmt`, false},
		{`| logfmt d, msg`, false},
		{`| json d="duration_ms"`, false},
		{`| logfmt --strict msg`, false},
		{`| logfmt --keep-empty msg`, false},
		{`| logfmt msg | label_format d="42"`, false},
	} {
		query := `avg_over_time({app="api"} ` + tc.pipeline + ` | unwrap d [5m])`
		if got := listedLogfmtUnwrapPlan(query) != nil; got != tc.want {
			t.Errorf("%s: selected %t, want %t", query, got, tc.want)
		}
	}
	// A plain listed key keeps the stats path for the functions whose buckets compose; every other one is read here.
	for fn, want := range map[string]bool{"sum_over_time": false, "max_over_time": false, "min_over_time": false,
		"stddev_over_time": true, "stdvar_over_time": true, "first_over_time": true, "last_over_time": true, "rate": true} {
		query := fn + `({app="api"} | logfmt d | unwrap d [5m])`
		if got := listedLogfmtUnwrapPlan(query) != nil; got != want {
			t.Errorf("%s: selected %t, want %t", query, got, want)
		}
	}
}

// conformance: semantics/unwrap-conversion-error, quality/pipeline-error-series-chosen-at-random, semantics/pipeline-error-text-parity
func TestUnwrapRowReplayIngestLevel(t *testing.T) {
	p := newFilterPushdownProxy(t, "http://127.0.0.1:1")
	p.detectedLevelBodyScan = true
	for _, tc := range []struct{ pipeline, line, level string }{
		{"logfmt | unwrap ttl", "ttl=34s", "unknown"},
		{"json | unwrap trace_id", `{"trace_id":"a5f934"}`, "unknown"},
		{"logfmt | unwrap ttl", "level=warn ttl=34s", "warn"},
	} {
		expr, err := logqlpkg.Parse(`max by (service_name) (max_over_time({service_name="demo"} | ` + tc.pipeline + ` [1m]))`)
		if err != nil {
			t.Fatal(err)
		}
		probes := unwrapErrorProbes(expr)
		if len(probes) != 1 {
			t.Fatalf("expected one probe for %s", tc.pipeline)
		}
		row := map[string]string{"_stream": `{service_name="demo"}`, "service_name": "demo", "_msg": tc.line}
		got, _ := p.unwrapRowReplay(t.Context(), probes[0], row)
		if got == nil || got.series[errorLabel] != "SampleExtractionErr" || got.series[detectedLevelLabel] != tc.level {
			t.Fatalf("%s: expected conversion error with level %q, got %v", tc.line, tc.level, got)
		}
	}
}
