package proxy

import (
	"context"
	stdjson "encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Two canonical values that name one Loki series (keys Loki names alike on different lines) are folded into one
// series whose windows equal the windows of all their samples together: every function the merge serves but first and
// last, whose buckets do not keep the row's time.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestMergeAlikeRootSeries(t *testing.T) {
	// Raw samples of the two values, by time; each sample is a bucket of its own on a 10 s grid.
	a := []rangeMetricSample{{10, 4}, {30, 9}, {50, 1}}
	b := []rangeMetricSample{{10, 7}, {20, 2}, {50, 6}, {60, 3}}
	partials := func(fn string, s []rangeMetricSample) manualSeriesSamples {
		var e manualSeriesSamples
		for _, x := range s {
			switch fn {
			case "avg":
				e.Samples = append(e.Samples, x)
				e.Counts = append(e.Counts, rangeMetricSample{x.ts, 1})
				e.PresentBuckets = append(e.PresentBuckets, x.ts)
			case "stddev", "stdvar":
				e.Samples = append(e.Samples, x)
				e.Counts = append(e.Counts, rangeMetricSample{x.ts, 1})
				e.Deviations = append(e.Deviations, rangeMetricSample{x.ts, 0})
				e.PresentBuckets = append(e.PresentBuckets, x.ts)
			default:
				e.Samples = append(e.Samples, x)
			}
		}
		return e
	}
	all := append(append([]rangeMetricSample(nil), a...), b...)
	window := func(s []rangeMetricSample, from, to int64) []float64 {
		var out []float64
		for _, x := range s {
			if x.ts >= from && x.ts < to {
				out = append(out, x.value)
			}
		}
		return out
	}
	reference := func(fn string, vs []float64) float64 {
		var sum float64
		for _, v := range vs {
			sum += v
		}
		mean := sum / float64(len(vs))
		switch fn {
		case "sum":
			return sum
		case "avg":
			return mean
		case "max":
			m := vs[0]
			for _, v := range vs {
				m = math.Max(m, v)
			}
			return m
		case "min":
			m := vs[0]
			for _, v := range vs {
				m = math.Min(m, v)
			}
			return m
		}
		var m2 float64
		for _, v := range vs {
			m2 += (v - mean) * (v - mean)
		}
		if fn == "stdvar" {
			return m2 / float64(len(vs))
		}
		return math.Sqrt(m2 / float64(len(vs)))
	}
	for _, fn := range []string{"sum", "avg", "max", "min", "stddev", "stdvar"} {
		merged, ok := mergeAlikeRootSeries(fn, partials(fn, a), partials(fn, b))
		if !ok {
			t.Fatalf("%s: not merged", fn)
		}
		for _, w := range [][2]int64{{0, 70}, {10, 40}, {20, 60}, {50, 61}} {
			span := func(s []rangeMetricSample) []rangeMetricSample {
				var out []rangeMetricSample
				for _, x := range s {
					if x.ts >= w[0] && x.ts < w[1] {
						out = append(out, x)
					}
				}
				return out
			}
			got := mergeUnwrapBuckets(fn, span(merged.Samples), span(merged.Counts), span(merged.Deviations))
			if want := reference(fn, window(all, w[0], w[1])); math.Abs(got-want) > 1e-9 {
				t.Errorf("%s window %v: %v, want %v", fn, w, got, want)
			}
		}
		if fn == "avg" && !reflect.DeepEqual(merged.PresentBuckets, []int64{10, 20, 30, 50, 60}) {
			t.Errorf("avg: present buckets %v, want the union", merged.PresentBuckets)
		}
	}
	// first and last: buckets of different times merge in time order; a bucket both hold cannot be decided.
	if merged, ok := mergeAlikeRootSeries("first", manualSeriesSamples{Samples: []rangeMetricSample{{10, 1}, {30, 3}}},
		manualSeriesSamples{Samples: []rangeMetricSample{{20, 2}}}); !ok || !reflect.DeepEqual(merged.Samples, []rangeMetricSample{{10, 1}, {20, 2}, {30, 3}}) {
		t.Errorf("first, disjoint buckets: %v %v", merged.Samples, ok)
	}
	for _, fn := range []string{"first", "last"} {
		if _, ok := mergeAlikeRootSeries(fn, partials(fn, a), partials(fn, b)); ok {
			t.Errorf("%s: buckets both values hold were merged", fn)
		}
	}
	// A folded series, one with presence data and one without, a list out of order, and no function are not merged.
	for name, pair := range map[string][2]manualSeriesSamples{
		"folded":         {{Folded: true}, {}},
		"presence mixed": {{PresentBuckets: []int64{1}}, {}},
		"out of order":   {{Samples: []rangeMetricSample{{20, 1}, {10, 1}}}, {Samples: []rangeMetricSample{{5, 1}}}},
	} {
		if _, ok := mergeAlikeRootSeries("max", pair[0], pair[1]); ok {
			t.Errorf("%s: merged", name)
		}
	}
	if _, ok := mergeAlikeRootSeries("", manualSeriesSamples{}, manualSeriesSamples{}); ok {
		t.Error("no function: merged")
	}
}

func TestUnionBucketsAndSharesBucket(t *testing.T) {
	if got, ok := unionBuckets([]int64{1, 3, 5}, []int64{2, 3, 6}); !ok || !reflect.DeepEqual(got, []int64{1, 2, 3, 5, 6}) {
		t.Errorf("unionBuckets = %v %v", got, ok)
	}
	if got, ok := unionBuckets(nil, []int64{4}); !ok || !reflect.DeepEqual(got, []int64{4}) {
		t.Errorf("unionBuckets(nil) = %v %v", got, ok)
	}
	if _, ok := unionBuckets([]int64{3, 1}, nil); ok {
		t.Error("unionBuckets accepted a list out of order")
	}
	s := func(ts ...int64) []rangeMetricSample {
		out := make([]rangeMetricSample, len(ts))
		for i, x := range ts {
			out[i] = rangeMetricSample{ts: x}
		}
		return out
	}
	if !sharesBucket(s(1, 4, 9), s(2, 9)) || sharesBucket(s(1, 4), s(2, 5)) || sharesBucket(nil, s(1)) {
		t.Error("sharesBucket")
	}
}

// Loki's parser keeps, of two keys it names alike on one line, the first in line order: for json the first key even
// when its value is empty (a nested key named by its parts joined with underscores), for logfmt the first non-empty
// value. The answers below were recorded from Loki (TestBareRootAlikeKeysMatchesLoki holds the served answers).
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestLokiFirstKeyValue(t *testing.T) {
	for _, tc := range []struct {
		line   string
		logfmt bool
		value  string
		found  bool
	}{
		{`{"zone.code":"p","zone_code":"q"}`, false, "p", true},
		{`{"zone_code":"q","zone.code":"p"}`, false, "q", true},
		{`{"zone.code":"","zone_code":"q"}`, false, "", true},
		{`{"zone":{"code":"n"},"zone_code":"q"}`, false, "n", true},
		{`{"zone_code":"q","zone":{"code":"n"}}`, false, "q", true},
		{`{"zone-code":"m","zone_code":"q"}`, false, "m", true},
		{`{"zone.code":7,"zone_code":"q"}`, false, "7", true},
		{`{"other":"x"}`, false, "", false},
		{`not json`, false, "", false},
		{`zone.code=p zone_code=q`, true, "p", true},
		{`zone_code=q zone.code=p`, true, "q", true},
		{`zone.code= zone_code=q`, true, "q", true},
		{`zone_code= zone.code=p`, true, "p", true},
		{`zone.code=p zone.code=r`, true, "p", true},
		{`other=x`, true, "", false},
	} {
		value, found := lokiFirstKeyValue(tc.line, tc.logfmt, "zone_code")
		if value != tc.value || found != tc.found {
			t.Errorf("%q logfmt=%v: got %q %v, want %q %v", tc.line, tc.logfmt, value, found, tc.value, tc.found)
		}
	}
}

// A raw row holding two keys Loki names alike keeps the one Loki's parser reads from its line, under one key; a row
// with no renamed key, and a stream label, are left as they are.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-json-empty-first-spelling, semantics/unwrap-bare-root-json-nested-next-to-dotted
func TestLineOrderAlikeKeys(t *testing.T) {
	lt := NewLabelTranslator(LabelStyleUnderscores, nil)
	for _, tc := range []struct {
		name   string
		entry  map[string]interface{}
		stream map[string]string
		logfmt bool
		want   map[string]interface{}
		empty  []string
	}{
		{"json first key", map[string]interface{}{"_msg": `{"zone_code":"q","zone.code":"p"}`, "zone.code": "p", "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone_code":"q","zone.code":"p"}`, "zone.code": "q"}, nil},
		{"json empty first", map[string]interface{}{"_msg": `{"zone.code":"","zone-code":"m","zone_code":"q"}`, "zone-code": "m", "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone.code":"","zone-code":"m","zone_code":"q"}`}, []string{"zone_code"}},
		{"json empty first key VictoriaLogs dropped", map[string]interface{}{"_msg": `{"zone.code":"","zone_code":"q"}`, "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone.code":"","zone_code":"q"}`}, []string{"zone_code"}},
		{"json nested next to a dotted key", map[string]interface{}{"_msg": `{"zone":{"code":"n"},"zone.code":"p"}`, "zone.code": "p"}, nil, false,
			map[string]interface{}{"_msg": `{"zone":{"code":"n"},"zone.code":"p"}`, "zone.code": "n"}, nil},
		{"json one spelling of a label", map[string]interface{}{"_msg": `{"zone":{"code":"n"},"area_code":"a"}`, "zone.code": "n"}, nil, false,
			map[string]interface{}{"_msg": `{"zone":{"code":"n"},"area_code":"a"}`, "zone.code": "n"}, nil},
		{"logfmt single key", map[string]interface{}{"_msg": `zone_code=q zone_code=r`, "zone_code": "r"}, nil, true,
			map[string]interface{}{"_msg": `zone_code=q zone_code=r`, "zone_code": "r"}, nil},
		{"logfmt first non-empty", map[string]interface{}{"_msg": `zone.code= zone_code=q zone-code=m`, "zone_code": "q", "zone-code": "m"}, nil, true,
			map[string]interface{}{"_msg": `zone.code= zone_code=q zone-code=m`, "zone-code": "q"}, nil},
		{"no renamed key", map[string]interface{}{"_msg": `{"zone_code":"q"}`, "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone_code":"q"}`, "zone_code": "q"}, nil},
		{"stream label", map[string]interface{}{"_msg": `{"zone.code":"p"}`, "zone.code": "p", "zone_code": "s"}, map[string]string{"zone_code": "s"}, false,
			map[string]interface{}{"_msg": `{"zone.code":"p"}`, "zone.code": "p", "zone_code": "s"}, nil},
		{"label not in line", map[string]interface{}{"_msg": `{"x":1}`, "zone.code": "p", "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"x":1}`, "zone.code": "p", "zone_code": "q"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			empty := lineOrderAlikeKeys(lt, tc.entry, tc.stream, tc.logfmt)
			if !reflect.DeepEqual(tc.entry, tc.want) || !reflect.DeepEqual(empty, tc.empty) {
				t.Fatalf("got %v %v, want %v %v", tc.entry, empty, tc.want, tc.empty)
			}
		})
	}
}

// The spellings pattern keeps every json line holding two spellings of a label (sanitized alike, nested, or the same
// key twice) and leaves a line with one; lineMayHoldSpellings, the raw evaluator's screen, keeps every line the pattern
// keeps.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-json-empty-first-spelling, semantics/unwrap-bare-root-json-nested-next-to-dotted
func TestRootSpellingsPattern(t *testing.T) {
	re := regexp.MustCompile(rootSpellingsPattern([]string{"zone_code", "a_b_c"}))
	for _, tc := range []struct {
		line string
		want bool
	}{
		{`{"zone.code":"","zone_code":"q"}`, true},
		{`{"zone":{"code":"n"},"zone.code":"p"}`, true},
		{`{"zone_code":"q","zone":{"code":"n"}}`, true},
		{`{"zone-code":"m", "zone_code" : "q"}`, true},
		{`{"zone_code":"q","zone_code":"r"}`, true},
		{`{"a":{"b.c":1},"a.b":{"c":2}}`, true},
		{`{"a":{"b":{"c":1}},"a_b_c":2}`, true},
		{`{"zone_code":"q"}`, false},
		{`{"zone":{"code":"n"}}`, false},
		{`{"zone.code":"p","area_code":"a"}`, false},
		{`{"a":{"b":{"c":1}}}`, false},
	} {
		if got := re.MatchString(tc.line); got != tc.want {
			t.Errorf("%s: pattern matched %v, want %v", tc.line, got, tc.want)
		}
		label := "zone_code"
		if strings.Contains(tc.line, `"a`) {
			label = "a_b_c"
		}
		if tc.want && !lineMayHoldSpellings(tc.line, label) {
			t.Errorf("%s: the raw evaluator's screen refused a line the pattern keeps", tc.line)
		}
	}
	if lineMayHoldSpellings(`{"zone":"x"}`, "zone") {
		t.Error("a label without an underscore has one spelling")
	}
}

// A row lies in the bucket (edge, edge+bucket] of the read's grid from from, the bucket VictoriaLogs counts it in
// (setSlidingStatsRangeParams) and eachBucketPoint labels by its left edge.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootBucketOf(t *testing.T) {
	const from, size = int64(1000), int64(10)
	for _, tc := range []struct{ at, want int64 }{
		{1001, 1000}, {1010, 1000}, {1011, 1010}, {1000, 990}, {999, 990}, {990, 980}, {1020, 1010},
	} {
		if got := rootBucketOf(tc.at, from, time.Duration(size)); got != tc.want {
			t.Errorf("at %d: got %d, want %d", tc.at, got, tc.want)
		}
	}
}

// first and last of a series two values name pick, per bucket, the earliest or the latest row of either; rows at one
// time keep the value met first (the values in canonical order: VictoriaLogs keeps no push order at one time).
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-first-last-same-nanosecond-ties
func TestRootPickBuckets(t *testing.T) {
	a := []rootTimedBucket{{ts: 0, at: 5, value: 1}, {ts: 10, at: 12, value: 2}, {ts: 20, at: 25, value: 3}}
	b := []rootTimedBucket{{ts: 0, at: 3, value: 4}, {ts: 10, at: 18, value: 5}, {ts: 20, at: 25, value: 6}, {ts: 30, at: 31, value: 7}}
	first := rootTimedSamples(rootPickBuckets("first", [][]rootTimedBucket{a, b}))
	if want := []rangeMetricSample{{0, 4}, {10, 2}, {20, 3}, {30, 7}}; !reflect.DeepEqual(first, want) {
		t.Fatalf("first: got %v, want %v", first, want)
	}
	last := rootTimedSamples(rootPickBuckets("last", [][]rootTimedBucket{a, b}))
	if want := []rangeMetricSample{{0, 1}, {10, 5}, {20, 3}, {30, 7}}; !reflect.DeepEqual(last, want) {
		t.Fatalf("last: got %v, want %v", last, want)
	}
	rows := []rootRow{{at: 11, value: 1}, {at: 19, value: 2}, {at: 15, value: 3}, {at: 21, value: 4}}
	if got, want := rootTimedSamples(rootRowPicks("first", rows, time.Unix(0, 0), 10)), []rangeMetricSample{{10, 1}, {20, 4}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("row picks first: got %v, want %v", got, want)
	}
	if got, want := rootTimedSamples(rootRowPicks("last", rows, time.Unix(0, 0), 10)), []rangeMetricSample{{10, 2}, {20, 4}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("row picks last: got %v, want %v", got, want)
	}
}

// The rows of a same-line value fold into the partials the stats read keeps per bucket.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootRowPartials(t *testing.T) {
	rows := []rootRow{{at: 11, value: 2}, {at: 19, value: 4}, {at: 21, value: 9}}
	avg := rootRowPartials("avg", rows, time.Unix(0, 0), 10)
	if want := []rangeMetricSample{{10, 6}, {20, 9}}; !reflect.DeepEqual(avg.Samples, want) {
		t.Fatalf("avg sums: %v", avg.Samples)
	}
	if want := []rangeMetricSample{{10, 2}, {20, 1}}; !reflect.DeepEqual(avg.Counts, want) {
		t.Fatalf("avg counts: %v", avg.Counts)
	}
	dev := rootRowPartials("stddev", rows, time.Unix(0, 0), 10)
	if dev.Samples[0].value != 3 || dev.Deviations[0].value != 1 || dev.Counts[0].value != 2 {
		t.Fatalf("stddev partials: %v %v %v", dev.Samples, dev.Counts, dev.Deviations)
	}
	mx := rootRowPartials("max", rows, time.Unix(0, 0), 10)
	if want := []rangeMetricSample{{10, 4}, {20, 9}}; !reflect.DeepEqual(mx.Samples, want) {
		t.Fatalf("max: %v", mx.Samples)
	}
	mn := rootRowPartials("min", rows, time.Unix(0, 0), 10)
	if want := []rangeMetricSample{{10, 2}, {20, 9}}; !reflect.DeepEqual(mn.Samples, want) {
		t.Fatalf("min: %v", mn.Samples)
	}
}

// The filters of the canonical values keep each value once, split to stay under VictoriaLogs' default query length.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootValueFilters(t *testing.T) {
	values := make([]string, 0, 400)
	for i := range 400 {
		values = append(values, `{__lvp_p_zone.code="`+strconv.Itoa(i)+`",_stream="{app=\"w\"}"}`)
	}
	filters := rootValueFilters("*", values)
	if len(filters) < 2 {
		t.Fatalf("want the values split, got %d filters", len(filters))
	}
	seen := 0
	for _, f := range filters {
		if len(f)+1 > vlDefaultMaxQueryLen-200 {
			t.Fatalf("filter of %d bytes", len(f))
		}
		if !strings.HasPrefix(f, "| filter __lvp_sid:in(") {
			t.Fatalf("filter %q", f[:40])
		}
		seen += strings.Count(f, `__lvp_p_zone.code`)
	}
	if seen != len(values) {
		t.Fatalf("values kept %d, want %d", seen, len(values))
	}
	if rootValueFilters(strings.Repeat("x", vlDefaultMaxQueryLen), values[:1]) != nil {
		t.Fatal("a value that cannot fit must give no filter")
	}
}

// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootAlikeReplyKeysByLoweringMode(t *testing.T) {
	on, off := newTestProxy(t, "http://unused"), newTestProxy(t, "http://unused")
	on.queryPlanLowering, off.queryPlanLowering = true, false
	for query, split := range map[string]bool{
		`topk(2, max_over_time({job="ka"} | json | unwrap n [5m]))`:                                 true,
		`label_replace(min_over_time({job="ka"} | json | unwrap n [5m]), "x", "$1", "job", "(.*)")`: true,
		`sum_over_time({job="ka"} | json | unwrap n [5m])`:                                          false,
		`avg_over_time({job="ka"} | json n | unwrap n [5m])`:                                        false,
		`first_over_time({job="ka"} | json | unwrap duration_ms [5m])`:                              true,
		`last_over_time({job="kf"} | logfmt | unwrap duration_ms [5m])`:                             true,
		`2 * avg_over_time({job="ka"} | json | unwrap duration_ms [5m])`:                            true,
		`count_over_time({job="ka"} | json [5m])`:                                                   false,
		`{job="ka"} | json`: false,
	} {
		for _, endpoint := range []string{"query", "query_range", "inner"} {
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?step=900&query="+url.QueryEscape(query), nil)
			r.Header.Set("X-Scope-OrgID", "same")
			key := func(p *Proxy) string {
				if endpoint == "inner" {
					return p.queryRangeCacheKey(r, query)
				}
				return p.responseKey(endpoint, r, r.URL.RawQuery)
			}
			onKey, offKey := key(on), key(off)
			if split && (!strings.Contains(offKey, "@lowering-off-v2:") || strings.Contains(onKey, "@lowering-off-v2:")) {
				t.Errorf("%s %s: stale or shared legacy identity", endpoint, query)
			}
			if strings.Contains(onKey, dynamicUnwrapIdentityResponseVersion) != split ||
				strings.Contains(offKey, dynamicUnwrapIdentityResponseVersion) != split || (onKey != offKey) != split {
				t.Errorf("%s %s: expected separate keys = %t", endpoint, query, split)
			}
		}
	}
}

// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootSameLineOversizeFallsBack(t *testing.T) {
	p := newTestProxy(t, "http://unused")
	spec, ok := parseBareParserMetricCompatSpec(`avg_over_time({job="ka"} | json | unwrap duration_ms [5m])`)
	if !ok {
		t.Fatal("expected a bare JSON aggregation")
	}
	n := p.newRootNamer(t.Context(), nil, spec)
	defer n.close()
	const both = `{__lvp_p_zone.code="east",__lvp_p_zone_code="west"}`
	for _, tc := range []struct{ name, base, value string }{
		{"long base", strings.Repeat("x", vlDefaultMaxQueryLen), both},
		{"long value", "*", strings.Replace(both, "west", strings.Repeat("x", vlDefaultMaxQueryLen), 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rootChunkRead{spec: spec, base: tc.base, manualFunc: "avg"}
			a := rootAlike{sameLine: []string{both, tc.value}}
			if p.resolveRootAlike(t.Context(), c, n, map[string]manualSeriesSamples{}, &a) {
				t.Fatal("accepted a partial result when the same-line filter could not be built")
			}
		})
	}
}

// lokiFirstKeyValue never panics on any line, finds a json value only in a line that parses as an object, and
// finds a logfmt value only when it is not empty.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func FuzzLokiFirstKeyValue(f *testing.F) {
	for _, seed := range []string{`{"zone.code":"p","zone_code":"q"}`, `{"zone":{"code":"n"}}`, `zone.code= zone_code=q`, `{"zone":`, `"`, ``} {
		f.Add(seed, false)
		f.Add(seed, true)
	}
	f.Fuzz(func(t *testing.T, line string, logfmt bool) {
		value, found := lokiFirstKeyValue(line, logfmt, "zone_code")
		if logfmt && found && value == "" {
			t.Fatalf("logfmt %q: an empty value found", line)
		}
		if !found && value != "" {
			t.Fatalf("%q: value %q not found", line, value)
		}
	})
}

// The spellings pattern compiles for any label Loki can name, keeps a line holding two spellings of it (a dotted key
// next to the underscored one) and leaves a line holding one.
func FuzzRootSpellingsPattern(f *testing.F) {
	for _, seed := range [][2]string{{"zone", "code"}, {"a", "b"}, {"x1", "Y2"}} {
		f.Add(seed[0], seed[1])
	}
	alnum := func(s string) string {
		return strings.Map(func(r rune) rune {
			if r < 128 && (r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, s)
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		a, b = alnum(a), alnum(b)
		if a == "" || b == "" {
			return
		}
		re, err := regexp.Compile(rootSpellingsPattern([]string{a + "_" + b}))
		if err != nil {
			t.Fatalf("%s_%s: %v", a, b, err)
		}
		two := `{"` + a + `.` + b + `":"","` + a + `_` + b + `":"x"}`
		one := `{"` + a + `_` + b + `":"x"}`
		if !re.MatchString(two) || re.MatchString(one) {
			t.Fatalf("%s_%s: two spellings matched %v, one matched %v", a, b, re.MatchString(two), re.MatchString(one))
		}
		if !lineMayHoldSpellings(two, a+"_"+b) {
			t.Fatalf("%s_%s: the raw evaluator's screen refused %s", a, b, two)
		}
	})
}

// Two values of one series sharing buckets under first and last: the merge reads each value's bucket row time (one
// read for the series' values) and keeps, per bucket, the earlier row for first and the later for last. A read that
// fails, or misses a bucket the stats read held, leaves the window to the raw evaluator.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootSeriesLabelsPicksSharedBucketsByTime(t *testing.T) {
	const dotted = `{__lvp_p_zone.code="east",_stream="{app=\"dw\"}"}`
	const plain = `{__lvp_p_zone_code="east",_stream="{app=\"dw\"}"}`
	from := time.Unix(1000, 0)
	at := func(sec, ns int64) string { return time.Unix(sec, ns).UTC().Format(time.RFC3339Nano) }
	for _, tc := range []struct {
		name, fn string
		times    map[string][2]string // per value, its row times in buckets 1000 and 1010
		fail     bool
		want     []rangeMetricSample
	}{
		{"first", "first", map[string][2]string{dotted: {at(1003, 5), at(1012, 0)}, plain: {at(1003, 4), at(1015, 0)}}, false, []rangeMetricSample{{1000e9, 2}, {1010e9, 3}}},
		{"last", "last", map[string][2]string{dotted: {at(1003, 5), at(1012, 0)}, plain: {at(1003, 4), at(1015, 0)}}, false, []rangeMetricSample{{1000e9, 1}, {1010e9, 4}}},
		{"a bucket not met again", "first", map[string][2]string{dotted: {at(1003, 5), ""}, plain: {at(1003, 4), at(1015, 0)}}, false, nil},
		{"a failed read", "first", nil, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queries, spellings []string
			vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				if tc.fail {
					http.Error(w, "down", http.StatusInternalServerError)
					return
				}
				if r.URL.Path == "/select/logsql/query" {
					spellings = append(spellings, r.FormValue("query"))
					return // no line holds two spellings of zone_code
				}
				queries = append(queries, r.FormValue("query"))
				var result []string
				for value, times := range tc.times {
					var points []string
					for i, ts := range times {
						if ts != "" {
							// VictoriaLogs labels a bucket by its start, one nanosecond past the edge (written in seconds).
							points = append(points, fmt.Sprintf(`[%d.000000001,%q]`, 1000+10*i, ts))
						}
					}
					metric, _ := stdjson.Marshal(map[string]string{"__name__": "c", dynamicSeriesHashLabel: value})
					result = append(result, `{"metric":`+string(metric)+`,"values":[`+strings.Join(points, ",")+`]}`)
				}
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[`+strings.Join(result, ",")+`]}}`)
			}))
			defer vl.Close()
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
			cfg.BackendURL, cfg.LogLevel = vl.URL, "error"
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			spec, ok := parseBareParserMetricCompatSpec(tc.fn + `_over_time({app="dw"} | json | unwrap n [20s])`)
			if !ok {
				t.Fatal("spec")
			}
			c := rootChunkRead{spec: spec, manualFunc: tc.fn, statsAggFunc: unwrapBucketAgg(tc.fn), base: `{app="dw"} | x`,
				startT: from.Add(20 * time.Second), endT: from.Add(20 * time.Second), step: 10 * time.Second, window: 20 * time.Second, bucket: 10 * time.Second}
			read := map[string]manualSeriesSamples{
				dotted: {Samples: []rangeMetricSample{{1000e9, 1}, {1010e9, 3}}},
				plain:  {Samples: []rangeMetricSample{{1000e9, 2}, {1010e9, 4}}},
			}
			out, ok := p.rootSeriesLabels(context.Background(), read, c)
			if tc.want == nil {
				if ok {
					t.Fatalf("served %v, want the raw evaluator", out)
				}
				return
			}
			if !ok || len(out) != 1 {
				t.Fatalf("ok=%v series %d", ok, len(out))
			}
			for key, entry := range out {
				if !strings.Contains(key, `"zone_code":"east"`) || !reflect.DeepEqual(entry.Samples, tc.want) {
					t.Fatalf("%s: %v, want %v", key, entry.Samples, tc.want)
				}
			}
			stat := map[string]string{"first": "min(_time) as c", "last": "max(_time) as c"}[tc.fn]
			if len(queries) != 1 || !strings.Contains(queries[0], "| filter __lvp_sid:in(") || !strings.Contains(queries[0], stat) ||
				strings.Contains(queries[0], "_msg:~") {
				t.Fatalf("queries %q", queries)
			}
			if len(spellings) != 1 || !strings.Contains(spellings[0], "_msg:~") {
				t.Fatalf("spelling reads %q", spellings)
			}
		})
	}
}

// A json line holding two spellings of a label VictoriaLogs keeps one of is named from its line: an empty first key
// gives Loki's series the label with an empty value, a nested object next to a dotted key gives the nested value. The
// values those lines fall under are read again without them; values with no such line, a logfmt query and a value
// with no label of two spellings read nothing more. A failed or over-bound read leaves the window to the raw evaluator.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-json-empty-first-spelling, semantics/unwrap-bare-root-json-nested-next-to-dotted
func TestRootSpellingRows(t *testing.T) {
	const dotted = `{__lvp_p_zone.code="east",_stream="{app=\"dw\"}"}`
	const plain = `{__lvp_p_zone_code="west",_stream="{app=\"dw\"}"}`
	const bare = `{__lvp_p_zone="x",_stream="{app=\"dw\"}"}`
	row := func(at int64, msg, value string, v float64) string {
		b, _ := stdjson.Marshal(map[string]string{"_time": time.Unix(at, 0).UTC().Format(time.RFC3339Nano), "_msg": msg,
			dynamicSeriesHashLabel: value, translate.UnwrapValueAlias: strconv.FormatFloat(v, 'f', -1, 64)})
		return string(b) + "\n"
	}
	lines := row(1003, `{"zone":{"code":"north"},"zone.code":"east","n":5}`, dotted, 5) +
		row(1004, `{"zone.code":"","zone_code":"west","n":6}`, plain, 6) +
		row(1005, `{"zone_code":"west","zone_code":"south","n":7}`, bare, 7)
	for _, tc := range []struct {
		name, query, raw string
		status           int
		rowLimit         int
		want             map[string][]rootRow
		ok               bool
		rereads          int
	}{
		{"named from their lines", `first_over_time({app="dw"} | json | unwrap n [20s])`, lines, 200, 0, map[string][]rootRow{
			`{"app":"dw","service_name":"dw","zone_code":"north"}`: {{at: 1003e9, value: 5}},
			`{"app":"dw","service_name":"dw","zone_code":""}`:      {{at: 1004e9, value: 6}},
		}, true, 1},
		{"no such line", `first_over_time({app="dw"} | json | unwrap n [20s])`, "", 200, 0, nil, true, 0},
		{"logfmt", `first_over_time({app="dw"} | logfmt | unwrap n [20s])`, lines, 200, 0, nil, true, 0},
		{"a failed read", `first_over_time({app="dw"} | json | unwrap n [20s])`, "", 500, 0, nil, false, 0},
		{"over the row bound", `first_over_time({app="dw"} | json | unwrap n [20s])`, lines, 200, 1, nil, false, 0},
		{"a line named otherwise", `first_over_time({app="dw"} | json | unwrap n [20s])`, row(1003, `{"other":1}`, dotted, 5), 200, 0, nil, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads, rereads []string
			vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				if r.URL.Path == "/select/logsql/query" {
					reads = append(reads, r.FormValue("query"))
					if tc.status != 200 {
						http.Error(w, "down", tc.status)
						return
					}
					_, _ = io.WriteString(w, tc.raw)
					return
				}
				rereads = append(rereads, r.FormValue("query"))
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
			}))
			defer vl.Close()
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
			cfg.BackendURL, cfg.LogLevel = vl.URL, "error"
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			if tc.rowLimit > 0 {
				p.rangeMetricRowLimit = tc.rowLimit
			}
			spec, ok := parseBareParserMetricCompatSpec(tc.query)
			if !ok {
				t.Fatal("spec")
			}
			from := time.Unix(1000, 0)
			c := rootChunkRead{spec: spec, manualFunc: "first", statsAggFunc: unwrapBucketAgg("first"), base: `{app="dw"} | x`,
				startT: from.Add(20 * time.Second), endT: from.Add(20 * time.Second), step: 10 * time.Second, window: 20 * time.Second, bucket: 10 * time.Second}
			read := map[string]manualSeriesSamples{
				dotted: {Samples: []rangeMetricSample{{1000e9, 1}}},
				plain:  {Samples: []rangeMetricSample{{1000e9, 2}}},
				bare:   {Samples: []rangeMetricSample{{1000e9, 3}}},
			}
			n := p.newRootNamer(context.Background(), nil, spec)
			defer n.close()
			got, exclude, ok := p.rootSpellingRows(context.Background(), c, n, read)
			if ok != tc.ok || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v %v, want %v %v", got, ok, tc.want, tc.ok)
			}
			if len(rereads) != tc.rereads {
				t.Fatalf("stats read again %d times, want %d: %q", len(rereads), tc.rereads, rereads)
			}
			if tc.rereads == 0 {
				return
			}
			if !strings.Contains(exclude, `AND NOT ((_msg:~"\"\""`) || !strings.HasPrefix(rereads[0], exclude) || !strings.Contains(rereads[0], "__lvp_sid:in(") {
				t.Fatalf("exclude %q, read again %q", exclude, rereads[0])
			}
			if _, held := read[dotted]; held || len(read) != 1 {
				t.Fatalf("read keeps %v: the values read again replace their entries", read)
			}
			if len(reads) != 1 || strings.Contains(reads[0], "zone_code\"") && !strings.Contains(reads[0], "_msg:~") {
				t.Fatalf("spelling read %q", reads)
			}
		})
	}
}

// The hidden-spelling screen keeps the lines whose canonical value can hide a spelling (an empty or null value, a
// nested object) and leaves two flat non-empty spellings, which the canonical value holds both of.
//
// conformance: semantics/unwrap-bare-root-json-empty-first-spelling, semantics/unwrap-bare-root-json-nested-next-to-dotted
func TestRootSpellingsFilterKeepsHiddenSpellings(t *testing.T) {
	var alts []*regexp.Regexp
	var walk func(logsql.FilterExpr)
	walk = func(f logsql.FilterExpr) {
		switch f := f.(type) {
		case logsql.Group:
			walk(f.Expr)
		case logsql.OrExpr:
			walk(f.Left)
			walk(f.Right)
		case logsql.FieldFilter:
			alts = append(alts, regexp.MustCompile(f.Value))
		}
	}
	walk(rootSpellingsHidden)
	and, ok := rootSpellingsFilter([]string{"zone_code"}).(logsql.AndExpr)
	if !ok || len(alts) != 3 {
		t.Fatalf("filter %v, %d alternatives", rootSpellingsFilter([]string{"zone_code"}), len(alts))
	}
	pattern := regexp.MustCompile(and.Right.(logsql.FieldFilter).Value)
	keeps := func(line string) bool {
		for _, re := range alts {
			if re.MatchString(line) {
				return pattern.MatchString(line)
			}
		}
		return false
	}
	for line, want := range map[string]bool{
		`{"zone.code":"","zone_code":"q"}`:         true,
		`{"zone":{"code":"n"},"zone.code":"m"}`:    true,
		`{"zone.code": null, "zone_code":"q"}`:     true,
		`{"zone":{ "code":"" }}`:                   false, // one spelling
		`{"zone.code":"p","zone_code":"q"}`:        false, // both in the canonical value
		`{"k01_b":"v1","zone_code":"q","x_y":"z"}`: false,
		`{"zone_code":"q","msg":"say \"\" twice"}`: false,
	} {
		if got := keeps(line); got != want {
			t.Errorf("%s: kept %v, want %v", line, got, want)
		}
	}
}

// The spelling filters join the base's leading filter, ahead of its pipes; a base without one takes them as a filter
// pipe after its pipes.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootFilteredBase(t *testing.T) {
	match := logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `"a"`}
	for _, tc := range []struct{ base, want string }{
		{`job:="bc" | unpack_json`, `(job:="bc") AND _msg:~"\"a\"" | unpack_json`},
		{`* | x`, `* | x | filter _msg:~"\"a\""`},
	} {
		if got := rootFilteredBase(tc.base, match); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.base, got, tc.want)
		}
	}
}

// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootCompactRows(t *testing.T) {
	const both = `{__lvp_p_x_y="z",__lvp_p_zone.code="east",__lvp_p_zone_code="west",_stream="{app=\"dw\"}"}`
	const plain = `{__lvp_p_zone_code="west",_stream="{app=\"dw\"}"}`
	row := func(at int64, msg, sid, v string) string {
		b, _ := stdjson.Marshal(map[string]string{"_time": time.Unix(at, 0).UTC().Format(time.RFC3339Nano), "_msg": msg,
			dynamicSeriesHashLabel: sid, translate.UnwrapValueAlias: v})
		return string(b) + "\n"
	}
	const query = `first_over_time({app="dw"} | json | unwrap n [20s])`
	const firstLine = `{"x.y":"","x_y":"z","zone.code":"east","zone_code":"west","n":5}`
	const hiddenLine = `{"zone.code":"","zone_code":"west","n":6}`
	const lastLine = `{"zone_code":"west","n":7}`
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "dw", "service_name": "dw"}, Entries: []oraclerun.EngineEntry{
		{TS: 1003e9, Line: firstLine}, {TS: 1004e9, Line: hiddenLine}, {TS: 1005e9, Line: lastLine},
	}}
	request := lokiMetricRequest("mixed", query, 1020, 1020, 10*time.Second)
	answers := lokiEngineAnswers(t, "root-compact-mixed", []oraclerun.EngineDataSet{{Streams: []oraclerun.EngineStream{stream}, Requests: []oraclerun.EngineRequest{request}}})
	points, labels := lokiMetricPoints(t, "mixed", answers["mixed"])
	if len(points) != 3 {
		t.Fatalf("expected three Loki series, got %v", labels)
	}
	first := row(1003, firstLine, both, "5")
	hidden := row(1004, hiddenLine, plain, "6")
	last := row(1005, lastLine, plain, "7")
	for _, tc := range []struct {
		name, body       string
		rows             int64
		budget           int
		wantRead, wantOK bool
	}{
		{"complete", last + first + hidden, 3, 3, true, true},
		{"estimate too large", first + hidden, rootFirstTailRows + 1, 3, false, false},
		{"unknown estimate", first + hidden, 0, 3, false, false},
		{"row budget", first + hidden + last, 2, 2, true, false},
		{"unknown series", first + row(1007, `{}`, "unknown", "1"), 2, 2, true, false},
		{"missing series", first, 2, 2, true, false},
		{"bad tail", first + hidden + "{", 3, 3, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/select/logsql/query" {
					http.NotFound(w, r)
					return
				}
				reads.Add(1)
				if strings.Contains(r.FormValue("query"), "__lvp_sid:in(") {
					_, _ = io.WriteString(w, first)
					return
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer vl.Close()
			p, err := New(Config{BackendURL: vl.URL, LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			p.rangeMetricRowLimit = tc.budget
			spec, ok := parseBareParserMetricCompatSpec(query)
			if !ok {
				t.Fatal("spec")
			}
			c := rootChunkRead{spec: spec, manualFunc: "first", base: `{app="dw"} | x`, startT: time.Unix(1020, 0), endT: time.Unix(1020, 0), window: 20 * time.Second, bucket: 10 * time.Second, rows: tc.rows}
			n := p.newRootNamer(t.Context(), nil, spec)
			defer n.close()
			read := map[string]manualSeriesSamples{both: {}, plain: {}}
			got, ok := p.rootCompactRows(t.Context(), c, n, read)
			if ok != tc.wantOK || (reads.Load() == 1) != tc.wantRead || reads.Load() > 1 || len(read) != 2 {
				t.Fatalf("ok %v, reads %d, input size %d", ok, reads.Load(), len(read))
			}
			if !ok {
				return
			}
			if len(got) != 3 {
				t.Fatalf("series = %v", got)
			}
			selective, valid := p.rootSameLineRows(t.Context(), c, n, &rootAlike{sameLine: []string{both}})
			if !valid || len(selective) != 1 {
				t.Fatalf("selective read: %v", selective)
			}
			for id, metric := range labels {
				key := rawMetricJSON(metric)
				v, exists := points[id][1020e9]
				if !exists {
					t.Fatalf("missing Loki point: %v", points[id])
				}
				if _, mixed := metric["x_y"]; mixed && !reflect.DeepEqual(selective[key], []rootRow{{at: 1003e9, value: v}}) {
					t.Errorf("selective read differs from Loki for %s: %v", key, selective)
				}
				if !reflect.DeepEqual(got[key].Samples, []rangeMetricSample{{1000e9, v}}) {
					t.Errorf("%s: %v", key, got[key])
				}
			}
		})
	}
}

// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestRootRowAliases(t *testing.T) {
	a, b := `{x="a"}`, `{x="b"}`
	values := []string{b, a}
	got, ok := rootRowAliases("*", values)
	want, valid := rootRowAliases("*", []string{a, b})
	if !ok || !valid || got != want || values[0] != a || strings.Count(got, "| format if (") != 2 {
		t.Fatalf("unstable aliases %q / %q", got, want)
	}
	for _, test := range []struct {
		base   string
		values []string
	}{
		{"*", nil}, {"*", []string{"0", a}}, {"*", []string{a, "broken"}}, {strings.Repeat("x", vlDefaultMaxQueryLen), []string{a}},
		{"*", []string{a, b, a, b, a, b, a, b, a}},
	} {
		if _, ok := rootRowAliases(test.base, test.values); ok {
			t.Fatalf("accepted invalid alias input, %d labels", len(test.values))
		}
	}
}

// A refresh must use the current lines even if a previous window held only
// one spelling. Two distinct canonical values may contribute to one series.
//
// conformance: semantics/unwrap-bare-root-json-nested-next-to-dotted
func TestRootSpelledExtrema(t *testing.T) {
	const west = `{__lvp_p_zone.code="west",_stream="{app=\"dw\"}"}`
	const east = `{__lvp_p_zone.code="east",_stream="{app=\"dw\"}"}`
	const hidden = "!" + west + "\n" + `{"zone":{"code":"east"},"zone.code":"west","n":3}`
	const changed = "!" + west + "\n" + `{"zone":{"code":"north"},"zone.code":"west","n":9}`
	var calls, fields atomic.Int32
	var extraField atomic.Bool
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/field_names":
			fields.Add(1)
			if extraField.Load() {
				_, _ = io.WriteString(w, `{"values":[{"value":"extra","hits":1}]}`)
			} else {
				_, _ = io.WriteString(w, `{"values":[{"value":"_msg","hits":1000}]}`)
			}
			return
		case "/select/logsql/stream_field_names":
			_, _ = io.WriteString(w, `{"values":[{"value":"app","hits":1000}]}`)
			return
		case "/select/logsql/stats_query_range":
		default:
			t.Errorf("unexpected probe %s", r.URL.Path)
			return
		}
		values := map[string]string{west: "17", east: "11", hidden: "3", changed: "9"}
		if !strings.Contains(r.FormValue("query"), "<_msg>") {
			values = map[string]string{west: "17", east: "11"}
		} else {
			switch calls.Add(1) {
			case 2:
				values["!"+west] = "1"
			case 3:
				values[hidden+strings.Repeat(" ", rootSpellingMaxLineBytes)] = "3"
			case 4:
				for i := 1; len(values) <= rootSpellingMaxGroups; i++ {
					values[hidden+strings.Repeat(" ", i)] = "3"
				}
			}
		}
		var series []string
		for sid, v := range values {
			metric, _ := stdjson.Marshal(map[string]string{"__name__": "c", dynamicSeriesHashLabel: sid})
			series = append(series, fmt.Sprintf(`{"metric":%s,"values":[[1000.000000001,%q]]}`, metric, v))
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[`+strings.Join(series, ",")+`]}}`)
	}))
	defer vl.Close()
	store := cache.New(time.Minute, 1000)
	defer store.Close()
	p, err := New(Config{Cache: store, BackendURL: vl.URL, LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	spec, ok := parseBareParserMetricCompatSpec(`min_over_time({app="dw"} | json | unwrap n [20s])`)
	if !ok {
		t.Fatal("spec")
	}
	ctx := t.Context()
	c := rootChunkRead{spec: spec, manualFunc: "min", statsAggFunc: unwrapBucketAgg("min"), base: `{app="dw"} | x`, startT: time.Unix(1020, 0), endT: time.Unix(1030, 0), step: 10 * time.Second, window: 20 * time.Second, bucket: 10 * time.Second}
	if _, ok := p.rootSpelledExtrema(ctx, c); ok || calls.Load() != 0 {
		t.Fatal("cold request used a projection")
	}
	p.cache.SetLocalOnlyWithTTL("spell:"+p.rootProceedKey(ctx, c), []byte{1}, time.Minute)
	read, ok := p.rootSpelledExtrema(ctx, c)
	if !ok || len(read) != 3 || fields.Load() != 1 || calls.Load() != 1 {
		t.Fatalf("projected result %+v, fields=%d stats=%d", read, fields.Load(), calls.Load())
	}
	got := map[string]float64{}
	for k, entry := range read {
		var labels map[string]string
		if err := stdjson.Unmarshal([]byte(k), &labels); err != nil || !entry.MetricKey || len(labels) != 3 || labels["app"] != "dw" || labels["service_name"] != "dw" {
			t.Fatalf("unexpected series %s", k)
		}
		for _, s := range entry.Samples {
			key := labels["zone_code"]
			if v, held := got[key]; !held || s.value < v {
				got[key] = s.value
			}
		}
	}
	if !reflect.DeepEqual(got, map[string]float64{"east": 3, "west": 17, "north": 9}) {
		t.Fatal(got)
	}
	for range 2 {
		if _, ok := p.rootSpelledExtrema(ctx, c); ok {
			t.Fatal("accepted incomplete projection")
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("failed projection retried %d calls", calls.Load())
	}
	for i, reason := range []string{"long line", "many groups"} {
		p.cache.SetLocalOnlyWithTTL("spell:"+p.rootProceedKey(ctx, c), []byte{1}, time.Minute)
		if _, ok := p.rootSpelledExtrema(ctx, c); ok {
			t.Fatalf("accepted %s", reason)
		}
		fallback := p.rootStatsRead(ctx, c, 3, false)
		if calls.Load() != int32(i+3) || fallback.verdict != "" || len(fallback.read) != 2 {
			t.Fatalf("%s did not fall back to ordinary stats: %+v", reason, fallback)
		}
	}
	p.cache.SetLocalOnlyWithTTL("spell:"+p.rootProceedKey(ctx, c), []byte{1}, time.Minute)
	extraField.Store(true)
	if _, ok := p.rootSpelledExtrema(ctx, c); ok || calls.Load() != 4 {
		t.Fatal("new stored field must prevent the projected read")
	}
	extraField.Store(false)
	p.maxStatsQuerySeries = 2
	if _, ok := p.rootSpelledExtrema(ctx, c); ok {
		t.Fatal("projection bypassed request series limit")
	}
}
