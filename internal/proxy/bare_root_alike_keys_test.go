package proxy

import (
	"context"
	stdjson "encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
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
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestLineOrderAlikeKeys(t *testing.T) {
	lt := NewLabelTranslator(LabelStyleUnderscores, nil)
	for _, tc := range []struct {
		name   string
		entry  map[string]interface{}
		stream map[string]string
		logfmt bool
		want   map[string]interface{}
	}{
		{"json first key", map[string]interface{}{"_msg": `{"zone_code":"q","zone.code":"p"}`, "zone.code": "p", "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone_code":"q","zone.code":"p"}`, "zone.code": "q"}},
		{"json empty first", map[string]interface{}{"_msg": `{"zone.code":"","zone-code":"m","zone_code":"q"}`, "zone-code": "m", "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone.code":"","zone-code":"m","zone_code":"q"}`}},
		{"logfmt first non-empty", map[string]interface{}{"_msg": `zone.code= zone_code=q zone-code=m`, "zone_code": "q", "zone-code": "m"}, nil, true,
			map[string]interface{}{"_msg": `zone.code= zone_code=q zone-code=m`, "zone-code": "q"}},
		{"no renamed key", map[string]interface{}{"_msg": `{"zone_code":"q"}`, "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"zone_code":"q"}`, "zone_code": "q"}},
		{"stream label", map[string]interface{}{"_msg": `{"zone.code":"p"}`, "zone.code": "p", "zone_code": "s"}, map[string]string{"zone_code": "s"}, false,
			map[string]interface{}{"_msg": `{"zone.code":"p"}`, "zone.code": "p", "zone_code": "s"}},
		{"label not in line", map[string]interface{}{"_msg": `{"x":1}`, "zone.code": "p", "zone_code": "q"}, nil, false,
			map[string]interface{}{"_msg": `{"x":1}`, "zone.code": "p", "zone_code": "q"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lineOrderAlikeKeys(lt, tc.entry, tc.stream, tc.logfmt)
			if !reflect.DeepEqual(tc.entry, tc.want) {
				t.Fatalf("got %v, want %v", tc.entry, tc.want)
			}
		})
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
// conformance: semantics/unwrap-bare-root-alike-keys-merge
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
			var queries []string
			vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				queries = append(queries, r.FormValue("query"))
				if tc.fail {
					http.Error(w, "down", http.StatusInternalServerError)
					return
				}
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
			if len(queries) != 1 || !strings.Contains(queries[0], "| filter __lvp_sid:in(") || !strings.Contains(queries[0], stat) {
				t.Fatalf("queries %q", queries)
			}
		})
	}
}
