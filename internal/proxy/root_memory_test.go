package proxy

import (
	"context"
	stdjson "encoding/json"
	"fmt"
	"sort"
	"strconv"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"
)

// A root identity read keys each row by its canonical value alone when the group holds nothing else; any other label,
// an empty value or another read keeps the label map and its canonical key.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestStatsGroupSeriesRootRows(t *testing.T) {
	p := &Proxy{labelTranslator: NewLabelTranslator(LabelStyleUnderscores, nil)}
	var parser fj.Parser
	for _, tc := range []struct {
		row       string
		rootRows  bool
		wantKey   string
		wantLabel bool
	}{
		{`{"__name__":"c","__lvp_sid":"{a=\"1\"}","__lvp_bad":"0","__lw":""}`, true, `{a="1"}`, false},
		{`{"__name__":"c","__lvp_sid":"{a=\"1\"}","level":"info"}`, true, "", true},
		{`{"__name__":"c","__lvp_sid":""}`, true, "{}", true},
		{`{"__name__":"c","__lvp_sid":"{a=\"1\"}"}`, false, "", true},
	} {
		v, err := parser.Parse(tc.row)
		if err != nil {
			t.Fatal(err)
		}
		metric, key := p.statsGroupSeries(tc.rootRows, v.GetObject(), nil)
		if tc.wantLabel {
			if metric == nil || key != canonicalLabelsKey(metric) {
				t.Errorf("%s: metric %v, key %q: want the label map and its key", tc.row, metric, key)
			}
			continue
		}
		if metric != nil || key != tc.wantKey {
			t.Errorf("%s: metric %v, key %q: want no map and key %q", tc.row, metric, key, tc.wantKey)
		}
	}
	if _, ok := rootIdentitySeriesKey(true, nil); ok {
		t.Error("a nil metric is keyed")
	}
	if !rootIdentityRows(context.WithValue(context.Background(), rootIdentityKey{}, true), nil, []string{dynamicSeriesHashLabel}) ||
		rootIdentityRows(context.Background(), nil, []string{dynamicSeriesHashLabel}) {
		t.Error("rootIdentityRows does not follow the root identity mark")
	}
	if got := rootCanonicalValue("k", manualSeriesSamples{}); got != "k" {
		t.Errorf("rootCanonicalValue without a map = %q", got)
	}
	if got := rootCanonicalValue("k", manualSeriesSamples{Metric: map[string]string{dynamicSeriesHashLabel: "v"}}); got != "v" {
		t.Errorf("rootCanonicalValue with a map = %q", got)
	}
}

// rawMetricJSON is the metric bytes encoding/json writes for the labels; a series kept under it (MetricKey) is written
// with those bytes.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRawMetricJSONIsTheWrittenMetric(t *testing.T) {
	for _, m := range []map[string]string{{}, {"a": "1"}, {"b": `x"<&>`, "a": " ", "c": "é"}} {
		want, _ := stdjson.Marshal(m)
		if got := rawMetricJSON(m); got != string(want) {
			t.Errorf("rawMetricJSON(%v) = %s, want %s", m, got, want)
		}
		metric, n := hitsSeriesMetric(rawMetricJSON(m), manualSeriesSamples{MetricKey: true})
		if raw, ok := metric.(stdjson.RawMessage); !ok || string(raw) != string(want) || n != len(want) {
			t.Errorf("hitsSeriesMetric of %v = %v, %d", m, metric, n)
		}
	}
	if metric, n := hitsSeriesMetric("k", manualSeriesSamples{Metric: map[string]string{"a": "1"}}); n != hitsSeriesLabelBytes(map[string]string{"a": "1"}) || metric == nil {
		t.Errorf("hitsSeriesMetric of a label map = %v, %d", metric, n)
	}
}

// The raw evaluator's series come in the order of their keys, each with its samples in time order.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestSortedBareParserSeries(t *testing.T) {
	series := map[string]*bareParserMetricSeries{}
	for i := 0; i < 50; i++ {
		m := map[string]string{"id": strconv.Itoa((i * 37) % 50)}
		series[canonicalLabelsKey(m)] = &bareParserMetricSeries{metric: m, samples: []bareParserMetricSample{{tsNanos: 3}, {tsNanos: 1}, {tsNanos: 2}}}
	}
	got, err := sortedBareParserSeries(context.Background(), series)
	if err != nil || len(got) != 50 {
		t.Fatalf("%d series, %v", len(got), err)
	}
	if !sort.SliceIsSorted(got, func(i, j int) bool { return canonicalLabelsKey(got[i].metric) < canonicalLabelsKey(got[j].metric) }) {
		t.Error("not in the order of the keys")
	}
	for _, s := range got {
		if s.samples[0].tsNanos != 1 || s.samples[2].tsNanos != 3 {
			t.Fatalf("samples not in time order: %v", s.samples)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sortedBareParserSeries(ctx, series); err == nil {
		t.Error("a cancelled sort answered")
	}
}

// BenchmarkSortedBareParserSeries orders 30,000 series of a series per line: a key written per comparison
// (reference, the raw evaluator before) against the keys sorted once.
func BenchmarkSortedBareParserSeries(b *testing.B) {
	series := map[string]*bareParserMetricSeries{}
	for i := 0; i < 30000; i++ {
		m := map[string]string{"app": "api", "detected_level": "info", "method": "GET", "path": "/api/v1/x", "trace_id": strconv.Itoa(i * 7919)}
		series[canonicalLabelsKey(m)] = &bareParserMetricSeries{metric: m, samples: []bareParserMetricSample{{tsNanos: 1}}}
	}
	b.Run("reference", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			result := make([]bareParserMetricSeries, 0, len(series))
			for _, s := range series {
				result = append(result, *s)
			}
			sort.Slice(result, func(i, j int) bool {
				return canonicalLabelsKey(result[i].metric) < canonicalLabelsKey(result[j].metric)
			})
		}
	})
	b.Run("sorted-keys", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = sortedBareParserSeries(context.Background(), series)
		}
	})
}

// BenchmarkStatsGroupSeries keys one stats row of a root identity: the label map and its canonical key (labels), as
// every row was keyed before, against the canonical value alone (root).
func BenchmarkStatsGroupSeries(b *testing.B) {
	p := &Proxy{labelTranslator: NewLabelTranslator(LabelStyleUnderscores, nil)}
	var parser fj.Parser
	v, err := parser.Parse(`{"__name__":"__lvp_sd","__lvp_sid":"{__lvp_p_method=\"GET\",__lvp_p_trace_id=\"0123456789abcdef\",_stream=\"{env=\\\"production\\\",level=\\\"info\\\",service_name=\\\"api-gateway\\\"}\",detected_level=\"info\",level=\"info\"}","__lvp_bad":"0"}`)
	if err != nil {
		b.Fatal(err)
	}
	obj := v.GetObject()
	for _, rootRows := range []bool{false, true} {
		b.Run(map[bool]string{false: "labels", true: "root"}[rootRows], func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = p.statsGroupSeries(rootRows, obj, nil)
			}
		})
	}
}

// Past the series limit the merged canonical values are named once by their Loki labels: Loki's series-limit error
// when they pass it. Two values of one series (keys Loki names alike on different lines) count once; a value holding
// two such keys leaves the window to the raw evaluator (labels unproven).
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-alike-keys-merge
func TestRootChunksNameAtTheLimit(t *testing.T) {
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 2}
	cfg.BackendURL, cfg.LogLevel = "http://127.0.0.1:1", "error"
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	spec, ok := parseBareParserMetricCompatSpec(`avg_over_time({app="dw"} | json | unwrap n [5m])`)
	if !ok {
		t.Fatal("spec")
	}
	value := func(key, v string) string { return `{__lvp_p_` + key + `="` + v + `",_stream="{app=\"dw\"}"}` }
	both := `{__lvp_p_zone.code="x",__lvp_p_zone_code="y",_stream="{app=\"dw\"}"}`
	read := func(values ...string) rootChunkResult {
		r := map[string]manualSeriesSamples{}
		for _, v := range values {
			r[v] = manualSeriesSamples{Samples: []rangeMetricSample{{ts: 1, value: 1}}}
		}
		return rootChunkResult{read: r}
	}
	for _, tc := range []struct {
		name   string
		chunks [][]string
		want   string
	}{
		{"under the limit", [][]string{{value("req", "1"), value("req", "2")}}, ""},
		{"past it in a later chunk", [][]string{{value("req", "1"), value("req", "2")}, {value("req", "3")}}, rootChunkedLimit},
		{"two values of one series", [][]string{{value("zone.code", "x"), value("zone_code", "x"), value("req", "1")}}, ""},
		{"two values of one series, past the limit", [][]string{{value("zone.code", "x"), value("zone_code", "x"), value("req", "1")}, {value("req", "2")}}, rootChunkedLimit},
		{"one value with two keys Loki names alike", [][]string{{value("req", "1"), value("req", "2"), both}}, rootLabelsUnproven},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ch := p.newRootChunks(ctx, rootChunkRead{spec: spec}, 1, 1, time.Now(), 1)
			got := ""
			for _, c := range tc.chunks {
				if got = ch.add(read(c...)); got != "" {
					break
				}
			}
			if got != tc.want || (got == rootChunkedLimit) != (ch.limitErr != nil) {
				t.Fatalf("verdict %q (limit error %v), want %q", got, ch.limitErr, tc.want)
			}
		})
	}
}

// A merged window of many series past the limit is named on several goroutines and stops once the named series pass
// the limit: Loki's series-limit error as when every series is named; a window under it keeps every name.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootChunksNameManySeriesAtTheLimit(t *testing.T) {
	spec, ok := parseBareParserMetricCompatSpec(`avg_over_time({app="dw"} | json | unwrap n [5m])`)
	if !ok {
		t.Fatal("spec")
	}
	for _, tc := range []struct {
		name  string
		limit int
		want  string
	}{
		{"past the limit", 100, rootChunkedLimit},
		{"under the limit", 10000, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: tc.limit}
			cfg.BackendURL, cfg.LogLevel = "http://127.0.0.1:1", "error"
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			r := map[string]manualSeriesSamples{}
			for i := 0; i < 3*rootNamingParallelMin; i++ {
				r[fmt.Sprintf(`{__lvp_p_req="%d",_stream="{app=\"dw\"}"}`, i)] = manualSeriesSamples{Samples: []rangeMetricSample{{ts: 1, value: 1}}}
			}
			ch := p.newRootChunks(context.Background(), rootChunkRead{spec: spec}, 1, 1, time.Now(), 1)
			got := ch.add(rootChunkResult{read: r})
			if got != tc.want || (got == rootChunkedLimit) != (ch.limitErr != nil) {
				t.Fatalf("verdict %q (limit error %v), want %q", got, ch.limitErr, tc.want)
			}
			if got == "" && len(ch.named) != 0 && len(ch.named) != 3*rootNamingParallelMin {
				t.Fatalf("named %d series", len(ch.named))
			}
		})
	}
}
