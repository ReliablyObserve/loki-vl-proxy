package metrics

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// conformance: observability-slow-query-log, observability-query-flow
func TestQueryReadPaths(t *testing.T) {
	t.Run("basic", func(t *testing.T) { testQueryReadPaths(t, true) })
	t.Run("detailed", func(t *testing.T) { testQueryReadPaths(t, false) })
}

func testQueryReadPaths(t *testing.T, basic bool) {
	m := NewMetrics()
	p := NewOTLPPusher(OTLPConfig{Endpoint: "http://unused"}, m)
	m.RecordQueryReadPath(nil)
	if got := p.queryReadMetrics(1); len(got) != 0 {
		t.Fatal(got)
	}
	for _, tc := range []struct {
		want string
		v    QueryVisibility
	}{
		{"cache_only", QueryVisibility{Endpoint: "query_range", Function: "sum", RangeFunction: "rate", Served: ServedCache.String(), DurationUS: 600}},
		{"cache_only", QueryVisibility{Endpoint: "query", Function: "rate", CacheHits: 1, DurationUS: 720}},
		{"backend_only", QueryVisibility{Endpoint: "detected_fields", Function: "logs", Cold: BackendAttempts{Calls: 2}, DurationUS: 3170}},
		{"cache_and_backend", QueryVisibility{Endpoint: "query", Function: "binary", RangeFunction: "mixed", CacheHits: 1, Served: ServedError.String(), Primary: BackendAttempts{Calls: 3}, Cold: BackendAttempts{Calls: 2}, DurationUS: 9400}},
		{"no_observed_read", QueryVisibility{Endpoint: "query", Function: "vector", Served: ServedLocal.String(), DurationUS: -4}},
		{"no_observed_read", QueryVisibility{Endpoint: "query_range", Function: "sum", RangeFunction: "never-publish-this", Functions: []string{"sensitive"}, DurationUS: 2000}},
	} {
		if basic {
			n := tc.v.Primary.Calls + tc.v.Cold.Calls
			tc.v.Primary, tc.v.Cold = BackendAttempts{}, BackendAttempts{}
			m.RecordQueryReadTotals(&tc.v, int64(n))
		} else {
			m.RecordQueryReadPath(&tc.v)
		}
		if tc.v.ReadPath != tc.want {
			t.Fatalf("path %q, want %q", tc.v.ReadPath, tc.want)
		}
	}

	w := httptest.NewRecorder()
	m.Handler(w, httptest.NewRequest("GET", "/metrics", nil))
	prom := w.Body.String()
	rm := p.buildPayload()["resourceMetrics"].([]map[string]any)
	sm := rm[0]["scopeMetrics"].([]map[string]any)
	all := sm[0]["metrics"].([]map[string]any)
	names := []string{"loki_vl_proxy_query_read_path_total", "loki_vl_proxy_query_backend_attempts_total", "loki_vl_proxy_query_elapsed_milliseconds_total"}
	want := map[string][3]int64{
		"cache_only/rate":              {2, 0, 1},
		"backend_only/detected_fields": {1, 2, 3},
		"cache_and_backend/mixed":      {1, 5, 9},
		"no_observed_read/vector":      {1, 0, 0},
		"no_observed_read/unknown":     {1, 0, 2},
	}
	for i, name := range names {
		metric := findMetricByName(t, all, name)
		if metric["sum"].(map[string]any)["isMonotonic"] != true || !strings.Contains(prom, "# TYPE "+name+" counter\n") {
			t.Fatal(name)
		}
		seen := map[string]bool{}
		for _, point := range metricPointsByType(t, metric, "sum") {
			dp := point.(map[string]any)
			a := flattenAnyAttrs(t, dp["attributes"])
			key := a["read_path"] + "/" + a["family"]
			values, ok := want[key]
			if len(a) != 2 || !ok || seen[key] || dp["asInt"] != values[i] {
				t.Fatalf("unexpected %s point %v", name, point)
			}
			seen[key] = true
			line := fmt.Sprintf("%s{read_path=%q,family=%q} %d\n", name, a["read_path"], a["family"], values[i])
			if !strings.Contains(prom, line) {
				t.Fatalf("missing Prometheus sample %q", line)
			}
		}
		if len(seen) != len(want) || strings.Count(prom, "\n"+name+"{") != len(want) {
			t.Fatalf("%s points %v", name, seen)
		}
	}
}

func TestQueryReadFamilies(t *testing.T) {
	for _, endpoint := range TimeShapeEndpoints {
		v := QueryVisibility{Endpoint: endpoint, Function: "logs"}
		want := endpoint
		if endpoint == "query_range" || endpoint == "query" {
			want = "logs"
		}
		if got := queryReadFamilyName(queryReadFamily(&v)); got != want {
			t.Fatalf("%s: %q, want %q", endpoint, got, want)
		}
	}
	if len(queryFamilyIndex) != len(queryFamilies) || IsQueryFunction("unknown") || IsQueryFunction("logs") || IsQueryFunction("arbitrary") || !IsQueryFunction("label_replace") {
		t.Fatal("function vocabulary is inconsistent")
	}
	for i := range 1000 {
		v := QueryVisibility{Endpoint: fmt.Sprintf("endpoint-%d", i), Function: "sum"}
		if queryReadFamily(&v) != 0 {
			t.Fatal("unrecognized endpoint created a family")
		}
		v.Endpoint, v.Function = "query", v.Endpoint
		if queryReadFamily(&v) != 0 {
			t.Fatal("unrecognized function created a family")
		}
	}
}

func TestQueryReadPathsConcurrent(t *testing.T) {
	m := NewMetrics()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			v := QueryVisibility{Endpoint: "query", Function: "sum", Primary: BackendAttempts{Calls: 2}, DurationUS: 500}
			for range 100 {
				m.RecordQueryReadPath(&v)
			}
		})
	}
	wg.Wait()
	for i, want := range []int64{800, 1600, 400} {
		var got int64
		m.visitQueryReads(i, func(_, _ string, n int64) { got += n })
		if got != want {
			t.Fatalf("measure %d: %d, want %d", i, got, want)
		}
	}
}

func BenchmarkRecordQueryReadPath(b *testing.B) {
	m := NewMetrics()
	v := QueryVisibility{Endpoint: "query_range", Function: "sum", RangeFunction: "count_over_time", CacheHits: 1, Primary: BackendAttempts{Calls: 2}, DurationUS: 900}
	b.ReportAllocs()
	for b.Loop() {
		m.RecordQueryReadPath(&v)
	}
}

// conformance: observability-query-flow
func TestQueryReadBaselineBeforeFirstMixedRead(t *testing.T) {
	m := NewMetrics()
	scrape := func() string {
		w := httptest.NewRecorder()
		m.Handler(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	if strings.Contains(scrape(), "loki_vl_proxy_query_read_path_total") {
		t.Fatal("disabled observer exported zeroes")
	}
	m.EnableQueryBaseline()
	before := scrape()
	m.RecordQueryReadPath(&QueryVisibility{Function: "logs", CacheHits: 1, Primary: BackendAttempts{Calls: 3}})
	after := scrape()
	for _, tc := range []struct{ key, value string }{
		{`loki_vl_proxy_query_read_path_total{read_path="cache_and_backend",family="logs"}`, "1"},
		{`loki_vl_proxy_query_backend_attempts_total{read_path="cache_and_backend",family="logs"}`, "3"},
	} {
		if !strings.Contains(before, tc.key+" 0\n") || !strings.Contains(after, tc.key+" "+tc.value+"\n") {
			t.Fatal(tc.key)
		}
	}
	p := NewOTLPPusher(OTLPConfig{Endpoint: "http://unused"}, m)
	families := append(p.queryReadMetrics(1), p.readAgeMetrics(1)...)
	if len(families) != 6 {
		t.Fatal(len(families))
	}
	for i, f := range families {
		want := 180
		if i >= 3 {
			want = 28
		}
		points := f["sum"].(map[string]interface{})["dataPoints"].([]map[string]interface{})
		if len(points) != want || strings.Count(before, "\n"+f["name"].(string)+"{") != want {
			t.Fatal(f["name"], len(points))
		}
	}
}

// conformance: observability-query-flow, observability-slow-query-log
func TestQueryVisibilityCardinality(t *testing.T) {
	m := NewMetrics()
	m.EnableQueryBaseline()
	tracker := NewCallerTracker()
	p := NewOTLPPusher(OTLPConfig{Endpoint: "http://unused"}, m)
	// Preserve every allowed metric/label tuple, including unused zero baselines.
	check := func() map[string]bool {
		t.Helper()
		var sb strings.Builder
		m.writeQueryReads(&sb)
		m.writeReadAge(&sb)
		prom := map[string]bool{}
		for line := range strings.SplitSeq(sb.String(), "\n") {
			if line == "" || line[0] == '#' {
				continue
			}
			key, _, _ := strings.Cut(line, " ")
			if prom[key] {
				t.Fatalf("duplicate sample %s", key)
			}
			prom[key] = true
		}
		if len(prom) != 624 {
			t.Fatalf("analytics series = %d, want 624", len(prom))
		}
		seen := map[string]bool{}
		for _, metric := range append(p.queryReadMetrics(1), p.readAgeMetrics(1)...) {
			name := metric["name"].(string)
			x, y := "read_path", "family"
			if strings.HasPrefix(name, "loki_vl_proxy_backend_age_") {
				x, y = "backend", "start_age"
			}
			for _, point := range metricPointsByType(t, metric, "sum") {
				attrs := flattenAnyAttrs(t, point.(map[string]any)["attributes"])
				key := fmt.Sprintf("%s{%s=%q,%s=%q}", name, x, attrs[x], y, attrs[y])
				if len(attrs) != 2 || seen[key] || !prom[key] {
					t.Fatalf("unexpected OTLP series %s %v", name, attrs)
				}
				seen[key] = true
			}
		}
		if len(seen) != len(prom) {
			t.Fatalf("OTLP series = %d, want %d", len(seen), len(prom))
		}
		return prom
	}
	before := check()
	for i := range 10000 {
		raw := fmt.Sprintf("private-%d", i)
		v := &QueryVisibility{Endpoint: "query_range", Function: raw, Functions: []string{raw}, CacheHits: i % 2, Primary: BackendAttempts{Calls: (i / 2) % 2}}
		if i%3 == 0 {
			v.Endpoint = raw
		}
		m.RecordQueryReadPath(v)
		tracker.Record(CallerRequest{Tenant: raw, User: raw, GrafanaSource: raw, Query: fmt.Sprintf(`{app=%q}`, raw), Visibility: v})
		m.RecordVLReadAge(time.Duration(i)*time.Hour, true, 1, 1)
		m.RecordColdReadAge(-time.Duration(i)*time.Second, i%2 == 0, 1, 1)
	}
	for key := range check() {
		if !before[key] {
			t.Fatalf("input changed exported series %s", key)
		}
	}
	view := tracker.View("", "", 10)
	if !view.Overflowed || len(view.RecentRequests) != 256 || len(view.RecentWorkloads) > 256 {
		t.Fatalf("overflow=%t requests=%d groups=%d", view.Overflowed, len(view.RecentRequests), len(view.RecentWorkloads))
	}
}

func BenchmarkQueryVisibilityExport(b *testing.B) {
	m := NewMetrics()
	m.EnableQueryBaseline()
	b.Run("Prometheus", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var sb strings.Builder
			m.writeQueryReads(&sb)
			m.writeReadAge(&sb)
		}
	})
	b.Run("OTLP", func(b *testing.B) {
		p := NewOTLPPusher(OTLPConfig{Endpoint: "http://unused"}, m)
		b.ReportAllocs()
		for b.Loop() {
			p.queryReadMetrics(1)
			p.readAgeMetrics(1)
		}
	})
}
