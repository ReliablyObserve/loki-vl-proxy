package metrics

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

var requestSignalFamilies = map[string]string{
	"loki_vl_proxy_request_time_shape_total":         "counter",
	"loki_vl_proxy_cache_freshness_bypass_total":     "counter",
	"loki_vl_proxy_backend_heavy_queue_wait_seconds": "histogram",
	"loki_vl_proxy_backend_heavy_slots_in_use":       "gauge",
	"loki_vl_proxy_backend_heavy_queued":             "gauge",
	"loki_vl_proxy_backend_inflight_body_bytes":      "gauge",
	"loki_vl_proxy_backend_inflight_body_bytes_max":  "gauge",
	"loki_vl_proxy_patterns_forward_failures_total":  "counter",
}

var requestSignalLabels = map[string]bool{"endpoint": true, "end": true, "start_aligned": true, "outcome": true, "reason": true, "le": true}

// The request signals: fixed series from fixed label sets, the same values
// in the scrape and the OTLP push.
//
// conformance: observability-cache-reuse-signals
func TestRequestSignalsExporterParityAndCardinality(t *testing.T) {
	m := NewMetrics()
	qr, _ := TimeShapeEndpointIndex("query_range")
	m.RecordRequestTimeShape(qr, TimeShapeEndNearNow, TimeShapeStartNone)
	m.RecordRequestTimeShape(qr, TimeShapeEndNearNow, TimeShapeStartNone)
	m.RecordRequestTimeShape(qr, TimeShapeEndSettled, TimeShapeStartStep)
	m.RecordRequestTimeShape(-1, TimeShapeEndSettled, TimeShapeStartStep)                    // ignored
	m.RecordRequestTimeShape(qr, TimeShapeEnd(9), TimeShapeStartStep)                        // ignored
	m.RecordRequestTimeShape(len(TimeShapeEndpoints), TimeShapeEndFresh, TimeShapeStartStep) // ignored
	m.RecordFreshnessBypass("labels")
	m.RecordFreshnessBypass("tail") // not a windowed endpoint: ignored
	m.RecordHeavyQueueWait(HeavyQueueAdmitted, 200*time.Microsecond)
	m.RecordHeavyQueueWait(HeavyQueueAdmitted, 30*time.Millisecond)
	m.RecordHeavyQueueWait(HeavyQueueRejected, time.Minute)
	m.RecordHeavyQueueWait(HeavyQueueOutcome(9), time.Second) // ignored
	m.SetHeavyQueryStatsProvider(func() (int, int) { return 3, 5 })
	m.AddBackendInflightBodyBytes(700)
	m.AddBackendInflightBodyBytes(300)
	m.AddBackendInflightBodyBytes(-700)
	m.RecordPatternsForwardFailure(PatternsForwardTimeout)
	m.RecordPatternsForwardFailure(PatternsForwardFailure(9)) // ignored

	prom, promTypes := scrapeFamilies(t, m, requestSignalFamilies, requestSignalLabels)
	otlp, otlpTypes := pushFamilies(t, m, requestSignalFamilies)
	if fmt.Sprint(promTypes) != fmt.Sprint(otlpTypes) || fmt.Sprint(promTypes) != fmt.Sprint(requestSignalFamilies) || len(prom) != len(otlp) {
		t.Fatalf("prom %v (%d) otlp %v (%d)", promTypes, len(prom), otlpTypes, len(otlp))
	}
	for key, want := range prom {
		if got, ok := otlp[key]; !ok || got != want {
			t.Fatalf("%s: prom %g otlp %g (%v)", key, want, got, ok)
		}
	}
	perFamily := map[string]int{}
	for key := range prom {
		name, _, _ := strings.Cut(key, "{")
		perFamily[strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, "_bucket"), "_sum"), "_count")]++
	}
	// 12 endpoints x 3 ends x 3 grids; 12 endpoints; 4 outcomes x (15 bounds
	// + Inf + sum + count); four gauges; 5 reasons.
	want := map[string]int{
		"loki_vl_proxy_request_time_shape_total":         108,
		"loki_vl_proxy_cache_freshness_bypass_total":     12,
		"loki_vl_proxy_backend_heavy_queue_wait_seconds": 72,
		"loki_vl_proxy_backend_heavy_slots_in_use":       1,
		"loki_vl_proxy_backend_heavy_queued":             1,
		"loki_vl_proxy_backend_inflight_body_bytes":      1,
		"loki_vl_proxy_backend_inflight_body_bytes_max":  1,
		"loki_vl_proxy_patterns_forward_failures_total":  5,
	}
	if fmt.Sprint(perFamily) != fmt.Sprint(want) {
		t.Fatalf("series per family %v, want %v", perFamily, want)
	}
	for key, value := range map[string]float64{
		`loki_vl_proxy_request_time_shape_total{end="near_now",endpoint="query_range",start_aligned="none"}`: 2,
		`loki_vl_proxy_request_time_shape_total{end="settled",endpoint="query_range",start_aligned="step"}`:  1,
		`loki_vl_proxy_request_time_shape_total{end="fresh",endpoint="query_range",start_aligned="step"}`:    0,
		`loki_vl_proxy_cache_freshness_bypass_total{endpoint="labels"}`:                                      1,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_bucket{le="0.0005",outcome="admitted"}`:              1,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_bucket{le="0.025",outcome="admitted"}`:               1,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_bucket{le="0.05",outcome="admitted"}`:                2,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_bucket{le="30",outcome="rejected"}`:                  0,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_count{outcome="rejected"}`:                           1,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_sum{outcome="rejected"}`:                             60,
		`loki_vl_proxy_backend_heavy_slots_in_use{}`:                                                         3,
		`loki_vl_proxy_backend_heavy_queued{}`:                                                               5,
		`loki_vl_proxy_backend_inflight_body_bytes{}`:                                                        300,
		`loki_vl_proxy_backend_inflight_body_bytes_max{}`:                                                    1000,
		`loki_vl_proxy_patterns_forward_failures_total{reason="timeout"}`:                                    1,
		`loki_vl_proxy_patterns_forward_failures_total{reason="error"}`:                                      0,
	} {
		if got, ok := prom[key]; !ok || got != value {
			t.Errorf("%s=%g (%v) want %g", key, got, ok, value)
		}
	}

	// Without a heavy-query limiter the slot gauges are not exported.
	off, _ := scrapeFamilies(t, NewMetrics(), requestSignalFamilies, requestSignalLabels)
	if _, ok := off[`loki_vl_proxy_backend_heavy_slots_in_use{}`]; ok {
		t.Fatal("slot gauges without a limiter")
	}
}

// The request-path recorders allocate nothing.
//
// conformance: observability-cache-reuse-signals
func TestRequestSignalRecordersDoNotAllocate(t *testing.T) {
	m := NewMetrics()
	hits, misses, shared := m.EndpointCacheCounters("query_range", "/loki/api/v1/query_range")
	if allocs := testing.AllocsPerRun(100, func() {
		m.RecordRequestTimeShape(0, TimeShapeEndFresh, TimeShapeStartMinute)
		m.RecordFreshnessBypass("query_range")
		m.RecordHeavyQueueWait(HeavyQueueAdmitted, time.Millisecond)
		m.AddBackendInflightBodyBytes(4096)
		m.AddBackendInflightBodyBytes(-4096)
		m.RecordPatternsForwardFailure(PatternsForwardStatus)
		hits.Add(1)
		misses.Add(1)
		shared.Add(1)
	}); allocs != 0 {
		t.Fatalf("%v allocations per run", allocs)
	}
}

// The endpoint answer-cache counters are the series of
// loki_vl_proxy_cache_hits_by_endpoint, _misses_by_endpoint and _shared_by_endpoint, and leave the
// cache totals alone; the canceled client error reason is pre-seeded.
//
// conformance: observability-cache-reuse-signals
func TestEndpointCacheCountersAndCanceledReason(t *testing.T) {
	m := NewMetrics()
	hits, misses, shared := m.EndpointCacheCounters("query_range", "/loki/api/v1/query_range")
	again, _, sharedAgain := m.EndpointCacheCounters("query_range", "/loki/api/v1/query_range")
	if hits != again || shared != sharedAgain {
		t.Fatal("counters resolved twice differ")
	}
	hits.Add(2)
	misses.Add(1)
	shared.Add(3)
	body := scrape(m)
	for _, line := range []string{
		`loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} 2`,
		`loki_vl_proxy_cache_misses_by_endpoint{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} 1`,
		`loki_vl_proxy_cache_shared_by_endpoint{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} 3`,
		`loki_vl_proxy_cache_hits_total 0`,
		`loki_vl_proxy_cache_misses_total 0`,
		`reason="canceled"`,
	} {
		if !strings.Contains(body, line) {
			t.Fatalf("scrape lacks %s", line)
		}
	}
}

// Client requests and calls to VictoriaLogs are counted by direction, endpoint and outcome, with a fixed outcome set;
// the counters of one series add up.
//
// conformance: observability-metrics-histograms-and-labels
func TestRequestOutcomesExposition(t *testing.T) {
	m := NewMetrics()
	m.RecordDownstreamOutcome("query_range", RequestOutcomeServerError)
	m.RecordDownstreamOutcome("query_range", RequestOutcomeServerError)
	m.RecordDownstreamOutcome("query", RequestOutcomeClientCanceled)
	m.RecordUpstreamOutcome("vl", "select_logsql_query", RequestOutcomeProxyCanceled)
	m.RecordUpstreamOutcome("", "select_logsql_query", RequestOutcomeSuccess)
	body := scrape(m)
	for _, line := range []string{
		"# TYPE loki_vl_proxy_request_outcomes_total counter",
		`loki_vl_proxy_request_outcomes_total{system="loki",direction="downstream",endpoint="query_range",outcome="server_error"} 2`,
		`loki_vl_proxy_request_outcomes_total{system="loki",direction="downstream",endpoint="query",outcome="client_canceled"} 1`,
		`loki_vl_proxy_request_outcomes_total{system="vl",direction="upstream",endpoint="select_logsql_query",outcome="proxy_canceled"} 1`,
	} {
		if !strings.Contains(body, line) {
			t.Fatalf("scrape lacks %s", line)
		}
	}
	var nilMetrics *Metrics
	nilMetrics.RecordDownstreamOutcome("query", RequestOutcomeSuccess) // safe without metrics
}

// Counting an outcome builds no string: a client request and each VictoriaLogs call cost no allocation once their
// series exists.
//
// conformance: observability-metrics-histograms-and-labels
func TestRequestOutcomeRecordersDoNotAllocate(t *testing.T) {
	m := NewMetrics()
	m.RecordDownstreamOutcome("query_range", RequestOutcomeSuccess)
	m.RecordUpstreamOutcome("vl", "select_logsql_query", RequestOutcomeProxyCanceled)
	if allocs := testing.AllocsPerRun(100, func() {
		m.RecordDownstreamOutcome("query_range", RequestOutcomeSuccess)
		m.RecordUpstreamOutcome("vl", "select_logsql_query", RequestOutcomeProxyCanceled)
	}); allocs != 0 {
		t.Fatalf("%v allocations per run", allocs)
	}
}
