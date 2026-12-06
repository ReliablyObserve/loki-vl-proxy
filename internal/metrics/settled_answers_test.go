package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

var settledAnswerFamily = map[string]string{"loki_vl_proxy_cache_settled_answers_total": "counter"}

// loki_vl_proxy_cache_settled_answers_total: nothing is exported before the
// first count, each result counts per endpoint, values outside the fixed sets
// are ignored, the series stay within 11 endpoints x 3 results, and the scrape
// and the OTLP push carry the same values and help text. A nil Metrics does
// not panic, and recording allocates nothing.
//
// conformance: cache-answer-settled-ttl
func TestSettledAnswersCounter(t *testing.T) {
	labels := map[string]bool{"endpoint": true, "result": true}
	m := NewMetrics()
	if prom, _ := scrapeFamilies(t, m, settledAnswerFamily, labels); len(prom) != 0 {
		t.Fatalf("exported before the first count: %v", prom)
	}
	if otlp, _ := pushFamilies(t, m, settledAnswerFamily); len(otlp) != 0 {
		t.Fatalf("pushed before the first count: %v", otlp)
	}
	for _, endpoint := range []string{"query_range", "series", "volume"} {
		m.RecordSettledAnswer(endpoint, SettledAnswerHit)
		m.RecordSettledAnswer(endpoint, SettledAnswerHit)
		m.RecordSettledAnswer(endpoint, SettledAnswerMissSettled)
		m.RecordSettledAnswer(endpoint, SettledAnswerNotSettled)
	}
	m.RecordSettledAnswer("detected_fields", SettledAnswerNotSettled)
	m.RecordSettledAnswer("patterns", SettledAnswerHit)            // not a class with a settled TTL: ignored
	m.RecordSettledAnswer("", SettledAnswerHit)                    // ignored
	m.RecordSettledAnswer(`series"} 1`, SettledAnswerHit)          // ignored, never a label value
	m.RecordSettledAnswer("query_range", SettledAnswerResult(3))   // ignored
	m.RecordSettledAnswer("query_range", SettledAnswerResult(250)) // ignored

	prom, promTypes := scrapeFamilies(t, m, settledAnswerFamily, labels)
	otlp, otlpTypes := pushFamilies(t, m, settledAnswerFamily)
	if fmt.Sprint(promTypes) != fmt.Sprint(settledAnswerFamily) || fmt.Sprint(otlpTypes) != fmt.Sprint(settledAnswerFamily) {
		t.Fatalf("types prom %v otlp %v", promTypes, otlpTypes)
	}
	want := map[string]float64{}
	for _, endpoint := range []string{"query_range", "series", "volume"} {
		want[`loki_vl_proxy_cache_settled_answers_total{endpoint="`+endpoint+`",result="hit"}`] = 2
		want[`loki_vl_proxy_cache_settled_answers_total{endpoint="`+endpoint+`",result="miss_settled"}`] = 1
		want[`loki_vl_proxy_cache_settled_answers_total{endpoint="`+endpoint+`",result="not_settled"}`] = 1
	}
	want[`loki_vl_proxy_cache_settled_answers_total{endpoint="detected_fields",result="not_settled"}`] = 1
	if fmt.Sprint(prom) != fmt.Sprint(want) || fmt.Sprint(otlp) != fmt.Sprint(want) {
		t.Fatalf("prom %v\notlp %v\nwant %v", prom, otlp, want)
	}

	// Every endpoint and result counted: 33 series, no more.
	for _, endpoint := range SettledAnswerEndpoints {
		for r := range settledAnswerResultCount {
			m.RecordSettledAnswer(endpoint, r)
		}
	}
	if prom, _ := scrapeFamilies(t, m, settledAnswerFamily, labels); len(prom) != 33 {
		t.Fatalf("%d series", len(prom))
	}

	// The same help text in the scrape and the push.
	rec := httptest.NewRecorder()
	m.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	var promHelp string
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if rest, ok := strings.CutPrefix(line, "# HELP loki_vl_proxy_cache_settled_answers_total "); ok {
			promHelp = rest
		}
	}
	var otlpHelp string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var payload struct {
			ResourceMetrics []struct {
				ScopeMetrics []struct {
					Metrics []struct{ Name, Description string } `json:"metrics"`
				} `json:"scopeMetrics"`
			} `json:"resourceMetrics"`
		}
		_ = json.Unmarshal(body, &payload)
		for _, rm := range payload.ResourceMetrics {
			for _, sm := range rm.ScopeMetrics {
				for _, metric := range sm.Metrics {
					if metric.Name == "loki_vl_proxy_cache_settled_answers_total" {
						otlpHelp = metric.Description
					}
				}
			}
		}
	}))
	defer server.Close()
	if err := NewOTLPPusher(OTLPConfig{Endpoint: server.URL}, m).push(context.Background()); err != nil {
		t.Fatal(err)
	}
	if promHelp == "" || promHelp != otlpHelp {
		t.Fatalf("help: prom %q otlp %q", promHelp, otlpHelp)
	}

	var nilMetrics *Metrics
	nilMetrics.RecordSettledAnswer("query_range", SettledAnswerHit)
	if allocs := testing.AllocsPerRun(100, func() { m.RecordSettledAnswer("volume_range", SettledAnswerMissSettled) }); allocs != 0 {
		t.Fatalf("%v allocations per count", allocs)
	}
}
