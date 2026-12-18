package metrics

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// conformance: observability-slow-query-log
func TestReadAgeCounters(t *testing.T) {
	m := NewMetrics()
	p := &OTLPPusher{metrics: m}
	if got := p.readAgeMetrics(1); len(got) != 0 {
		t.Fatal(got)
	}
	m.RecordVLReadAge(day, true, 21, 700*time.Microsecond)
	m.RecordVLReadAge(day, true, 15, 700*time.Microsecond)
	m.RecordVLReadAge(0, false, 5, time.Millisecond)
	m.RecordColdReadAge(30*day+1, true, 3, time.Millisecond)
	m.RecordColdReadAge(-time.Second, true, 1, time.Millisecond)
	w := httptest.NewRecorder()
	m.Handler(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range []string{
		`reads_total{backend="primary",start_age="6h_1d"} 2`,
		`response_bytes_total{backend="primary",start_age="6h_1d"} 36`,
		`duration_milliseconds_total{backend="primary",start_age="6h_1d"} 1`,
		`reads_total{backend="cold",start_age="30d_60d"} 1`,
		`reads_total{backend="cold",start_age="future"} 1`,
		`reads_total{backend="primary",start_age="unknown"} 1`,
	} {
		if !strings.Contains(w.Body.String(), "loki_vl_proxy_backend_age_"+line+"\n") {
			t.Fatal(line)
		}
	}
	families := p.readAgeMetrics(1)
	if len(families) != 3 {
		t.Fatal(families)
	}
	for i, f := range families {
		points := f["sum"].(map[string]interface{})["dataPoints"].([]map[string]interface{})
		if len(points) != 4 || f["name"] != ageMeasures[i].name || points[0]["asInt"] != []int64{2, 36, 1}[i] {
			t.Fatal(f)
		}
	}
}

// conformance: observability-slow-query-log
func TestWorkloadRingAndScope(t *testing.T) {
	qt := NewQueryTracker(10)
	for i := 1; i <= 21; i++ {
		r := callerReq("t", "u", 1, 10)
		r.Endpoint = "query_range"
		r.Surface = "explore"
		r.Visibility = &QueryVisibility{Function: "sum", RangeFunction: "count_over_time", DurationUS: int64(i * 100), Primary: BackendAttempts{Calls: 2, Bytes: 50}}
		if i == 21 {
			r.User = "other"
		}
		qt.RecordRequest(r)
	}
	w := httptest.NewRecorder()
	qt.Handler(w, httptest.NewRequest("GET", "/debug/queries?tenant=t&user=u", nil))
	var out struct {
		Callers CallerView `json:"callers"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	groups := out.Callers.RecentWorkloads
	if len(groups) != 1 {
		t.Fatal(groups)
	}
	g := groups[0]
	if g.Requests != 20 || g.Surface != "explore" || g.Function != "sum" || g.P50US != 1000 || g.P95US != 1900 || g.BackendBytes != 1000 || g.PrimaryAttempts != 40 || g.Window != "unknown" {
		t.Fatal(g)
	}
	for i := 0; i < callerTrackerRecent; i++ {
		qt.RecordRequest(callerReq("other", fmt.Sprint(i), 1, 10))
	}
	if len(qt.callers.View("t", "u", 20).RecentWorkloads) != 0 {
		t.Fatal("evicted requests leaked")
	}
}

// conformance: observability-query-flow
func TestWorkloadCombinationsAndReadPaths(t *testing.T) {
	qt := NewQueryTracker(10)
	for _, tc := range []struct {
		fn   string
		step int64
		path string
	}{
		{"sum", 60, "cache_only"}, {"sum", 60, "backend_only"}, {"sum", 60, "cache_only"}, {"sum", 120, "cache_only"}, {"topk", 60, "cache_only"},
	} {
		r := callerReq("t", "u", 1, 10)
		r.Endpoint = "query_range"
		r.Visibility = &QueryVisibility{Function: "sort", RangeFunction: "rate", Functions: []string{"sort", tc.fn, "rate"}, StepMS: tc.step, ReadPath: tc.path}
		qt.RecordRequest(r)
	}
	view := qt.callers.View("t", "u", 20)
	if len(view.RecentWorkloads) != 4 {
		t.Fatal(view.RecentWorkloads)
	}
	var matches int
	for _, g := range view.RecentWorkloads {
		if g.Combination == "sort,sum,rate" && g.StepMS == 60 && g.ReadPath == "cache_only" && g.Requests == 2 {
			matches++
		}
	}
	if matches != 1 {
		t.Fatal(view.RecentWorkloads)
	}
	view.RecentRequests[0].Visibility.Functions[0] = "changed"
	if qt.callers.View("t", "u", 20).RecentRequests[0].Visibility.Functions[0] != "sort" {
		t.Fatal("reader changed cached shape")
	}
}
