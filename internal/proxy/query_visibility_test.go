package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

func enableDetailedHistoryForTest(p *Proxy) {
	p.enableQueryAnalytics = true
	p.queryTracker = metrics.NewQueryTracker(10000)
}

// conformance: observability-slow-query-log
func TestQueryVisibilityRequest(t *testing.T) {
	var original string
	for _, enabled := range []bool{false, true} {
		p, _ := slowLogProxy(t, 0)
		if enabled {
			enableDetailedHistoryForTest(p)
			p.observeVLReads()
		}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=original&start=1700000000000000000&end=1700003600000000000&step=60", nil)
		rec := httptest.NewRecorder()
		p.requestLogger("query_range", "/loki/api/v1/query_range", callerLogHandler(p)).ServeHTTP(rec, req)
		answer := rec.Result().Status + rec.Body.String()
		view := httptest.NewRecorder()
		p.queryTracker.Handler(view, httptest.NewRequest(http.MethodGet, "/debug/queries", nil))
		var out struct {
			Callers metrics.CallerView `json:"callers"`
		}
		if err := json.Unmarshal(view.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if !enabled {
			original = answer
			if len(out.Callers.RecentWorkloads) != 0 {
				t.Fatal("disabled analytics recorded workload")
			}
			continue
		}
		if answer != original || len(out.Callers.RecentWorkloads) != 1 || len(out.Callers.RecentRequests) != 1 {
			t.Fatalf("answer %q vs %q, callers %+v", answer, original, out.Callers)
		}
		row := out.Callers.RecentRequests[0]
		v := row.Visibility
		if row.Query != "original" || v == nil || v.WindowMS == nil || *v.WindowMS != 3600000 || v.Steps != 61 || v.Primary.Calls != 1 || v.Primary.Bytes == 0 || v.Cold.Calls != 0 || v.ResponseBytes != int64(rec.Body.Len()) {
			t.Fatalf("query %q, observation %+v", row.Query, v)
		}
	}
}

// conformance: observability-query-flow, observability-slow-query-log
func TestQueryVisibilityReadPaths(t *testing.T) {
	srv, _ := fieldNamesServer(t, []string{"app", "env"})
	p, mux, buf := flowLogProxy(t, srv.URL)
	enableDetailedHistoryForTest(p)
	p.observeVLReads()
	getLabels(t, mux, time.Hour)
	getLabels(t, mux, time.Hour)
	lines := slowLogLines(t, buf, "request")
	if len(lines) != 2 {
		t.Fatal(lines)
	}
	for i, want := range []string{"backend_only", "cache_only"} {
		v := lines[i]
		if v["loki_vl_proxy.read_path"] != want {
			t.Fatalf("request %d want %s got %+v", i, want, lines[i])
		}
	}
	q, logbuf := slowLogProxy(t, 0)
	enableDetailedHistoryForTest(q)
	q.observeVLReads()
	q.cache.SetWithTTL("k", []byte("hello"), time.Minute)
	serveSlowLog(q, "query_range", "/loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		q.cacheGet(r.Context(), q.cache, "k")
		q.cacheGet(r.Context(), q.cache, "absent")
		slowLogHandler(q)(w, r)
	})
	lines = slowLogLines(t, logbuf, "request")
	if len(lines) != 1 {
		t.Fatal(lines)
	}
	v := lines[0]
	if v["loki_vl_proxy.read_path"] != "cache_and_backend" || v["loki_vl_proxy.primary_attempts"] != float64(1) || v["flow.cache.hits"] != float64(1) || v["flow.cache.misses"] != float64(1) || v["flow.cache.bytes"] != float64(5) {
		t.Fatal(lines)
	}
}
