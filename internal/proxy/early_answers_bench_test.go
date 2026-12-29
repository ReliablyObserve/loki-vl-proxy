package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

func newBenchProxy(b *testing.B) *Proxy {
	b.Helper()
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 1000), LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// earlyAnswers runs the answers a query_range request may get before any other work, for a query that gets none.
func earlyAnswers(p *Proxy, w http.ResponseWriter, r *http.Request, query string) bool {
	return p.answerEmptyResult(w, r, "query_range", query, time.Time{})
}

// BenchmarkQueryRangeEarlyAnswers: the screens a query_range request passes before its route, for a query the
// validation cache holds that gets no early answer.
func BenchmarkQueryRangeEarlyAnswers(b *testing.B) {
	p := newBenchProxy(b)
	q := `sum by (pod) (rate({app="api"} | json | level="error" [5m]))`
	r := httptest.NewRequest("GET", "/loki/api/v1/query_range?"+url.Values{"query": {q}, "start": {"1700001000"}, "end": {"1700003400"}, "step": {"600"}}.Encode(), nil)
	w := httptest.NewRecorder()
	_ = cachedQueryValidation(q)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if earlyAnswers(p, w, r, q) {
			b.Fatal("answered early")
		}
	}
}

// BenchmarkAbsentZeroRangeEarlyAnswer: the answer of an absent_over_time over a zero range, written from the parsed
// query (cached validation and parse) without any VictoriaLogs call.
func BenchmarkAbsentZeroRangeEarlyAnswer(b *testing.B) {
	p := newBenchProxy(b)
	q := `sum by (app) (absent_over_time({app="api", pod="p1"}[0s]))`
	r := httptest.NewRequest("GET", "/loki/api/v1/query_range?"+url.Values{"query": {q}, "start": {"1700001000"}, "end": {"1700004600"}, "step": {"60"}}.Encode(), nil)
	_ = cachedQueryValidation(q)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !earlyAnswers(p, httptest.NewRecorder(), r, q) {
			b.Fatal("not answered early")
		}
	}
}

// BenchmarkRootVectorRange measures the whole route, including serialization
// and per-request stats. The empty log backend lets the same harness run on
// older builds that misread the literal as a log filter.
func BenchmarkRootVectorRange(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/stream+json")
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()
	for _, cached := range []bool{false, true} {
		name := "uncached"
		if cached {
			name = "repeat"
		}
		b.Run(name, func(b *testing.B) {
			p := newAlignTestProxy(b, backend.URL, true, cached, nil)
			mux := alignRouteMux(p)
			target := "/loki/api/v1/query_range?query=vector%282.5%29&start=1700000000&end=1700003600&step=5"
			serve := func() {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
				if rec.Code != http.StatusOK {
					b.Fatalf("%d: %s", rec.Code, rec.Body)
				}
			}
			serve()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				serve()
			}
		})
	}
}
