package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkDetectedLevelChartRefresh is a Logs Drilldown level chart refreshed
// as its window moves (one second per request) against a stub VictoriaLogs:
// the request's own work and whatever presence probe it starts, in the
// foreground or behind the read.
func BenchmarkDetectedLevelChartRefresh(b *testing.B) {
	benchmarkDetectedLevelChart(b, false)
}

// BenchmarkDetectedLevelChartFirstView is the first view of a level chart: a
// selector (a line filter of its own per request) nothing is remembered for.
func BenchmarkDetectedLevelChartFirstView(b *testing.B) {
	benchmarkDetectedLevelChart(b, true)
}

func benchmarkDetectedLevelChart(b *testing.B, firstView bool) {
	s0 := time.Unix(1700000400, 0).UTC()
	stream := map[string]string{"app": "api", "env": "prod"}
	var rows []pushdownRow
	for i := 0; i < 200; i++ {
		rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(i) * 3 * time.Second), stream: stream, msg: `{"level":"info","n":` + strconv.Itoa(i) + `}`})
	}
	srv, fake := newPushdownFakeVL(b, rows, nil)
	fake.presence = true
	p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 100000), LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	query := `sum by (detected_level) (count_over_time({env="prod"}[5m]))`
	end := s0.Add(10 * time.Minute)
	ask := func(end time.Time, i int) {
		q := query
		if firstView {
			q = `sum by (detected_level) (count_over_time({env="prod"} |= "n` + strconv.Itoa(i) + `" [5m]))`
		}
		params := url.Values{"query": {q}, "start": {strconv.FormatInt(end.Add(-5*time.Minute).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			b.Fatalf("status %d %.200s", rec.Code, rec.Body.String())
		}
	}
	ask(end, -1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ask(end.Add(time.Duration(i+1)*time.Second), i)
	}
}
