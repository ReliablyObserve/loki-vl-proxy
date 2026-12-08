package proxy

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// BenchmarkBareRootTooLargeRawRead is one request over a window the bucket merge leaves to the raw evaluator (about one
// series per line), on a proxy that holds nothing ("series_count": the first count refuses the window) or only the
// window's too-large verdict ("kept_verdict"). VictoriaLogs is the in-process emulator, so time and allocations hold
// its work too; rawreads/op counts the raw reads of the window.
func BenchmarkBareRootTooLargeRawRead(b *testing.B) {
	rnd := rand.New(rand.NewSource(29))
	s := generateDynWindowScenario(rnd, "", "", "stddev_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(5*time.Minute)
	s.end = s.start + int64(time.Hour)
	spread := func(n int, req func(i int) int) []vlemu.Row {
		var rows []vlemu.Row
		from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
		for i := 0; i < n; i++ {
			rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(req(i))}, float64(i%7)))
		}
		return rows
	}
	target := func(shift int64) string {
		return "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9+shift, 10)},
			"end": {strconv.FormatInt(s.end/1e9+shift, 10)}, "step": {"20"}}.Encode()
	}
	for _, tc := range []struct {
		name  string
		rows  []vlemu.Row
		first bool // one request before the timed one, which meets its kept verdict
	}{
		{name: "series_count", rows: spread(1200, func(i int) int { return i })},
		{name: "kept_verdict", rows: spread(10_000, func(i int) int { return i - i/4 }), first: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			oldRows := rootSpeculateRows
			rootSpeculateRows = 1 << 40
			defer func() { rootSpeculateRows = oldRows }()

			var raw atomic.Int64
			emu := &vlemu.Emulator{T: b, Rows: tc.rows, Field: "amount", Version: "v1.54.0"}
			inner := emu.Handler()
			backend := httptest.NewServer(listing(10_000)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/select/logsql/query" {
					_ = r.ParseForm()
					if q := r.Form.Get("query"); rawRowsRead.MatchString(q) && !strings.Contains(q, "| stats ") {
						raw.Add(1)
					}
				}
				inner.ServeHTTP(w, r)
			})))
			defer backend.Close()
			var timed int64
			b.ReportAllocs()
			n := 0
			for b.Loop() {
				b.StopTimer()
				cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
					Cache: cache.New(time.Minute, 1000)}
				cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
				p, err := New(cfg)
				if err != nil {
					b.Fatal(err)
				}
				if err := p.ValidateBackendVersionCompatibility(b.Context()); err != nil {
					b.Fatal(err)
				}
				shift := int64(0)
				if tc.first {
					if res := doCompatProxyRequest(p, target(0), map[string]string{"X-Scope-OrgID": "0"}); res.Code != http.StatusOK {
						b.Fatalf("first request: %d %s", res.Code, res.Body.String())
					}
					shift = 20
				}
				raw.Store(0)
				b.StartTimer()
				res := doCompatProxyRequest(p, target(shift), map[string]string{"X-Scope-OrgID": "0"})
				b.StopTimer()
				if res.Code != http.StatusOK {
					b.Fatalf("request: %d %s", res.Code, res.Body.String())
				}
				timed += raw.Load()
				n++
				closeTestProxy(p)
				b.StartTimer()
			}
			b.ReportMetric(float64(timed)/float64(n), "rawreads/op")
		})
	}
}
