package proxy

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// BenchmarkTimeChunkedRequests answers the two requests the time chunks serve, on the VictoriaLogs emulator: the
// bucket merge's avg over time of a series per line past a 24 KiB stats body bound (TestBareRootChunks), and the raw
// evaluator's quantile over time of few series past a 96 KiB buffered bound (TestBareRawChunks).
func BenchmarkTimeChunkedRequests(b *testing.B) {
	rnd := rand.New(rand.NewSource(31))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	from, span := s.start-int64(time.Minute), s.end-s.start+int64(time.Minute)
	spread := func(n int, label func(i int) map[string]string) []vlemu.Row {
		var rows []vlemu.Row
		for i := 0; i < n; i++ {
			rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", label(i), float64((i*7919)%101)))
		}
		return rows
	}
	perLine := spread(1200, func(i int) map[string]string { return map[string]string{"req": "r" + strconv.Itoa(i)} })
	fewSeries := spread(1500, func(i int) map[string]string { return map[string]string{"route": []string{"/x", "/y", "/z"}[i%3]} })
	for _, bc := range []struct {
		name       string
		rows       []vlemu.Row
		query      string
		statsBound int64
		buffered   int
		construct  string
	}{
		{"root chunks", perLine, s.query(), 24 << 10, 0, rootChunked},
		{"raw chunks", fewSeries, `quantile_over_time(0.9, {app="dw"} | json | unwrap amount [1m])`, 0, 96 << 10, rawChunked},
	} {
		b.Run(bc.name, func(b *testing.B) {
			if bc.statsBound > 0 {
				old := maxStatsBucketResponseBytes
				maxStatsBucketResponseBytes = bc.statsBound
				b.Cleanup(func() { maxStatsBucketResponseBytes = old })
			}
			emu := &vlemu.Emulator{T: b, Rows: bc.rows, Field: "amount", Version: "v1.54.0"}
			backend := httptest.NewServer(listing(len(bc.rows))(emu.Handler()))
			defer backend.Close()
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000}
			cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
			if bc.buffered > 0 {
				cfg.ExecutionLimits.BackendMaxBufferedResponseBytes, cfg.StreamedAnswerWriteTimeout = bc.buffered, 30*time.Second
			}
			p, err := New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer closeTestProxy(p)
			if err := p.ValidateBackendVersionCompatibility(b.Context()); err != nil {
				b.Fatal(err)
			}
			target := "/loki/api/v1/query_range?" + url.Values{"query": {bc.query}, "start": {strconv.FormatInt(s.start/1e9, 10)},
				"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
			headers := map[string]string{"X-Scope-OrgID": "0"}
			if res := doCompatProxyRequest(p, target, headers); res.Code != http.StatusOK {
				b.Fatalf("%d: %.300s", res.Code, res.Body.String())
			}
			if counts := shadowCounts(b, p); counts["flipped "+bc.construct] == 0 {
				b.Fatalf("not served by %q: %v", bc.construct, counts)
			}
			b.ReportAllocs()
			for b.Loop() {
				doCompatProxyRequest(p, target, headers)
			}
		})
	}
}
