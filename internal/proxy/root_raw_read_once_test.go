package proxy

import (
	stdjson "encoding/json"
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

// A window the merge's probes send to the raw evaluator (about one series per line, too many for one stats answer) is
// read raw once: the raw read rootTooLargeChunks starts is the one whose answer the raw evaluator takes. Both places a
// too-large verdict reaches it with no raw read running had dropped that answer and read the window again:
//   - the small first series count proves the window too large (rootFirstTail, a request id on every line);
//   - a later request of the same window meets the verdict the tail count kept (rootFieldsProbe).
//
// conformance: semantics/unwrap-bare-root-raw-read-once, semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootTooLargeReadsRawOnce(t *testing.T) {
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
		// A shift inside the window's 5-minute rounding meets the same probe verdict and misses the answer caches.
		return "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9+shift, 10)},
			"end": {strconv.FormatInt(s.end/1e9+shift, 10)}, "step": {"20"}}.Encode()
	}
	plain := func(h http.Handler) http.Handler { return h }

	for _, tc := range []struct {
		name    string
		rows    []vlemu.Row
		hits    int     // the rows the field listing reports
		shifts  []int64 // one request per shift, on one proxy
		refused []string
		stage   [][2]string // the probe stage (operation, outcome) that refused each request
	}{
		{
			// The first count reads the window's last 2,000 listed rows: a series on every line passes the most the stats
			// answer may hold, and the window goes to the raw evaluator before any other read.
			name: "the first series count", rows: spread(1200, func(i int) int { return i }), hits: 10_000, shifts: []int64{0},
			refused: []string{"not_lowered " + rootTooLarge},
			stage:   [][2]string{{"bare_root_series_count", "first_many"}},
		},
		{
			// Three lines in four hold a request id of their own: the first count leaves the window open, the tail count
			// proves it too large and keeps the verdict, which the second request meets at its field probe.
			name: "the kept verdict", rows: spread(10_000, func(i int) int { return i - i/4 }), hits: 10_000, shifts: []int64{0, 20},
			refused: []string{"not_lowered " + rootTooLarge, "not_lowered " + rootTooLarge},
			stage:   [][2]string{{"bare_root_series_count", "tail"}, {"bare_root_fields_probe", "too_large"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The raw read races no probe here, so each request reaches rootTooLargeChunks with no raw read running.
			oldRows := rootSpeculateRows
			rootSpeculateRows = 1 << 40
			t.Cleanup(func() { rootSpeculateRows = oldRows })

			var raw atomic.Int64
			emu := &vlemu.Emulator{T: t, Rows: tc.rows, Field: "amount", Version: "v1.54.0"}
			counted := func(h http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/select/logsql/query" {
						_ = r.ParseForm()
						if q := r.Form.Get("query"); rawRowsRead.MatchString(q) && !strings.Contains(q, "| stats ") {
							raw.Add(1)
						}
					}
					h.ServeHTTP(w, r)
				})
			}
			backend := httptest.NewServer(listing(tc.hits)(counted(emu.Handler())))
			defer backend.Close()
			// A cache, so the verdict the tail count keeps is met by the next request.
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
				Cache: cache.New(time.Minute, 1000)}
			cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
				t.Fatal(err)
			}
			for i, shift := range tc.shifts {
				wantCode, want, _ := rootRunWith(t, tc.rows, false, 1_000_000, plain, target(shift), nil)
				raw.Store(0)
				before := shadowCounts(t, p)[tc.refused[i]]
				stageBefore := internalOperationCount(p, tc.stage[i][0], tc.stage[i][1])
				res := doCompatProxyRequest(p, target(shift), map[string]string{"X-Scope-OrgID": "0"})
				var got any
				_ = stdjson.Unmarshal(res.Body.Bytes(), &got)
				sortMatrix(got)
				if diff := raceAnswerDiff(got, want, "$"); res.Code != wantCode || diff != "" {
					t.Fatalf("request %d: answer %d, want the raw evaluator's %d: %s", i, res.Code, wantCode, diff)
				}
				if counts := shadowCounts(t, p); counts[tc.refused[i]] == before {
					t.Fatalf("request %d: not counted as %q: %v", i, tc.refused[i], counts)
				}
				if internalOperationCount(p, tc.stage[i][0], tc.stage[i][1]) == stageBefore {
					t.Fatalf("request %d: not refused at %s %s", i, tc.stage[i][0], tc.stage[i][1])
				}
				if n := raw.Load(); n != 1 {
					t.Fatalf("request %d: the window was read raw %d times, want once", i, n)
				}
			}
		})
	}
}
