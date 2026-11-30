package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// spanVLCounter sits in front of a VictoriaLogs server and counts the calls,
// answer bytes and time of each path; an optional delay models a remote select.
type spanVLCounter struct {
	next  http.Handler
	delay time.Duration

	mu    sync.Mutex
	calls map[string]int
	bytes map[string]int64
	busy  time.Duration
	peak  atomic.Int64
	now   atomic.Int64
}

type spanCountingWriter struct {
	http.ResponseWriter
	n int64
}

func (w *spanCountingWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.n += int64(n)
	return n, err
}

func (c *spanVLCounter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := c.now.Add(1)
	for {
		m := c.peak.Load()
		if n <= m || c.peak.CompareAndSwap(m, n) {
			break
		}
	}
	defer c.now.Add(-1)
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	began := time.Now()
	cw := &spanCountingWriter{ResponseWriter: w}
	c.next.ServeHTTP(cw, r)
	took := time.Since(began)
	c.mu.Lock()
	c.calls[r.URL.Path]++
	c.bytes[r.URL.Path] += cw.n
	c.busy += took
	c.mu.Unlock()
}

func (c *spanVLCounter) reset() {
	c.mu.Lock()
	c.calls, c.bytes, c.busy = map[string]int{}, map[string]int64{}, 0
	c.mu.Unlock()
	c.peak.Store(0)
}

// TestQueryRangeSpanReadsRealVictoriaLogs runs windowed log queries against
// real VictoriaLogs (v1.54.0 and v1.49.0 through the serve oracle) with span
// reads off (-query-range-span-max=0, the previous path) and on (24h), and
// checks that both answer byte for byte the same. It reports per query and
// range the VictoriaLogs calls, answer bytes, VictoriaLogs busy time and the
// request's wall time (median of cold runs on fresh proxies), so a span that
// costs VictoriaLogs more than the window reads it replaces shows. A delay
// (LVP_SPAN_VL_DELAY, default 0) models a remote select. LVP_SPAN_REAL_VL=1
// runs it.
func TestQueryRangeSpanReadsRealVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_SPAN_REAL_VL") != "1" {
		t.Skip("a measurement against real VictoriaLogs: LVP_SPAN_REAL_VL=1 runs it")
	}
	var delay time.Duration
	if v := os.Getenv("LVP_SPAN_VL_DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		delay = d
	}
	runs := 3
	if v := os.Getenv("LVP_SPAN_VL_RUNS"); v != "" {
		runs, _ = strconv.Atoi(v)
	}
	now := time.Now().UTC().Truncate(time.Second)
	from := now.Add(-8 * 24 * time.Hour)
	var rows []oraclerun.ServeRow
	// A dense stream pair (3000 lines/h, every 300th holds "needle") and a
	// sparse stream (4 lines in every 4th hour). Timestamps are unique.
	i := 0
	for ts := from; ts.Before(now); ts = ts.Add(1200 * time.Millisecond) {
		msg := fmt.Sprintf("request %d done", i)
		if i%300 == 0 {
			msg = fmt.Sprintf("request %d needle", i)
		}
		pod := "a"
		if i%2 == 1 {
			pod = "b"
		}
		rows = append(rows, oraclerun.ServeRow{TS: ts.UnixNano() + int64(i%1000), Stream: [][2]string{{"app", "svc"}, {"pod", pod}}, Fields: [][2]string{{"_msg", msg}}})
		i++
	}
	h := 0
	for ts := from.Truncate(time.Hour); ts.Before(now); ts = ts.Add(time.Hour) {
		if h%4 == 0 {
			for k := 0; k < 4; k++ {
				at := ts.Add(time.Duration(k) * 15 * time.Minute).Add(7 * time.Second)
				if at.Before(now) {
					rows = append(rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: [][2]string{{"app", "sparse"}}, Fields: [][2]string{{"_msg", "sparse " + strconv.Itoa(h*4+k)}}})
				}
			}
		}
		h++
	}
	sort.Slice(rows, func(a, b int) bool { return rows[a].TS < rows[b].TS })

	type query struct {
		name, q, direction string
		limit              int
	}
	queries := []query{
		{"filtered", `{app="svc"} |= "needle"`, "", 1000},
		{"filtered forward", `{app="svc"} |= "needle"`, "forward", 1000},
		{"filtered limit 100", `{app="svc"} |= "needle"`, "", 100},
		{"sparse", `{app="sparse"}`, "", 1000},
		{"dense", `{app="svc"}`, "", 1000},
		{"dense limit 5000", `{app="svc"}`, "", 5000},
	}
	ranges := []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour}
	versions := []struct{ name, modfile string }{{"v1.54.0", ""}, {"v1.49.0", "go.v1.49.0.mod"}}

	var b strings.Builder
	fmt.Fprintf(&b, "VictoriaLogs answers through the serve oracle, delay %s per call, median of %d cold runs (fresh proxy each), %d rows\n", delay, runs, len(rows))
	fmt.Fprintln(&b, "| VictoriaLogs | query | range | answer off vs on | calls off → on | peak in flight off → on | VL bytes off → on | VL busy off → on | wall off → on |")
	fmt.Fprintln(&b, "|---|---|---|---|---|---|---|---|---|")
	for _, v := range versions {
		srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{{Tenant: 0, Rows: rows}})
		if err != nil {
			t.Fatal(err)
		}
		target, _ := url.Parse(srv.URL)
		counter := &spanVLCounter{next: httputil.NewSingleHostReverseProxy(target), delay: delay}
		front := httptest.NewServer(counter)
		type result struct {
			body       []byte
			calls      int
			peak       int64
			bytes      int64
			busy, wall time.Duration
		}
		run := func(spanMax time.Duration, q query, rng time.Duration) result {
			var walls, busies []time.Duration
			var out result
			for k := 0; k < runs; k++ {
				p, err := New(Config{
					BackendURL:                      front.URL,
					Cache:                           cache.New(60*time.Second, 50000),
					LogLevel:                        "error",
					QueryRangeWindowingEnabled:      true,
					QueryRangeSplitInterval:         time.Hour,
					QueryRangeMaxParallel:           2,
					QueryRangeAdaptiveParallel:      true,
					QueryRangeParallelMin:           2,
					QueryRangeParallelMax:           8,
					QueryRangeLatencyTarget:         1500 * time.Millisecond,
					QueryRangeLatencyBackoff:        3 * time.Second,
					QueryRangeAdaptiveCooldown:      30 * time.Second,
					QueryRangeErrorBackoffThreshold: 0.02,
					QueryRangeFreshness:             10 * time.Minute,
					QueryRangeHistoryCacheTTL:       24 * time.Hour,
					QueryRangePrefilterIndexStats:   true,
					QueryRangePrefilterMinWindows:   8,
					QueryRangeStreamAwareBatching:   true,
					QueryRangeExpensiveHitThreshold: 2000,
					QueryRangeExpensiveMaxParallel:  1,
					QueryRangeAlignWindows:          true,
					QueryRangeWindowTimeout:         20 * time.Second,
					QueryRangeSpanMax:               spanMax,
				})
				if err != nil {
					t.Fatal(err)
				}
				counter.reset()
				form := url.Values{}
				form.Set("query", q.q)
				form.Set("start", strconv.FormatInt(now.Add(-rng).UnixNano(), 10))
				form.Set("end", strconv.FormatInt(now.UnixNano(), 10))
				form.Set("limit", strconv.Itoa(q.limit))
				if q.direction != "" {
					form.Set("direction", q.direction)
				}
				req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
				rec := httptest.NewRecorder()
				began := time.Now()
				p.handleQueryRange(rec, req)
				walls = append(walls, time.Since(began))
				_ = p.Shutdown(t.Context())
				if rec.Code != http.StatusOK {
					t.Fatalf("%s %s %s span=%s: %d %s", v.name, q.name, rng, spanMax, rec.Code, rec.Body.String())
				}
				raw, _ := io.ReadAll(rec.Body)
				body := []byte(spanCanonicalAnswer(raw))
				counter.mu.Lock()
				calls := 0
				var bytes int64
				for path, n := range counter.calls {
					calls += n
					bytes += counter.bytes[path]
				}
				busies = append(busies, counter.busy)
				counter.mu.Unlock()
				if k > 0 && string(body) != string(out.body) {
					t.Errorf("%s %s %s span=%s: answers differ between runs", v.name, q.name, rng, spanMax)
				}
				out.body, out.calls, out.bytes = body, calls, bytes
				out.peak = max(out.peak, counter.peak.Load())
			}
			med := func(ds []time.Duration) time.Duration {
				sort.Slice(ds, func(a, b int) bool { return ds[a] < ds[b] })
				return ds[len(ds)/2]
			}
			out.wall, out.busy = med(walls), med(busies)
			return out
		}
		for _, q := range queries {
			for _, rng := range ranges {
				off := run(0, q, rng)
				on := run(24*time.Hour, q, rng)
				answer := "same"
				if string(off.body) != string(on.body) {
					answer = "DIFFERS"
					t.Errorf("%s %s %s: span reads changed the answer\noff: %.400s\non:  %.400s", v.name, q.name, rng, off.body, on.body)
				}
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %d → %d | %d → %d | %d → %d | %s → %s | %s → %s |\n", v.name, q.name, rng, answer,
					off.calls, on.calls, off.peak, on.peak, off.bytes, on.bytes, off.busy.Round(time.Millisecond), on.busy.Round(time.Millisecond),
					off.wall.Round(time.Millisecond), on.wall.Round(time.Millisecond))
			}
		}
		front.Close()
		srv.Stop()
	}
	t.Log("\n" + b.String())
	if out := os.Getenv("LVP_SPAN_VL_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(b.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
