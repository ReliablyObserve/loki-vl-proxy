package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestQueryRangeWindowRefreshRealVictoriaLogs measures what a dashboard
// refreshing relative log queries costs VictoriaLogs (v1.54.0 through the
// serve oracle): per query and range the calls, answer bytes, VictoriaLogs
// busy time and wall time of the cold request, a repeat of it (one
// nanosecond later, so the response cache does not answer) and ten refreshes
// 30 s apart (the clock the window cache reads moves; rows keep arriving up to
// each refresh's end), each refresh's answer checked against a cold proxy's.
// With LVP_GRID_FLEET=1 two replicas share the peer tier and the requests
// alternate between them. LVP_GRID_OUT names a file the table is written to.
// LVP_GRID_REAL_VL=1 runs it.
func TestQueryRangeWindowRefreshRealVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_GRID_REAL_VL") != "1" {
		t.Skip("a measurement against real VictoriaLogs: LVP_GRID_REAL_VL=1 runs it")
	}
	fleet := os.Getenv("LVP_GRID_FLEET") == "1"
	now := time.Now().UTC().Truncate(time.Second)
	from := now.Add(-8 * 24 * time.Hour)
	until := now.Add(time.Hour) // rows a refresh finds arriving
	var rows []oraclerun.ServeRow
	// A dense stream pair (3000 lines/h, every 300th holds "needle") and a
	// sparse stream (4 lines in every 4th hour). Timestamps are unique.
	i := 0
	for ts := from; ts.Before(until); ts = ts.Add(1200 * time.Millisecond) {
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
	for ts := from.Truncate(time.Hour); ts.Before(until); ts = ts.Add(time.Hour) {
		if h%4 == 0 {
			for k := 0; k < 4; k++ {
				rows = append(rows, oraclerun.ServeRow{TS: ts.Add(time.Duration(k)*15*time.Minute + 7*time.Second).UnixNano(), Stream: [][2]string{{"app", "sparse"}}, Fields: [][2]string{{"_msg", "sparse " + strconv.Itoa(h*4+k)}}})
			}
		}
		h++
	}
	sort.Slice(rows, func(a, b int) bool { return rows[a].TS < rows[b].TS })

	srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), "", []oraclerun.ServeDataSet{{Tenant: 0, Rows: rows}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	target, _ := url.Parse(srv.URL)
	counter := &spanVLCounter{next: httputil.NewSingleHostReverseProxy(target)}
	counter.reset()
	front := httptest.NewServer(counter)
	defer front.Close()

	config := func() Config {
		return Config{
			BackendURL:                 front.URL,
			LogLevel:                   "error",
			QueryRangeWindowingEnabled: true,
			QueryRangeSplitInterval:    time.Hour,
			QueryRangeMaxParallel:      2,
			QueryRangeAdaptiveParallel: true,
			QueryRangeParallelMin:      2,
			QueryRangeParallelMax:      8,
			QueryRangeLatencyTarget:    1500 * time.Millisecond,
			QueryRangeLatencyBackoff:   3 * time.Second,
			QueryRangeAdaptiveCooldown: 30 * time.Second,
			// The flag defaults (cmd/proxy/main.go).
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
			QueryRangeSpanMax:               24 * time.Hour,
		}
	}
	replicas := func() []*Proxy {
		if !fleet {
			cfg := config()
			cfg.Cache = cache.New(60*time.Second, 50000)
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			return []*Proxy{p}
		}
		listeners := make([]net.Listener, 2)
		addrs := make([]string, 2)
		for i := range listeners {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			listeners[i], addrs[i] = l, l.Addr().String()
		}
		out := make([]*Proxy, 2)
		for i := range listeners {
			pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: addrs[i], DiscoveryType: "static", StaticPeers: strings.Join(addrs, ","),
				Timeout: 2 * time.Second, AuthToken: "fleet-token", WriteThrough: true, WriteThroughMinTTL: time.Second, ReplicationFactor: 2})
			c := cache.New(60*time.Second, 50000)
			c.SetL3(pc)
			cfg := config()
			cfg.Cache, cfg.PeerCache, cfg.PeerAuthToken = c, pc, "fleet-token"
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
			go func(l net.Listener) { _ = server.Serve(l) }(listeners[i])
			t.Cleanup(func() { _ = server.Close(); pc.Close() })
			out[i] = p
		}
		return out
	}

	type query struct {
		name, q, direction string
		limit              int
	}
	queries := []query{
		{"dense", `{app="svc"}`, "", 1000},
		{"dense limit 100", `{app="svc"}`, "", 100},
		{"filtered", `{app="svc"} |= "needle"`, "", 1000},
		{"filtered forward", `{app="svc"} |= "needle"`, "forward", 1000},
		{"sparse", `{app="sparse"}`, "", 1000},
	}
	ranges := []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour}
	const refreshes = 10

	differs := 0
	var b strings.Builder
	mode := "one replica"
	if fleet {
		mode = "two replicas, peer tier, requests alternating"
	}
	fmt.Fprintf(&b, "VictoriaLogs v1.54.0 (serve oracle), %d rows, %s; refresh = %d requests 30 s apart, totals\n", len(rows), mode, refreshes)
	fmt.Fprintln(&b, "| query | range | cold calls / bytes / wall | repeat calls / bytes / wall | refresh calls / bytes / VL busy / wall p50 |")
	fmt.Fprintln(&b, "|---|---|---|---|---|")
	type sample struct {
		calls  int
		bytes  int64
		busy   time.Duration
		wall   time.Duration
		answer string
	}
	ask := func(p *Proxy, q query, rng time.Duration, end time.Time) sample {
		counter.reset()
		form := url.Values{}
		form.Set("query", q.q)
		form.Set("start", strconv.FormatInt(end.Add(-rng).UnixNano(), 10))
		form.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		form.Set("limit", strconv.Itoa(q.limit))
		if q.direction != "" {
			form.Set("direction", q.direction)
		}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
		rec := httptest.NewRecorder()
		began := time.Now()
		p.handleQueryRange(rec, req)
		wall := time.Since(began)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s: %d %s", q.name, rng, rec.Code, rec.Body.String())
		}
		sum := sha256.Sum256([]byte(spanCanonicalAnswer(rec.Body.Bytes())))
		var s sample
		s.answer = hex.EncodeToString(sum[:8])
		counter.mu.Lock()
		for path, n := range counter.calls {
			s.calls += n
			s.bytes += counter.bytes[path]
		}
		s.busy = counter.busy
		counter.mu.Unlock()
		s.wall = wall
		return s
	}
	for _, q := range queries {
		for _, rng := range ranges {
			ps := replicas()
			pick := func(k int) *Proxy { return ps[k%len(ps)] }
			// Each request ends at the clock's now, as a relative range does.
			base := time.Now().UTC()
			cold := ask(pick(0), q, rng, base)
			if fleet {
				time.Sleep(300 * time.Millisecond) // the write-through pushes of the cold request
			}
			repeat := ask(pick(1), q, rng, base.Add(1))
			var total sample
			var walls []time.Duration
			var restores []func()
			for k := 1; k <= refreshes; k++ {
				restores = append(restores, cache.AdvanceClockForTesting(30*time.Second))
				end := base.Add(time.Duration(k) * 30 * time.Second)
				s := ask(pick(k), q, rng, end)
				cfg := config()
				cfg.Cache = cache.New(60*time.Second, 50000)
				fresh, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if want := ask(fresh, q, rng, end); want.answer != s.answer {
					differs++
					t.Errorf("%s %s refresh %d: the answer differs from a cold proxy's", q.name, rng, k)
				}
				_ = fresh.Shutdown(context.Background())
				total.calls += s.calls
				total.bytes += s.bytes
				total.busy += s.busy
				walls = append(walls, s.wall)
			}
			for _, restore := range restores {
				restore()
			}
			sort.Slice(walls, func(a, b int) bool { return walls[a] < walls[b] })
			fmt.Fprintf(&b, "| %s | %s | %d / %d / %s | %d / %d / %s | %d / %d / %s / %s |\n", q.name, rng,
				cold.calls, cold.bytes, cold.wall.Round(time.Millisecond),
				repeat.calls, repeat.bytes, repeat.wall.Round(time.Millisecond),
				total.calls, total.bytes, total.busy.Round(time.Millisecond), walls[len(walls)/2].Round(time.Millisecond))
			for _, p := range ps {
				_ = p.Shutdown(context.Background())
			}
		}
	}
	fmt.Fprintf(&b, "refresh answers that differ from a cold proxy's: %d\n", differs)
	t.Log("\n" + b.String())
	if out := os.Getenv("LVP_GRID_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(b.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
