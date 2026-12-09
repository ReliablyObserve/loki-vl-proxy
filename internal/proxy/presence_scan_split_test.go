package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// presenceSplitConfig is a proxy that splits the presence class's scans from 30 minutes on, with the stats extent
// cache on (the split reads its parts there) and one heavy-query slot, so a part that took a slot of its own would
// wait for its group.
func presenceSplitConfig(backend string, parts int) Config {
	return presenceSplitConfigHeavyFrom(backend, parts, 30*time.Minute)
}

// presenceSplitConfigHeavyFrom is presenceSplitConfig with calls heavy from heavyFrom on.
func presenceSplitConfigHeavyFrom(backend string, parts int, heavyFrom time.Duration) Config {
	return Config{
		BackendURL: backend, Cache: cache.New(time.Hour, 10000), LogLevel: "error", MetadataInventoryParallelism: -1,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour, QueryRangeMaxParallel: 8,
		BackendStatsSplitMaxParts: parts, BackendHeavyQueryMinRange: heavyFrom,
		BackendMaxConcurrentHeavyQueries: 1, BackendHeavyQueryQueueWait: 200 * time.Millisecond,
		BackendMaxConcurrentMetadataScans: DefaultBackendMaxConcurrentMetadataScans,
	}
}

// idleSelectGauges is a VictoriaLogs /metrics exposition with every select slot free.
const idleSelectGauges = "vl_concurrent_select_current 0\nvl_concurrent_select_capacity 16\n"

// TestPresenceScanSplitMatchesLoki reads the presence class over a 2 h window whose rows sit on every bucket edge and
// a nanosecond either side of it, with the scan split in parts and as one call, against VictoriaLogs v1.49.0 and
// v1.54.0 (test/oracle/vl serve, LVP_RUN_ORACLES=1): both answers equal Loki's recorded ones, the split proxy
// sends its scan as more than one stats call, and a wider window over the same buckets reuses the parts' stored
// buckets.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestPresenceScanSplitMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "split"}}
	var store oraclerun.ServeDataSet
	n := 0
	for minute := 0; minute <= 125; minute++ {
		edge := s0.Add(time.Duration(minute) * time.Minute)
		for _, ts := range []time.Time{edge.Add(-time.Nanosecond), edge, edge.Add(time.Nanosecond)} {
			line := mixedForwardOrderLines[n%len(mixedForwardOrderLines)]
			n++
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line})
			store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "split"}}, Fields: [][2]string{{"_msg", line}}})
		}
	}
	queries := []string{
		`sum(count_over_time({app="split"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum by () (rate({app="split"} | json | logfmt | drop __error__, __error_details__ | caller="card" [1m]))`,
		`sum(bytes_over_time({app="split"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`,
		`sum(count_over_time({app="split"} | json | logfmt | drop __error__, __error_details__ | caller!="" [5m]))`,
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
	for i, q := range queries {
		step := time.Minute
		if i == 3 {
			step = 2 * time.Minute
		}
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("split/%d", i), q, s0.Add(5*time.Minute).UnixNano(), s0.Add(125*time.Minute).UnixNano(), step))
	}
	answers := lokiEngineAnswers(t, "presence_scan_split", []oraclerun.EngineDataSet{set})
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires VictoriaLogs (test/oracle/vl serve): LVP_RUN_ORACLES=1")
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			target, _ := url.Parse(backend.URL)
			var stats atomic.Int32
			counted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/metrics" {
					// The oracle serves /select only; the split reads VictoriaLogs' select gauges.
					fmt.Fprint(w, idleSelectGauges)
					return
				}
				if r.URL.Path == statsQueryRangePath {
					stats.Add(1)
				}
				httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
			}))
			t.Cleanup(counted.Close)
			for _, mode := range []struct {
				parts     int
				heavyFrom time.Duration
			}{{1, 30 * time.Minute}, {4, 30 * time.Minute}, {4, 6 * time.Hour}} {
				parts := mode.parts
				p, err := New(presenceSplitConfigHeavyFrom(counted.URL, parts, mode.heavyFrom))
				if err != nil {
					t.Fatal(err)
				}
				p.storeBackendVersion(version.name, version.name)
				p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
				t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
				for i, request := range set.Requests {
					before := stats.Load()
					got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
					want := answers[request.ID]
					if err := recordedParserDifference(recordedParserCase{Status: want.Status, Response: want.Body}, got.Code, got.Body.Bytes()); err != nil {
						t.Errorf("parts %d %s %s: %v", parts, request.ID, queries[i], err)
					}
					// The last query counts the buckets of the first over a wider window: the extent cache answers it
					// from the buckets the first read stored (split or not) and reads the few it lacks in one call.
					if calls := stats.Load() - before; i < 3 && (calls > 1) != (parts > 1) || i == 3 && calls != 1 {
						t.Errorf("parts %d %s: %d stats calls", parts, request.ID, calls)
					}
				}
			}
		})
	}
}

// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestSplitStatsGapCoversEveryBucketOnce(t *testing.T) {
	const hourSec = 3600
	for _, tc := range []struct {
		step, offset int64 // seconds
		gap          [2]int64
		parts        int
		wantParts    int
	}{
		// 60 s buckets from 00:25 over 3 h 35 min: cells 00:25-01:00, 01:00-02:00, 02:00-03:00, 03:00-04:00.
		{60, 0, [2]int64{25, 239}, 4, 4},
		{60, 0, [2]int64{25, 239}, 2, 2},
		{60, 0, [2]int64{25, 239}, 8, 4},
		// 24 h on the grid, four parts.
		{60, 0, [2]int64{0, 1439}, 4, 4},
		// 7 min step: a bucket that straddles the boundary starts the later cell.
		{420, 0, [2]int64{3, 100}, 3, 3},
		{300, 60, [2]int64{5, 130}, 4, 4},
		// A window inside one cell stays one range.
		{60, 0, [2]int64{70, 100}, 4, 1},
	} {
		req := &statsExtentRequest{step: tc.step * 1e9, offset: tc.offset * 1e9, first: tc.gap[0], last: tc.gap[1]}
		got := (&Proxy{}).splitStatsGap(req, tc.gap, tc.parts)
		if len(got) != tc.wantParts || got[0][0] != tc.gap[0] || got[len(got)-1][1] != tc.gap[1] {
			t.Fatalf("%+v: %v", tc, got)
		}
		for i := 1; i < len(got); i++ {
			if got[i][0] != got[i-1][1]+1 || got[i][0] > got[i][1] {
				t.Fatalf("%+v: %v", tc, got)
			}
			// Every part after the first starts on the first bucket at or after an hour boundary.
			start := req.edge(got[i][0])
			if prev := req.edge(got[i][0] - 1); start/(hourSec*1e9) == prev/(hourSec*1e9) {
				t.Fatalf("%+v: part %v does not start a new hour (%d, %d)", tc, got[i], prev, start)
			}
		}
	}
}

func TestPresenceSplitStreamCache(t *testing.T) {
	c := newPresenceSplitStreamCache()
	now := time.Unix(1700000000, 0)
	c.now = func() time.Time { return now }
	if _, ok := c.get("a"); ok {
		t.Fatal("empty cache answered")
	}
	c.put("a", true)
	if few, ok := c.get("a"); !ok || !few {
		t.Fatal("entry not kept")
	}
	now = now.Add(presenceSplitStreamTTL)
	if _, ok := c.get("a"); ok {
		t.Fatal("expired entry answered")
	}
	for i := range presenceSplitStreamEntries + 1 {
		c.put(fmt.Sprint(i), false)
	}
	if len(c.entries) > presenceSplitStreamEntries {
		t.Fatalf("%d entries", len(c.entries))
	}
	var nilCache *presenceSplitStreamCache
	nilCache.put("a", true)
	if _, ok := nilCache.get("a"); ok {
		t.Fatal("nil cache answered")
	}
}

// TestPresenceScanSplitDecisions drives the split against a fake backend: a scan of the class over few streams is
// read in parts that take no heavy-query slot of their own (the proxy has one, which the group holds) and partition
// its buckets, in no more parts than half VictoriaLogs' free select slots; many streams, a short window, another heavy
// call or split scan in flight, a failing stream listing, a scan of another query, other clients' selects and a
// VictoriaLogs /metrics that fails, lacks the select gauges or is not read (the metadata-scan limiter off) keep one
// call.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestPresenceScanSplitDecisions(t *testing.T) {
	end := time.Unix(1700000000, 0).UTC().Truncate(time.Hour)
	for _, tc := range []struct {
		name      string
		streams   int
		window    time.Duration
		listing   int
		heavyBusy bool
		stressed  bool
		other     bool
		metrics   string // VictoriaLogs' /metrics body; "" serves idleSelectGauges
		noLimiter bool   // -backend-max-concurrent-metadata-scans=0
		inFlight  bool   // another split scan of the replica is in flight
		wantCalls int
	}{
		{name: "few streams", streams: 2, window: 6 * time.Hour, wantCalls: 4},
		{name: "many streams", streams: presenceSplitFewStreams, window: 6 * time.Hour, wantCalls: 1},
		{name: "short window", streams: 2, window: 50 * time.Minute, wantCalls: 1},
		{name: "1h window on the hour", streams: 2, window: time.Hour, wantCalls: 1},
		{name: "90 min window", streams: 2, window: 90 * time.Minute, wantCalls: 2},
		{name: "listing fails", streams: 2, window: 6 * time.Hour, listing: http.StatusServiceUnavailable, wantCalls: 1},
		{name: "heavy call in flight", streams: 2, window: 6 * time.Hour, heavyBusy: true, wantCalls: 1},
		{name: "not the class", streams: 2, window: 6 * time.Hour, other: true, wantCalls: 1},
		{name: "backend slow", streams: 2, window: 6 * time.Hour, stressed: true, wantCalls: 1},
		{name: "no select gauges", streams: 2, window: 6 * time.Hour, metrics: "process_resident_memory_bytes 1\n", wantCalls: 1},
		{name: "metrics fail", streams: 2, window: 6 * time.Hour, metrics: "fail", wantCalls: 1},
		{name: "limiter off", streams: 2, window: 6 * time.Hour, noLimiter: true, wantCalls: 1},
		{name: "other clients select", streams: 2, window: 6 * time.Hour, metrics: "vl_concurrent_select_current 3\nvl_concurrent_select_capacity 16\n", wantCalls: 1},
		{name: "few free select slots", streams: 2, window: 6 * time.Hour, metrics: "vl_concurrent_select_current 0\nvl_concurrent_select_capacity 4\n", wantCalls: 2},
		{name: "split in flight", streams: 2, window: 6 * time.Hour, inFlight: true, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu     sync.Mutex
				ranges [][2]string
				inFl   atomic.Int32
				peak   atomic.Int32
			)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				switch r.URL.Path {
				case "/select/logsql/streams":
					if tc.listing != 0 {
						http.Error(w, "busy", tc.listing)
						return
					}
					var values []string
					for i := range tc.streams {
						values = append(values, fmt.Sprintf(`{"value":"{app=\"api\",pod=\"p%d\"}","hits":0}`, i))
					}
					fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(values, ","))
				case statsQueryRangePath:
					n := inFl.Add(1)
					for {
						old := peak.Load()
						if n <= old || peak.CompareAndSwap(old, n) {
							break
						}
					}
					time.Sleep(20 * time.Millisecond)
					inFl.Add(-1)
					mu.Lock()
					ranges = append(ranges, [2]string{r.FormValue("start"), r.FormValue("end")})
					mu.Unlock()
					fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
				case "/metrics":
					switch tc.metrics {
					case "":
						fmt.Fprint(w, idleSelectGauges)
					case "fail":
						http.Error(w, "unavailable", http.StatusServiceUnavailable)
					default:
						fmt.Fprint(w, tc.metrics)
					}
				default:
					w.WriteHeader(http.StatusOK)
				}
			}))
			t.Cleanup(srv.Close)
			cfg := presenceSplitConfig(srv.URL, 4)
			if tc.noLimiter {
				cfg.BackendMaxConcurrentMetadataScans = 0
			}
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			if tc.inFlight {
				p.statsSplitActive.Store(true)
			}
			if tc.heavyBusy {
				release, err := p.heavyQueryLimiter.acquire(context.Background(), "")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(release)
				p.heavyQueryLimiter.mu.Lock()
				p.heavyQueryLimiter.capacity++ // the request's own scan still gets a slot
				p.heavyQueryLimiter.mu.Unlock()
			}
			if tc.stressed {
				p.queryRangeAdaptiveMu.Lock()
				p.queryRangeAdaptiveParallel = true
				p.queryRangeLatencyEWMA = p.queryRangeLatencyBackoff
				p.queryRangeAdaptiveMu.Unlock()
			}
			ctx := context.WithValue(context.Background(), statsExtentRequestKey{}, true)
			if !tc.other {
				ctx = withPresenceSplit(ctx, `{app="api"}`)
			}
			start := end.Add(-tc.window)
			params := url.Values{}
			params.Set("query", `{app="api"} | stats count() as c`)
			setSlidingStatsRangeParams(params, start, end, time.Minute)
			resp, err := p.vlPost(ctx, statsQueryRangePath, params)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if len(ranges) != tc.wantCalls {
				t.Fatalf("%d stats calls %v, want %d", len(ranges), ranges, tc.wantCalls)
			}
			if tc.wantCalls > 1 && peak.Load() < 2 {
				t.Errorf("parts ran one at a time (peak %d)", peak.Load())
			}
			if p.statsSplitActive.Load() != tc.inFlight {
				t.Errorf("split mark %v after the scan, want %v", p.statsSplitActive.Load(), tc.inFlight)
			}
		})
	}
}

// TestStatsSplitSlot: a shorter scan splits only on a heavy-query slot free at once and stays one call when every
// slot is busy; a heavy scan takes no slot here (its parts wait for the one its call would, statsSplitFetch).
func TestStatsSplitSlot(t *testing.T) {
	p, err := New(presenceSplitConfigHeavyFrom("http://victorialogs.invalid", 4, 6*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	end := time.Unix(1700000000, 0).UTC()
	request := func(window time.Duration) *statsExtentRequest {
		params := url.Values{}
		params.Set("query", `{app="api"} | stats count() as c`)
		setSlidingStatsRangeParams(params, end.Add(-window), end, time.Minute)
		req, ok := p.statsExtentRequestFor(context.Background(), params)
		if !ok {
			t.Fatal("no extent request")
		}
		return req
	}
	release, ok := p.statsSplitFreeSlot(context.Background(), request(2*time.Hour))
	if !ok || release == nil {
		t.Fatalf("free slot: ok %v", ok)
	}
	if inUse, _ := p.heavyQueryLimiter.stats(); inUse != 1 {
		t.Fatalf("%d slots in use", inUse)
	}
	if busy, ok := p.statsSplitFreeSlot(context.Background(), request(2*time.Hour)); ok || busy != nil {
		t.Fatalf("busy slot: ok %v", ok)
	}
	release()
	if heavy, ok := p.statsSplitFreeSlot(context.Background(), request(7*time.Hour)); !ok || heavy != nil {
		t.Fatalf("heavy scan: ok %v", ok)
	}
	if inUse, _ := p.heavyQueryLimiter.stats(); inUse != 0 {
		t.Fatalf("%d slots in use after release", inUse)
	}
}
