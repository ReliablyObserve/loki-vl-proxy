package proxy

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// requestLines are the request lines written to b so far, decoded.
func (b *lockedBuffer) requestLines(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range b.lines() {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil || m["msg"] != "request" {
			continue
		}
		out = append(out, m)
	}
	return out
}

// heldBurst sends n identical requests at once, holds VictoriaLogs' answer for hold once the first call arrived and
// n-1 requests wait on it, and returns their answers.
func heldBurst(t *testing.T, p *Proxy, stub *flightStub, n int, hold time.Duration, send func() *httptest.ResponseRecorder) []*httptest.ResponseRecorder {
	t.Helper()
	stub.gate = make(chan struct{})
	out := make([]*httptest.ResponseRecorder, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out[i] = send()
		}(i)
	}
	waitFor(t, func() bool { return stub.calls.Load() >= 1 && p.errorFlights.Waiting() >= int64(n-1) })
	time.Sleep(hold)
	close(stub.gate)
	wg.Wait()
	stub.gate = nil
	return out
}

func lineNumber(line map[string]any, key string) (float64, bool) {
	v, ok := line[key].(float64)
	return v, ok
}

// A request an identical request in flight answered says so: cache.result shared (not hit), flow.served shared, no
// VictoriaLogs call, flow.shared.wait_ms the time it waited, and proxy.overhead_ms without that wait. A repeat the
// answer cache serves is the hit; a held failure read from the error cache stays a hit. The answer-cache counters by
// endpoint count each class once, and the debug header names the same result as the line.
//
// conformance: semantics/error-cache-byte-equal-answers, observability-query-flow
func TestRequestLine_JoinedRequestsAreSharedNotHits(t *testing.T) {
	const (
		n    = 4
		hold = 60 * time.Millisecond
	)
	for _, tc := range []struct {
		name   string
		answer func(int64, http.ResponseWriter, *http.Request)
		code   int
		// served is flow.served of a joined request (a failure is served as an error, whoever made it); repeat is the
		// cache result of the same request once the flight ended: the answer cache's hit, or the error cache's held
		// failure (also a hit).
		served, repeat string
	}{
		{"success", answerLogs, http.StatusOK, "shared", cacheResultHit},
		{"failure", answer500, http.StatusInternalServerError, "error", cacheResultHit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := newFlightStub(t, tc.answer)
			p, h := newFlightProxy(t, stub.srv.URL, nil)
			var logs lockedBuffer
			p.log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
			answers := heldBurst(t, p, stub, n, hold, func() *httptest.ResponseRecorder {
				return flightGet(h, context.Background(), flightLogTarget, "team-a")
			})
			if got := stub.calls.Load(); got != 1 {
				t.Fatalf("VictoriaLogs calls %d, want 1", got)
			}
			shared := 0
			for _, a := range answers {
				if a.Code != tc.code {
					t.Fatalf("answer %d %s", a.Code, a.Body.String())
				}
				if a.Header().Get(vlBackendCallsHeader) == "0" {
					if got := a.Header().Get(vlCacheResultHeader); got != cacheResultShared {
						t.Fatalf("a joined request's cache result header %q", got)
					}
					shared++
				}
			}
			if shared != n-1 {
				t.Fatalf("%d answers without a call, want %d", shared, n-1)
			}
			lines := logs.requestLines(t)
			if len(lines) != n {
				t.Fatalf("%d request lines, want %d", len(lines), n)
			}
			joined := 0
			for _, line := range lines {
				result := line["cache.result"]
				calls, _ := lineNumber(line, "upstream.calls")
				wait, waited := lineNumber(line, "flow.shared.wait_ms")
				overhead, _ := lineNumber(line, "proxy.overhead_ms")
				duration, _ := lineNumber(line, "proxy.duration_ms")
				if calls > 0 {
					if result == cacheResultShared || result == cacheResultHit || waited {
						t.Fatalf("the leader's line %v", line)
					}
					continue
				}
				joined++
				if result != cacheResultShared || line["flow.served"] != tc.served {
					t.Fatalf("a joined request's line says cache.result %v, flow.served %v", result, line["flow.served"])
				}
				if !waited || wait < float64((hold/2).Milliseconds()) || wait > duration {
					t.Fatalf("flow.shared.wait_ms %v (present %v) for a request of %v ms held %v", wait, waited, duration, hold)
				}
				if overhead > duration-wait {
					t.Fatalf("proxy.overhead_ms %v counts the wait: duration %v, wait %v", overhead, duration, wait)
				}
			}
			if joined != n-1 {
				t.Fatalf("%d joined lines, want %d", joined, n-1)
			}
			repeat := flightGet(h, context.Background(), flightLogTarget, "team-a")
			if got := repeat.Header().Get(vlCacheResultHeader); got != tc.repeat || repeat.Header().Get(vlBackendCallsHeader) != "0" {
				t.Fatalf("repeat: cache result %q, %s calls", got, repeat.Header().Get(vlBackendCallsHeader))
			}
			last := logs.requestLines(t)
			if line := last[len(last)-1]; line["cache.result"] != tc.repeat || line["flow.shared.wait_ms"] != nil {
				t.Fatalf("repeat line %v", line)
			}
			scrape := httptest.NewRecorder()
			p.metrics.Handler(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			body := scrape.Body.String()
			const series = `{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"} `
			want := map[string]string{"loki_vl_proxy_cache_shared_by_endpoint": "3"}
			if tc.code == http.StatusOK {
				// A held failure is the error cache's, not the answer cache's: only the answer cache's hit counts here.
				want["loki_vl_proxy_cache_hits_by_endpoint"] = "1"
			}
			for name, v := range want {
				if !strings.Contains(body, name+series+v+"\n") {
					t.Errorf("scrape lacks %s%s%s", name, series, v)
				}
			}
		})
	}
}

// A request whose VictoriaLogs call another request made waited for it: the coalescer's share hook adds the wait,
// so the request's own time leaves it out.
//
// conformance: observability-query-flow
func TestCoalescedCallWaitIsSharedWait(t *testing.T) {
	p := &Proxy{metrics: metrics.NewMetrics()}
	rt := newRequestTelemetry()
	ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
	ctx = context.WithValue(ctx, requestRouteMetaKey, requestRouteMeta{endpoint: "query", route: "/loki/api/v1/query"})
	p.coalescedCallShared(ctx, &mw.CallWork{}, 25*time.Millisecond)
	p.coalescedCallShared(ctx, &mw.CallWork{}, 5*time.Millisecond)
	snap := snapshotTelemetry(ctx)
	if snap.sharedWait != 30*time.Millisecond || !snap.reuse.shared {
		t.Fatalf("shared wait %v, shared %v", snap.sharedWait, snap.reuse.shared)
	}
	if got := snap.flow.proxyDur(40*time.Millisecond, snap.sharedWait); got != 10*time.Millisecond {
		t.Fatalf("the request's own time %v, want 10ms", got)
	}
	// Outside a request, and for no wait, nothing is recorded.
	noteSharedWait(context.Background(), time.Second)
	noteSharedWait(ctx, 0)
	if snapshotTelemetry(ctx).sharedWait != 30*time.Millisecond {
		t.Fatal("a zero wait changed the request's wait")
	}
}

// The first cache lookup of a request that waited for an identical request reads that request's stored answer: a hit
// there is the shared answer (and stays so); a miss means the request runs on its own, and its later lookups are its
// own.
//
// conformance: observability-query-flow
func TestJoinedFlightMarksOnlyTheFirstLookup(t *testing.T) {
	for _, tc := range []struct {
		first, then, want string
	}{
		{cacheResultHit, cacheResultHit, cacheResultShared},
		{"miss", cacheResultHit, cacheResultHit},
		{cacheResultHit, "", cacheResultShared},
	} {
		rt := newRequestTelemetry()
		ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
		setJoinedFlight(ctx, true)
		setCacheResult(ctx, tc.first)
		if tc.then != "" {
			setCacheResult(ctx, tc.then)
		}
		if got := cacheResultOf(ctx); got != tc.want {
			t.Fatalf("first %s then %q: %s, want %s", tc.first, tc.then, got, tc.want)
		}
	}
	setJoinedFlight(context.Background(), true) // outside a request: nothing to mark
}
