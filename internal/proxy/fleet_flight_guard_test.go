package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

func guardedFleetProxy(t *testing.T, cfg FleetFlightConfig, token string, ipOnly bool) (http.Handler, *int) {
	t.Helper()
	pc := cache.NewPeerCache(cache.PeerConfig{
		SelfAddr:      "10.0.0.1:3100",
		DiscoveryType: "static",
		StaticPeers:   "10.0.0.2:3100",
		Timeout:       50 * time.Millisecond,
	})
	t.Cleanup(pc.Close)
	p := newTestProxy(t, "http://unused")
	p.peerCache = pc
	p.peerAuthToken = token
	p.peerInsecureIPAllowlist = ipOnly
	p.fleetFlight = newFleetFlight(cfg)
	calls := 0
	return p.fleetFlightMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusOK)
	})), &calls
}

// conformance: peer-cache-fleet-single-flight
func TestFleetFlightMiddlewareMatrix(t *testing.T) {
	const token = "s3cret"
	cases := []struct {
		name      string
		token     string // configured
		ipOnly    bool
		sent      string
		remote    string
		checkOff  bool
		wantCode  int
		wantServe bool
	}{
		{"token ok, source in set", token, false, token, "10.0.0.2:5000", false, 200, true},
		{"token ok, source outside set", token, false, token, "10.0.0.9:5000", false, 403, false},
		{"token ok, source outside set, check off", token, false, token, "10.0.0.9:5000", true, 200, true},
		{"token wrong, source in set", token, false, "nope", "10.0.0.2:5000", false, 401, false},
		{"token missing, source in set", token, false, "", "10.0.0.2:5000", false, 401, false},
		{"token wrong, check off", token, false, "nope", "10.0.0.9:5000", true, 401, false},
		{"allowlist only, source in set", "", true, "", "10.0.0.2:5000", false, 401, false},
		{"allowlist only, source in set, check off", "", true, "", "10.0.0.2:5000", true, 401, false},
		{"allowlist only, source outside set", "", true, "", "10.0.0.9:5000", false, 401, false},
		{"no token, no allowlist", "", false, "", "10.0.0.2:5000", false, 401, false},
		{"token configured and allowlist on, token ok", token, true, token, "10.0.0.2:5000", false, 200, true},
		{"token configured and allowlist on, source outside set", token, true, token, "10.0.0.9:5000", false, 403, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, calls := guardedFleetProxy(t, FleetFlightConfig{SourceCheckOff: tc.checkOff}, tc.token, tc.ipOnly)
			req := httptest.NewRequest(http.MethodGet, fleetFlightPath, nil)
			req.RemoteAddr = tc.remote
			if tc.sent != "" {
				req.Header.Set("X-Peer-Token", tc.sent)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.wantCode {
				t.Fatalf("code = %d, want %d", w.Code, tc.wantCode)
			}
			if (*calls == 1) != tc.wantServe {
				t.Fatalf("handler calls = %d, want served=%v", *calls, tc.wantServe)
			}
		})
	}
}

// conformance: peer-cache-fleet-single-flight
func TestFleetFlightMiddlewareRateLimit(t *testing.T) {
	h, calls := guardedFleetProxy(t, FleetFlightConfig{PeerRate: 5}, "tok", false)
	send := func(remote string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, fleetFlightPath, nil)
		req.RemoteAddr = remote
		req.Header.Set("X-Peer-Token", "tok")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	served, turned := 0, 0
	for i := 0; i < 30; i++ {
		w := send("10.0.0.2:5000")
		switch {
		case w.Code == http.StatusOK:
			served++
		case w.Code == http.StatusNoContent && w.Header().Get(fleetFlightStateHeader) == fleetFlightBusy:
			turned++
		default:
			t.Fatalf("unexpected code %d", w.Code)
		}
	}
	if served < 10 || served > 12 || turned != 30-served || *calls != served {
		t.Fatalf("burst of twice the rate: served=%d turned=%d calls=%d", served, turned, *calls)
	}
}

// conformance: peer-cache-fleet-single-flight
func TestFleetFlightGuardBucketRefillsAndBounds(t *testing.T) {
	g := newFleetFlightGuard(FleetFlightConfig{PeerRate: 2, SourceCheckOff: true})
	now := time.Unix(1000, 0)
	g.now = func() time.Time { return now }
	for i := 0; i < 4; i++ {
		if !g.allow("a") {
			t.Fatalf("burst request %d refused", i)
		}
	}
	if g.allow("a") {
		t.Fatal("request past the burst was allowed")
	}
	if !g.allow("b") {
		t.Fatal("another source shares the first one's budget")
	}
	now = now.Add(time.Second)
	// One second refills the rate (2 requests), no more.
	for i := 0; i < 2; i++ {
		if !g.allow("a") {
			t.Fatalf("request %d after the refill was refused", i)
		}
	}
	if g.allow("a") {
		t.Fatal("one second refilled more than the rate")
	}
	for i := 0; i < fleetFlightMaxSources+50; i++ {
		g.allow(string(rune('A'+i%26)) + time.Duration(i).String())
	}
	if len(g.buckets) > fleetFlightMaxSources+1 {
		t.Fatalf("table grew to %d", len(g.buckets))
	}
	if !g.shouldLog("x") || g.shouldLog("x") {
		t.Fatal("a refusal reason logs once per interval")
	}
	now = now.Add(fleetFlightRefusalLogEvery)
	if !g.shouldLog("x") {
		t.Fatal("a refusal reason logs again after the interval")
	}
}
