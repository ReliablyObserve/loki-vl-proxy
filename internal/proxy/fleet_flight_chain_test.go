package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// fleetChain is one replica's real handler chain (RegisterRoutes, the mux, WithClientAuth) with the fleet flight
// owner route's inner handlers replaced by a counter, to tell a request the guard let through.
type fleetChain struct {
	p       *Proxy
	h       http.Handler
	reached atomic.Int64
}

func newFleetChain(t *testing.T, peers, token string, resolve bool, mutate func(*Config)) *fleetChain {
	t.Helper()
	return newFleetChainWith(t, peers, token, resolve, nil, mutate)
}

func newFleetChainWith(t *testing.T, peers, token string, resolve bool, lookup func(context.Context, string) ([]string, error), mutate func(*Config)) *fleetChain {
	t.Helper()
	vl := newFleetVL(t)
	pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: "10.0.0.1:3100", DiscoveryType: "static", StaticPeers: peers, AuthToken: token,
		ReplicationFactor: 1, Timeout: 50 * time.Millisecond, ResolvePeerAddrs: resolve, LookupHost: lookup})
	t.Cleanup(pc.Close)
	primary, compat := cache.New(time.Minute, 100), cache.New(time.Minute, 100)
	t.Cleanup(primary.Close)
	t.Cleanup(compat.Close)
	cfg := Config{BackendURL: vl.srv.URL, Cache: primary, CompatCache: compat, LogLevel: "error", PeerCache: pc, PeerAuthToken: token,
		ErrorCache: flightTestErrorCache, FleetFlight: FleetFlightConfig{OwnerTimeout: time.Second}}
	if mutate != nil {
		mutate(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	c := &fleetChain{p: p}
	if p.fleetFlight.on {
		counter := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c.reached.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		p.fleetFlight.handlers = map[string]http.Handler{"query": counter, "query_range": counter}
	}
	c.h = p.WithClientAuth(mux)
	return c
}

const chainDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// do sends a request to the owner route from remote with the token header (none when empty).
func (c *fleetChain) do(method, remote, token string, extra http.Header) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, fleetFlightPath+"?query=%7Ba%3D%22b%22%7D&time=1", nil)
	req.RemoteAddr = remote
	req.Header.Set(fleetFlightRouteHeader, "query")
	req.Header.Set(fleetFlightKeyHeader, chainDigest)
	if token != "" {
		req.Header.Set("X-Peer-Token", token)
	}
	for k, v := range extra {
		req.Header[k] = v
	}
	w := httptest.NewRecorder()
	c.h.ServeHTTP(w, req)
	return w
}

// The key regression guard: a token configured, the IP allowlist opted in, no token sent, the source in the peer
// set is refused (the allowlist never replaces the token on this route), and every refusal has an empty body.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlightChain_RefusalsAreEmptyAndNeverReachTheHandler(t *testing.T) {
	const token = "peer-secret"
	cases := []struct {
		name   string
		token  string // configured
		method string
		remote string
		sent   string
		mutate func(*Config)
		want   int
	}{
		{"token configured, allowlist on, token missing, source in set", token, "GET", "10.0.0.2:5000", "", func(c *Config) { c.PeerInsecureIPAllowlist = true }, 401},
		{"token wrong", token, "GET", "10.0.0.2:5000", "nope", nil, 401},
		{"token of another length", token, "GET", "10.0.0.2:5000", "peer-secret-and-more", nil, 401},
		{"no token configured, allowlist only", "", "GET", "10.0.0.2:5000", "", func(c *Config) { c.PeerInsecureIPAllowlist = true }, 401},
		{"source outside the set", token, "GET", "10.0.0.9:5000", token, nil, 403},
		{"source outside the set, token wrong", token, "GET", "10.0.0.9:5000", "nope", nil, 401},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", tc.token, false, tc.mutate)
			w := c.do(tc.method, tc.remote, tc.sent, nil)
			if w.Code != tc.want {
				t.Fatalf("code = %d, want %d", w.Code, tc.want)
			}
			if w.Body.Len() != 0 {
				t.Fatalf("a refusal has a body: %q", w.Body.String())
			}
			if c.reached.Load() != 0 {
				t.Fatal("the owner's route ran for a refused request")
			}
		})
	}
}

// conformance: peer-cache-fleet-single-flight
func TestFleetFlightChain_GuardedRequestsReachTheHandler(t *testing.T) {
	const token = "peer-secret"
	t.Run("token and source in the set", func(t *testing.T) {
		c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", token, false, nil)
		if w := c.do("GET", "10.0.0.2:5000", token, nil); w.Code != http.StatusNoContent && w.Code != http.StatusOK {
			t.Fatalf("code = %d", w.Code)
		}
		if c.reached.Load() != 1 {
			t.Fatalf("handler runs = %d", c.reached.Load())
		}
	})
	t.Run("IPv6 peer and source", func(t *testing.T) {
		c := newFleetChain(t, "[fd00::1]:3100,[fd00::2]:3100", token, false, nil)
		c.do("GET", "[fd00::2]:5000", token, nil)
		if c.reached.Load() != 1 {
			t.Fatal("an IPv6 peer was refused")
		}
		if w := c.do("GET", "[fd00::9]:5000", token, nil); w.Code != http.StatusForbidden {
			t.Fatalf("another IPv6 source: %d", w.Code)
		}
	})
	t.Run("source check off", func(t *testing.T) {
		c := newFleetChain(t, "10.0.0.1:3100", token, false, func(c *Config) { c.FleetFlight.SourceCheckOff = true })
		c.do("GET", "192.0.2.7:5000", token, nil)
		if c.reached.Load() != 1 {
			t.Fatal("the source check off still refused")
		}
	})
	t.Run("host name peer accepted by its resolved address", func(t *testing.T) {
		lookup := func(_ context.Context, host string) ([]string, error) { // no system resolver in the test
			if host == "proxy-b" {
				return []string{"10.0.0.7"}, nil
			}
			return nil, errors.New("no such host")
		}
		c := newFleetChainWith(t, "10.0.0.1:3100,proxy-b:3100", token, true, lookup, nil)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && !c.p.peerCache.HasPeerSource("10.0.0.7") {
			time.Sleep(10 * time.Millisecond)
		}
		c.do("GET", "10.0.0.7:5000", token, nil)
		if c.reached.Load() != 1 {
			t.Fatal("a peer listed by name was refused at its resolved address")
		}
	})
	t.Run("caller authentication on: the route is exempt and still guarded", func(t *testing.T) {
		cfgAuth := func(c *Config) { c.ClientAuth = newTestClientAuth(t) }
		c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", token, false, cfgAuth)
		if w := c.do("GET", "10.0.0.2:5000", "", nil); w.Code != http.StatusUnauthorized || w.Body.Len() != 0 {
			t.Fatalf("no token: %d %q", w.Code, w.Body.String())
		}
		c.do("GET", "10.0.0.2:5000", token, nil)
		if c.reached.Load() != 1 {
			t.Fatal("caller authentication stopped a peer that holds the token")
		}
	})
}

// A flag-off replica answers the route as unserved with no handler run, HEAD and POST run nothing, and a peer's
// credential headers never reach the owner's route.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlightChain_OffAndMethodsRunNothing(t *testing.T) {
	const token = "peer-secret"
	t.Run("flag off", func(t *testing.T) {
		c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", token, false, func(c *Config) { c.FleetFlight.Disabled = true })
		w := c.do("GET", "10.0.0.2:5000", token, nil)
		if w.Code != http.StatusNoContent || w.Header().Get(fleetFlightStateHeader) != fleetFlightUnserved || c.reached.Load() != 0 {
			t.Fatalf("code %d state %q handler runs %d", w.Code, w.Header().Get(fleetFlightStateHeader), c.reached.Load())
		}
	})
	for _, method := range []string{"HEAD", "POST", "DELETE"} {
		t.Run(method, func(t *testing.T) {
			c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", token, false, nil)
			w := c.do(method, "10.0.0.2:5000", token, nil)
			if w.Code >= 500 || c.reached.Load() != 0 || w.Body.Len() != 0 {
				t.Fatalf("%s: code %d runs %d body %q", method, w.Code, c.reached.Load(), w.Body.String())
			}
		})
	}
	t.Run("credential headers are dropped before the owner's route", func(t *testing.T) {
		c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", token, false, func(c *Config) { c.ForwardHeaders = []string{"X-Api-Key"} })
		var seen http.Header
		c.p.fleetFlight.handlers = map[string]http.Handler{"query": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		})}
		c.do("GET", "10.0.0.2:5000", token, http.Header{"X-Api-Key": {"k"}, "Authorization": {"Bearer x"}, "Cookie": {"a=b"}, "X-Scope-Orgid": {"team-a"}})
		for _, name := range []string{"X-Api-Key", "Authorization", "Cookie", "X-Peer-Token"} {
			if seen.Get(name) != "" {
				t.Errorf("%s reached the owner's route", name)
			}
		}
		if seen.Get("X-Scope-Orgid") != "team-a" {
			t.Error("the tenant header must reach the owner's route")
		}
	})
}

// A full per-source table does not push a real peer into the shared bucket, and an alert burst is bounded by the
// backend budget.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlightChain_TableFullAndJoinersBound(t *testing.T) {
	const token = "peer-secret"
	c := newFleetChain(t, "10.0.0.1:3100,10.0.0.2:3100", token, false, func(c *Config) { c.FleetFlight.PeerRate = 2 })
	g := c.p.fleetFlight.guard
	now := time.Unix(5000, 0)
	g.now = func() time.Time { return now }
	for i := 0; i < fleetFlightMaxSources; i++ {
		g.allow(net.IPv4(10, byte(i>>16), byte(i>>8), byte(i)).String())
	}
	if len(g.buckets) != fleetFlightMaxSources {
		t.Fatalf("table = %d", len(g.buckets))
	}
	now = now.Add(3 * time.Second) // pod churn: the old sources are idle
	for i := 0; i < 4; i++ {
		if w := c.do("GET", "10.0.0.2:5000", token, nil); w.Code == http.StatusNoContent && w.Header().Get(fleetFlightStateHeader) == fleetFlightBusy {
			t.Fatalf("real peer request %d went to the shared bucket", i)
		}
	}
	if _, shared := g.buckets["other"]; shared {
		t.Fatal("the shared bucket was used")
	}
	if len(g.buckets) > fleetFlightMaxSources {
		t.Fatalf("table grew to %d", len(g.buckets))
	}
	for max, want := range map[int]int{0: DefaultFleetFlightMaxJoiners, 1000: DefaultFleetFlightMaxJoiners, 100: 50, 3: 1, 1: 1} {
		if got := cap(newFleetFlight(FleetFlightConfig{MaxConcurrent: max}).joiners); got != want {
			t.Errorf("-max-concurrent %d: joiners %d, want %d", max, got, want)
		}
	}
	// A burst at the bound: the replica's slots are full, so the next peer is turned away at once.
	ff := &c.p.fleetFlight
	for i := 0; i < cap(ff.joiners); i++ {
		ff.joiners <- struct{}{}
	}
	if w := c.do("GET", "10.0.0.2:5000", token, nil); w.Header().Get(fleetFlightStateHeader) != fleetFlightBusy {
		t.Fatalf("a burst past the joiner bound was not turned away: %d %q", w.Code, w.Header().Get(fleetFlightStateHeader))
	}
}

// A long wait is not cut off by the server's write timeout (the write deadline is set per write), and a peer that
// stops reading is let go.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlightServe_WriteDeadlinePerWrite(t *testing.T) {
	t.Run("beats longer than the server write timeout complete", func(t *testing.T) {
		done := make(chan struct{})
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(done)
			fs := &fleetServe{out: w, rc: http.NewResponseController(w), window: 300 * time.Millisecond}
			fs.mu.Lock()
			fs.armLocked(0)
			w.WriteHeader(http.StatusOK)
			fs.flushLocked()
			fs.mu.Unlock()
			for i := 0; i < 12; i++ { // 12 x 100 ms: three times the server's write timeout
				time.Sleep(100 * time.Millisecond)
				fs.mu.Lock()
				fs.writeLocked([]byte{fleetFrameHeartbeat})
				fs.flushLocked()
				if fs.writeErr {
					fs.mu.Unlock()
					return
				}
				fs.mu.Unlock()
			}
			fs.mu.Lock()
			fs.writeLocked([]byte("end"))
			fs.mu.Unlock()
		}))
		srv.Config.WriteTimeout = 400 * time.Millisecond
		srv.Start()
		defer srv.Close()
		resp, err := http.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil || !strings.HasSuffix(string(body), "end") || len(body) != 12+3 {
			t.Fatalf("answer cut off: %d bytes, err %v", len(body), err)
		}
		<-done
	})
	t.Run("a peer that stops reading is released", func(t *testing.T) {
		old := fleetFlightWritePace
		fleetFlightWritePace = 1 << 40
		defer func() { fleetFlightWritePace = old }()
		released := make(chan bool, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fs := &fleetServe{out: w, rc: http.NewResponseController(w), window: 300 * time.Millisecond, cancel: cancel}
			fs.mu.Lock()
			fs.writeLocked(make([]byte, 256<<20)) // far more than the socket buffers hold
			failed := fs.writeErr
			fs.mu.Unlock()
			released <- failed
		}))
		defer srv.Close()
		conn, err := (&net.Dialer{}).Dial("tcp", strings.TrimPrefix(srv.URL, "http://")) // the test server on loopback
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, _ = conn.Write([]byte("GET / HTTP/1.1\r\nHost: x\r\n\r\n")) // and never reads
		select {
		case failed := <-released:
			if !failed {
				t.Fatal("the write completed to a peer that reads nothing")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("a peer that stops reading pins the owner")
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("the owner's work for the stalled peer was not cancelled")
		}
	})
}

// A key slower than the server's write timeout still completes with one VictoriaLogs call for the fleet: the owner
// sets the write deadline before each heartbeat, so the server's timeout never cuts the stream.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_SlowKeyPastTheServerWriteTimeoutReadsOnce(t *testing.T) {
	fleetPeersWriteTimeout = 300 * time.Millisecond
	defer func() { fleetPeersWriteTimeout = 0 }()
	fp := newFleetPeers(t, 2, nil)
	for _, p := range fp.proxies {
		p.fleetFlight.heartbeat = 50 * time.Millisecond
	}
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	asker := 1 - owner
	fp.purge()
	calls := fp.vl.statsCalls("/select/logsql/stats_query")
	release := fp.vl.hold()
	go func() {
		time.Sleep(1200 * time.Millisecond) // four times the write timeout
		release()
	}()
	a := fp.get(t, asker, fleetInstantTarget, "team-a")
	if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
		t.Fatalf("answer: %d %s", a.code, a.body)
	}
	if got := fp.vl.statsCalls("/select/logsql/stats_query") - calls; got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}
	if n := fleetMetric(fp.proxies[asker], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_lost"}`); n != 0 {
		t.Fatalf("owner_lost = %v: the stream was cut", n)
	}
}
