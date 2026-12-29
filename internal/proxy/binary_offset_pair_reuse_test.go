package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// offsetPairBackend counts lines of three apps whose rates move with time, so a side read at another offset differs.
func offsetPairBackend(t *testing.T, end time.Time) http.Handler {
	var lines []slidingFixtureLine
	for i, at := 0, end.Add(-7*time.Hour); at.Before(end.Add(10 * time.Minute)); i, at = i+1, at.Add(time.Duration(7+i%23)*time.Second) {
		lines = append(lines, slidingFixtureLine{ts: at.UnixNano(), app: []string{"a", "b", "c", "a"}[(i/9+i)%4], msg: "tick"})
	}
	srv, _ := newSlidingFakeVL(t, lines)
	return srv.Config.Handler
}

// Each side of a binary operation whose sides carry different offsets is kept on its own, with its own offset: an exact
// repeat asks VictoriaLogs nothing, a moved window reads the new buckets of each side only, and another query that holds
// one of the sides reads that side's new buckets only. It holds on the replica that did not read them (at replication
// factor 1 through the owner, at 2 on its own copy), and every answer is that of a proxy that keeps nothing (#2177).
//
// conformance: quality/offset-pair-side-cache, loki_api_v1_query_range
func TestOffsetPairSidesAreReused(t *testing.T) {
	const left, right = `sum by (app) (count_over_time({app=~".+"}[5m]))`, `sum by (app) (count_over_time({app=~".+"}[5m] offset 5m))`
	pairs := []string{
		`sort (sum by (app) (rate({app=~".+"}[5m])) / sum by (app) (rate({app=~".+"}[5m] offset 5m)))`,
		`sort_desc (` + left + ` - ` + right + `)`,
		right + ` / sum by (app) (count_over_time({app=~".+"}[5m] offset 10m))`,
	}
	end := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	span, step := 6*time.Hour, 10*time.Second
	for _, rf := range []int{1, 2} {
		t.Run(fmt.Sprintf("replication factor %d", rf), func(t *testing.T) {
			srv, shim := newExtentShim(t, offsetPairBackend(t, end))
			listeners, addrs := make([]net.Listener, 2), make([]string, 2)
			for i := range listeners {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				listeners[i], addrs[i] = l, l.Addr().String()
			}
			proxies, peers := make([]*Proxy, 2), make([]*cache.PeerCache, 2)
			for i, l := range listeners {
				peers[i] = cache.NewPeerCache(cache.PeerConfig{SelfAddr: addrs[i], DiscoveryType: "static", StaticPeers: strings.Join(addrs, ","),
					Timeout: 2 * time.Second, AuthToken: "fleet-token", WriteThrough: true, WriteThroughMinTTL: time.Second, ReplicationFactor: rf})
				t.Cleanup(peers[i].Close)
				c := cache.New(time.Minute, 50000)
				c.SetL3(peers[i])
				t.Cleanup(c.Close)
				p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour,
					PeerCache: peers[i], PeerAuthToken: "fleet-token"})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
				p.storeBackendVersion("v1.50.0", "v1.50.0")
				p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
				p.debugVLCallsHeader = true // the requests go through the routes, where a query's spelling is made canonical
				proxies[i] = p
				mux := http.NewServeMux()
				p.RegisterRoutes(mux)
				server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
				go func() { _ = server.Serve(l) }()
				t.Cleanup(func() { _ = server.Close() })
			}
			freshSrv, _ := newExtentShim(t, offsetPairBackend(t, end))
			fresh := newExtentTestProxy(t, freshSrv.URL, false, 64<<20)
			fresh.debugVLCallsHeader = true
			ask := func(name string, p *Proxy, query string, moved time.Duration) (calls int, buckets int64) {
				t.Helper()
				shim.reset()
				w := extentWindow{end.Add(moved - span), end.Add(moved), step}
				code, body, _ := queryStepsGet(t, p, query, w)
				if code != http.StatusOK {
					t.Fatalf("%s: %d %s", name, code, body)
				}
				_, want, _ := queryStepsGet(t, fresh, query, w)
				if string(body) != string(want) || !strings.Contains(string(want), `"app"`) {
					t.Errorf("%s: %s differs from a fresh read (or holds no data)\n got %.300s\nwant %.300s", name, query, body, want)
				}
				return shim.bucketsRead()
			}
			for _, pair := range pairs {
				_, cold := ask("cold", proxies[0], pair, 0)
				if calls, _ := ask("repeat", proxies[0], pair, 0); calls != 0 {
					t.Errorf("%s: an exact repeat made %d calls", pair, calls)
				}
				calls, buckets := ask("moved", proxies[0], pair, time.Minute)
				t.Logf("%.40s... cold %d buckets; moved a minute %d calls, %d buckets", pair, cold, calls, buckets)
				if calls > 2 || buckets > 2*2*int64(time.Minute/step) {
					t.Errorf("%s: a window moved by a minute made %d calls for %d buckets, want the new buckets of each side", pair, calls, buckets)
				}
			}
			// The side alone, with its own offset, in another query.
			if calls, buckets := ask("side alone", proxies[0], right, 0); buckets > 2*int64(time.Minute/step) {
				t.Errorf("a query holding one side read it again: %d calls, %d buckets", calls, buckets)
			}
			for sent := int64(-1); sent != peers[0].WTPushes.Load(); time.Sleep(200 * time.Millisecond) {
				sent = peers[0].WTPushes.Load() // at factor 1 the first replica may own every key: wait for the pushes to stop
			}
			for _, pair := range pairs {
				calls, buckets := ask("other replica", proxies[1], pair, 2*time.Minute)
				t.Logf("%.40s... moved two minutes, other replica: %d calls, %d buckets", pair, calls, buckets)
				if calls > 2 || buckets > 2*3*int64(time.Minute/step) {
					t.Errorf("%s: the other replica made %d calls for %d buckets, want the new buckets of each side", pair, calls, buckets)
				}
			}
			if outcomes := extentOutcomes(t, proxies[0]); outcomes["partial"]+outcomes["hit"] == 0 {
				t.Errorf("the reuse of the sides is not counted in the extent cache's metric: %v", outcomes)
			}
		})
	}
}
