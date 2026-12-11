package proxy

import (
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// benchmarkInstantChainWithPeers times an instant metric query (an alert rule's shape) through the whole route chain
// of a replica that has a peer cache, on a response cache hit, or on a miss when miss is set (every cache purged
// before each request, one VictoriaLogs call to a local stub). The ring holds only this replica, so a miss is
// answered locally: the time is what the request path costs a replica that owns the key.
func benchmarkInstantChainWithPeers(b *testing.B, miss bool) {
	b.Helper()
	quietDefaultLog(b)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/select/logsql/stats_query" {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"api"},"value":[1700000000,"7"]}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	defer backend.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	self := l.Addr().String()
	_ = l.Close()
	pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: self, DiscoveryType: "static", StaticPeers: self, AuthToken: "peer-secret", ReplicationFactor: 1})
	defer pc.Close()
	p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(time.Minute, 1000), CompatCache: cache.New(time.Minute, 1000), LogLevel: "error",
		PeerCache: pc, PeerAuthToken: "peer-secret"})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(b.Context()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?query=sum%20by%20%28app%29%20%28count_over_time%28%7Bapp%3D%22api%22%7D%5B5m%5D%29%29&time=1700000000", nil)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req) // fill the cache
	if rec.Code != http.StatusOK {
		b.Fatalf("%d %s", rec.Code, rec.Body)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if miss {
			b.StopTimer()
			p.purgeLocalCaches()
			b.StartTimer()
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("%d %s", rec.Code, rec.Body)
		}
	}
}

func BenchmarkRequestChain_Instant_Hit_Peers(b *testing.B)  { benchmarkInstantChainWithPeers(b, false) }
func BenchmarkRequestChain_Instant_Miss_Peers(b *testing.B) { benchmarkInstantChainWithPeers(b, true) }

// quietDefaultLog sends the default logger's lines (the peer cache's) nowhere while b runs, so they do not split the
// benchmark's result lines.
func quietDefaultLog(b *testing.B) {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	b.Cleanup(func() { slog.SetDefault(prev) })
}
