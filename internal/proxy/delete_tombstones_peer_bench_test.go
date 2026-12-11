package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkDeleteTombstoneGenerationRecheck: what the once-a-minute re-read of a tenant's stored delete generation
// costs on the request path with the peer cache on (review of 2026-12-10, point 6). A ring of three replicas over
// the real peer cache (static peers, write-through, replication 2), a tenant that never deleted: its generation key
// exists on no replica, so every re-read is a miss. On a replica that does not own the key the miss goes on to the
// owning peer (one HTTP round trip); on the owner it ends locally. The memo-fresh case is every request between
// two re-reads. The local-only read (cache.GetLocal) is what the re-read would cost if it never asked a peer.
func BenchmarkDeleteTombstoneGenerationRecheck(b *testing.B) {
	nodes := newTombstoneRing(b, 3)
	tenant := vlTenant{Account: "200", Project: "0"} // team-b
	key := deleteTombstoneGenKey(tenant)
	// The owner answers its own keys without a peer call (PeerCache.IsOwner).
	var owner, other *tombstoneNode
	for _, n := range nodes {
		if n.pc.IsOwner(key) {
			owner = n
		} else if other == nil {
			other = n
		}
	}
	if owner == nil || other == nil {
		b.Fatalf("owner %v, non-owner %v: the ring did not route the key", owner != nil, other != nil)
	}
	ctxOf := func(n *tombstoneNode) func() {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
		r.Header.Set("X-Scope-OrgID", "team-b")
		ctx := n.p.withRequestScope(r).Context()
		return func() { _ = n.p.deleteScopeForOrg(ctx, "team-b") }
	}
	// expire makes the next scope read re-read the stored generation, as the minute's end does (the memo entry
	// stays, with its peersAsked mark); forget makes the next read a first sight (one peer read).
	expire := func(n *tombstoneNode) func() {
		d := n.p.deleteTombstones
		return func() {
			d.mu.Lock()
			if cur, ok := d.gen[tenant]; ok {
				cur.readAt = 0
				d.gen[tenant] = cur
			}
			d.mu.Unlock()
		}
	}
	forget := func(n *tombstoneNode) func() {
		d := n.p.deleteTombstones
		return func() {
			d.mu.Lock()
			delete(d.gen, tenant)
			d.mu.Unlock()
		}
	}
	peerCalls := func(n *tombstoneNode) func() int64 {
		return func() int64 { return n.pc.PeerMisses.Load() + n.pc.PeerHits.Load() }
	}
	for _, c := range []struct {
		name string
		node *tombstoneNode
	}{{"non-owner", other}, {"owner", owner}} {
		scope, reset, first, calls := ctxOf(c.node), expire(c.node), forget(c.node), peerCalls(c.node)
		b.Run(c.name+"/memo-fresh", func(b *testing.B) {
			b.ReportAllocs()
			scope()
			start := calls()
			for b.Loop() {
				scope()
			}
			b.ReportMetric(float64(calls()-start)/float64(b.N), "peer_calls/op")
		})
		b.Run(c.name+"/recheck", func(b *testing.B) {
			b.ReportAllocs()
			start := calls()
			for b.Loop() {
				reset()
				scope()
			}
			b.ReportMetric(float64(calls()-start)/float64(b.N), "peer_calls/op")
		})
		b.Run(c.name+"/first-sight", func(b *testing.B) {
			// The one peer read per tenant per process.
			b.ReportAllocs()
			start := calls()
			for b.Loop() {
				first()
				scope()
			}
			b.ReportMetric(float64(calls()-start)/float64(b.N), "peer_calls/op")
		})
		b.Run(c.name+"/recheck-local-only", func(b *testing.B) {
			// The same miss answered by memory and disk alone (cache.GetLocal): the re-read without the peer tier.
			b.ReportAllocs()
			start := calls()
			for b.Loop() {
				_, _ = c.node.c.GetLocal(key)
			}
			b.ReportMetric(float64(calls()-start)/float64(b.N), "peer_calls/op")
		})
	}
	// The same re-read with no peer cache at all, as the earlier benchmarks ran.
	b.Run("no-peers/recheck", func(b *testing.B) {
		cfg := Config{BackendURL: "http://vl.example:9428", LogLevel: "error", Cache: cache.New(30*time.Second, 100),
			DeleteAPIEnabled: true, DeleteAPIAuthToken: testDeleteToken, DeleteTombstones: true, DeleteTombstoneSyncInterval: -1,
			TenantMap: map[string]TenantMapping{"team-b": {AccountID: "200", ProjectID: "0"}}}
		p, err := New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = p.Shutdown(b.Context()) })
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
		r.Header.Set("X-Scope-OrgID", "team-b")
		ctx := p.withRequestScope(r).Context()
		d := p.deleteTombstones
		b.ReportAllocs()
		for b.Loop() {
			d.mu.Lock()
			delete(d.gen, tenant)
			d.mu.Unlock()
			_ = p.deleteScopeForOrg(ctx, "team-b")
		}
	})
}
