package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A ring of proxies for the delete tombstone push: each node is one proxy
// with its own VictoriaLogs stand-in, a memory cache and a peer cache over a
// static peer list, serving the Loki API and the peer endpoints on one server.
type tombstoneNode struct {
	srv     *httptest.Server
	handler atomic.Pointer[http.Handler]
	c       *cache.Cache
	pc      *cache.PeerCache
	p       *Proxy
	vl      *tombstoneVL
}

func (n *tombstoneNode) addr() string { return n.srv.Listener.Addr().String() }

// newTombstoneRing starts count servers, then opens a proxy on each with the
// others as peers.
func newTombstoneRing(t testing.TB, count int) []*tombstoneNode {
	t.Helper()
	nodes := make([]*tombstoneNode, count)
	peers := make([]string, count)
	for i := range nodes {
		n := &tombstoneNode{}
		n.handler.Store(ptrHandler(http.NotFoundHandler()))
		n.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			(*n.handler.Load()).ServeHTTP(w, r)
		}))
		n.srv.Start()
		t.Cleanup(n.srv.Close)
		nodes[i], peers[i] = n, n.addr()
	}
	for _, n := range nodes {
		n.open(t, peers)
	}
	return nodes
}

const tombstonePeerToken = "peer-secret"

func (n *tombstoneNode) open(t testing.TB, peers []string) {
	t.Helper()
	n.vl = &tombstoneVL{}
	backend := httptest.NewServer(n.vl)
	t.Cleanup(backend.Close)
	n.c = cache.NewWithMaxBytes(time.Minute, 1000, 8<<20)
	n.pc = cache.NewPeerCache(cache.PeerConfig{
		SelfAddr: n.addr(), DiscoveryType: "static", StaticPeers: strings.Join(peers, ","),
		AuthToken: tombstonePeerToken, WriteThrough: true, ReplicationFactor: 2, Timeout: time.Second,
	})
	n.c.SetL3(n.pc)
	cfg := Config{
		BackendURL: backend.URL, Cache: n.c, LogLevel: "error", DisableLabelsCacheWarm: true,
		PeerCache: n.pc, PeerAuthToken: tombstonePeerToken,
		DeleteAPIEnabled: true, DeleteAPIAuthToken: testDeleteToken, DeleteTombstones: true,
		DeleteTombstoneSyncInterval: -1, // the test syncs by hand
		TenantMap:                   map[string]TenantMapping{"team-a": {AccountID: "100", ProjectID: "1"}, "team-b": {AccountID: "200", ProjectID: "0"}},
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.p = p
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	n.handler.Store(ptrHandler(mux))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = p.Shutdown(ctx)
		n.c.Close()
	})
}

// waitTombstones waits until every node of nodes holds want tombstones, or fails after the deadline.
func waitTombstones(t testing.TB, nodes []*tombstoneNode, want int, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		all := true
		for _, n := range nodes {
			if n.p.deleteTombstones.count() != want {
				all = false
			}
		}
		if all {
			return
		}
		if time.Now().After(deadline) {
			counts := make([]int, len(nodes))
			for i, n := range nodes {
				counts[i] = n.p.deleteTombstones.count()
			}
			t.Fatalf("%s: tombstones per node %v, want %d on every node", what, counts, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A delete request accepted by one replica of the ring hides its rows on every replica within a push: the
// peers hold the tombstone with the original request, their reads of the tenant's rows carry the filter, their
// delete scope is the same (so their cache identities agree), and a cancel through any replica retires it
// everywhere. A replica that joins later, or missed a push, rebuilds the same tombstone from VictoriaLogs'
// task list and retires it from there.
//
// conformance: semantics/delete-hides-rows-at-once, semantics/delete-api-via-victorialogs
func TestDeleteTombstonePeerPushHidesRowsOnEveryReplica(t *testing.T) {
	nodes := newTombstoneRing(t, 3)
	first, second, third := nodes[0], nodes[1], nodes[2]
	const query = `{app="nginx"} |= "error"`
	filter := createTombstoneDelete(t, first.vl, first.addr(), query)
	waitTombstones(t, nodes, 1, "after the create on the first replica")
	for i, n := range nodes {
		active := n.p.deleteTombstones.active(teamA)
		if len(active) != 1 || active[0].TaskID != tombstoneTaskID || active[0].Filter != filter || active[0].Query != query || active[0].Start == 0 || active[0].End == 0 {
			t.Fatalf("node %d: %+v", i, active)
		}
		if s := n.p.deleteTombstones.scope(teamA); s != first.p.deleteTombstones.scope(teamA) || !strings.HasPrefix(s, "del:") {
			t.Fatalf("node %d: scope %q, first %q", i, s, first.p.deleteTombstones.scope(teamA))
		}
	}
	// The second replica's reads carry the filter; another tenant's do not.
	second.vl.taken()
	reads := rowReads(readRows(t, second.vl, second.addr(), "team-a", `{app="nginx"}`))
	if len(reads) == 0 {
		t.Fatal("the second replica made no VictoriaLogs call of rows")
	}
	for _, c := range reads {
		if len(c.extra) != 1 || c.extra[0] != "-("+filter+")" {
			t.Errorf("second replica %s: extra_filters %q", c.path, c.extra)
		}
	}
	for _, c := range rowReads(readRows(t, second.vl, second.addr(), "team-b", `{app="nginx"}`)) {
		if len(c.extra) != 0 {
			t.Errorf("second replica, team-b %s: extra_filters %q, want none", c.path, c.extra)
		}
	}
	// A late replica (started after the push) rebuilds from VictoriaLogs' list, with the same generation and scope.
	late := &tombstoneNode{}
	late.handler.Store(ptrHandler(http.NotFoundHandler()))
	late.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*late.handler.Load()).ServeHTTP(w, r)
	}))
	late.srv.Start()
	t.Cleanup(late.srv.Close)
	late.open(t, []string{first.addr(), second.addr(), third.addr(), late.addr()})
	listed := `[{"task_id":"` + tombstoneTaskID + `","tenant_ids":[{"account_id":100,"project_id":1}],"filter":"` + strings.ReplaceAll(filter, `"`, `\"`) + `","start_time":"2026-11-13T12:00:00Z"}]`
	late.vl.set(listed, 0)
	if err := late.p.syncDeleteTombstones(context.Background()); err != nil {
		t.Fatal(err)
	}
	if active := late.p.deleteTombstones.active(teamA); len(active) != 1 || active[0].Filter != filter || active[0].Query != "" {
		t.Fatalf("late replica after the sync: %+v", active)
	}
	if s := late.p.deleteTombstones.scope(teamA); s != first.p.deleteTombstones.scope(teamA) {
		t.Fatalf("late replica scope %q, first %q", s, first.p.deleteTombstones.scope(teamA))
	}
	// A cancel through the third replica retires the tombstone on every replica of the ring, the late one included.
	third.vl.set(listed, 0)
	row := lokiErrorAnswer{ID: "cancel", Method: http.MethodDelete, Target: "/loki/api/v1/delete?request_id=" + tombstoneTaskID,
		Headers: []string{"X-Scope-OrgID: team-a", "X-Delete-Token: " + testDeleteToken}}
	if got := row.replay(t, third.addr()); got.Status != http.StatusNoContent {
		t.Fatalf("cancel: %s, want 204", summarizeReply(got))
	}
	waitTombstones(t, nodes, 0, "after the cancel on the third replica")
	// The late replica is in nobody's static peer list, so no push reaches it: it follows VictoriaLogs' list on
	// its next sync, as a replica whose peer was down during the push does.
	if n := late.p.deleteTombstones.count(); n != 1 {
		t.Fatalf("late replica after the others' cancel: %d tombstones, want 1 until its sync", n)
	}
	late.vl.set("[]", 0)
	if err := late.p.syncDeleteTombstones(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i, n := range append(nodes, late) {
		if s := n.p.deleteTombstones.scope(teamA); s != first.p.deleteTombstones.scope(teamA) || strings.Count(s, ":") != 1 {
			t.Fatalf("node %d after the cancel: scope %q, first %q (the generation stays)", i, s, first.p.deleteTombstones.scope(teamA))
		}
	}
	second.vl.taken()
	for _, c := range rowReads(readRows(t, second.vl, second.addr(), "team-a", `{app="nginx"}`)) {
		if len(c.extra) != 0 {
			t.Errorf("after the cancel %s: extra_filters %q, want none", c.path, c.extra)
		}
	}
}
