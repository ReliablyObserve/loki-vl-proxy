package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The scope memo is built and stored under the write lock add clears it under, so a scope read while an add runs
// is never written back over the cleared memo: after every add, scope() is the scope of the new set, however many
// readers were in flight.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneScopeTracksConcurrentAdds(t *testing.T) {
	d := newDeleteTombstones(nil, time.Hour)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for i := 0; i < 8; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					d.scope(teamA)
				}
			}
		}()
	}
	fresh := func() string {
		// The scope of the set as it is now: cleared memo, built again.
		d.mu.Lock()
		delete(d.scopes, teamA)
		d.mu.Unlock()
		return d.scope(teamA)
	}
	last := d.scope(teamA)
	for i := 1; i <= 200; i++ {
		d.add(&deleteTombstone{Tenant: teamA, TaskID: strconv.Itoa(1000 + i), Filter: "f"})
		got := d.scope(teamA)
		if got == last {
			t.Fatalf("add %d: scope %q unchanged after the add", i, got)
		}
		if want := fresh(); got != want {
			t.Fatalf("add %d: scope %q, the set's scope is %q", i, got, want)
		}
		last = got
	}
	close(stop)
	readers.Wait()
}

// A filter a peer pushes is held only when it reads as a LogsQL filter, and after the reserved-field-case guard:
// an unbalanced or malformed text, or one with a pipe, is refused, and so is a filter on _TIME, which the
// reserved-field-case guard would turn into pipes.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstonePeerFilterChecked(t *testing.T) {
	vl := &tombstoneVL{}
	p, _ := newTombstoneProxy(t, vl)
	now := time.Now()
	push := func(id, filter string) {
		b, _ := json.Marshal(deleteTombstone{Tenant: teamA, TaskID: id, Filter: filter, Created: now.UnixMilli(), Expires: now.Add(time.Hour).UnixMilli()})
		p.receiveDeleteTombstone("k", b, 0)
	}
	for i, bad := range []string{`({app="nginx"}`, `{app="nginx"}) OR (`, `{app="nginx"} | stats count()`, `"`, `{app="nginx"} -(`} {
		push("179479000000000000"+strconv.Itoa(i), bad)
	}
	if n := p.deleteTombstones.count(); n != 0 {
		t.Fatalf("%d tombstones held from filters that do not read as a LogsQL filter, want 0", n)
	}
	push("1794790000000000009", `_time:[2026-11-13T10:51:15Z, 2026-11-13T11:51:15Z] {app="nginx"} error`)
	if active := p.deleteTombstones.active(teamA); len(active) != 1 {
		t.Fatalf("a well-formed filter was not held: %+v", active)
	}
	p.deleteTombstones.retire(teamA, "1794790000000000009")
	// The reserved-field-case guard moves a filter on _TIME into pipes, which is no filter: VictoriaLogs refuses pipes
	// in extra_filters (and in a delete task's filter, so no replica's own delete holds such a task), and the
	// tombstone would fail every read of the tenant. It is refused.
	push("1794790000000000010", `{app="nginx"} _TIME:5m`)
	if active := p.deleteTombstones.active(teamA); len(active) != 0 {
		t.Fatalf("a filter the guard turns into pipes was held: %+v", active)
	}
}

// A retirement wins over a late add: a push of a cancelled task's tombstone that arrives after the retirement is
// refused for deleteTombstoneRetiredFor, and the memory of retired ids expires with the tombstones.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneRetirementWinsOverLateAdd(t *testing.T) {
	d := newDeleteTombstones(nil, time.Hour)
	tomb := func() *deleteTombstone {
		return &deleteTombstone{Tenant: teamA, TaskID: "1794790000000000020", Filter: "f"}
	}
	if !d.add(tomb()) || !d.retire(teamA, "1794790000000000020") {
		t.Fatal("add and retire")
	}
	if d.add(tomb()) || d.count() != 0 {
		t.Fatal("a late add brought a retired task back")
	}
	if d.add(&deleteTombstone{Tenant: teamA, TaskID: "1794790000000000021", Filter: "g"}) != true {
		t.Fatal("another task is still added")
	}
	d.expire(cache.Now().Add(deleteTombstoneRetiredFor + time.Hour + time.Second))
	if len(d.retired) != 0 {
		t.Fatalf("retired ids kept past their time: %v", d.retired)
	}
	if !d.add(tomb()) {
		t.Fatal("after the memory expired, the task (listed again by VictoriaLogs, say) is added")
	}
}

// A sync judges only the tombstones held before it read VictoriaLogs' task list: a delete through this replica (or
// a peer's push) that lands while the list is being read is not retired by a list that could not hold it yet, and a
// task the list holds is added again over a retirement older than the read (it runs, so its rows stay hidden),
// while a retirement after the read (a cancel during it) still wins. Without this, such a sync retired the fresh
// task and the retirement kept it out for an hour: the creating replica showed the rows the task was deleting and
// cached them under the tenant's after-the-delete identity, which every replica reads once the task ends.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneSyncKeepsTasksHeldDuringTheListRead(t *testing.T) {
	const id = "1794790000000000060"
	var listed []vlDeleteTask
	if err := json.Unmarshal([]byte(`[{"task_id":"`+id+`","tenant_ids":[{"account_id":100,"project_id":1}],"filter":"f"}]`), &listed); err != nil {
		t.Fatal(err)
	}

	t.Run("held during the read", func(t *testing.T) {
		d := newDeleteTombstones(nil, time.Hour)
		readAt := cache.Now().Add(-time.Millisecond) // the list was read just before the delete handler held the task
		if !d.add(&deleteTombstone{Tenant: teamA, TaskID: id, Filter: "f"}) {
			t.Fatal("add")
		}
		if n := d.retireUnlisted(nil, readAt); n != 0 || d.count() != 1 {
			t.Fatalf("a list read before the task retired it (%d retired, %d held)", n, d.count())
		}
		if n := d.retireUnlisted(nil, cache.Now().Add(time.Millisecond)); n != 1 || d.count() != 0 {
			t.Fatalf("a list read after the task, without it, kept it (%d retired, %d held)", n, d.count())
		}
	})
	t.Run("listed after a retirement", func(t *testing.T) {
		d := newDeleteTombstones(nil, time.Hour)
		if !d.add(&deleteTombstone{Tenant: teamA, TaskID: id, Filter: "f"}) || !d.retire(teamA, id) {
			t.Fatal("add and retire")
		}
		readAt := cache.Now().Add(time.Second)
		if !d.addListed(&deleteTombstone{Tenant: teamA, TaskID: id, Filter: "f"}, readAt.UnixMilli()) || d.count() != 1 {
			t.Fatal("a task listed after its retirement stayed out")
		}
		if n := d.retireUnlisted(listed, readAt); n != 0 || d.count() != 1 {
			t.Fatalf("the listed task was retired (%d)", n)
		}
	})
	t.Run("retired after the read", func(t *testing.T) {
		d := newDeleteTombstones(nil, time.Hour)
		readAt := cache.Now().Add(-time.Second).UnixMilli()
		if !d.add(&deleteTombstone{Tenant: teamA, TaskID: id, Filter: "f"}) || !d.retire(teamA, id) {
			t.Fatal("add and retire")
		}
		if d.addListed(&deleteTombstone{Tenant: teamA, TaskID: id, Filter: "f"}, readAt) || d.count() != 0 {
			t.Fatal("a list read before a cancel brought the cancelled task back")
		}
	})
}

// The per-tenant generation memo stays bounded: a client that resolves to a new VictoriaLogs tenant on every
// request (numeric tenant passthrough) fills it with generation-0 entries, which are dropped past the bound.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneGenerationMemoBounded(t *testing.T) {
	d := newDeleteTombstones(nil, time.Hour)
	if !d.add(&deleteTombstone{Tenant: teamA, TaskID: "1794790000000000030", Filter: "f"}) {
		t.Fatal("add")
	}
	for i := 0; i < 3*deleteTombstoneGenMemoMax; i++ {
		d.generation(vlTenant{Account: strconv.Itoa(i), Project: "0"})
	}
	d.mu.RLock()
	n, kept := len(d.gen), d.gen[teamA].gen
	d.mu.RUnlock()
	if n > deleteTombstoneGenMemoMax {
		t.Fatalf("%d generation memo entries, bound %d", n, deleteTombstoneGenMemoMax)
	}
	if kept == 0 || d.scope(teamA) == "" {
		t.Fatal("the tenant with a delete was dropped from the memo")
	}
}

// Loki applies its delete requests to query, query_range and tail, and to detected fields and detected field values,
// which it reads through its log select; index volume and volume_range, index stats, patterns and detected labels it
// answers from its index, the ingesters' label sets and the pattern ingester. The tombstones ride the first two groups
// (the listings too for the second) and none of the third.
//
// conformance: semantics/delete-hides-rows-at-once, loki_api_v1_index_volume, loki_api_v1_index_stats
func TestDeleteTombstoneRidesTheRoutesLokiFilters(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	filter := createTombstoneDelete(t, vl, addr, `{app="nginx"} |= "error"`)
	want := "-(" + filter + ")"
	vl.taken()
	get := func(path string, params url.Values) {
		t.Helper()
		target := "http://" + addr + path + "?" + params.Encode()
		req, _ := http.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("X-Scope-OrgID", "team-a")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d %s", path, resp.StatusCode, body)
		}
	}
	now := time.Now()
	window := url.Values{"query": {`{app="nginx"}`}, "start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
	for _, path := range []string{"/loki/api/v1/query_range", "/loki/api/v1/query"} {
		params := cloneURLValues(window)
		if path == "/loki/api/v1/query" { // an instant metric: its stats read is a read of rows too
			params = url.Values{"query": {`count_over_time({app="nginx"}[5m])`}, "time": {strconv.FormatInt(now.UnixNano(), 10)}}
		}
		get(path, params)
		reads := rowReads(vl.taken())
		if len(reads) == 0 {
			t.Fatalf("%s: no VictoriaLogs read of rows", path)
		}
		for _, c := range reads {
			if len(c.extra) != 1 || c.extra[0] != want {
				t.Errorf("%s %s: extra_filters %q, want [%q]", path, c.path, c.extra, want)
			}
		}
	}
	// Loki reads detected fields and detected field values through its log select: the row scans and the field
	// and stream listings carry the tombstones.
	for _, path := range []string{"/loki/api/v1/detected_fields", "/loki/api/v1/detected_field/level/values"} {
		get(path, cloneURLValues(window))
		calls := vl.taken()
		covered := 0
		for _, c := range calls {
			if !readsRowsOfTenant(c.path) && !listsFieldsOfTenant(c.path) {
				continue
			}
			covered++
			if len(c.extra) != 1 || c.extra[0] != want {
				t.Errorf("%s %s: extra_filters %q, want [%q]", path, c.path, c.extra, want)
			}
		}
		if covered == 0 {
			t.Fatalf("%s: no VictoriaLogs read of rows or listing of fields", path)
		}
	}
	// Loki answers these from its index, the ingesters' label sets and its pattern ingester, with no delete request
	// loaded.
	for _, path := range []string{"/loki/api/v1/index/volume", "/loki/api/v1/index/volume_range", "/loki/api/v1/index/stats", "/loki/api/v1/patterns", "/loki/api/v1/detected_labels",
		"/loki/api/v1/series", "/loki/api/v1/labels", "/loki/api/v1/label/app/values"} {
		params := cloneURLValues(window)
		switch path {
		case "/loki/api/v1/index/volume_range":
			params.Set("step", "60")
		case "/loki/api/v1/series":
			params.Del("query")
			params.Set("match[]", `{app="nginx"}`)
		}
		get(path, params)
		calls := vl.taken()
		if len(calls) == 0 {
			t.Fatalf("%s: no VictoriaLogs call", path)
		}
		for _, c := range calls {
			if len(c.extra) != 0 {
				t.Errorf("%s %s: extra_filters %q, want none (Loki answers this route without its delete requests)", path, c.path, c.extra)
			}
		}
	}
	// A context with no marker (a background re-read) carries them.
	ctx := orgContext(t, p, "team-a")
	if got := p.withDeleteTombstoneParams(ctx, "/select/logsql/query", url.Values{"query": {"*"}})["extra_filters"]; len(got) != 1 || got[0] != want {
		t.Errorf("an unmarked context: extra_filters %q, want [%q]", got, want)
	}
}

// Any number of delete requests is accepted by default, as Loki accepts them. An operator's
// -max-delete-tasks-per-tenant refuses a delete request through the proxy that would take the tenant past it with
// the limit resolver's 400 and starts no task; tasks VictoriaLogs lists or peers push are held whatever their
// number, and a raised bound admits the request.
//
// conformance: semantics/delete-hides-rows-at-once, loki_api_v1_delete
func TestDeleteCreateHeldToTasksPerTenant(t *testing.T) {
	now := time.Now()
	create := func(t *testing.T, vl *tombstoneVL, addr string) lokiErrorReply {
		t.Helper()
		target := "/loki/api/v1/delete?" + url.Values{"query": {`{app="nginx"} |= "late"`},
			"start": {strconv.FormatInt(now.Add(-2*time.Hour).Unix(), 10)}, "end": {strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)}}.Encode()
		row := lokiErrorAnswer{ID: "held", Method: http.MethodPost, Target: target, Headers: []string{"X-Scope-OrgID: team-a", "X-Delete-Token: " + testDeleteToken}}
		return row.replay(t, addr)
	}
	pushTwo := func(p *Proxy) {
		for i, id := range []string{"1794790000000000040", "1794790000000000041"} {
			b, _ := json.Marshal(deleteTombstone{Tenant: teamA, TaskID: id, Filter: `{app="nginx"} "t` + strconv.Itoa(i) + `"`, Created: now.UnixMilli(), Expires: now.Add(time.Hour).UnixMilli()})
			p.receiveDeleteTombstone("k", b, 0)
		}
	}
	t.Run("default is no bound, as Loki", func(t *testing.T) {
		vl := &tombstoneVL{}
		p, addr := newTombstoneProxy(t, vl)
		pushTwo(p)
		vl.taken()
		if got := create(t, vl, addr); got.Status != http.StatusNoContent {
			t.Fatalf("a third task with no bound set: %s, want Loki's 204", summarizeReply(got))
		}
		if n := p.deleteTombstones.count(); n != 3 {
			t.Fatalf("%d tombstones after the create, want 3", n)
		}
	})
	t.Run("operator bound", func(t *testing.T) {
		vl := &tombstoneVL{}
		p, addr := newTombstoneProxy(t, vl, func(c *Config) { c.ExecutionLimits.MaxDeleteTasksPerTenant = 2 })
		pushTwo(p) // two tasks the fleet already runs: held, the bound is not on them
		if n := p.deleteTombstones.count(); n != 2 {
			t.Fatalf("%d tombstones held from peers, want 2", n)
		}
		vl.taken()
		got := create(t, vl, addr)
		if got.Status != http.StatusBadRequest || !strings.Contains(got.Body, "limit reached while evaluating the query") {
			t.Fatalf("a third task: %s, want Loki's 400 limit text", summarizeReply(got))
		}
		for _, c := range vl.taken() {
			if c.path == vlDeleteRunTaskPath {
				t.Fatal("a refused delete started a task")
			}
		}
		if n := p.deleteTombstones.count(); n != 2 {
			t.Fatalf("%d tombstones after the refusal, want 2", n)
		}
	})
	t.Run("raised", func(t *testing.T) {
		vl := &tombstoneVL{}
		p, addr := newTombstoneProxy(t, vl, func(c *Config) { c.ExecutionLimits.MaxDeleteTasksPerTenant = 3 })
		pushTwo(p)
		vl.taken()
		if got := create(t, vl, addr); got.Status != http.StatusNoContent {
			t.Fatalf("a third task under a bound of 3: %s, want 204", summarizeReply(got))
		}
		if n := p.deleteTombstones.count(); n != 3 {
			t.Fatalf("%d tombstones after the create, want 3", n)
		}
	})
}

// The stored generation is asked of the peers once per tenant per process; the minute's re-reads after that stay in
// this replica's memory and disk, so the request path never waits on a peer for it. A generation written by another
// replica is still found by the first read.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneGenerationReadAsksPeersOnce(t *testing.T) {
	nodes := newTombstoneRing(t, 3)
	a, b := nodes[0], nodes[1]
	tenantB := vlTenant{Account: "200", Project: "0"}
	peerCalls := func(n *tombstoneNode) int64 { return n.pc.PeerHits.Load() + n.pc.PeerMisses.Load() }
	expire := func(n *tombstoneNode) {
		d := n.p.deleteTombstones
		d.mu.Lock()
		if cur, ok := d.gen[tenantB]; ok {
			cur.readAt = 0
			d.gen[tenantB] = cur
		}
		d.mu.Unlock()
	}
	// A tenant with no delete known anywhere: one peer lookup on first sight, none on the minutes after.
	before := peerCalls(b)
	if g := b.p.deleteTombstones.generation(tenantB); g != 0 {
		t.Fatalf("generation %d, want 0", g)
	}
	if got := peerCalls(b) - before; got != 1 {
		t.Fatalf("first sight: %d peer calls, want 1", got)
	}
	for i := 0; i < 3; i++ {
		expire(b)
		if g := b.p.deleteTombstones.generation(tenantB); g != 0 {
			t.Fatalf("generation %d, want 0", g)
		}
	}
	if got := peerCalls(b) - before; got != 1 {
		t.Fatalf("three minute re-reads: %d peer calls in all, want the first sight's 1", got)
	}
	// A generation another replica wrote (write-through to the key's owner) is found by a replica that sees the
	// tenant for the first time, through its one peer read, and kept on the minutes after without a peer.
	a.p.deleteTombstones.add(&deleteTombstone{Tenant: tenantB, TaskID: "1794790000000000050", Filter: `{app="nginx"} "late"`})
	var fresh, owner *tombstoneNode
	for _, n := range nodes {
		if n.pc.IsOwner(deleteTombstoneGenKey(tenantB)) {
			owner = n
		}
	}
	for _, n := range nodes[1:] {
		n.p.deleteTombstones.mu.Lock()
		delete(n.p.deleteTombstones.gen, tenantB) // as a fresh process: no memo
		n.p.deleteTombstones.mu.Unlock()
		if n != owner {
			fresh = n
		}
	}
	if fresh == nil || owner == nil {
		t.Skip("the ring did not leave a non-owner to read from")
	}
	// The write-through to the key's owner runs in the background; the fresh read comes after it landed.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := owner.c.GetLocal(deleteTombstoneGenKey(tenantB)); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the generation did not reach the key's owner")
		}
		time.Sleep(10 * time.Millisecond)
	}
	before = peerCalls(fresh)
	if g := fresh.p.deleteTombstones.generation(tenantB); g != 1794790000000000050 {
		t.Fatalf("a fresh replica read generation %d, want the one the first replica wrote", g)
	}
	// At replication 2 the write-through may have placed the key on this replica as the owner's backup, in which
	// case the first sight is answered from its own memory; otherwise it is the one peer read.
	first := peerCalls(fresh) - before
	if first > 1 {
		t.Fatalf("fresh replica's first sight: %d peer calls, want at most 1", first)
	}
	expire(fresh)
	if g := fresh.p.deleteTombstones.generation(tenantB); g != 1794790000000000050 || peerCalls(fresh)-before != first {
		t.Fatalf("the minute after: generation %d, %d peer calls in all, want the generation kept and no call after the first sight's %d", g, peerCalls(fresh)-before, first)
	}
}

// The creating replica pushes its tombstone again on each sync round while the task runs: a peer that refused the
// first push holds the task after the next round, without reading VictoriaLogs' list; replicas that hold it already
// keep one copy; a retired task is not pushed again.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneCreatorPushesAgainEachSyncRound(t *testing.T) {
	nodes := newTombstoneRing(t, 3)
	first, second, third := nodes[0], nodes[1], nodes[2]
	// The third replica answers the first push without acting on it (a push lost on the way, as a crash between
	// receipt and hold loses it; a peer that refuses outright is skipped by the breaker until its cooldown, and the
	// next round's push after that lands the same way).
	live := third.handler.Load()
	third.handler.Store(ptrHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })))
	createTombstoneDelete(t, first.vl, first.addr(), `{app="nginx"} |= "error"`)
	waitTombstones(t, []*tombstoneNode{first, second}, 1, "after the create, on the replicas that were up")
	if n := third.p.deleteTombstones.count(); n != 0 {
		t.Fatalf("the replica that lost the push holds %d tombstones", n)
	}
	if own := first.p.deleteTombstones.createdHere(); len(own) != 1 || own[0].TaskID != tombstoneTaskID {
		t.Fatalf("the creator's own tombstones: %+v", own)
	}
	if own := second.p.deleteTombstones.createdHere(); len(own) != 0 {
		t.Fatalf("a receiver counts a pushed tombstone as its own: %+v", own)
	}
	third.handler.Store(live)
	// The creator's next sync round (the list still names the task) pushes it again; the third replica's own list
	// stays empty, so only the push can bring it the task.
	third.vl.set("[]", 0)
	listed := `[{"task_id":"` + tombstoneTaskID + `","tenant_ids":[{"account_id":100,"project_id":1}],"filter":"x","start_time":"2026-11-13T12:00:00Z"}]`
	first.vl.set(listed, 0)
	deadline := time.Now().Add(5 * time.Second)
	for third.p.deleteTombstones.count() == 0 {
		if err := first.p.syncDeleteTombstones(context.Background()); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("the repeated push did not reach the replica that lost the first one")
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitTombstones(t, nodes, 1, "after the repeated push")
	// Once the task is gone from the list the creator retires it and pushes nothing more.
	first.vl.set("[]", 0)
	if err := first.p.syncDeleteTombstones(context.Background()); err != nil {
		t.Fatal(err)
	}
	if own := first.p.deleteTombstones.createdHere(); len(own) != 0 {
		t.Fatalf("a retired task is still pushed again: %+v", own)
	}
}

// A request without X-Scope-OrgID reads the default tenant, so a delete of that tenant (sent without the header,
// or for an org the routing serves as the default tenant) hides its rows from header-less reads at once and moves
// their cache identity: answers cached before the delete are not read again. The identity of a header-less
// request without any delete known is the routing namespace, as before.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneHidesRowsFromHeaderlessReads(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	ctx := orgContext(t, p, "")
	namespace := p.routingForContext(ctx).namespace
	if namespace == "" {
		namespace = p.buildRoutingNamespace(p.routingForContext(ctx))
	}
	if before := p.scopeFingerprint(ctx, ""); before != namespace {
		t.Fatalf("header-less fingerprint before any delete %q, want the namespace %q", before, namespace)
	}
	for _, c := range rowReads(readRows(t, vl, addr, "", `{app="nginx"}`)) {
		if len(c.extra) != 0 {
			t.Fatalf("%s before the delete: extra_filters %q, want none", c.path, c.extra)
		}
	}
	now := time.Now()
	target := "/loki/api/v1/delete?" + url.Values{"query": {`{app="nginx"} |= "error"`},
		"start": {strconv.FormatInt(now.Add(-2*time.Hour).Unix(), 10)}, "end": {strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)}}.Encode()
	got := (&lokiErrorAnswer{ID: "headerless delete", Method: http.MethodPost, Target: target, Headers: []string{"X-Delete-Token: " + testDeleteToken}}).replay(t, addr)
	if got.Status != http.StatusNoContent {
		t.Fatalf("header-less create: %s, want 204", summarizeReply(got))
	}
	var filter string
	for _, c := range vl.taken() {
		if c.path == vlDeleteRunTaskPath {
			filter = c.filter
		}
	}
	if filter == "" {
		t.Fatal("header-less create: no run_task call")
	}
	defaultTenant := vlTenant{Account: "0", Project: "0"}
	if active := p.deleteTombstones.active(defaultTenant); len(active) != 1 || active[0].Filter != filter {
		t.Fatalf("tombstones of the default tenant after the create: %+v", active)
	}
	reads := rowReads(readRows(t, vl, addr, "", `{app="nginx"}`))
	if len(reads) == 0 {
		t.Fatal("the header-less read made no VictoriaLogs call of rows")
	}
	for _, c := range reads {
		if len(c.extra) != 1 || c.extra[0] != "-("+filter+")" {
			t.Errorf("header-less %s: extra_filters %q, want [%q]", c.path, c.extra, "-("+filter+")")
		}
	}
	for _, c := range rowReads(readRows(t, vl, addr, "team-a", `{app="nginx"}`)) {
		if len(c.extra) != 0 {
			t.Errorf("team-a %s: extra_filters %q, want none", c.path, c.extra)
		}
	}
	if during := p.scopeFingerprint(ctx, ""); during == namespace {
		t.Fatal("the header-less cache identity did not move with the delete of the default tenant")
	}
}

// A multi-tenant request's merged answer holds the rows of every member, so its cache identity moves with a delete of
// any member, and a tombstone whose task id carries no generation moves the identity too. Without this, the merged
// `team-a|team-b` answer cached before a delete of team-a was served again while the task ran.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneMovesMultiTenantIdentities(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	mtKey := func() string {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22nginx%22%7D&start=1&end=2", nil)
		r.Header.Set("X-Scope-OrgID", "team-a|team-b")
		key, ok := p.multiTenantCacheKey(p.withRequestScope(r), "query_range")
		if !ok {
			t.Fatal("the merged query_range answer is not cacheable")
		}
		return key
	}
	merged := func() string { return p.scopeFingerprint(orgContext(t, p, "team-a|team-b"), "team-a|team-b") }
	beforeKey, beforeScope := mtKey(), merged()
	teamB := p.scopeFingerprint(orgContext(t, p, "team-b"), "team-b")
	if p.deleteScopeForOrg(context.Background(), "team-a|team-b") != "" {
		t.Fatal("a multi-tenant org with no delete known carries a delete scope")
	}
	createTombstoneDelete(t, vl, addr, `{app="nginx"} |= "error"`)
	if merged() == beforeScope || mtKey() == beforeKey {
		t.Fatal("the merged answer's identity did not move with a delete of one member")
	}
	if p.scopeFingerprint(orgContext(t, p, "team-b"), "team-b") != teamB {
		t.Fatal("team-b's own identity moved with team-a's delete")
	}

	d := newDeleteTombstones(nil, time.Hour)
	if !d.add(&deleteTombstone{Tenant: teamA, TaskID: "task-without-stamp", Filter: "f"}) {
		t.Fatal("add")
	}
	if d.generation(teamA) != 0 || d.scope(teamA) == "" {
		t.Fatalf("a tombstone without a generation left the scope empty (generation %d)", d.generation(teamA))
	}
}
