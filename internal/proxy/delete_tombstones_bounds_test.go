package proxy

import (
	"encoding/json"
	"io"
	"net/http"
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
// an unbalanced or malformed text, or one with a pipe, is refused; a filter on _TIME is rewritten as the delete
// handler's own would be.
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
	push("1794790000000000010", `{app="nginx"} _TIME:5m`)
	active := p.deleteTombstones.active(teamA)
	if len(active) != 1 || active[0].Filter == `{app="nginx"} _TIME:5m` || !tombstoneFilterHas(active[0].Filter, "copy", "__lxrf_TIME") {
		t.Fatalf("a filter on _TIME was not guarded: %+v", active)
	}
}

func tombstoneFilterHas(s string, parts ...string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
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

// Loki applies its delete requests to query, query_range and tail; index volume and volume_range, index stats and
// patterns it answers from its index and pattern ingester. The tombstones ride the reads of the first group only.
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
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr+path+"?"+params.Encode(), nil)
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
	for _, path := range []string{"/loki/api/v1/index/volume", "/loki/api/v1/index/volume_range", "/loki/api/v1/index/stats", "/loki/api/v1/patterns"} {
		params := cloneURLValues(window)
		if path == "/loki/api/v1/index/volume_range" {
			params.Set("step", "60")
		}
		get(path, params)
		reads := rowReads(vl.taken())
		if len(reads) == 0 {
			t.Fatalf("%s: no VictoriaLogs read of rows", path)
		}
		for _, c := range reads {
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

// A delete request through the proxy that would take the tenant past -max-delete-tasks-per-tenant running tasks
// answers the limit resolver's 400 and starts no task; tasks VictoriaLogs lists or peers push are held whatever
// their number, and a raised bound admits the request.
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
	t.Run("default", func(t *testing.T) {
		vl := &tombstoneVL{}
		p, addr := newTombstoneProxy(t, vl)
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
