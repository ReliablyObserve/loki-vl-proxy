package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// tombstoneVL is a VictoriaLogs stand-in for the delete task API and the reads
// of rows: it records every call with its extra_filters, answers run_task with
// a task id, lists the tasks it was given and answers reads empty.
type tombstoneVL struct {
	mu     sync.Mutex
	calls  []tombstoneVLCall
	tasks  string // the active_tasks answer
	status int    // a status for every call, 0 for success
}

type tombstoneVLCall struct {
	path, method, filter, taskID, account, project string
	extra                                          []string
}

const tombstoneTaskID = "1794790000000000000"

func (f *tombstoneVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	f.mu.Lock()
	f.calls = append(f.calls, tombstoneVLCall{path: r.URL.Path, method: r.Method, filter: r.FormValue("filter"), taskID: r.FormValue("task_id"),
		account: r.Header.Get("AccountID"), project: r.Header.Get("ProjectID"), extra: append([]string(nil), r.Form["extra_filters"]...)})
	tasks, status := f.tasks, f.status
	f.mu.Unlock()
	if status != 0 {
		http.Error(w, "requests to /delete/* are disabled; pass -delete.enable command-line flag", status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case vlDeleteRunTaskPath:
		_, _ = w.Write([]byte(`{"task_id":"` + tombstoneTaskID + `"}`))
	case vlDeleteActiveTasksPath:
		if tasks == "" {
			tasks = "[]"
		}
		_, _ = w.Write([]byte(tasks))
	case vlDeleteStopTaskPath:
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	case "/select/logsql/query":
		w.Header().Set("Content-Type", "application/stream+json")
	case "/select/logsql/hits":
		_, _ = w.Write([]byte(`{"hits":[]}`))
	case "/select/logsql/stats_query":
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	case "/select/logsql/stats_query_range":
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
	default:
		_, _ = w.Write([]byte(`{}`))
	}
}

func (f *tombstoneVL) taken() []tombstoneVLCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.calls
	f.calls = nil
	return out
}

func (f *tombstoneVL) set(tasks string, status int) {
	f.mu.Lock()
	f.tasks, f.status = tasks, status
	f.mu.Unlock()
}

// rowReads are the recorded calls that read rows of a query (readsRowsOfTenant).
func rowReads(calls []tombstoneVLCall) []tombstoneVLCall {
	var out []tombstoneVLCall
	for _, c := range calls {
		if readsRowsOfTenant(c.path) {
			out = append(out, c)
		}
	}
	return out
}

func newTombstoneProxy(t *testing.T, vl *tombstoneVL, opts ...testProxyOption) (*Proxy, string) {
	t.Helper()
	backend := httptest.NewServer(vl)
	t.Cleanup(backend.Close)
	base := []testProxyOption{withBackendURL(backend.URL), func(c *Config) {
		c.DeleteAPIEnabled = true
		c.DeleteAPIAuthToken = testDeleteToken
		c.DeleteTombstones = true
		c.DeleteTombstoneSyncInterval = -1 // the tests sync by hand
		c.TenantMap = map[string]TenantMapping{"team-a": {AccountID: "100", ProjectID: "1"}, "team-b": {AccountID: "200", ProjectID: "0"}}
	}}
	p := newTestProxyWithOptions(t, append(base, opts...)...)
	mux := http.NewServeMux()
	p.RegisterProxyRoutes(mux)
	front := httptest.NewServer(shippedChain(mux))
	t.Cleanup(front.Close)
	return p, strings.TrimPrefix(front.URL, "http://")
}

var teamA = vlTenant{Account: "100", Project: "1"}

// createTombstoneDelete sends a delete for team-a and returns the filter of the VictoriaLogs task it started.
func createTombstoneDelete(t *testing.T, vl *tombstoneVL, addr, query string) string {
	t.Helper()
	now := time.Now()
	target := "/loki/api/v1/delete?" + url.Values{"query": {query},
		"start": {strconv.FormatInt(now.Add(-2*time.Hour).Unix(), 10)}, "end": {strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)}}.Encode()
	row := lokiErrorAnswer{ID: query, Method: http.MethodPost, Target: target, Headers: []string{"X-Scope-OrgID: team-a", "X-Delete-Token: " + testDeleteToken}}
	got := row.replay(t, addr)
	if got.Status != http.StatusNoContent {
		t.Fatalf("create: %s, want 204", summarizeReply(got))
	}
	var filter string
	for _, c := range vl.taken() {
		if c.path == vlDeleteRunTaskPath {
			filter = c.filter
		}
	}
	if filter == "" {
		t.Fatal("create: no run_task call")
	}
	return filter
}

// readRows sends a query_range of the last hour for org through the proxy and returns VictoriaLogs' calls.
func readRows(t *testing.T, vl *tombstoneVL, addr, org, query string) []tombstoneVLCall {
	t.Helper()
	now := time.Now()
	target := "/loki/api/v1/query_range?" + url.Values{"query": {query}, "limit": {"5"},
		"start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}.Encode()
	row := lokiErrorAnswer{ID: org + " " + query, Method: http.MethodGet, Target: target, Headers: []string{"X-Scope-OrgID: " + org}}
	got := row.replay(t, addr)
	if got.Status != http.StatusOK {
		t.Fatalf("read for %s: %s, want 200", org, summarizeReply(got))
	}
	return vl.taken()
}

// A delete request hides its rows from the tenant's reads at once: every VictoriaLogs read of rows carries the
// task's filter negated in extra_filters, another tenant's reads carry nothing, and the tenant's cache identity
// moves so answers cached before the delete are not read again.
//
// conformance: semantics/delete-hides-rows-at-once, semantics/delete-api-via-victorialogs
func TestDeleteTombstoneHidesRowsAtOnce(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	ctx := orgContext(t, p, "team-a")
	before := p.scopeFingerprint(ctx, "team-a")
	if p.deleteTombstones.scope(teamA) != "" {
		t.Fatalf("scope before any delete %q, want none", p.deleteTombstones.scope(teamA))
	}
	readRows(t, vl, addr, "team-a", `{app="nginx"}`) // warm: no tombstone, no extra filter
	filter := createTombstoneDelete(t, vl, addr, `{app="nginx"} |= "error"`)
	want := "-(" + filter + ")"
	if active := p.deleteTombstones.active(teamA); len(active) != 1 || active[0].TaskID != tombstoneTaskID || active[0].Filter != filter || active[0].Query != `{app="nginx"} |= "error"` {
		t.Fatalf("tombstones after the create: %+v", active)
	}
	reads := rowReads(readRows(t, vl, addr, "team-a", `{app="nginx"}`))
	if len(reads) == 0 {
		t.Fatal("the read made no VictoriaLogs call of rows")
	}
	for _, c := range reads {
		if len(c.extra) != 1 || c.extra[0] != want {
			t.Errorf("%s: extra_filters %q, want [%q]", c.path, c.extra, want)
		}
	}
	for _, c := range rowReads(readRows(t, vl, addr, "team-b", `{app="nginx"}`)) {
		if len(c.extra) != 0 {
			t.Errorf("team-b %s: extra_filters %q, want none", c.path, c.extra)
		}
	}
	during := p.scopeFingerprint(ctx, "team-a")
	if during == before {
		t.Fatal("the tenant's scope fingerprint did not move with the delete")
	}
	if p.scopeFingerprint(orgContext(t, p, "team-b"), "team-b") == during {
		t.Fatal("team-b shares team-a's fingerprint")
	}
	// The task ends: VictoriaLogs no longer lists it. The tombstone is retired, the reads carry nothing, and the
	// fingerprint is a third value, never the one from before the delete.
	vl.set("[]", 0)
	if err := p.syncDeleteTombstones(context.Background()); err != nil {
		t.Fatal(err)
	}
	vl.taken()
	if active := p.deleteTombstones.active(teamA); len(active) != 0 {
		t.Fatalf("tombstones after the task ended: %+v", active)
	}
	for _, c := range rowReads(readRows(t, vl, addr, "team-a", `{app="nginx"}`)) {
		if len(c.extra) != 0 {
			t.Errorf("after the task %s: extra_filters %q, want none", c.path, c.extra)
		}
	}
	after := p.scopeFingerprint(ctx, "team-a")
	if after == before || after == during {
		t.Fatalf("fingerprint after the task %q equals before (%v) or during (%v)", after, after == before, after == during)
	}
}

// orgContext is a request context scoped to org, as a handler sees it.
func orgContext(t *testing.T, p *Proxy, org string) context.Context {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	r.Header.Set("X-Scope-OrgID", org)
	return p.withRequestScope(r).Context()
}

// The sync with VictoriaLogs' task list adds a task this replica does not hold (a peer's delete it missed, a
// restart, a task submitted to VictoriaLogs directly) with the list's filter, ignores a task over several
// tenants, keeps the set when the list cannot be read, and retires what the list no longer has.
func TestDeleteTombstoneSyncFollowsVictoriaLogs(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	const filter = `_time:[2026-11-13T10:51:15Z, 2026-11-13T11:51:15Z] ({app="nginx"})`
	tasks := func(entries ...string) string { return "[" + strings.Join(entries, ",") + "]" }
	one := `{"task_id":"1794790000000000001","tenant_ids":[{"account_id":100,"project_id":1}],"filter":` + strconv.Quote(filter) + `,"start_time":"2026-11-13T12:00:00Z"}`
	two := `{"task_id":"1794790000000000002","tenant_ids":[{"account_id":100,"project_id":1},{"account_id":200,"project_id":0}],"filter":"{app=\"x\"}","start_time":"2026-11-13T12:00:00Z"}`
	vl.set(tasks(one, two), 0)
	if err := p.syncDeleteTombstones(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !p.deleteTombstones.synced.Load() {
		t.Fatal("not marked synced")
	}
	active := p.deleteTombstones.active(teamA)
	if len(active) != 1 || active[0].TaskID != "1794790000000000001" || active[0].Filter != filter || active[0].Query != "" || active[0].Created != time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC).UnixMilli() {
		t.Fatalf("tombstones after the sync: %+v", active)
	}
	if n := p.deleteTombstones.count(); n != 1 {
		t.Fatalf("%d tombstones held, want 1 (the two-tenant task is nobody's)", n)
	}
	vl.taken()
	for _, c := range rowReads(readRows(t, vl, addr, "team-a", `{app="nginx"}`)) {
		if len(c.extra) != 1 || c.extra[0] != "-("+filter+")" {
			t.Errorf("%s: extra_filters %q", c.path, c.extra)
		}
	}
	// The list cannot be read: the set is kept.
	vl.set("", http.StatusServiceUnavailable)
	if err := p.syncDeleteTombstones(context.Background()); err == nil {
		t.Fatal("a refused list synced without error")
	}
	if n := p.deleteTombstones.count(); n != 1 {
		t.Fatalf("%d tombstones after a failed sync, want 1", n)
	}
	// The task ended.
	vl.set("[]", 0)
	if err := p.syncDeleteTombstones(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := p.deleteTombstones.count(); n != 0 {
		t.Fatalf("%d tombstones after the task ended, want 0", n)
	}
	if s := p.deleteTombstones.scope(teamA); !strings.HasPrefix(s, "del:") || strings.Count(s, ":") != 1 {
		t.Fatalf("scope after the task ended %q, want the generation alone", s)
	}
}

// A tombstone a peer pushed is held and retired as a message says; a malformed, expired or foreign message is
// dropped.
func TestDeleteTombstonePeerMessages(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	now := time.Now()
	msg := func(t deleteTombstone) []byte { b, _ := json.Marshal(t); return b }
	live := deleteTombstone{Tenant: teamA, TaskID: "1794790000000000005", Filter: `_time:[2026-11-13T10:51:15Z, 2026-11-13T11:51:15Z] ({app="nginx"})`,
		Query: `{app="nginx"}`, Created: now.UnixMilli(), Expires: now.Add(time.Hour).UnixMilli()}
	p.receiveDeleteTombstone("k", msg(live), 0)
	if active := p.deleteTombstones.active(teamA); len(active) != 1 || active[0].TaskID != live.TaskID {
		t.Fatalf("after a pushed tombstone: %+v", active)
	}
	vl.taken()
	for _, c := range rowReads(readRows(t, vl, addr, "team-a", `{app="nginx"}`)) {
		if len(c.extra) != 1 || c.extra[0] != "-("+live.Filter+")" {
			t.Errorf("%s: extra_filters %q", c.path, c.extra)
		}
	}
	expired := live
	expired.TaskID, expired.Expires = "1794790000000000006", now.Add(-time.Second).UnixMilli()
	p.receiveDeleteTombstone("k", msg(expired), 0)
	noFilter := live
	noFilter.TaskID, noFilter.Filter = "1794790000000000007", ""
	p.receiveDeleteTombstone("k", msg(noFilter), 0)
	p.receiveDeleteTombstone("k", []byte(`{"t":`), 0)
	if n := p.deleteTombstones.count(); n != 1 {
		t.Fatalf("%d tombstones after bad messages, want 1", n)
	}
	p.receiveDeleteTombstone("k", msg(deleteTombstone{Tenant: teamA, TaskID: live.TaskID, Retired: true}), 0)
	if n := p.deleteTombstones.count(); n != 0 {
		t.Fatalf("%d tombstones after the retirement, want 0", n)
	}
}

// A cancel retires the task's tombstone with the task.
func TestDeleteCancelRetiresTombstone(t *testing.T) {
	vl := &tombstoneVL{}
	p, addr := newTombstoneProxy(t, vl)
	createTombstoneDelete(t, vl, addr, `{app="nginx"}`)
	vl.set(`[{"task_id":"`+tombstoneTaskID+`","tenant_ids":[{"account_id":100,"project_id":1}],"filter":"x"}]`, 0)
	row := lokiErrorAnswer{ID: "cancel", Method: http.MethodDelete, Target: "/loki/api/v1/delete?request_id=" + tombstoneTaskID,
		Headers: []string{"X-Scope-OrgID: team-a", "X-Delete-Token: " + testDeleteToken}}
	if got := row.replay(t, addr); got.Status != http.StatusNoContent {
		t.Fatalf("cancel: %s, want 204", summarizeReply(got))
	}
	if n := p.deleteTombstones.count(); n != 0 {
		t.Fatalf("%d tombstones after the cancel, want 0", n)
	}
	if s := p.deleteTombstones.scope(teamA); s == "" {
		t.Fatal("the generation was lost with the cancel")
	}
}

// The set's own rules: a tombstone is new once, the generation is the largest task id seen and never goes back,
// the scope digest follows the active set and expiry drops old tombstones.
func TestDeleteTombstoneSet(t *testing.T) {
	d := newDeleteTombstones(nil, time.Hour)
	t1 := &deleteTombstone{Tenant: teamA, TaskID: "20", Filter: "a"}
	t2 := &deleteTombstone{Tenant: teamA, TaskID: "10", Filter: "b"}
	if !d.add(t1) || d.add(t1) || !d.add(t2) {
		t.Fatal("add: a tombstone is new once")
	}
	if g := d.generation(teamA); g != 20 {
		t.Fatalf("generation %d, want 20", g)
	}
	if f := d.extraFilters(teamA); len(f) != 2 || f[0] != "-(b)" || f[1] != "-(a)" {
		t.Fatalf("extra filters %q, want by task id", f)
	}
	both := d.scope(teamA)
	if !d.retire(teamA, "10") || d.retire(teamA, "10") {
		t.Fatal("retire: once")
	}
	one := d.scope(teamA)
	if !d.retire(teamA, "20") {
		t.Fatal("retire 20")
	}
	none := d.scope(teamA)
	if both == one || one == none || none == both || none != "del:k" || d.generation(teamA) != 20 {
		t.Fatalf("scopes %q %q %q", both, one, none)
	}
	if d.add(&deleteTombstone{Tenant: teamA, TaskID: "5", Filter: "c"}); d.generation(teamA) != 20 {
		t.Fatal("an older task id moved the generation back")
	}
	if d.scope(teamA) == none {
		t.Fatal("an active tombstone left the scope as the generation alone")
	}
	if d.held.Load() != int64(d.count()) || d.count() != 1 {
		t.Fatalf("held %d, count %d, want 1: the fast path of a read of rows reads held", d.held.Load(), d.count())
	}
	if n := d.expire(time.Now().Add(2 * time.Hour)); n != 1 || d.count() != 0 || d.held.Load() != 0 {
		t.Fatalf("expire dropped %d, %d left, held %d", n, d.count(), d.held.Load())
	}
	var nilSet *deleteTombstones
	if nilSet.scope(teamA) != "" || nilSet.extraFilters(teamA) != nil || nilSet.add(t1) || nilSet.retire(teamA, "20") {
		t.Fatal("a nil set does nothing")
	}
}
