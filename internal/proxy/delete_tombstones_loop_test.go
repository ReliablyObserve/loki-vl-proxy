package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// The sync loop reads VictoriaLogs' task list once at start and then on its interval, holds what the list holds,
// starts once however often it is asked, stops with the proxy, and readiness waits for its first read only while
// tombstones are on and the read has not happened yet.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneSyncLoopAndReadiness(t *testing.T) {
	vl := &tombstoneVL{}
	vl.set(`[{"task_id":"1794790000000000070","tenant_ids":[{"account_id":100,"project_id":1}],"filter":"{app=\"nginx\"} error"}]`, 0)
	p, _ := newTombstoneProxy(t, vl, func(c *Config) { c.DeleteTombstoneSyncInterval = time.Second })
	if !p.deleteTombstonesWarming() {
		t.Fatal("readiness does not wait for the first read of the task list")
	}
	p.StartDeleteTombstoneSync()
	p.StartDeleteTombstoneSync() // a second call starts no second loop
	deadline := time.Now().Add(10 * time.Second)
	for !p.deleteTombstones.synced.Load() || p.deleteTombstones.count() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("the loop held %d tombstones, synced %v", p.deleteTombstones.count(), p.deleteTombstones.synced.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if p.deleteTombstonesWarming() {
		t.Fatal("readiness still waits after the first read")
	}
	// The list cannot be read: the set is kept, round after round.
	vl.set("", http.StatusServiceUnavailable)
	vl.taken()
	deadline = time.Now().Add(10 * time.Second)
	for {
		n := 0
		for _, c := range vl.taken() {
			if c.path == vlDeleteActiveTasksPath {
				n++
			}
		}
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no later round read the task list")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := p.deleteTombstones.count(); n != 1 {
		t.Fatalf("%d tombstones after a refused list, want 1 (kept)", n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown with the loop running: %v", err)
	}
	p.StartDeleteTombstoneSync() // after shutdown: nothing starts

	off := newTestProxyWithOptions(t, func(c *Config) {
		c.DeleteAPIEnabled, c.DeleteAPIAuthToken, c.DeleteTombstones, c.DeleteTombstoneSyncInterval = true, testDeleteToken, true, -1
	})
	off.StartDeleteTombstoneSync()
	if off.deleteTombstonesWarming() || off.deleteSyncStarted.Load() {
		t.Fatal("with the sync off (a negative interval) readiness waits or a loop started")
	}
	none := newTestProxyWithOptions(t)
	if none.deleteTombstones != nil || none.deleteTombstonesWarming() {
		t.Fatal("with the delete API off the proxy keeps tombstones or waits for them")
	}
}

// The VictoriaLogs tenant an org reads, as the tombstones key it: a mapped org its mapping's ids as VictoriaLogs
// prints them, a numeric org itself under project 0, a request without an org the default tenant, a refused org
// none; and the paths a tombstone rides.
//
// conformance: semantics/delete-hides-rows-at-once
func TestDeleteTombstoneTenantOfOrg(t *testing.T) {
	vl := &tombstoneVL{}
	p, _ := newTombstoneProxy(t, vl, func(c *Config) {
		c.TenantMap = map[string]TenantMapping{"padded": {AccountID: " 007 ", ProjectID: ""}}
	})
	ctxFor := func(org string) context.Context {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
		if org != "" {
			r.Header.Set("X-Scope-OrgID", org)
		}
		return p.withRequestScope(r).Context()
	}
	for _, tc := range []struct {
		org  string
		want vlTenant
		ok   bool
	}{
		{"padded", vlTenant{Account: "7", Project: "0"}, true},
		{"42", vlTenant{Account: "42", Project: "0"}, true},
		{"", vlTenant{Account: "0", Project: "0"}, true},
		{"not-a-tenant", vlTenant{}, false},
	} {
		got, ok := p.vlTenantForOrg(ctxFor(tc.org))
		if got != tc.want || ok != tc.ok {
			t.Errorf("org %q: %+v %v, want %+v %v", tc.org, got, ok, tc.want, tc.ok)
		}
	}
	for in, want := range map[string]string{"0": "0", "42": "42", "007": "7", " 5 ": "5", "": "0", "abc": "abc"} {
		if got := canonicalTenantID(in); got != want {
			t.Errorf("canonicalTenantID(%q) = %q, want %q", in, got, want)
		}
	}
	for path, want := range map[string]bool{
		"/select/logsql/field_names": true, "/select/logsql/field_values": true, "/select/logsql/streams": true,
		"/select/logsql/stream_field_names": true, "/select/logsql/stream_field_values": true,
		"/select/logsql/query": false, "/select/logsql/hits": false,
	} {
		if got := listsFieldsOfTenant(path); got != want {
			t.Errorf("listsFieldsOfTenant(%q) = %v, want %v", path, got, want)
		}
	}
}
