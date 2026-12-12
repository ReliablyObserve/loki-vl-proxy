package proxy

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// FuzzDeleteTombstonePeerMessage holds a pushed tombstone message, whatever its bytes, to the receiver's checks: the
// receiver never panics, and a tombstone it holds names a canonical VictoriaLogs tenant, a task id, a filter that
// reads again as a LogsQL filter and an expiry in the future; a retirement message never adds one.
//
// conformance: semantics/delete-hides-rows-at-once
func FuzzDeleteTombstonePeerMessage(f *testing.F) {
	now := time.Now()
	seed := func(t deleteTombstone) []byte { b, _ := json.Marshal(t); return b }
	f.Add(seed(deleteTombstone{Tenant: teamA, TaskID: "1794790000000000005", Filter: `_time:[2026-11-13T10:51:15Z, 2026-11-13T11:51:15Z] ({app="nginx"} "error")`,
		Created: now.UnixMilli(), Expires: now.Add(time.Hour).UnixMilli()}))
	f.Add(seed(deleteTombstone{Tenant: teamA, TaskID: "1794790000000000005", Retired: true}))
	f.Add(seed(deleteTombstone{Tenant: vlTenant{Account: "007", Project: "1"}, TaskID: "x", Filter: "a", Expires: now.Add(time.Hour).UnixMilli()}))
	f.Add(seed(deleteTombstone{Tenant: teamA, TaskID: "1", Filter: `) or (*`, Expires: now.Add(time.Hour).UnixMilli()}))
	f.Add(seed(deleteTombstone{Tenant: teamA, TaskID: "1", Filter: `"_TIME":=x`, Expires: now.Add(time.Hour).UnixMilli()}))
	f.Add([]byte(`{"t":{"a":"100","p":"1"},"id":"9","f":"{app=\"x\"}","x":99999999999999}`))
	f.Add([]byte(`{"t":`))
	f.Add([]byte(`null`))
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 100), LogLevel: "error",
		DeleteAPIEnabled: true, DeleteAPIAuthToken: testDeleteToken, DeleteTombstones: true, DeleteTombstoneSyncInterval: -1})
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	f.Fuzz(func(t *testing.T, msg []byte) {
		p.deleteTombstones = newDeleteTombstones(nil, 0) // one proxy, a fresh set per input
		p.receiveDeleteTombstone("k", msg, 0)
		var sent deleteTombstone
		_ = json.Unmarshal(msg, &sent)
		nowMs := cache.Now().UnixMilli()
		held := 0
		p.deleteTombstones.mu.RLock()
		defer p.deleteTombstones.mu.RUnlock()
		for tenant, set := range p.deleteTombstones.byTenant {
			if tenant != (vlTenant{Account: canonicalTenantID(tenant.Account), Project: canonicalTenantID(tenant.Project)}) {
				t.Fatalf("held a non-canonical tenant %+v", tenant)
			}
			for id, ts := range set {
				held++
				if id == "" || ts.TaskID != id || ts.Expires <= nowMs {
					t.Fatalf("held tombstone %+v under %q", ts, id)
				}
				if _, err := logsql.ParseFilter(ts.Filter); err != nil {
					t.Fatalf("held filter %q does not read as a LogsQL filter: %v", ts.Filter, err)
				}
			}
		}
		if held > 1 || (held == 1 && sent.Retired) {
			t.Fatalf("message %q held %d tombstones (retired %v)", msg, held, sent.Retired)
		}
		if p.deleteTombstones.held.Load() != int64(held) {
			t.Fatalf("held counter %d, set %d", p.deleteTombstones.held.Load(), held)
		}
	})
}
