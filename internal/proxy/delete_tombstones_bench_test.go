package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The cost delete tombstones add to the request path: the hook on every
// VictoriaLogs read of rows (withDeleteTombstoneParams) and the delete scope
// of the tenant's fingerprint (deleteScopeForOrg, once per request), each for
// a tenant with no delete known, the common case, and for a tenant with one
// active tombstone; and the receive of a pushed tombstone.
func BenchmarkDeleteTombstones(b *testing.B) {
	cfg := Config{BackendURL: "http://127.0.0.1:1", LogLevel: "error", Cache: cache.New(30*time.Second, 100),
		DeleteAPIEnabled: true, DeleteAPIAuthToken: testDeleteToken, DeleteTombstones: true, DeleteTombstoneSyncInterval: -1,
		TenantMap: map[string]TenantMapping{"team-a": {AccountID: "100", ProjectID: "1"}, "team-b": {AccountID: "200", ProjectID: "0"}}}
	p, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	ctxOf := func(org string) context.Context {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
		r.Header.Set("X-Scope-OrgID", org)
		return p.withRequestScope(r).Context()
	}
	ctxA, ctxB := ctxOf("team-a"), ctxOf("team-b")
	now := time.Now()
	live := &deleteTombstone{Tenant: vlTenant{Account: "100", Project: "1"}, TaskID: "1794790000000000005",
		Filter: `_time:[2026-11-13T10:51:15Z, 2026-11-13T11:51:15Z] ({app="nginx"} "error")`, Query: `{app="nginx"} |= "error"`,
		Created: now.UnixMilli(), Expires: now.Add(time.Hour).UnixMilli()}
	params := url.Values{"query": {`{app="nginx"}`}, "limit": {"100"}}
	// The common case: the delete API is on and no tenant has a running task.
	b.Run("params/no-tombstone-held", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = p.withDeleteTombstoneParams(ctxB, "/select/logsql/query", params)
		}
	})
	p.deleteTombstones.add(live)
	b.Run("params/no-delete-known", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = p.withDeleteTombstoneParams(ctxB, "/select/logsql/query", params)
		}
	})
	b.Run("params/one-tombstone", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = p.withDeleteTombstoneParams(ctxA, "/select/logsql/query", params)
		}
	})
	b.Run("params/metadata-path", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = p.withDeleteTombstoneParams(ctxA, "/select/logsql/field_names", params)
		}
	})
	b.Run("scope/no-delete-known", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = p.deleteScopeForOrg(ctxB, "team-b")
		}
	})
	b.Run("scope/one-tombstone", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = p.deleteScopeForOrg(ctxA, "team-a")
		}
	})
	msg, _ := json.Marshal(live)
	b.Run("receive/known", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p.receiveDeleteTombstone("k", msg, 0)
		}
	})
}
