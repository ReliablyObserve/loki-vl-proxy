package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// conformance: quality/labels-backfill-into-cached-bucket, semantics/metadata-answers-include-last-24h-like-loki
func TestInventoryIncompleteCountsCannotConfirmAbsence(t *testing.T) {
	const path = "/select/logsql/stream_field_names"
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "batch"}[batch], func(t *testing.T) {
			start := time.Now().UTC().Truncate(time.Hour).Add(-4 * time.Hour)
			f := &fakeVictoriaLogs{}
			f.add(fakeVLRow{ts: start.Add(time.Minute).UnixNano(), stream: map[string]string{"late": "yes"}})
			var faults atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				if r.URL.Path == "/select/logsql/query" && strings.Contains(r.Form.Get("query"), "stats by") == batch {
					faults.Add(1)
					w.WriteHeader(http.StatusPartialContent)
					if !batch {
						_, _ = w.Write([]byte(`{"rows":"0"}`))
					}
					return
				}
				f.ServeHTTP(w, r)
			}))
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			p.metadataCacheFreshness = 24 * time.Hour
			ctx := context.Background()
			params := url.Values{"query": {"*"}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(start.Add(2*time.Hour).UnixNano(), 10)}}
			base := p.inventoryKeyBase(ctx, path, params)
			plan, ok := p.inventoryPlan(path, params, time.Now())
			if !ok || len(plan) != 2 {
				t.Fatalf("expected two hours: %v", plan)
			}
			for _, seg := range plan {
				if err := p.storeInventoryEntry(ctx, inventoryBucketKey(base, seg), newInventoryEntry(nil, 0, cache.Now().Add(-time.Hour))); err != nil {
					t.Fatal(err)
				}
			}
			if batch {
				ctx = p.withCountBatch(ctx, path, "*", base, plan)
			}
			got, _, err := p.fetchInventorySegment(ctx, path, params, base, plan[0], true, false, false)
			if faults.Load() != 1 || err != nil || len(got) != 1 || got[0].Value != "late" {
				t.Fatalf("faults=%d, names=%v, error=%v", faults.Load(), got, err)
			}
			for _, seg := range plan {
				if count, ok := p.cachedInventoryCount(ctx, p.inventoryCountCacheKey(ctx, "*", seg)); ok && count.Rows == 0 {
					t.Errorf("cached incomplete zero for %v", seg)
				}
			}
		})
	}
}

// BenchmarkInventoryCountEvidence runs complete responses through the
// uncached count readers with a fixed one-row-per-hour fixture.
func BenchmarkInventoryCountEvidence(b *testing.B) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	f := &fakeVictoriaLogs{}
	for stamp := start; stamp.Before(end); stamp = stamp.Add(time.Hour) {
		f.add(fakeVLRow{ts: stamp.UnixNano(), stream: map[string]string{"app": "api"}})
	}
	srv := httptest.NewServer(f)
	defer srv.Close()
	p := newMappingProxy(b, srv.URL, nil, Config{MetadataInventoryParallelism: 4})
	ctx := context.Background()
	b.Run("single", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rows, err := p.countInventoryRowsOnce(ctx, "*", inventorySegment{start: start.UnixNano(), end: end.UnixNano(), level: 0})
			if err != nil || rows != 24 {
				b.Fatalf("count %d, err %v", rows, err)
			}
		}
	})
	b.Run("hourly", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			hours, err := p.countInventoryHoursOnce(ctx, "*", start.UnixNano(), end.UnixNano())
			if err != nil || len(hours) != 24 {
				b.Fatalf("hours %d, err %v", len(hours), err)
			}
		}
	})
}
