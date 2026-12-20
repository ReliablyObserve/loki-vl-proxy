package proxy

import (
	"context"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// conformance: observability-slow-query-log, semantics/label-browser-cold-first-listing
func TestInventoryReadEstimate(t *testing.T) {
	plan := []inventorySegment{{0, 1, -1}, {1, 2, 1}, {2, 3, 0}, {3, 4, 2}, {4, 5, 1}, {6, 7, 1}, {7, 8, -1}}
	for _, tc := range []struct {
		countable bool
		runs      int
	}{{true, 3}, {false, 0}} {
		got := inventoryReadEstimate(plan, tc.countable)
		if got.Edges != 2 || got.Pieces != 7 || got.CountRuns != tc.runs || got.EmptyCacheCalls != 7+tc.runs {
			t.Fatalf("plan %+v", got)
		}
	}
	rt := newRequestTelemetry()
	ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
	for _, p := range []*Proxy{{}, {basicQueryAnalytics: true}} {
		p.observeInventoryEstimate(ctx, plan, true)
		if rt.vlReads != nil {
			t.Fatal("unexpected estimate outside detailed analytics")
		}
	}
}

// conformance: observability-slow-query-log, semantics/label-inventory-exact-and-incremental
func TestInventoryReadEstimateAgainstTransport(t *testing.T) {
	for _, tc := range []struct {
		name, batch   string
		age           time.Duration
		first, repeat int
	}{
		{"recent", "", 3 * time.Hour, 7, 1},
		{"refused", "fail", 3 * time.Hour, 13, 1},
		{"settled", "", 72 * time.Hour, 7, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := time.Now().UTC().Truncate(time.Hour).Add(-tc.age)
			vl := &fakeVictoriaLogs{}
			seedStableLabels(vl, end)
			c := &countingVL{inner: vl, batch: tc.batch}
			p := newCountingProxy(t, c, 0)
			p.enableQueryAnalytics = true
			p.observeVLReads()
			params := sixHourListingEndingAt(end)
			for _, want := range []int{tc.first, tc.repeat} {
				rt := newRequestTelemetry()
				ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
				_, err := p.fetchVLListing(ctx, "/select/logsql/field_values", params)
				if err != nil {
					t.Fatal(err)
				}
				hot, cold, e := rt.actualReads()
				v := metrics.QueryVisibility{Primary: backendVisibility(hot, end), Cold: backendVisibility(cold, end)}
				finishInventoryEstimate(&v, e)
				if e == nil || e.EmptyCacheCalls != 7 || e.ObservedCalls != hot.calls || e.CallDelta != hot.calls-7 {
					t.Fatalf("estimate %+v, calls %d", e, hot.calls)
				}
				if e.Cached+e.Revalidated+e.Scanned != 6 || e.ReadEdges != 0 || (want == 0 && e.Cached != 6) || (want >= 7 && e.Scanned != 6) {
					t.Fatalf("unexpected coverage %+v", e)
				}
				if e.ObservedCalls != want {
					t.Fatalf("want %d attempts, got %+v", want, e)
				}
			}
		})
	}
}

// conformance: observability-slow-query-log
func BenchmarkInventoryReadEstimate(b *testing.B) {
	end := time.Now().Truncate(time.Hour).Add(-time.Hour).UnixNano()
	for _, span := range []time.Duration{time.Hour, 24 * time.Hour, 7 * 24 * time.Hour} {
		plan := planInventorySegments(end-int64(span)-1, end-1, end)
		b.Run(span.String(), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if inventoryReadEstimate(plan, true).EmptyCacheCalls < len(plan) {
					b.Fatal("missing pieces")
				}
			}
		})
	}
}

// conformance: observability-slow-query-log
func TestInventoryEstimateWideAndImmutable(t *testing.T) {
	rt := newRequestTelemetry()
	ctx := context.WithValue(t.Context(), requestTelemetryKey, rt)
	p := &Proxy{enableQueryAnalytics: true}
	plan := make([]inventorySegment, 300)
	p.observeInventoryEstimate(ctx, plan, false)
	recordInventoryPlan(ctx, false, 260, 20, 19, 1)
	_, _, snapshot := rt.actualReads()
	p.observeInventoryEstimate(ctx, plan, false)
	recordInventoryPlan(ctx, true, 0, 0, 0, 0)
	_, _, next := rt.actualReads()
	if snapshot.Cached != 260 || snapshot.Revalidated != 20 || snapshot.Scanned != 19 || snapshot.ReadEdges != 1 || snapshot.MemoryListings != 0 || snapshot.Listings != 1 || next.Listings != 2 || next.MemoryListings != 1 {
		t.Fatalf("first %+v second %+v", snapshot, next)
	}
}
