package proxy

import (
	"context"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// Model the original split before cache coverage, batched-count failures,
// retries and shared fills. One listing call per piece plus one count per
// contiguous coarse run. This must not inspect or warm the cache.
func inventoryReadEstimate(plan []inventorySegment, countable bool) metrics.InventoryEstimate {
	e := metrics.InventoryEstimate{Listings: 1, Pieces: len(plan)}
	var previousEnd int64
	inRun := false
	for _, seg := range plan {
		if seg.level < 0 {
			e.Edges++
		}
		if !countable || !seg.countBatchEligible() {
			inRun = false
			continue
		}
		if !inRun || previousEnd != seg.start {
			e.CountRuns++
		}
		previousEnd = seg.end
		inRun = true
	}
	e.EmptyCacheCalls = e.Pieces + e.CountRuns
	return e
}

func (s inventorySegment) countBatchEligible() bool {
	return s.level == 0 || s.level == 1
}

func (p *Proxy) observeInventoryEstimate(ctx context.Context, plan []inventorySegment, countable bool) {
	if !p.enableQueryAnalytics {
		return
	}
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return
	}
	estimate := inventoryReadEstimate(plan, countable)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.vlReads == nil {
		rt.vlReads = &vlReadTotals{}
	}
	if rt.vlReads.estimate == nil {
		rt.vlReads.estimate = new(metrics.InventoryEstimate)
	}
	e := rt.vlReads.estimate
	e.Listings += estimate.Listings
	e.Pieces += estimate.Pieces
	e.Edges += estimate.Edges
	e.CountRuns += estimate.CountRuns
	e.EmptyCacheCalls += estimate.EmptyCacheCalls
}

// Use the same immutable primary and cold snapshots as the operation table.
func finishInventoryEstimate(v *metrics.QueryVisibility, e *metrics.InventoryEstimate) {
	if e == nil {
		return
	}
	for _, ops := range [][]metrics.OperationCost{v.Primary.Operations, v.Cold.Operations} {
		for _, op := range ops {
			if op.Operation == operationNames[opInventory] {
				e.ObservedCalls += op.Calls
			}
		}
	}
	e.CallDelta = e.ObservedCalls - e.EmptyCacheCalls
	v.Inventory = e
}
