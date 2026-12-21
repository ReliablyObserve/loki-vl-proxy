package proxy

import (
	"context"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// Count the same contiguous coarse runs as the executor. A resident
// bucket interrupts the predicted missing run but not the cold run.
type inventoryRuns struct {
	end    int64
	active bool
	count  int
}

func (r *inventoryRuns) add(seg inventorySegment, counted bool) {
	if counted && (!r.active || r.end != seg.start) {
		r.count++
	}
	r.end, r.active = seg.end, counted
}

// Both models use the original split. Memory presence is a hint only:
// an existing entry may need confirmation and an absent one may be on
// disk or on a peer. Never inspect the payload or credit an unaligned edge.
func (p *Proxy) inventoryReadEstimate(base string, plan []inventorySegment, countable bool) metrics.InventoryEstimate {
	e := metrics.InventoryEstimate{Listings: 1, Pieces: len(plan)}
	var cold, missing inventoryRuns
	var scratch [512]byte
	key := append(scratch[:0], base...)
	for _, seg := range plan {
		resident := false
		if seg.level < 0 {
			e.Edges++
		} else {
			key = appendBucketSuffix(key[:len(base)], seg)
			resident = p.cache.Resident(key)
			if resident {
				e.Resident++
			}
		}
		coarse := countable && seg.countBatchEligible()
		cold.add(seg, coarse)
		missing.add(seg, coarse && !resident)
	}
	e.CountRuns = cold.count
	e.MissingCountRuns = missing.count
	e.EmptyCacheCalls = e.Pieces + cold.count
	e.MemoryModelCalls = e.Pieces - e.Resident + missing.count
	return e
}

func (s inventorySegment) countBatchEligible() bool {
	return s.level == 0 || s.level == 1
}

func (p *Proxy) observeInventoryEstimate(ctx context.Context, base string, plan []inventorySegment, countable bool) {
	if !p.enableQueryAnalytics {
		return
	}
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return
	}
	estimate := p.inventoryReadEstimate(base, plan, countable)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.vlReads == nil {
		rt.vlReads = &vlReadTotals{}
	}
	if rt.vlReads.estimate == nil {
		rt.vlReads.estimate = new(metrics.InventoryEstimate)
	}
	e := rt.vlReads.estimate
	e.Resident += estimate.Resident
	e.MissingCountRuns += estimate.MissingCountRuns
	e.MemoryModelCalls += estimate.MemoryModelCalls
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
	e.MemoryModelDelta = e.ObservedCalls - e.MemoryModelCalls
	v.Inventory = e
}
