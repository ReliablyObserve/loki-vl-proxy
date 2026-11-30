package proxy

import (
	"context"
	"net/url"
	"time"
)

// Per-replica bound on the inventory's VictoriaLogs listing reads
// (-metadata-inventory-max-concurrent-reads).
//
// One listing has at most -metadata-inventory-parallelism bucket reads in
// flight, but nothing bounded a replica: N cold windows or tenants listed at
// once ran N times that, and every background refill and prefetch added
// more. Every bucket scan of the inventory (the leader of a shared fill only,
// never a request that waits for it) now takes one of a
// replica-wide pool of slots, handed out per tenant fairly: a released slot
// goes to the waiting tenant that holds the fewest (heavyQueryLimiter). A
// request waits for a slot as long as its own deadline allows, so no client
// is refused; background work (refreshes, prefetch, confirmations, warm-up)
// takes a slot only when one is free and no request waits, and is skipped
// otherwise, as when the metadata-scan limiter is closed. Row counts take no
// slot (they read block headers), and neither do the unaligned edges, which a
// near-now listing reads live every time and which span minutes: a busy
// replica never delays a window that ends now. 0 removes the bound.

const (
	inventoryReadsLimitFlag = "-metadata-inventory-max-concurrent-reads"
	inventoryReadsLimitWork = "metadata inventory listing reads"
	// DefaultMetadataInventoryMaxConcurrentReads is the flag's default: two
	// cold near-now listings, whose 5-minute and minute buckets (about
	// fifteen for a window that ends now) are read all at once after the
	// first read of the listing succeeded.
	DefaultMetadataInventoryMaxConcurrentReads = 32
)

func newInventoryReadLimiter(capacity int) *heavyQueryLimiter {
	l := newHeavyQueryLimiter(capacity, 0)
	if l != nil {
		l.limitFlag, l.work = inventoryReadsLimitFlag, inventoryReadsLimitWork
	}
	return l
}

// fetchInventoryRead is fetchVLListingOnce under the replica's inventory read
// bound.
func (p *Proxy) fetchInventoryRead(ctx context.Context, path string, params url.Values) ([]vlValueHits, error) {
	l := p.inventoryReads
	if l == nil {
		return p.fetchInventoryScan(ctx, path, params)
	}
	start := time.Now()
	// A request waits within its own deadline; background work does not wait.
	deadline := start.Add(24 * time.Hour)
	if isBackgroundInventory(ctx) {
		deadline = start
	}
	release, err := l.acquireUntil(ctx, getOrgID(ctx), deadline)
	if err != nil {
		outcome := "canceled"
		if isHeavyQueryQueueFull(err) {
			outcome = "skipped"
		}
		p.observeInternalOperation(ctx, "metadata_inventory_read_admission", outcome, time.Since(start))
		return nil, err
	}
	defer release()
	waited := time.Since(start)
	if waited > time.Millisecond {
		p.observeInternalOperation(ctx, "metadata_inventory_read_admission", "waited", waited)
	}
	p.observeInventoryPiece(ctx, inventoryPieceSlotWait, waited)
	return p.fetchInventoryScan(ctx, path, params)
}

// fetchInventoryScan is one bucket scan, timed as an inventory piece.
func (p *Proxy) fetchInventoryScan(ctx context.Context, path string, params url.Values) ([]vlValueHits, error) {
	began := time.Now()
	items, err := p.fetchVLListingOnce(ctx, path, params)
	p.observeInventoryPiece(ctx, inventoryPieceScan, time.Since(began))
	return items, err
}
