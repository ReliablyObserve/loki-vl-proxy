package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// A row count validates a cached metadata bucket (scanInventoryBucket,
// revalidateInventoryEntry, the batched hour counts): it is meant to be cheaper
// than listing the bucket again. On a large tenant it is not: VictoriaLogs
// counts every row of the window (seconds to tens of seconds) while the
// listing itself takes under two seconds, and /labels waited for the count
// until the client's timeout. Both bounds below go through the limit resolver
// (limitspec.InventoryCountBudget, limitspec.InventoryCountSlowFor).
//
//   - A count waits at most -inventory-count-budget (2s). Past it the proxy
//     stops the count (backend_call_abandoned) and lists the bucket without
//     one: its entry is marked uncounted (inventoryRowsUncounted), the request
//     is counted in loki_vl_proxy_limit_hits_total{outcome="fallback"}.
//   - The scope (tenant, auth scope, query) then starts no count for
//     -inventory-count-slow-for (5m).
//
// What may be stale, for how long, and why it is bounded: Loki lists the
// streams written within max_metadata_cache_freshness on the next request.
// The proxy keeps that with a count per run of cached buckets on every
// listing (revalidateLiveRuns); without counts, a cached bucket inside that
// window is listed again once its last read or confirmation is
// -inventory-count-slow-for old (inventoryEntryFresh for an uncounted entry,
// countSlowStale for a counted one while the scope is slow). A stream
// backfilled into a cached bucket of the window therefore appears at most
// -inventory-count-slow-for after that bucket was last read, instead of on
// the next listing; streams in uncached and edge pieces, and every answer
// outside the window, are unchanged. Counts within the budget change nothing.

// inventoryRowsUncounted is the Rows of a bucket entry listed while its count
// was skipped by the budget: unknown like -1, but inside the live window it is
// listed again after -inventory-count-slow-for. Older builds read it as -1.
const inventoryRowsUncounted int64 = -2

// errAbandonedByProxy is the cause of a VictoriaLogs read the proxy stops
// itself because it no longer needs the answer: not a backend failure and not
// a client cancel (abandonedByProxy).
var errAbandonedByProxy = errors.New("read abandoned by the proxy")

// errInventoryCountSlow is a validation count stopped at its budget, or not
// started because the scope's counts are slow.
var errInventoryCountSlow = fmt.Errorf("%w: inventory row count over %s", errAbandonedByProxy, flagInventoryCountBudget)

// inventoryCountBounds is the count budget and the slow marker's life for ctx:
// the request's resolved limits, or this proxy's for a background listing.
func (p *Proxy) inventoryCountBounds(ctx context.Context) (budget, slowFor time.Duration) {
	b := boundsOf(p.limits())
	if l, ok := ctx.Value(executionLimitsKey{}).(executionLimits); ok {
		b = boundsOf(l)
	}
	return time.Duration(b.Value(limitspec.InventoryCountBudget)), time.Duration(b.Value(limitspec.InventoryCountSlowFor))
}

// inventoryCountSlowKey is the marker of a scope (tenant, auth scope, query)
// whose counts ran past the budget.
func (p *Proxy) inventoryCountSlowKey(ctx context.Context, query string) string {
	return p.metadataFieldNamesCacheKey(ctx, metadataInventoryKeyVersion+":countslow:", url.Values{"query": {strings.TrimSpace(query)}})
}

// inventoryCountSlow reports whether the scope's counts ran past the budget
// within the last -inventory-count-slow-for.
func (p *Proxy) inventoryCountSlow(ctx context.Context, query string) bool {
	if p.cache == nil {
		return false
	}
	_, ok := p.cache.GetLocal(p.inventoryCountSlowKey(ctx, query))
	return ok
}

// budgetedInventoryCount runs one validation count within the budget. It
// starts none for a slow scope, and marks the scope slow when the count runs
// past the budget; both answer errInventoryCountSlow, which every caller reads
// as "count unknown".
func (p *Proxy) budgetedInventoryCount(ctx context.Context, query string, count func(context.Context) error) error {
	if p.inventoryCountSlow(ctx, query) {
		p.observeInternalOperation(ctx, "metadata_inventory_count", "skipped_slow", 0)
		return errInventoryCountSlow
	}
	budget, slowFor := p.inventoryCountBounds(ctx)
	if budget <= 0 {
		return count(ctx)
	}
	cctx, cancel := context.WithTimeoutCause(context.WithValue(ctx, quietUpstreamFailuresKey{}, true), budget, errInventoryCountSlow)
	defer cancel()
	began := time.Now()
	err := count(cctx)
	if err == nil || ctx.Err() != nil || !errors.Is(context.Cause(cctx), errInventoryCountSlow) {
		return err
	}
	if p.cache != nil && slowFor > 0 {
		p.cache.SetLocalOnlyWithTTL(p.inventoryCountSlowKey(ctx, query), []byte("1"), slowFor)
	}
	p.recordBoundFallback(limitspec.InventoryCountBudget)
	p.observeInternalOperation(ctx, "metadata_inventory_count", "over_budget", time.Since(began))
	return errInventoryCountSlow
}

// inventoryCountSlowListingKey marks a listing of a scope whose counts are
// slow (fetchVLListing): its cached buckets inside the live window are listed
// again once their last check is -inventory-count-slow-for old.
type inventoryCountSlowListingKey struct{}

func withInventoryCountSlow(ctx context.Context) context.Context {
	return context.WithValue(ctx, inventoryCountSlowListingKey{}, true)
}

func isInventoryCountSlow(ctx context.Context) bool {
	return ctx.Value(inventoryCountSlowListingKey{}) != nil
}

// countSlowStale reports whether a cached entry of a slow scope's listing is
// inside the live window and last checked -inventory-count-slow-for ago or
// more: no count confirms it, so it is listed again.
func (p *Proxy) countSlowStale(ctx context.Context, seg inventorySegment, e inventoryEntry) bool {
	if !isInventoryCountSlow(ctx) {
		return false
	}
	_, slowFor := p.inventoryCountBounds(ctx)
	return p.uncountedDue(seg, e, slowFor)
}

// uncountedDue reports whether an entry no count confirms is due: it ends
// inside the live window and was last checked slowFor ago or more (slowFor 0:
// on its normal schedule only).
func (p *Proxy) uncountedDue(seg inventorySegment, e inventoryEntry, slowFor time.Duration) bool {
	if slowFor <= 0 {
		return false
	}
	now := cache.Now().UnixNano()
	return seg.end > now-int64(p.inventoryLiveWindow()) && now-e.Checked >= int64(slowFor)
}

// abandonedByProxy reports a failed read whose context the proxy itself ended
// (errAbandonedByProxy): it counts as a call of the request (its VictoriaLogs
// time is spent) and as the internal operation backend_call_abandoned, never
// as an upstream failure status or a warning.
func (p *Proxy) abandonedByProxy(ctx context.Context, path string, d time.Duration) bool {
	if !errors.Is(context.Cause(ctx), errAbandonedByProxy) {
		return false
	}
	requestType := deriveUpstreamRequestType(path)
	recordUpstreamCall(ctx, "vl", requestType, 0, d, false)
	p.observeInternalOperation(ctx, "backend_call_abandoned", requestType, d)
	return true
}
