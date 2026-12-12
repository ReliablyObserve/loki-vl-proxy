package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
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
//   - A count is cut only once it runs longer than the listing it replaces
//     (owner decision 2026-12-09): it waits -inventory-count-budget (2s, the
//     floor) plus the time the scope's last bucket listing took
//     (inventoryScanTimes; the tenant's when the scope has none yet; with
//     none known, a listing of the scope already running is waited for and
//     compared with, and with none running the budget alone applies). Past
//     that the proxy stops the count (backend_call_abandoned) and lists the
//     bucket without one: its entry is marked uncounted
//     (inventoryRowsUncounted), the request is counted in
//     loki_vl_proxy_limit_hits_total{outcome="fallback"}.
//   - The scope (tenant, auth scope, query) then starts no count for
//     -inventory-count-slow-for (5m). With no listing time known when the
//     count was cut, the scope is marked once its next bucket listing is
//     known to be faster than the count ran (a large tenant: counts of
//     seconds against a listing well under the budget); until that listing
//     ends the scope starts no count. A listing as slow as the count marks
//     nothing, and the next count waits for its time.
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
	scope, tenant := p.inventoryScanScope(ctx, query)
	if p.inventoryScanTimes.pending(scope, slowFor) {
		// A count of the scope was cut and no listing has told yet whether
		// counts are slower than listings: none starts until one does.
		p.observeInternalOperation(ctx, "metadata_inventory_count", "skipped_slow", 0)
		return errInventoryCountSlow
	}
	cctx, cancel := context.WithCancelCause(context.WithValue(ctx, quietUpstreamFailuresKey{}, true))
	defer cancel(nil)
	began := time.Now()
	stop, decided := make(chan struct{}), make(chan bool, 1)
	go func() { decided <- p.inventoryCountDeadline(scope, tenant, began, budget, stop, cancel) }()
	err := count(cctx)
	close(stop)
	known := <-decided
	if err == nil || ctx.Err() != nil || !errors.Is(context.Cause(cctx), errInventoryCountSlow) {
		return err
	}
	ran := time.Since(began)
	if known {
		// The count ran longer than the listing it replaces.
		p.markInventoryCountSlow(ctx, query, slowFor)
	} else {
		// No listing time to compare with: the scope's next listing decides
		// (recordInventoryListing).
		p.inventoryScanTimes.cut(scope, ran)
	}
	p.recordBoundFallback(limitspec.InventoryCountBudget)
	p.observeInternalOperation(ctx, "metadata_inventory_count", "over_budget", ran)
	return errInventoryCountSlow
}

// inventoryCountDeadline cuts a count begun at began (cancel with
// errInventoryCountSlow) once it runs longer than the listing it replaces:
// the budget plus the scope's (else the tenant's) last listing time. With
// none known, a count past the budget waits for a listing of the scope or
// tenant already running and then compares with its time; with none running
// it is cut at the budget. It returns when stop closes or the count is cut,
// reporting whether a listing time was known.
func (p *Proxy) inventoryCountDeadline(scope, tenant string, began time.Time, budget time.Duration, stop <-chan struct{}, cancel context.CancelCauseFunc) bool {
	listing, known := p.inventoryScanTimes.get(scope, tenant)
	for {
		timer := time.NewTimer(time.Until(began.Add(budget + listing)))
		select {
		case <-stop:
			timer.Stop()
			return known
		case <-timer.C:
		}
		if !known {
			if listing, known = p.inventoryScanTimes.get(scope, tenant); known {
				continue
			}
			if wake := p.inventoryScanTimes.runningWake(scope, tenant); wake != nil {
				select {
				case <-stop:
					return known
				case <-wake:
				}
				listing, known = p.inventoryScanTimes.get(scope, tenant)
				continue
			}
		}
		cancel(errInventoryCountSlow)
		return known
	}
}

// markInventoryCountSlow starts the scope's -inventory-count-slow-for.
func (p *Proxy) markInventoryCountSlow(ctx context.Context, query string, slowFor time.Duration) {
	if p.cache != nil && slowFor > 0 {
		p.cache.SetLocalOnlyWithTTL(p.inventoryCountSlowKey(ctx, query), []byte("1"), slowFor)
	}
}

// inventoryScanScope is the scope (tenant, auth scope, query) and tenant
// (tenant, auth scope) whose listing times a count is compared with.
func (p *Proxy) inventoryScanScope(ctx context.Context, query string) (scope, tenant string) {
	return p.metadataFieldNamesCacheKey(ctx, "", url.Values{"query": {strings.TrimSpace(query)}}),
		p.metadataFieldNamesCacheKey(ctx, "", nil)
}

// startInventoryListing notes a VictoriaLogs listing call of the query
// (vlGetMetadataCoalesced, the call that is sent, never one that waits for
// it); the func it returns ends it, keeping how long it took when it
// succeeded. A count of the scope cut with no listing time to compare with
// marks the scope's counts slow when it ran longer than this listing.
func (p *Proxy) startInventoryListing(ctx context.Context, query string) func(ok bool) {
	scope, tenant := p.inventoryScanScope(ctx, query)
	p.inventoryScanTimes.start(scope, tenant)
	began := time.Now()
	return func(ok bool) {
		took := time.Since(began)
		if cutAfter, cut := p.inventoryScanTimes.end(scope, tenant, took, ok); cut && cutAfter > took {
			_, slowFor := p.inventoryCountBounds(ctx)
			p.markInventoryCountSlow(ctx, query, slowFor)
		}
	}
}

// inventoryScanTimes is, per scope and per tenant, how long the last
// VictoriaLogs listing took and how many are running, and, per scope, how
// long a count cut with no listing time known ran. It lives in this
// replica's memory only (no cache key, nothing shared with peers) and holds
// at most inventoryScanTimesMax scopes and tenants each; a time is read for
// inventoryScanTimeFor.
type inventoryScanTimes struct {
	mu      sync.Mutex
	scopes  map[string]inventoryScanTime
	tenants map[string]inventoryScanTime
	cuts    map[string]inventoryScanTime // took: how long the cut count ran
	running map[string]int               // listings running, by scope and by tenant
	wake    chan struct{}                // closed when a listing ends
}

type inventoryScanTime struct {
	took time.Duration
	at   time.Time
}

const (
	inventoryScanTimesMax = 4096
	inventoryScanTimeFor  = time.Hour
)

// get is the scope's last listing time, else the tenant's.
func (t *inventoryScanTimes) get(scope, tenant string) (time.Duration, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if v, ok := t.scopes[scope]; ok && now.Sub(v.at) < inventoryScanTimeFor {
		return v.took, true
	}
	if v, ok := t.tenants[tenant]; ok && now.Sub(v.at) < inventoryScanTimeFor {
		return v.took, true
	}
	return 0, false
}

// pending reports a count of the scope cut with no listing time known and no
// listing of the scope ended since, for at most slowFor (a slow marker's life).
func (t *inventoryScanTimes) pending(scope string, slowFor time.Duration) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	c, ok := t.cuts[scope]
	return ok && time.Since(c.at) < slowFor
}

// runningWake is a channel closed when the next listing ends, or nil when no
// listing of the scope or tenant runs.
func (t *inventoryScanTimes) runningWake(scope, tenant string) <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.running[scope] == 0 && t.running[tenant] == 0 {
		return nil
	}
	if t.wake == nil {
		t.wake = make(chan struct{})
	}
	return t.wake
}

// cut notes a count of the scope cut after ran with no listing time known.
func (t *inventoryScanTimes) cut(scope string, ran time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cuts = boundedPut(t.cuts, scope, inventoryScanTime{took: max(ran, t.cuts[scope].took), at: time.Now()})
}

func (t *inventoryScanTimes) start(scope, tenant string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.running == nil {
		t.running = map[string]int{}
	}
	t.running[scope]++
	t.running[tenant]++
}

// end ends a listing (keeping its time when ok) and returns the scope's
// pending cut, if any.
func (t *inventoryScanTimes) end(scope, tenant string, took time.Duration, ok bool) (time.Duration, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, k := range []string{scope, tenant} {
		if t.running[k]--; t.running[k] <= 0 {
			delete(t.running, k)
		}
	}
	if t.wake != nil {
		close(t.wake)
		t.wake = nil
	}
	if !ok {
		return 0, false
	}
	v := inventoryScanTime{took: took, at: time.Now()}
	t.scopes = boundedPut(t.scopes, scope, v)
	t.tenants = boundedPut(t.tenants, tenant, v)
	c, cut := t.cuts[scope]
	delete(t.cuts, scope)
	return c.took, cut
}

// boundedPut sets m[key], first dropping any one entry when m is full: the
// map is a bound, not an LRU.
func boundedPut[V any](m map[string]V, key string, v V) map[string]V {
	if m == nil {
		m = map[string]V{}
	}
	if _, ok := m[key]; !ok && len(m) >= inventoryScanTimesMax {
		for k := range m {
			delete(m, k)
			break
		}
	}
	m[key] = v
	return m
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
