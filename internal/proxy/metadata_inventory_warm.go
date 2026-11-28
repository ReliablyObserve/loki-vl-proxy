package proxy

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Warm horizon of the metadata inventory (-metadata-inventory-warm-horizon).
//
// The first /labels of a window that this replica and its peers hold nothing
// for reads every hour bucket of the window from VictoriaLogs: about 0.8 s
// and 63 calls over 24 h on the e2e stack, where Loki answers from its index
// in milliseconds (registry semantics/label-browser-cold-first-listing). The
// warm horizon keeps the sealed hour and day buckets of the last H warm in the
// background for the tenants that recently listed labels, so such a listing
// finds every hour of its window cached and reads from VictoriaLogs only what
// no warm can hold: the row count that confirms the last 24 h on every
// listing (Loki reads that window live), the unaligned edges and the pieces
// of the open hour.
//
// The warm reads the buckets a user listing would read, under the same keys:
// it runs the listing's own code path (fetchScopedLabelNames,
// fetchScopedLabelValues) for a synthetic request that carries only the
// tenant's X-Scope-OrgID, so its tenant headers, extra filters, cache keys and
// auth fingerprint are those of a header-free user request of that tenant. A
// tenant is recorded only from such a request (its auth fingerprint equals the
// header-free one), never from a request that forwards a user's credentials
// or identity, and no request, header or cookie is kept: only the tenant ID
// and, with -metadata-inventory-warm-label-values, the label names it asked
// values for. In warm mode fetchVLListing fills the sealed hour and day
// buckets of the plan one at a time, each by fetchInventorySegment (cached,
// confirmed by a row count, composed from cached hours, or scanned), and
// reads nothing else: no edge, no 5-minute or minute piece, no live-run
// count. Answers are unchanged: a user listing still applies every freshness
// rule of its own (memory answers within -metadata-max-staleness, a run count
// over the live window, revalidation schedules).
//
// Cost and priority: about one row count and one hour listing per hour bucket
// on a tenant's first warm (24 for a 24 h horizon), then one new hour per hour
// and the revalidation counts of the bucket schedules. The buckets are written
// to the shared read cache (memory, disk, peers) and read through it, so a
// replica whose peer already warmed a bucket reads it from the peer, not from
// VictoriaLogs. The work runs in the background inventory lane: one bucket at
// a time, after the replica's own VictoriaLogs select calls have drained (up
// to inventoryWarmYieldMax, then one call at a time beside them), never while
// the metadata-scan limiter reports VictoriaLogs short of memory or select
// slots, and its listings are skipped, not queued, when that limiter has no
// slot. A tenant whose warm fails waits one keep-warm interval, then twice
// that, up to an hour. The loop is the keep-warm loop's; it stops at Shutdown.

const (
	// inventoryWarmYieldMax is how long a bucket fill waits for the
	// replica's VictoriaLogs select calls to drain before it goes ahead.
	inventoryWarmYieldMax = 1600 * time.Millisecond
	// inventoryWarmFirstFillsPerTick bounds the tenants that get their first
	// (full-horizon) warm in one tick, so a burst of new tenant IDs cannot
	// turn into a burst of VictoriaLogs work.
	inventoryWarmFirstFillsPerTick = 4
	// inventoryWarmSeenEvery is how often a request refreshes its tenant's
	// last-seen time; requests in between cost one map lookup.
	inventoryWarmSeenEvery = time.Minute
	// DefaultMetadataInventoryWarmHorizon is the flag's default (owner,
	// 2026-11-28): Grafana's "Last 24 hours" picker. The Config zero value
	// keeps the warm off.
	DefaultMetadataInventoryWarmHorizon = 24 * time.Hour
	// DefaultMetadataInventoryWarmTenants is the default tenant cap.
	DefaultMetadataInventoryWarmTenants = 100
)

// inventoryWarmKickMaxDelay spreads the first warm of a new tenant over
// replicas that saw it at the same moment (a variable for tests).
var inventoryWarmKickMaxDelay = 5 * time.Second

// errInventoryWarmDeferred reports a warm that stopped because VictoriaLogs
// or this replica was busy; the next tick continues where it stopped.
var errInventoryWarmDeferred = errors.New("metadata inventory warm deferred: backend busy")

// errInventoryWarmUnplanned reports a warm listing the inventory would not
// split into buckets; the warm then reads nothing.
var errInventoryWarmUnplanned = errors.New("metadata inventory warm: listing not bucketed")

type inventoryWarmKey struct{}

// withInventoryWarm marks a listing as a warm-horizon fill (fetchVLListing).
func withInventoryWarm(ctx context.Context) context.Context {
	return context.WithValue(ctx, inventoryWarmKey{}, true)
}

func isInventoryWarm(ctx context.Context) bool { return ctx.Value(inventoryWarmKey{}) != nil }

// inventoryWarmTenant is what the registry keeps of one tenant: no request,
// header or credential.
type inventoryWarmTenant struct {
	seen     time.Time
	names    map[string]time.Time // label names asked for values, by last ask
	warmed   time.Time            // end of the last complete warm; zero: never
	failures int
	nextTry  time.Time
}

// inventoryWarmRegistry is the bounded set of tenants the warm horizon keeps
// warm: at most maxTenants (the least recently seen leaves first), each kept
// for idle after its last listing, with at most maxNames label names.
type inventoryWarmRegistry struct {
	horizon    time.Duration
	idle       time.Duration
	maxTenants int
	maxNames   int
	kick       chan struct{}

	clock func() time.Time // time.Now; tests pin it

	mu      sync.Mutex
	tenants map[string]*inventoryWarmTenant
	evicted int64
}

func newInventoryWarmRegistry(horizon time.Duration, maxTenants, maxNames int) *inventoryWarmRegistry {
	if horizon <= 0 {
		return nil
	}
	horizon = (horizon + time.Hour - 1).Truncate(time.Hour) // whole hours, at least one
	if maxTenants <= 0 {
		maxTenants = DefaultMetadataInventoryWarmTenants
	}
	if maxNames < 0 {
		maxNames = 0
	}
	return &inventoryWarmRegistry{
		horizon: horizon, idle: horizon, maxTenants: maxTenants, maxNames: maxNames,
		kick: make(chan struct{}, 1), tenants: map[string]*inventoryWarmTenant{}, clock: time.Now,
	}
}

// recent reports whether org (and name, when given) was seen within
// inventoryWarmSeenEvery, so the caller can skip the fingerprint check.
func (r *inventoryWarmRegistry) recent(org, name string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.tenants[org]
	if !ok || now.Sub(t.seen) >= inventoryWarmSeenEvery {
		return false
	}
	if name == "" || r.maxNames == 0 {
		return true
	}
	at, ok := t.names[name]
	return ok && now.Sub(at) < inventoryWarmSeenEvery
}

// observe records a listing of org (and name's values). It reports whether
// the tenant or the name is new, so its first warm can start soon, and
// whether a tenant was evicted at the cap to make room.
func (r *inventoryWarmRegistry) observe(org, name string, now time.Time) (added, evicted bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.tenants[org]
	if !ok {
		if len(r.tenants) >= r.maxTenants {
			oldest, at := "", now
			for id, other := range r.tenants {
				if other.seen.Before(at) || oldest == "" {
					oldest, at = id, other.seen
				}
			}
			delete(r.tenants, oldest)
			r.evicted++
			evicted = true
		}
		t = &inventoryWarmTenant{}
		r.tenants[org] = t
		added = true
	}
	t.seen = now
	if name != "" && r.maxNames > 0 {
		if t.names == nil {
			t.names = map[string]time.Time{}
		}
		if _, known := t.names[name]; !known {
			if len(t.names) >= r.maxNames {
				oldest, at := "", now
				for n, seen := range t.names {
					if seen.Before(at) || oldest == "" {
						oldest, at = n, seen
					}
				}
				delete(t.names, oldest)
			}
			added = true
		}
		t.names[name] = now
	}
	return added, evicted
}

// inventoryWarmTarget is one tenant's work for a tick.
type inventoryWarmTarget struct {
	org   string
	names []string
	first bool
}

// targets drops the tenants and names idle for longer than the idle period
// and returns the tenants due at now, never warmed ones first, then the most
// recently seen; with onlyNew, only those never warmed or holding a name
// never warmed.
func (r *inventoryWarmRegistry) targets(now time.Time, onlyNew bool) []inventoryWarmTarget {
	r.mu.Lock()
	defer r.mu.Unlock()
	type due struct {
		inventoryWarmTarget
		seen time.Time
	}
	var list []due
	for org, t := range r.tenants {
		if now.Sub(t.seen) > r.idle {
			delete(r.tenants, org)
			continue
		}
		newName := false
		var names []string
		for n, seen := range t.names {
			if now.Sub(seen) > r.idle {
				delete(t.names, n)
				continue
			}
			names = append(names, n)
			newName = newName || seen.After(t.warmed)
		}
		if now.Before(t.nextTry) || (onlyNew && !t.warmed.IsZero() && !newName) {
			continue
		}
		sort.Strings(names)
		list = append(list, due{inventoryWarmTarget{org: org, names: names, first: t.warmed.IsZero()}, t.seen})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].first != list[j].first {
			return list[i].first
		}
		if !list[i].seen.Equal(list[j].seen) {
			return list[i].seen.After(list[j].seen)
		}
		return list[i].org < list[j].org
	})
	out := make([]inventoryWarmTarget, len(list))
	for i := range list {
		out[i] = list[i].inventoryWarmTarget
	}
	return out
}

// finished records the outcome of one tenant's warm: a failure (not a
// deferral) delays its next warm by base, then twice that, up to an hour.
func (r *inventoryWarmRegistry) finished(org string, err error, started, now time.Time, base time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.tenants[org]
	if !ok {
		return
	}
	switch {
	case err == nil:
		t.warmed, t.failures, t.nextTry = started, 0, time.Time{}
	case errors.Is(err, errInventoryWarmDeferred) || isHeavyQueryQueueFull(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
	default:
		t.failures++
		delay := base
		if delay <= 0 {
			delay = time.Minute
		}
		for i := 1; i < t.failures && delay < labelWarmBackoffMax; i++ {
			delay *= 2
		}
		if delay > labelWarmBackoffMax {
			delay = labelWarmBackoffMax
		}
		t.nextTry = now.Add(delay)
	}
}

// size is the number of tenants kept and the number evicted at the cap.
func (r *inventoryWarmRegistry) size() (tenants int, evicted int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.tenants), r.evicted
}

// inventoryWarmRequest is the synthetic header-free /labels request of a
// tenant the warm reads as, scoped like a user request (withRequestScope) on
// the routing configured now.
func (p *Proxy) inventoryWarmRequest(org string) *http.Request {
	req, _ := http.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil)
	if org != "" {
		req.Header.Set("X-Scope-OrgID", org)
	}
	return p.withRequestScope(req)
}

// inventoryWarmFingerprint is the auth fingerprint the warm reads a tenant as.
func (p *Proxy) inventoryWarmFingerprint(org string) string {
	req := p.inventoryWarmRequest(org)
	return p.fingerprintFromCtx(req.Context(), req)
}

// noteInventoryWarmTenant records, for the warm horizon, the tenant of a
// /labels (labelName "") or /label/{name}/values request answered with a
// non-empty list. It records only a single-tenant request whose auth
// fingerprint is the header-free one, so the warm, which reads as a request
// carrying nothing but X-Scope-OrgID, fills the keys this request reads.
func (p *Proxy) noteInventoryWarmTenant(r *http.Request, labelName string, answer []byte) {
	reg := p.inventoryWarm
	if reg == nil || len(answer) == 0 || metadataListPayloadEmpty(answer) {
		return
	}
	org := strings.TrimSpace(r.Header.Get("X-Scope-OrgID"))
	if strings.Contains(org, "|") || labelName == detectedLevelLabel {
		return
	}
	now := reg.clock()
	if reg.recent(org, labelName, now) {
		return
	}
	if p.fingerprintFromCtx(r.Context(), r) != p.inventoryWarmFingerprint(org) {
		return
	}
	added, evicted := reg.observe(org, labelName, now)
	if evicted {
		p.observeInternalOperation(r.Context(), "metadata_inventory_warm_tenants", "evicted", 0)
	}
	if added {
		select {
		case reg.kick <- struct{}{}:
		default:
		}
	}
}

// inventoryWarmWindow is the window the horizon keeps warm at now: from the
// hour holding the start of a "last H" window to the last sealed hour.
func (r *inventoryWarmRegistry) window(now time.Time) (start, end int64) {
	end = now.Add(-metadataInventorySealLag).Truncate(time.Hour).UnixNano()
	return end - int64(r.horizon), end
}

// warmInventoryHorizon warms the due tenants one at a time until ctx ends.
// With onlyNew it warms only tenants (or names) never warmed, at most
// inventoryWarmFirstFillsPerTick of them.
func (p *Proxy) warmInventoryHorizon(ctx context.Context, onlyNew bool) {
	reg := p.inventoryWarm
	if reg == nil || !p.metadataInventoryEnabled() {
		return
	}
	_, interval, _ := p.labelKeepWarmSchedule()
	firsts := 0
	for _, target := range reg.targets(reg.clock(), onlyNew) {
		if ctx.Err() != nil {
			return
		}
		if target.first {
			if firsts == inventoryWarmFirstFillsPerTick {
				continue
			}
			firsts++
		}
		started, began := reg.clock(), time.Now()
		err := p.warmInventoryTenant(ctx, target)
		outcome := "warmed"
		switch {
		case err == nil:
		case errors.Is(err, errInventoryWarmDeferred) || isHeavyQueryQueueFull(err):
			outcome = "deferred"
		case ctx.Err() != nil:
			outcome = "canceled"
		default:
			outcome = "error"
			p.log.Debug("metadata inventory warm failed", "error", err)
		}
		reg.finished(target.org, err, started, reg.clock(), interval)
		p.observeInternalOperation(ctx, "metadata_inventory_warm", outcome, time.Since(began))
		if outcome == "deferred" {
			return // VictoriaLogs or this replica is busy: the next tick continues
		}
	}
}

// warmInventoryTenant fills the horizon's sealed hour and day buckets of the
// tenant's label names listing and of the values listings of its names.
func (p *Proxy) warmInventoryTenant(ctx context.Context, target inventoryWarmTarget) error {
	reg := p.inventoryWarm
	req := p.inventoryWarmRequest(target.org)
	wctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	defer context.AfterFunc(ctx, cancel)()
	wctx = withInventoryWarm(withBackgroundInventory(wctx))
	wctx = context.WithValue(wctx, labelCacheBypassKey{}, true)
	wctx = context.WithValue(wctx, requestTelemetryKey, (*requestTelemetry)(nil))
	start, end := reg.window(reg.clock())
	// The label endpoints read [start, end] at millisecond precision and move
	// end to the next millisecond (lokiLabelEndToVL): end-1ms reads [start, end).
	startRaw, endRaw := strconv.FormatInt(start, 10), strconv.FormatInt(end-int64(time.Millisecond), 10)
	if _, err := p.fetchScopedLabelNames(wctx, "", startRaw, endRaw, "", false); err != nil {
		return err
	}
	vctx := withLabelValuesResponseCap(wctx, p.labelValuesMaxResponseBytes(target.org))
	for _, name := range target.names {
		var err error
		if name == "service_name" {
			// Only the derived-field listing: the /streams fallback of
			// serviceNameValues is one unbucketed full-range call.
			_, err = p.serviceNameValuesFromNativeFields(vctx, "", lokiLabelStartToVL(startRaw), lokiLabelEndToVL(endRaw))
		} else {
			_, err = p.fetchScopedLabelValues(vctx, name, "", startRaw, endRaw, "", "")
		}
		if err != nil && (ctx.Err() != nil || errors.Is(err, errInventoryWarmDeferred) || isHeavyQueryQueueFull(err)) {
			return err
		}
		// Another name's failure (a values listing over its size cap) does not
		// stop the rest.
	}
	return nil
}

// warmInventoryListing is fetchVLListing in warm mode: it fills the sealed
// hour and day buckets of the plan (a day after its hours, so it is composed
// from them) and returns the union of their listings. Every other piece is
// left to the user listings, and a listing the inventory would answer with
// one full-range call (not bucketed, or larger than a cache entry) reads
// nothing.
func (p *Proxy) warmInventoryListing(ctx context.Context, path string, params url.Values, now time.Time) ([]vlValueHits, error) {
	plan, ok := p.inventoryPlan(path, params, now)
	if !ok {
		return nil, errInventoryWarmUnplanned
	}
	_, countable := inventoryQueryShape(params.Get("query"))
	base := p.inventoryKeyBase(ctx, path, params)
	if _, oversize := p.cacheGet(ctx, p.cache, base+":oversize"); oversize {
		return nil, errInventoryWarmUnplanned
	}
	if countable {
		// One call counts the hours the warm scans or revalidates
		// (metadata_inventory_count_batch.go).
		ctx = p.withCountBatch(ctx, path, params.Get("query"), base, plan)
	}
	hour := int64(time.Hour)
	var parts [][]vlValueHits
	for _, seg := range plan {
		switch seg.level {
		case 0:
			for h := seg.start; h < seg.end; h += hour {
				if _, err := p.warmInventoryBucket(ctx, path, params, base, inventorySegment{start: h, end: h + hour, level: 1}, countable); err != nil {
					return nil, err
				}
			}
		case 1:
		default:
			continue
		}
		items, err := p.warmInventoryBucket(ctx, path, params, base, seg, countable)
		if err != nil {
			return nil, err
		}
		parts = append(parts, items)
	}
	return mergeVLValueHits(parts...), nil
}

// warmInventoryBucket makes one bucket's entry present and fresh: from memory
// when it already is, otherwise by a background read (runInventoryBackground,
// shared with any other background read of the bucket) once the replica's
// select calls drained, which it waits for.
func (p *Proxy) warmInventoryBucket(ctx context.Context, path string, params url.Values, base string, seg inventorySegment, countable bool) ([]vlValueHits, error) {
	key := inventoryBucketKey(base, seg)
	if e, ok := p.peekInventoryEntry(key); ok && p.inventoryEntryFresh(path, seg, e) {
		return e.items(), nil
	}
	if err := p.inventoryWarmYield(ctx); err != nil {
		return nil, err
	}
	var (
		items []vlValueHits
		err   error
		ran   bool
	)
	p.runInventoryBackground(ctx, key, func(bg context.Context) error {
		ran = true
		// Listings go through the metadata-scan limiter as background work:
		// skipped, never queued, when it has no slot.
		bg = context.WithValue(bg, inventoryScanKey{}, true)
		items, _, err = p.fetchInventorySegment(bg, path, withTimeRange(params, seg.start, seg.end), base, seg, countable, p.metadataScanLimiter != nil, false)
		return err
	})
	if v, running := p.inventoryInflight.Load(key); running {
		select {
		case <-v.(chan struct{}):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if ran {
		return items, err
	}
	// Another background read held the bucket (or the proxy is closing).
	if e, ok := p.peekInventoryEntry(key); ok {
		return e.items(), nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, errInventoryWarmDeferred
}

// inventoryWarmYield waits, at most inventoryWarmYieldMax, for this replica's
// VictoriaLogs select calls to drain, and fails when the metadata-scan
// limiter reports VictoriaLogs short of memory or select slots.
func (p *Proxy) inventoryWarmYield(ctx context.Context) error {
	waited := time.Duration(0)
	for wait := 25 * time.Millisecond; ; wait *= 2 {
		if !p.metadataScanLimiter.backendHealthy(ctx) {
			return errInventoryWarmDeferred
		}
		if p.selectCallsInFlight.Load() == 0 || waited >= inventoryWarmYieldMax {
			return nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
			waited += wait
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

// inventoryWarmKickDelay jitters the first warm of a new tenant.
func inventoryWarmKickDelay() time.Duration {
	return time.Duration(rand.Int64N(int64(inventoryWarmKickMaxDelay)))
}
