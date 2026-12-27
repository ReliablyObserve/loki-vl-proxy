package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// Settled answers. A request whose window ended before now minus its class's
// freshness boundary reads data that no longer changes, apart from rows that
// arrive late. Loki caches such answers and reads the newest part live
// (max_cache_freshness_per_query, max_metadata_cache_freshness,
// max_stats_cache_freshness). An operator may keep these answers longer than
// near-now answers with -cache-answer-settled-ttl-<class>
// (Config.AnswerCacheSettledTTLs). The near-now TTL (-cache-answer-ttl-<class>)
// stays shorten-only, so a near-now answer never becomes staler than the
// built-in TTL allows. Unset, every TTL and every key is that of a proxy
// without the setting.

// AnswerCacheSettledTTLCeiling is the longest settled TTL accepted:
// VictoriaLogs' default retention (-retentionPeriod=7d). The proxy cannot read
// the retention of the VictoriaLogs it reads, so the operator keeps the value
// at or below it.
const AnswerCacheSettledTTLCeiling = 7 * 24 * time.Hour

// answerSettledBoundaryFloor is the least time after its end before a window
// is settled, whatever the boundary flags say: Loki's default
// max_cache_freshness_per_query and max_stats_cache_freshness (10m).
const answerSettledBoundaryFloor = 10 * time.Minute

// answerSettledEpochTTL keeps a tenant's delete epoch longer than any settled
// answer can live.
const answerSettledEpochTTL = 2 * AnswerCacheSettledTTLCeiling

// answerSettledEpochRecheck is how often a replica reads a tenant's delete
// epoch again, so a delete on another replica reaches it.
const answerSettledEpochRecheck = time.Minute

// answerSettledEpochMemoMax is the size of the per-tenant memo of epochs a
// replica keeps. Past it, the tenants with no delete are dropped (they are
// read again). No client answer depends on it.
const answerSettledEpochMemoMax = 4096

// answerSettledEpochKeyPrefix keys a tenant's epoch: "<gen>,<deleted>".
const answerSettledEpochKeyPrefix = "settled-epoch:v2:"

// The delete quiet period (-cache-answer-settled-delete-quiet-period) is how
// long after a delete request a tenant's answers are cached as near-now
// answers. VictoriaLogs runs a delete task in the background, so an answer
// read while the task runs may still hold rows the task removes later. Such an
// answer must not be kept for a settled TTL. The period must cover the time a
// delete task runs.
const (
	// DefaultAnswerSettledDeleteQuiet is the default quiet period.
	DefaultAnswerSettledDeleteQuiet = time.Hour
	// AnswerSettledDeleteQuietMin is the shortest quiet period accepted: the
	// epoch recheck interval. A shorter period ends before the other replicas
	// can know of the delete.
	AnswerSettledDeleteQuietMin = time.Minute
	// AnswerSettledDeleteQuietMax is the longest quiet period accepted: the
	// settled TTL ceiling. A longer period changes nothing a settled TTL can
	// keep.
	AnswerSettledDeleteQuietMax = AnswerCacheSettledTTLCeiling
)

// ValidateAnswerCacheSettledDeleteQuiet checks the quiet period setting: a
// value from AnswerSettledDeleteQuietMin to AnswerSettledDeleteQuietMax is
// accepted, anything else is refused.
func ValidateAnswerCacheSettledDeleteQuiet(d time.Duration) error {
	if d < AnswerSettledDeleteQuietMin || d > AnswerSettledDeleteQuietMax {
		return fmt.Errorf("settled answer delete quiet period is %s: must be from %s to %s (it must cover the time a VictoriaLogs delete task runs, so a short value can keep rows a running delete has not removed yet)", d, AnswerSettledDeleteQuietMin, AnswerSettledDeleteQuietMax)
	}
	return nil
}

// AnswerCacheSettledBoundaryFlag names the flag that sets when a window of
// class is settled: the flag of Loki's matching freshness limit.
func AnswerCacheSettledBoundaryFlag(class string) string {
	switch class {
	case "labels", "label_values", "series":
		return "max-metadata-cache-freshness"
	case "index_stats", "volume", "volume_range":
		return "max-stats-cache-freshness"
	}
	return "query-range-freshness"
}

// answerNearNowTTL is the TTL of a near-now answer of class: the built-in TTL,
// or the shorter -cache-answer-ttl-<class> setting (shortened, 0 when unset).
func answerNearNowTTL(class string, shortened time.Duration) time.Duration {
	builtin, _ := AnswerCacheTTLMax(class)
	if shortened > 0 && shortened < builtin {
		return shortened
	}
	return builtin
}

// ValidateAnswerCacheSettledTTL checks one settled TTL setting against the
// class's near-now TTL (shortened is the class's -cache-answer-ttl-<class>
// value, 0 when unset): 0 keeps the near-now TTL, a value from the near-now
// TTL up to AnswerCacheSettledTTLCeiling is accepted, anything else is refused.
func ValidateAnswerCacheSettledTTL(class string, settled, shortened time.Duration) error {
	if _, ok := AnswerCacheTTLMax(class); !ok {
		return fmt.Errorf("unknown answer cache TTL class %q", class)
	}
	nearNow := answerNearNowTTL(class, shortened)
	switch {
	case settled < 0:
		return fmt.Errorf("settled answer cache TTL of %s is %s: must be >= 0 (0 keeps the near-now TTL %s)", class, settled, nearNow)
	case settled > 0 && settled < nearNow:
		return fmt.Errorf("settled answer cache TTL of %s is %s, shorter than its near-now TTL %s: a settled answer is kept at least as long as a near-now one (-cache-answer-ttl-%s shortens the near-now TTL)", class, settled, nearNow, strings.ReplaceAll(class, "_", "-"))
	case settled > AnswerCacheSettledTTLCeiling:
		return fmt.Errorf("settled answer cache TTL of %s is %s, longer than the ceiling %s (VictoriaLogs' default retention): keep it at or below the retention of the VictoriaLogs the proxy reads", class, settled, AnswerCacheSettledTTLCeiling)
	}
	return nil
}

// newAnswerSettledTTLs validates the settled settings against the near-now
// settings and keeps the ones longer than the near-now TTL. A class at 0 or at
// its near-now TTL is not kept, so its TTLs and keys stay those of a proxy
// without the setting.
func newAnswerSettledTTLs(settings, shortened map[string]time.Duration) (map[string]time.Duration, error) {
	var out map[string]time.Duration
	for class, ttl := range settings {
		if err := ValidateAnswerCacheSettledTTL(class, ttl, shortened[class]); err != nil {
			return nil, err
		}
		if ttl <= answerNearNowTTL(class, shortened[class]) {
			continue
		}
		if out == nil {
			out = make(map[string]time.Duration, len(settings))
		}
		out[class] = ttl
	}
	return out, nil
}

// answerSettledBoundary is how long after its end a window of endpoint is
// settled: the class's freshness flag, never less than the near-now window of
// the class (so no request is both near-now and settled) nor than
// answerSettledBoundaryFloor.
func (p *Proxy) answerSettledBoundary(endpoint string) time.Duration {
	var boundary time.Duration
	switch AnswerCacheSettledBoundaryFlag(endpoint) {
	case "max-metadata-cache-freshness":
		boundary = p.metadataCacheFreshness
	case "max-stats-cache-freshness":
		boundary = p.maxStatsCacheFreshness
	default:
		boundary = p.queryRangeFreshness
	}
	if window, ok := p.nearNowWindow(endpoint); ok {
		boundary = max(boundary, window)
	}
	return max(boundary, answerSettledBoundaryFloor)
}

// requestEndRaw is the end of r's window as the client sent it: time for an
// instant query, end (or to) otherwise, and the end before a move onto the
// step grid. "" means now.
func requestEndRaw(r *http.Request, endpoint string) string {
	var endRaw string
	if endpoint == "query" {
		endRaw = strings.TrimSpace(r.FormValue("time"))
	} else {
		endRaw = strings.TrimSpace(firstNonEmpty(r.FormValue("end"), r.FormValue("to")))
	}
	if raw, aligned := stepAlignedRawEnd(r); aligned {
		endRaw = raw
	}
	return endRaw
}

// settledAnswer is how a settled request's answer is cached: for ttl, under
// keys that carry fence.
type settledAnswer struct {
	ttl   time.Duration
	fence string
}

// settledAnswerFor reports whether r's answer on endpoint is settled and, if
// so, its TTL and key fence. It does no work while the class has no settled
// TTL. A missing or unparsable end is near-now. The window is settled when its
// end lies more than answerSettledBoundary before now (cache.Now, the clock
// of cache expiry) and no tenant of the request had a delete request within
// the delete quiet period.
func (p *Proxy) settledAnswerFor(endpoint string, r *http.Request) (settledAnswer, bool) {
	if p == nil || len(p.answerSettledTTLs) == 0 || r == nil {
		return settledAnswer{}, false
	}
	class, ok := p.answerSettledTTLs[endpoint]
	if !ok {
		return settledAnswer{}, false
	}
	endRaw := requestEndRaw(r, endpoint)
	if endRaw == "" {
		return settledAnswer{}, false
	}
	endNs, ok := parseLokiTimeToUnixNano(endRaw)
	if !ok {
		return settledAnswer{}, false
	}
	now := cache.Now().UnixNano()
	if now-endNs <= int64(class.boundary) {
		return settledAnswer{}, false
	}
	fence, ok := p.settledAnswerFence(r, class.prefix, now)
	if !ok {
		return settledAnswer{}, false
	}
	return settledAnswer{ttl: class.ttl, fence: fence}, true
}

// answerSettledClass is a class's settled TTL, its boundary and the fixed
// start of its key fence, set once in New.
type answerSettledClass struct {
	ttl, boundary time.Duration
	prefix        string // "@settled=<ttl>,<boundary>,q<delete quiet period>"
}

// settleAnswerClasses turns the kept settled TTLs into their classes, once
// the proxy's freshness settings are set.
func (p *Proxy) settleAnswerClasses(ttls map[string]time.Duration) map[string]answerSettledClass {
	if len(ttls) == 0 {
		return nil
	}
	out := make(map[string]answerSettledClass, len(ttls))
	for class, ttl := range ttls {
		boundary := p.answerSettledBoundary(class)
		out[class] = answerSettledClass{ttl: ttl, boundary: boundary,
			prefix: "@settled=" + ttl.String() + "," + boundary.String() + ",q" + p.answerSettledDeleteQuiet.String()}
	}
	return out
}

// settledAnswerFence is appended to the cache keys of a settled answer in
// every tier (memory, disk, peers). It carries what decides how long such an
// entry may be served: the settled TTL, the boundary and the delete quiet
// period (prefix: a replica with another setting never serves the entry past
// its own TTL, one read before its own boundary, or one read inside its own
// quiet period), the key generation of each tenant of the request (a delete
// through the proxy, or a lost epoch entry, makes the tenant's settled entries
// unreachable; answerEpochs), and a digest of the routing scope (a tenant map,
// field mapping or backend change does the same). '@' never appears in an
// encoded query string. It reports false when a tenant of the request had a
// delete request within the delete quiet period, and when the request names
// more tenants than -multi-tenant-max-fanout.
func (p *Proxy) settledAnswerFence(r *http.Request, prefix string, now int64) (string, bool) {
	org := r.Header.Get("X-Scope-OrgID")
	// The handler refuses a request with more tenants than
	// -multi-tenant-max-fanout (handleMultiTenantFanout). Such a request is
	// not settled, so a crafted header reads no epoch: one cache lookup per
	// member would come before that refusal.
	if strings.Count(org, "|") >= p.limitsRef().MultiTenantFanout {
		return "", false
	}
	var buf [128]byte
	b := append(buf[:0], prefix...)
	b = append(b, ",e"...)
	for rest, more := org, true; more; {
		var tenant string
		tenant, rest, more = strings.Cut(rest, "|")
		epoch := p.answerEpochs.epoch(tenant)
		// Only a delete starts the quiet period: a tenant with no delete, or
		// one whose epoch entry was lost, is never inside it.
		if epoch.deleted != 0 && now-epoch.deleted < int64(p.answerSettledDeleteQuiet) {
			return "", false
		}
		b = strconv.AppendInt(b, epoch.gen, 36)
		if more {
			b = append(b, '.')
		}
	}
	b = append(b, ",s"...)
	b = p.appendSettledScope(r.Context(), b, org)
	return string(b), true
}

// appendSettledScope appends 16 hex digits of a digest of the request's
// routing namespace (tenant map, field mappings, label style, backend) and
// tenant.
func (p *Proxy) appendSettledScope(ctx context.Context, b []byte, org string) []byte {
	routing := p.routingForContext(ctx)
	namespace := routing.namespace
	if namespace == "" {
		namespace = p.buildRoutingNamespace(routing)
	}
	var in [192]byte
	h := append(append(append(in[:0], namespace...), '\n'), org...)
	sum := sha256.Sum256(h)
	return hex.AppendEncode(b, sum[:8])
}

// recordSettledAnswer counts a request of a class with a settled TTL by the
// first lookup of the Loki answer cache: a settled hit, a settled miss (a
// request that then joins an identical one in flight counts as a miss), or a
// request that was not settled.
func (p *Proxy) recordSettledAnswer(endpoint string, settled, served bool) {
	result := metrics.SettledAnswerNotSettled
	switch {
	case settled && served:
		result = metrics.SettledAnswerHit
	case settled:
		result = metrics.SettledAnswerMissSettled
	}
	p.metrics.RecordSettledAnswer(endpoint, result)
}

// settledReadCache applies a settled answer to a read cache key and TTL: the
// key gains the fence and the TTL becomes the longer of ttl (the class's,
// window-scaled for the detected classes) and the settled TTL. A near-now
// request keeps both.
func (p *Proxy) settledReadCache(endpoint string, r *http.Request, key string, ttl time.Duration) (string, time.Duration, bool) {
	settled, ok := p.settledAnswerFor(endpoint, r)
	if !ok {
		return key, ttl, false
	}
	return key + settled.fence, max(ttl, settled.ttl), true
}

// Only a complete answer is kept for a settled TTL. A degraded answer stays
// in each cache layer for that layer's near-now TTL, as on a proxy without
// the setting, so a repeat after it asks VictoriaLogs again:
//   - a partial query_range answer (partialResponseHeader,
//     -query-range-partial-responses);
//   - a Drilldown answer built after its scan ran out of
//     -drilldown-scan-timeout (detected fields and field values);
//   - a detected labels answer whose level and service_name scan failed.
//
// A handler marks such an answer with keepAnswerNearNow. The Loki answer
// cache (compatCacheMiss) and the read caches of the Drilldown handlers each
// put a mark in the request context (withAnswerNearNowMark) and read it
// before they store.

// partialResponseHeader marks a query_range answer that lacks the windows
// VictoriaLogs failed to answer (query_range_windowing.go).
const partialResponseHeader = "X-Loki-VL-Partial-Response"

// answerNearNowMark is set when the answer of a request is degraded. A mark
// set through a context also sets the marks of the contexts it was made
// under.
type answerNearNowMark struct {
	set    atomic.Bool
	parent *answerNearNowMark
}

type answerNearNowCtxKey struct{}

// withAnswerNearNowMark returns ctx with a new mark under the mark ctx
// carries.
func withAnswerNearNowMark(ctx context.Context) (context.Context, *answerNearNowMark) {
	parent, _ := ctx.Value(answerNearNowCtxKey{}).(*answerNearNowMark)
	m := &answerNearNowMark{parent: parent}
	return context.WithValue(ctx, answerNearNowCtxKey{}, m), m
}

// keepAnswerNearNow marks the answer of the request ctx belongs to as
// degraded: no cache layer keeps it for a settled TTL. Without a mark in ctx
// (no settled request) it does nothing.
func keepAnswerNearNow(ctx context.Context) {
	m, _ := ctx.Value(answerNearNowCtxKey{}).(*answerNearNowMark)
	for ; m != nil; m = m.parent {
		m.set.Store(true)
	}
}

// marked reports whether the answer was marked as degraded.
func (m *answerNearNowMark) marked() bool { return m != nil && m.set.Load() }

// settledStoreTTL is the TTL a read cache stores an answer for: ttl, or
// nearNow when the answer was marked as degraded.
func settledStoreTTL(ttl, nearNow time.Duration, m *answerNearNowMark) time.Duration {
	if m.marked() && nearNow < ttl {
		return nearNow
	}
	return ttl
}

// answerEpochs holds each tenant's settled epoch. The epoch has two values:
//   - gen, the key generation: a value that is never 0, set at the tenant's
//     first settled request. Each delete request sets a new one, and so does
//     a lost entry. The settled keys carry it.
//   - deleted, the time of the newest delete request for the tenant that this
//     replica knows of (0 for none). Only a delete request sets it, and only it
//     starts the delete quiet period.
//
// The epoch is an entry of the primary cache (memory, disk and, with peer
// write-through, the key's owner), read again every answerSettledEpochRecheck.
// A lost entry (evicted, purged, a restart without disk) gets a new gen, never
// an old one: the tenant's settled entries are then cold misses, never answers
// from before a delete, and no quiet period starts. Of two epochs, the one
// with the later delete wins and gen breaks a tie (newerThan). So an epoch
// never goes back on a replica: when the cache holds an older epoch than the
// replica knows of, the replica writes its own again.
type answerEpochs struct {
	c  *cache.Cache
	mu sync.Mutex
	m  map[string]answerEpoch
}

type answerEpoch struct {
	gen, deleted int64
	readAt       int64
	// Process-local only. A generation recovered from storage must never
	// serve as the replacement for a lost entry.
	fromMiss bool
}

// newerThan reports whether e is a later epoch than o: a later delete, or the
// same delete under a larger generation.
func (e answerEpoch) newerThan(o answerEpoch) bool {
	if e.deleted != o.deleted {
		return e.deleted > o.deleted
	}
	return e.gen > o.gen
}

func (e answerEpoch) encode() []byte {
	b := strconv.AppendInt(nil, e.gen, 10)
	b = append(b, ',')
	return strconv.AppendInt(b, e.deleted, 10)
}

// decodeAnswerEpoch reads a stored epoch. An entry with no valid generation is
// a lost entry.
func decodeAnswerEpoch(raw []byte) (answerEpoch, bool) {
	genRaw, deletedRaw, ok := strings.Cut(string(raw), ",")
	if !ok {
		return answerEpoch{}, false
	}
	gen, err1 := strconv.ParseInt(genRaw, 10, 64)
	deleted, err2 := strconv.ParseInt(deletedRaw, 10, 64)
	if err1 != nil || err2 != nil || gen <= 0 || deleted < 0 {
		return answerEpoch{}, false
	}
	return answerEpoch{gen: gen, deleted: deleted}, true
}

func newAnswerEpochs(c *cache.Cache) *answerEpochs {
	return &answerEpochs{c: c, m: map[string]answerEpoch{}}
}

func answerEpochKey(org string) string { return answerSettledEpochKeyPrefix + org }

// stored reads the tenant's epoch from the cache.
func (e *answerEpochs) stored(org string) (answerEpoch, bool) {
	raw, found := e.c.Get(answerEpochKey(org))
	if !found {
		return answerEpoch{}, false
	}
	return decodeAnswerEpoch(raw)
}

// epoch is the tenant's epoch, read from the cache at most once per
// answerSettledEpochRecheck.
func (e *answerEpochs) epoch(org string) answerEpoch {
	if e == nil {
		return answerEpoch{}
	}
	now := cache.Now().UnixNano()
	e.mu.Lock()
	cur, ok := e.m[org]
	e.mu.Unlock()
	if ok && now-cur.readAt < int64(answerSettledEpochRecheck) {
		return cur
	}
	stored, found := e.stored(org)
	return e.finishEpochRead(org, now, cur.gen, stored, found)
}

func (e *answerEpochs) finishEpochRead(org string, now, observedGen int64, stored answerEpoch, found bool) answerEpoch {
	e.mu.Lock()
	cur := e.m[org] // a delete may have moved it meanwhile
	// Two cold readers can both miss storage before either publishes.
	// Reuse only a generation installed during this lookup, never the
	// expired generation we saw on entry. A newer stored delete still wins.
	if !found && cur.fromMiss && cur.gen != observedGen && cache.Now().UnixNano()-cur.readAt < int64(answerSettledEpochRecheck) {
		e.mu.Unlock()
		return cur
	}
	next := cur
	switch {
	case !found:
		// A lost entry: a new generation. The memo's own generation may be one
		// from before a delete made on another replica, so it is never written
		// back. The delete time the memo knows of is kept.
		next.gen = max(now, cur.gen+1)
	case stored.newerThan(cur):
		next = stored
	}
	next.readAt = now
	next.fromMiss = !found
	if len(e.m) >= answerSettledEpochMemoMax {
		for tenant, known := range e.m {
			if known.deleted == 0 {
				delete(e.m, tenant)
			}
		}
	}
	e.m[org] = next
	e.mu.Unlock()
	if !found || next.newerThan(stored) {
		e.c.SetWithTTL(answerEpochKey(org), next.encode(), answerSettledEpochTTL)
	}
	return next
}

// bump starts a new epoch for each tenant of org (a delete request): a new
// generation, so the tenants' settled answers are not read again, and the
// delete time, which starts the quiet period. Both are later than any epoch
// the replica knows of or the cache holds. The new epoch is stored like any
// entry: in memory, on disk, and on its owner with peer write-through.
func (e *answerEpochs) bump(org string) {
	if e == nil {
		return
	}
	now := cache.Now().UnixNano()
	for _, tenant := range strings.Split(org, "|") {
		stored, _ := e.stored(tenant)
		e.mu.Lock()
		known := e.m[tenant]
		if stored.newerThan(known) {
			known = stored
		}
		next := answerEpoch{gen: max(now, known.gen+1), deleted: max(now, known.deleted+1), readAt: now}
		e.m[tenant] = next
		e.mu.Unlock()
		e.c.SetWithTTL(answerEpochKey(tenant), next.encode(), answerSettledEpochTTL)
	}
}
