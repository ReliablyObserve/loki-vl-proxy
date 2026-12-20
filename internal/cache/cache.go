package cache

import (
	"container/list"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type entry struct {
	value     []byte
	expiresAt time.Time
	sizeBytes int
	// storedAt is when this replica stored the value, the zero time when the
	// store time is unknown (a copy promoted from disk keeps only its expiry).
	storedAt time.Time
	// memOnly marks a value its writer keeps in memory only
	// (SetLocalOnlyWithTTL): a peer that fetches it keeps it off its disk too.
	memOnly bool
	shadow  bool
	// restorable marks a memory-only answer a shutdown flush may keep for a
	// process of the same build and configuration (SetLocalOnlyRestorableWithTTL).
	restorable bool
	// sourceExpiresAt is a source deadline, distinct from short shadow residency.
	// Zero means residency TTL is also the source validity; unknown age stays -1.
	sourceExpiresAt int64
}

type tierStats struct {
	requests  atomic.Int64
	hits      atomic.Int64
	misses    atomic.Int64
	staleHits atomic.Int64
}

type TierStatsSnapshot struct {
	Requests  int64
	Hits      int64
	Misses    int64
	StaleHits int64
	Evictions int64
}

type StatsSnapshot struct {
	// L0 is the lightweight per-key hotness index used by peer hot-key
	// read-ahead. It is NOT a cache tier in the lookup chain (L1 → L2 →
	// L3 → backend) — `Requests` counts how many cache lookups (across
	// any tier) touched the hot index, `Hits` counts the lookups where
	// the key was already present in the hot map (i.e. was hot), and
	// `Objects` reports the current bounded hot-key population.
	// Surfaced as `loki_vl_proxy_cache_tier_*` series with `tier="l0"`
	// so dashboards can show hotness coverage alongside the real cache
	// tiers without inventing a parallel metric family.
	L0                 TierStatsSnapshot
	L1                 TierStatsSnapshot
	L2                 TierStatsSnapshot
	L3                 TierStatsSnapshot
	BackendFallthrough int64
	Entries            int
	Bytes              int
	DiskEntries        int
	DiskBytes          int64
	// HotEntries is the current bounded population of the L0 hot-key
	// index. Equivalent of `loki_vl_proxy_cache_objects{tier="l0"}`.
	HotEntries int
	// Handover is the restart hand-over's state (handover.go).
	Handover HandoverStats
}

// Cache is an in-memory TTL cache with per-key TTL override, max entries, and max bytes.
// Supports optional L2 disk cache and L3 peer cache for distributed fleet operation.
// Lookup order: L1 (in-memory) → L2 (disk) → L3 (peer) → VL backend.
type Cache struct {
	mu             sync.RWMutex
	entries        map[string]entry
	defaultTTL     time.Duration
	maxEntries     int
	maxBytes       int
	shadowBytes    int
	shadowEntries  int
	shadowList     segList // non-owner shadows, most recently used first
	diskGeneration uint64  // guarded by mu; fences L2 results crossing a local purge
	diskPurges     uint64  // overlapping local purges keep promotion disabled until all finish
	curBytes       int
	disabled       bool
	l2             *DiskCache    // optional L2 disk cache
	l3             *PeerCache    // optional L3 peer fleet cache
	done           chan struct{} // signals cleanup goroutine to stop

	// LRU ordering: front = most recently used, back = least recently used
	lruList  *list.List               // doubly-linked list of *lruEntry
	lruIndex map[string]*list.Element // key → list element for O(1) lookup
	hot      map[string]hotStat       // lightweight per-key hotness index for peer read-ahead
	hotMax   int                      // cap hot index growth
	hotOn    bool                     // only enabled when peer hot read-ahead is enabled
	// hits counts each entry's memory hits for the restart hand-over, off
	// unless EnableHandoverHits was called (hitsOn). hitsMu guards the map, not
	// mu, so the promoter counts outside the lock readers wait for; lock order
	// is mu, then hitsMu.
	hitsOn        atomic.Bool
	hitsMu        sync.Mutex
	hits          map[string]uint32
	startupTimers []*time.Timer
	handoverStats handoverCounters

	// promoteBuf is a lossy ring buffer for deferred LRU promotion.
	// Reads use RLock and send the accessed key here; a background goroutine
	// drains it under write lock. Capacity is intentionally fixed: if full,
	// the promotion is silently dropped — eviction accuracy degrades slightly
	// but read concurrency is fully preserved.
	promoteBuf chan string
	// promoteFlush serializes test drain requests through the promoter goroutine
	// so drainPromotions can guarantee all dequeued items are committed.
	promoteFlush chan chan struct{}

	semanticLayer Layer
	layerL1       [LayerCount]layerTierStats
	layerL3       [LayerCount]layerTierStats

	// Stats
	Hits      atomic.Int64
	Misses    atomic.Int64
	Evictions atomic.Int64

	l0Stats            tierStats // hot-index hit/miss/request counters; NOT a lookup tier
	l1Stats            tierStats
	l2Stats            tierStats
	l3Stats            tierStats
	backendFallthrough atomic.Int64

	// signals are why entries leave or never enter L1 and the copies from
	// lower tiers (eviction_signals.go), allocated apart so the counters a
	// scrape reads share no cache line with the fields every lookup writes.
	signals *cacheSignals

	// retention is the reuse-aware retention policy (retention.go), nil for
	// plain LRU: the default, and every cache SetRetention was not called on.
	retention *retentionState
	// sizing are the sizing signals (sizing_signals.go), nil unless enabled;
	// set once by EnableSizingSignals before the cache is shared.
	sizing *sizingSignals
	// segFree are segment nodes of removed entries kept for reuse (at most
	// segFreeMax), so a cache that evicts as it stores allocates no node.
	segFree  *segNode
	segFreeN int
}

// MaxEntries is the memory tier's entry bound (-cache-max), 0 for a disabled cache.
func (c *Cache) MaxEntries() int {
	if c == nil || c.disabled {
		return 0
	}
	return c.maxEntries
}

// MaxEntrySizeBytes returns the largest object this cache will retain.
// Entries larger than this threshold are rejected to protect the cache from
// a single oversized response consuming a disproportionate share of memory.
func (c *Cache) MaxEntrySizeBytes() int {
	if c == nil || c.disabled || c.maxBytes <= 0 {
		return 0
	}
	return c.maxBytes / 10
}

type lruEntry struct {
	key string
	// node links the entry into its segment list: the shadow list for a
	// non-owner shadow, the probation or protected list under the retention
	// policy (seg says which); nil when the entry is in none (plain LRU, or an
	// entry the restart warm-up admitted). Allocated once per entry: moving
	// between segments relinks it.
	node *segNode
	// admitted is when the value entered L1 (unix seconds, wrapping) and hits
	// the promotions the promoter applied since (saturating): the age and hits
	// at eviction. The promotion buffer is lossy and Peek does not promote, so
	// hits is a lower bound. The fields keep the node in its 32-byte size class.
	admitted uint32
	hits     uint16
	seg      segment
}

type hotStat struct {
	score      uint64
	lastAccess int64
	tenant     string
}

// HotKeySnapshot captures a hot key candidate for bounded peer read-ahead.
type HotKeySnapshot struct {
	Key            string
	Tenant         string
	Score          uint64
	SizeBytes      int
	RemainingTTLMS int64
}

const nonOwnerShadowMaxTTL = 30 * time.Second
const defaultHotIndexMaxEntries = 50000
const maxHotIndexQueryLimit = 2000

// DiskMinTTL returns the attached L2 disk cache's minimum write TTL, or 0.
func (c *Cache) DiskMinTTL() time.Duration {
	if c == nil {
		return 0
	}
	return c.l2.MinTTL()
}

// SetL2 attaches an L2 disk cache. On L1 miss, L2 is checked.
// On L1 set, values are also written to L2.
func (c *Cache) SetL2(dc *DiskCache) {
	if c == nil || c.disabled {
		return
	}
	c.l2 = dc
}

// SetL3 attaches an L3 peer cache for distributed fleet operation.
// On L1+L2 miss, the owning peer is queried before hitting VL.
func (c *Cache) SetL3(pc *PeerCache) {
	if c == nil || c.disabled {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.l3 = pc
	c.hotOn = pc != nil && pc.readAheadEnabled
	if !c.hotOn {
		c.hot = make(map[string]hotStat)
	}
	if pc != nil {
		pc.AttachLocalCache(c)
	}
}

func NewDisabled() *Cache {
	c := &Cache{disabled: true, done: make(chan struct{})}
	close(c.done)
	return c
}

func New(ttl time.Duration, maxEntries int) *Cache {
	return NewWithMaxBytes(ttl, maxEntries, 256*1024*1024) // 256MB default
}

func NewWithMaxBytes(ttl time.Duration, maxEntries, maxBytes int) *Cache {
	return newWithMaxBytesForLayer(ttl, maxEntries, maxBytes, LayerUnknown)
}

func newWithMaxBytesForLayer(ttl time.Duration, maxEntries, maxBytes int, layer Layer) *Cache {
	c := &Cache{
		semanticLayer: layer,

		entries:      make(map[string]entry),
		defaultTTL:   ttl,
		maxEntries:   maxEntries,
		maxBytes:     maxBytes,
		done:         make(chan struct{}),
		lruList:      list.New(),
		lruIndex:     make(map[string]*list.Element),
		hot:          make(map[string]hotStat),
		hotMax:       defaultHotIndexMaxEntries,
		promoteBuf:   make(chan string, 512),
		promoteFlush: make(chan chan struct{}, 1),
		signals:      &cacheSignals{},
	}
	go c.cleanup()
	go c.runPromoter()
	return c
}

// runPromoter drains promoteBuf and applies deferred LRU updates under write lock.
// This lets the hot read path use RLock instead of Lock.
func (c *Cache) runPromoter() {
	applyKey := func(key string) {
		c.mu.Lock()
		elem, found := c.lruIndex[key]
		if found {
			data := elem.Value.(*lruEntry)
			if data.hits < math.MaxUint16 {
				data.hits++
			}
			c.lruList.MoveToFront(elem)
			c.hitSegmentLocked(data)
		}
		if c.hotOn {
			c.recordHotLocked(key)
		}
		c.mu.Unlock()
		if found && c.hitsOn.Load() {
			c.hitsMu.Lock()
			c.hits[key]++
			c.hitsMu.Unlock()
		}
	}
	for {
		select {
		case key := <-c.promoteBuf:
			applyKey(key)
		case doneCh := <-c.promoteFlush:
			// Drain all remaining buffered promotions, then signal the caller.
			func() {
				for {
					select {
					case key := <-c.promoteBuf:
						applyKey(key)
					default:
						close(doneCh)
						return
					}
				}
			}()
		case <-c.done:
			return
		}
	}
}

// drainPromotions applies all pending deferred LRU promotions synchronously.
// Only used in tests that assert on LRU eviction order or hot-index state.
// Sends a flush request through the promoter goroutine so that all items
// dequeued before this call (including ones mid-flight in the goroutine)
// are guaranteed to be committed before this function returns.
func (c *Cache) drainPromotions() {
	doneCh := make(chan struct{})
	c.promoteFlush <- doneCh
	<-doneCh
}

// Close stops the background cleanup goroutine.
func (c *Cache) Close() {
	if c == nil || c.disabled {
		return
	}
	select {
	case <-c.done:
	default:
		close(c.done)
	}
	c.mu.Lock()
	for _, t := range c.startupTimers {
		t.Stop()
	}
	c.mu.Unlock()
	if s := c.sizing; s != nil {
		s.stop()
	}
}

// Peek returns a fresh value from the memory tier without promoting it in
// the LRU order (no promoter wake-up): for small companion entries read next
// to an entry that was just promoted, which may be evicted first and are
// then rebuilt by their reader.
func (c *Cache) Peek(key string) (value []byte, found bool) {
	if c == nil || c.disabled {
		return nil, false
	}
	defer func() { c.layerL1[c.layer(key)].lookup(value, found, false) }()
	c.mu.RLock()
	e, ok := c.entries[key]
	c.mu.RUnlock()
	if !ok || !e.expiresAt.After(clockNow()) {
		return nil, false
	}
	c.Hits.Add(1)
	return e.value, true
}

// GetLocal reads the memory tier, then the disk tier (promoting a disk hit to
// memory with the TTL it has left), and never asks the peers: for a caller
// that checks often whether it already holds an entry, such as a background
// fill deciding what to read.
func (c *Cache) GetLocal(key string) ([]byte, bool) {
	if c == nil || c.disabled {
		return nil, false
	}
	if v, ok := c.Peek(key); ok {
		return v, true
	}
	if c.l2 == nil {
		return nil, false
	}
	v, _, ok := c.getDiskWithTTL(key)
	return v, ok
}

// GetWithTTL returns the value and remaining TTL for a key.
// Returns (nil, 0, false) on miss.
// Uses RLock for the hot read path; LRU promotion is deferred to the promoter goroutine.
func (c *Cache) GetWithTTL(key string) (value []byte, ttl time.Duration, found bool) {
	if c == nil || c.disabled {
		return nil, 0, false
	}
	defer func() { c.layerL1[c.layer(key)].lookup(value, found, false) }()

	c.mu.RLock()
	e, ok := c.entries[key]
	if ok {
		remaining := e.expiresAt.Sub(clockNow())
		if remaining > 0 {
			v := e.value
			c.mu.RUnlock()
			c.Hits.Add(1)
			select {
			case c.promoteBuf <- key:
			default:
			}
			return v, remaining, true
		}
	}
	c.mu.RUnlock()
	return nil, 0, false
}

// GetSharedWithTTL returns the value and remaining TTL across the full fresh-cache stack.
// Lookup order is L1 memory -> L2 disk -> L3 peer. Hits from lower tiers are promoted
// into local L1 only so read reuse improves without forcing extra disk or peer writes.
func (c *Cache) GetSharedWithTTL(key string) ([]byte, time.Duration, string, bool) {
	v, ttl, _, tier, ok := c.GetSharedWithAge(key)
	return v, ttl, tier, ok
}

// GetSharedWithAge is GetSharedWithTTL plus the entry's age on this replica:
// the time since it was stored in memory, or -1 when unknown (a disk copy
// keeps only its expiry, and a peer's or read-ahead copy only what is left of
// the owner's TTL). Callers that need freshness use the age instead of
// deriving it from a TTL: an entry stored with a shorter TTL than the caller
// assumes (an empty answer, a non-owner shadow copy) would look old.
func (c *Cache) GetSharedWithAge(key string) ([]byte, time.Duration, time.Duration, string, bool) {
	if c == nil || c.disabled {
		return nil, 0, 0, "", false
	}
	if v, ttl, age, ok := c.getL1WithAge(key); ok {
		c.recordTierRequest("l1")
		c.recordTierHit("l1")
		c.Hits.Add(1)
		c.sizingLookup(key, "l1_memory", v)
		return v, ttl, age, "l1_memory", true
	}
	c.recordTierRequest("l1")
	c.recordTierMiss("l1")

	if c.l2 != nil {
		c.recordTierRequest("l2")
		if v, ttl, ok := c.getDiskWithTTL(key); ok {
			c.recordTierHit("l2")
			c.Hits.Add(1)
			c.sizingLookup(key, "l2_disk", v)
			return v, ttl, -1, "l2_disk", true
		}
		c.recordTierMiss("l2")
	}

	if c.l3 != nil {
		c.recordTierRequest("l3")
		if v, remainingTTL, memOnly, ok := c.getPeerReplica(key); ok {
			shadowTTL := remainingTTL
			if shadowTTL <= 0 {
				shadowTTL = 30 * time.Second
			}
			// The owner stored the value earlier and reports only what is left of
			// its TTL: the age is unknown here (-1), so callers derive it from the
			// TTL, which is exact because the owner stores with the same TTL.
			c.storePeerCopy(key, v, shadowTTL, memOnly)
			c.recordTierHit("l3")
			c.Hits.Add(1)
			c.sizingLookup(key, "l3_peer", v)
			return v, shadowTTL, -1, "l3_peer", true
		}
		c.recordTierMiss("l3")
	}

	c.backendFallthrough.Add(1)
	c.Misses.Add(1)
	c.sizingLookup(key, "", nil)
	return nil, 0, 0, "", false
}

// GetStaleWithTTL returns a locally retained value even if its TTL has expired.
// The returned TTL may be negative when the entry is stale. This never falls
// back to L2/L3 because stale-on-error is only intended to reuse the serving
// replica's last known-good payload.
func (c *Cache) GetStaleWithTTL(key string) (value []byte, ttl time.Duration, found bool) {
	if c == nil || c.disabled {
		return nil, 0, false
	}
	defer func() { c.layerL1[c.layer(key)].lookup(value, found, ttl <= 0) }()

	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.entries[key]
	if !ok {
		return nil, 0, false
	}
	return e.value, e.expiresAt.Sub(clockNow()), true
}

// GetRecoverableStaleWithTTL returns the last known-good value from local memory or local disk.
// It never reads peers for stale data, which keeps degraded-path fallback local-first.
func (c *Cache) GetRecoverableStaleWithTTL(key string) ([]byte, time.Duration, string, bool) {
	return c.GetRecoverableStaleWithTTLMatching(key, nil)
}

// GetRecoverableStaleWithTTLMatching is GetRecoverableStaleWithTTL restricted to
// values accepted by usable (nil accepts all): a rejected memory value falls
// through to disk, so a short-lived placeholder in memory cannot shadow the last
// usable value on disk.
func (c *Cache) GetRecoverableStaleWithTTLMatching(key string, usable func([]byte) bool) ([]byte, time.Duration, string, bool) {
	if c == nil || c.disabled {
		return nil, 0, "", false
	}
	if v, ttl, ok := c.GetStaleWithTTL(key); ok && (usable == nil || usable(v)) {
		c.recordTierStaleHit("l1")
		return v, ttl, "l1_memory", true
	}
	if c.l2 != nil {
		if v, ttl, ok := c.l2.GetStaleWithTTL(key); ok && (usable == nil || usable(v)) {
			c.recordTierStaleHit("l2")
			return v, ttl, "l2_disk", true
		}
	}
	return nil, 0, "", false
}

// Get returns the value for a key from the first tier that has it.
func (c *Cache) Get(key string) ([]byte, bool) {
	v, _, ok := c.GetWithTier(key)
	return v, ok
}

// GetWithTier is Get plus the tier that answered: l1_memory, l2_disk or l3_peer ("" on a miss).
func (c *Cache) GetWithTier(key string) ([]byte, string, bool) {
	if c == nil || c.disabled {
		return nil, "", false
	}
	c.recordTierRequest("l1")
	c.mu.RLock()
	e, ok := c.entries[key]
	if ok && !clockNow().After(e.expiresAt) {
		v := e.value
		c.mu.RUnlock()
		c.layerL1[c.layer(key)].lookup(v, true, false)
		c.recordTierHit("l1")
		c.Hits.Add(1)
		select {
		case c.promoteBuf <- key:
		default:
		}
		c.sizingLookup(key, "l1_memory", v)
		return v, "l1_memory", true
	}
	c.mu.RUnlock()
	c.layerL1[c.layer(key)].lookup(nil, false, false)
	c.recordTierMiss("l1")

	// L2 fallback (disk): promoted to memory with the TTL it has left, never
	// written back to disk or pushed to peers.
	if c.l2 != nil {
		c.recordTierRequest("l2")
		if v, _, ok := c.getDiskWithTTL(key); ok {
			c.recordTierHit("l2")
			c.Hits.Add(1)
			c.sizingLookup(key, "l2_disk", v)
			return v, "l2_disk", true
		}
		c.recordTierMiss("l2")
	}

	// L3 fallback (peer fleet — sharded)
	if c.l3 != nil {
		c.recordTierRequest("l3")
		if v, remainingTTL, memOnly, ok := c.getPeerReplica(key); ok {
			// Use the owner's remaining TTL for the shadow copy — never extend.
			// If TTL is unknown (0), use a short default.
			shadowTTL := remainingTTL
			if shadowTTL <= 0 {
				shadowTTL = 30 * time.Second
			}
			c.storePeerCopy(key, v, shadowTTL, memOnly)
			c.recordTierHit("l3")
			c.Hits.Add(1)
			c.sizingLookup(key, "l3_peer", v)
			return v, "l3_peer", true
		}
		c.recordTierMiss("l3")
	}

	c.backendFallthrough.Add(1)
	c.Misses.Add(1)
	c.sizingLookup(key, "", nil)
	return nil, "", false
}

// Set stores a value with the default TTL.
func (c *Cache) Set(key string, value []byte) {
	if c == nil || c.disabled {
		return
	}
	c.SetWithTTL(key, value, c.defaultTTL)
}

// SetShadowWithTTL stores a shadow value locally without re-propagating it to peers.
func (c *Cache) SetShadowWithTTL(key string, value []byte, ttl time.Duration) {
	if c == nil || c.disabled {
		return
	}
	// The value is an owner's copy fetched by read-ahead: its real age is not
	// known here, so it is not stamped (callers then derive the age from the TTL).
	c.setWithTTL(key, value, ttl, false, false)
}

// SetLocalOnlyWithTTL stores a value only in local L1 memory.
// It skips L2 disk writes, L3 peer propagation, and non-owner TTL clamping.
func (c *Cache) SetLocalOnlyWithTTL(key string, value []byte, ttl time.Duration) {
	c.setLocalOnly(key, value, ttl, true, true)
}

// setLocalOnly is SetLocalOnlyWithTTL; stamped false leaves the store time
// unknown, for a copy whose real age is not known (promoted from disk), and
// memOnly marks a value its writer keeps in memory only.
func (c *Cache) setLocalOnly(key string, value []byte, ttl time.Duration, stamped, memOnly bool) {
	if c == nil || c.disabled {
		return
	}
	size := entrySize(key, value)
	if size > c.maxBytes/10 {
		c.layerL1[c.layer(key)].rejections.Add(1)
		c.signals.reject(c.layer(key), RejectionSingleEntryBudget)
		return
	}
	c.skipDisk(key, RejectionMemoryOnly)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeEntryLocked(key, value, ttl, size, stamped, memOnly, false, 0)
}

// storePeerCopy stores a value fetched from a peer with the TTL it had left
// there, never pushing it again: in memory, and on disk when this instance
// is one of the key's replicas or write-through is off (where any local
// write goes to disk), unless the peer keeps it in memory only.
func (c *Cache) storePeerCopy(key string, value []byte, ttl time.Duration, memOnly bool) {
	if c == nil || c.disabled {
		return
	}
	size := entrySize(key, value)
	if size > c.maxBytes/10 {
		c.layerL1[c.layer(key)].rejections.Add(1)
		c.signals.reject(c.layer(key), RejectionSingleEntryBudget)
		return
	}
	replica := c.l3 == nil || c.l3.IsReplica(key)
	distributed := c.l3 != nil && c.l3.WriteThroughEnabled()
	shadow := distributed && !replica
	sourceExpiry := int64(0)
	storedTTL := ttl
	if shadow {
		sourceExpiry = clockNow().Add(ttl).UnixNano()
		storedTTL = min(ttl, nonOwnerShadowMaxTTL)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.storeEntryLocked(key, value, storedTTL, size, false, memOnly, shadow, sourceExpiry) {
		c.signals.promote(c.layer(key), PromotionPeerToMemory)
	}
	switch {
	case c.l2 == nil:
	case memOnly || skipL2WriteForKey(key):
		c.skipDisk(key, RejectionMemoryOnly)
	case shadow:
		c.skipDisk(key, RejectionNotReplica)
	default:
		c.l2.Set(key, value, ttl)
		c.signals.promote(LayerForKey(key), PromotionPeerToDisk)
	}
}

// storeReplica accepts a pushed copy without pushing it again. In distributed
// mode a wrong-target push gets only a bounded frontend shadow; designated
// replicas persist it. Explicit local mode keeps its existing local placement.
func (c *Cache) storeReplica(key string, value []byte, ttl time.Duration) {
	if c != nil && c.l3 != nil && c.l3.WriteThroughEnabled() && !c.l3.IsReplica(key) {
		c.storePeerCopy(key, value, ttl, false)
		return
	}
	c.SetLocalAndDiskWithTTL(key, value, ttl)
}

// SetReplicatedWithTTL stores a value on its designated replicas and pushes
// copies regardless of write-through/minimum-TTL settings. A non-replica keeps
// only a bounded memory shadow. Unpublishable values retain local placement.
func (c *Cache) SetReplicatedWithTTL(key string, value []byte, ttl time.Duration) {
	if c == nil || c.disabled {
		return
	}
	c.setPlacedWithTTL(key, value, ttl, false, true, true)
	if c.l3 != nil {
		c.l3.Replicate(key, value, ttl)
	}
}

// getForPeer returns a fresh value for a peer from memory, then disk, with
// its remaining TTL and whether it is kept in memory only.
func (c *Cache) getForPeer(key string) ([]byte, time.Duration, bool, bool) {
	if c == nil || c.disabled {
		return nil, 0, false, false
	}
	c.mu.RLock()
	e, ok := c.entries[key]
	c.mu.RUnlock()
	if ok {
		if remaining := e.expiresAt.Sub(clockNow()); remaining > 0 {
			select {
			case c.promoteBuf <- key:
			default:
			}
			c.layerL1[c.layer(key)].lookup(e.value, true, false)
			return e.value, remaining, e.memOnly, true
		}
	}
	c.layerL1[c.layer(key)].lookup(nil, false, false)
	if c.l2 != nil {
		if v, ttl, ok := c.getDiskWithTTL(key); ok {
			return v, ttl, false, true
		}
	}
	return nil, 0, false, false
}

// SetLocalAndDiskWithTTL stores a value in local L1 and the local L2 disk cache,
// but skips peer write-through. This is the preferred mode for helper/read caches
// that should survive pod churn without adding east-west write amplification.
func (c *Cache) SetLocalAndDiskWithTTL(key string, value []byte, ttl time.Duration) {
	if c == nil || c.disabled {
		return
	}
	size := entrySize(key, value)
	if size > c.maxBytes/10 {
		c.layerL1[c.layer(key)].rejections.Add(1)
		c.signals.reject(c.layer(key), RejectionSingleEntryBudget)
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.storeLocalLocked(key, value, ttl, size, true)
	if c.l2 != nil && !skipL2WriteForKey(key) {
		c.l2.Set(key, value, ttl)
	} else {
		c.skipDisk(key, RejectionMemoryOnly)
	}
}

// SetWithTTL stores a value with a specific TTL.
func (c *Cache) SetWithTTL(key string, value []byte, ttl time.Duration) {
	if c == nil || c.disabled {
		return
	}
	c.setWithTTL(key, value, ttl, true, true)
}

func (c *Cache) setWithTTL(key string, value []byte, ttl time.Duration, propagateL3, stamped bool) {
	c.setPlacedWithTTL(key, value, ttl, propagateL3, stamped, false)
}
func (c *Cache) storeLocalLocked(key string, value []byte, ttl time.Duration, size int, stamped bool) {
	c.storeEntryLocked(key, value, ttl, size, stamped, false, false, 0)
}

// entrySize is what an entry holds in memory for the byte budget: its value
// and its key, which for the helper entries keyed by a query is as long as
// the query.
func entrySize(key string, value []byte) int { return len(key) + len(value) }

func skipL2WriteForKey(key string) bool {
	return len(key) >= len("patterns:") && key[:len("patterns:")] == "patterns:"
}

// Invalidate removes a specific key.
func (c *Cache) Invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; ok {
		c.countEvictionLocked(c.layer(key), EvictionInvalidated, nil, time.Time{})
	}
	c.removeEntryLocked(key)
}

// HasLocalEntries reports whether any local tier has a key, including
// pending disk writes. Like MayContainLocal it is only a placement hint.
func (c *Cache) HasLocalEntries() bool {
	if c == nil || c.disabled {
		return false
	}
	n, _ := c.Size()
	d := c.l2
	if n != 0 || d == nil {
		return n != 0
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	return len(d.writeBuf) != 0 || len(d.flushing) != 0 || len(d.index) != 0
}

// MayContainLocal is a placement hint for replacements. It examines the
// in-memory key directories, including queued disk writes, without reading
// the payload, touching recency or asking a peer. An expired record may
// still be present. Always use Get or GetLocal to serve an answer.
func (c *Cache) MayContainLocal(key string) bool {
	if c == nil || c.disabled {
		return false
	}
	c.mu.RLock()
	_, found := c.entries[key]
	c.mu.RUnlock()
	d := c.l2
	if found || d == nil {
		return found
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	_, queued := d.writeBuf[key]
	_, flushing := d.flushing[key]
	return queued || flushing || d.index[key] != nil
}

// PurgeAll removes all entries from all cache tiers (L1 memory and L2 disk).
// L3 peer entries on remote nodes are not purged — only the local shard is cleared.
// Intended for admin/bench use only; do not call in normal request handling.
func (c *Cache) PurgeAll() {
	c.mu.Lock()
	c.diskGeneration++
	c.diskPurges++
	for key := range c.entries {
		c.countEvictionLocked(c.layer(key), EvictionFlush, nil, time.Time{})
		c.removeEntryLocked(key)
	}
	c.mu.Unlock()
	// Disk purge can wait for a flush. Never hold the L1 mutex while waiting.
	if c.l2 != nil {
		c.l2.Purge()
	}
	c.mu.Lock()
	c.diskGeneration++
	c.diskPurges--
	c.mu.Unlock()
}

// InvalidatePrefix removes all keys with the given prefix.
func (c *Cache) InvalidatePrefix(prefix string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.entries {
		if strings.HasPrefix(key, prefix) {
			c.countEvictionLocked(c.layer(key), EvictionInvalidated, nil, time.Time{})
			c.removeEntryLocked(key)
		}
	}
}

// Size returns current number of entries and bytes.
func (c *Cache) Size() (entries int, bytes int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries), c.curBytes
}

func (c *Cache) evictIfNeeded(incomingSize int) {
	now := clockNow()
	if len(c.entries) >= c.maxEntries || c.curBytes+incomingSize > c.maxBytes {
		for key, e := range c.entries {
			if now.After(e.expiresAt) {
				layer := c.layer(key)
				c.layerL1[layer].evictions.Add(1)
				c.countEvictionLocked(layer, EvictionExpired, c.lruNodeLocked(key), now)
				c.removeEntryLocked(key)
				c.Evictions.Add(1)
			}
		}
	}
	for len(c.entries) >= c.maxEntries || c.curBytes+incomingSize > c.maxBytes {
		back := c.lruList.Back()
		if b := c.shadowList.back; b != nil {
			back = c.lruIndex[b.data.key]
		} else if c.retention != nil {
			back = c.retentionVictimLocked(back)
		}
		if back == nil {
			break
		}
		data := back.Value.(*lruEntry)
		layer := c.layer(data.key)
		c.layerL1[layer].evictions.Add(1)
		c.countEvictionLocked(layer, EvictionCapacity, data, now)
		if c.retention != nil && c.retention.demote {
			c.demoteLocked(data, now)
		}
		c.removeEntryLocked(data.key)
		c.Evictions.Add(1)
	}
}
func (c *Cache) cleanup() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
		}
		c.mu.Lock()
		now := clockNow()
		for key, e := range c.entries {
			if now.After(e.expiresAt) {
				layer := c.layer(key)
				c.layerL1[layer].evictions.Add(1)
				c.countEvictionLocked(layer, EvictionExpired, c.lruNodeLocked(key), now)
				c.removeEntryLocked(key)
			}
		}
		c.pruneHitsLocked()
		c.mu.Unlock()
	}
}

func (c *Cache) recordHotLocked(key string) {
	// L0 hot-index counters: every recordHotLocked call is a "request"; a
	// hit is when the key was already present (score > 0), a miss when this
	// is the first observation. Surfaced as cache_tier_*{tier="l0"} so
	// dashboards can show hotness coverage alongside L1/L2/L3.
	c.l0Stats.requests.Add(1)
	hs, existed := c.hot[key]
	if existed {
		c.l0Stats.hits.Add(1)
	} else {
		c.l0Stats.misses.Add(1)
	}
	hs.score++
	hs.lastAccess = clockNow().UnixNano()
	if hs.tenant == "" {
		hs.tenant = tenantFromCacheKey(key)
	}
	c.hot[key] = hs
	if len(c.hot) <= c.hotMax {
		return
	}
	c.pruneHotLocked(len(c.hot) - c.hotMax)
}

func (c *Cache) pruneHotLocked(drop int) {
	if drop <= 0 || len(c.hot) == 0 {
		return
	}
	type candidate struct {
		key        string
		score      uint64
		lastAccess int64
	}
	cands := make([]candidate, 0, len(c.hot))
	for k, v := range c.hot {
		cands = append(cands, candidate{key: k, score: v.score, lastAccess: v.lastAccess})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score == cands[j].score {
			return cands[i].lastAccess < cands[j].lastAccess
		}
		return cands[i].score < cands[j].score
	})
	if drop > len(cands) {
		drop = len(cands)
	}
	for i := 0; i < drop; i++ {
		delete(c.hot, cands[i].key)
	}
}

// TopHotKeys returns hot cache keys sorted by descending score.
// It is used by peer hot-index read-ahead and intentionally bounded.
func (c *Cache) TopHotKeys(limit int, minRemainingTTL time.Duration, maxObjectBytes int) []HotKeySnapshot {
	if limit <= 0 {
		return nil
	}
	if limit > maxHotIndexQueryLimit {
		limit = maxHotIndexQueryLimit
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.hotOn {
		return nil
	}

	now := clockNow()
	capHint := len(c.hot)
	if capHint > maxHotIndexQueryLimit {
		capHint = maxHotIndexQueryLimit
	}
	out := make([]HotKeySnapshot, 0, capHint)
	for key, stat := range c.hot {
		e, ok := c.entries[key]
		if !ok {
			continue
		}
		remaining := e.expiresAt.Sub(clockNow())
		if remaining <= 0 || now.After(e.expiresAt) {
			continue
		}
		if minRemainingTTL > 0 && remaining < minRemainingTTL {
			continue
		}
		if maxObjectBytes > 0 && e.sizeBytes > maxObjectBytes {
			continue
		}
		out = append(out, HotKeySnapshot{
			Key:            key,
			Tenant:         stat.tenant,
			Score:          stat.score,
			SizeBytes:      e.sizeBytes,
			RemainingTTLMS: remaining.Milliseconds(),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score == out[j].Score {
			return out[i].RemainingTTLMS > out[j].RemainingTTLMS
		}
		return out[i].Score > out[j].Score
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (c *Cache) getL1WithAge(key string) (value []byte, ttl time.Duration, age time.Duration, found bool) {
	defer func() { c.layerL1[c.layer(key)].lookup(value, found, false) }()
	c.mu.RLock()
	e, ok := c.entries[key]
	if ok {
		now := clockNow()
		remaining := e.expiresAt.Sub(now)
		if remaining > 0 && e.sourceExpiresAt != 0 {
			remaining = time.Unix(0, e.sourceExpiresAt).Sub(now)
		}
		if remaining > 0 {
			v := e.value
			age := time.Duration(-1)
			if !e.storedAt.IsZero() {
				age = now.Sub(e.storedAt)
			}
			c.mu.RUnlock()
			select {
			case c.promoteBuf <- key:
			default:
			}
			return v, remaining, age, true
		}
	}
	c.mu.RUnlock()
	return nil, 0, 0, false
}

// GetWithAge is GetWithTTL plus the entry's age in memory (-1 when unknown).
func (c *Cache) GetWithAge(key string) ([]byte, time.Duration, time.Duration, bool) {
	if c == nil || c.disabled {
		return nil, 0, 0, false
	}
	v, remaining, age, ok := c.getL1WithAge(key)
	if ok {
		c.Hits.Add(1)
	}
	return v, remaining, age, ok
}

func (c *Cache) recordTierRequest(tier string) {
	switch tier {
	case "l1":
		c.l1Stats.requests.Add(1)
	case "l2":
		c.l2Stats.requests.Add(1)
	case "l3":
		c.l3Stats.requests.Add(1)
	}
}

func (c *Cache) recordTierHit(tier string) {
	switch tier {
	case "l1":
		c.l1Stats.hits.Add(1)
	case "l2":
		c.l2Stats.hits.Add(1)
	case "l3":
		c.l3Stats.hits.Add(1)
	}
}

func (c *Cache) recordTierMiss(tier string) {
	switch tier {
	case "l1":
		c.l1Stats.misses.Add(1)
	case "l2":
		c.l2Stats.misses.Add(1)
	case "l3":
		c.l3Stats.misses.Add(1)
	}
}

func (c *Cache) recordTierStaleHit(tier string) {
	switch tier {
	case "l1":
		c.l1Stats.staleHits.Add(1)
	case "l2":
		c.l2Stats.staleHits.Add(1)
	case "l3":
		c.l3Stats.staleHits.Add(1)
	}
}

func (c *Cache) Stats() StatsSnapshot {
	entries, bytes := c.Size()
	var diskEntries int
	var diskBytes int64
	if c.l2 != nil {
		diskEntries, diskBytes = c.l2.Size()
	}
	c.mu.RLock()
	hotEntries := len(c.hot)
	c.mu.RUnlock()
	return StatsSnapshot{
		L0: TierStatsSnapshot{
			Requests: c.l0Stats.requests.Load(),
			Hits:     c.l0Stats.hits.Load(),
			Misses:   c.l0Stats.misses.Load(),
		},
		L1: TierStatsSnapshot{
			Requests:  c.l1Stats.requests.Load(),
			Hits:      c.l1Stats.hits.Load(),
			Misses:    c.l1Stats.misses.Load(),
			StaleHits: c.l1Stats.staleHits.Load(),
			Evictions: c.Evictions.Load(),
		},
		L2: TierStatsSnapshot{
			Requests:  c.l2Stats.requests.Load(),
			Hits:      c.l2Stats.hits.Load(),
			Misses:    c.l2Stats.misses.Load(),
			StaleHits: c.l2Stats.staleHits.Load(),
			Evictions: func() int64 {
				if c.l2 != nil {
					return c.l2.Evictions.Load()
				}
				return 0
			}(),
		},
		L3: TierStatsSnapshot{
			Requests:  c.l3Stats.requests.Load(),
			Hits:      c.l3Stats.hits.Load(),
			Misses:    c.l3Stats.misses.Load(),
			StaleHits: c.l3Stats.staleHits.Load(),
		},
		HotEntries:         hotEntries,
		BackendFallthrough: c.backendFallthrough.Load(),
		Entries:            entries,
		Bytes:              bytes,
		DiskEntries:        diskEntries,
		DiskBytes:          diskBytes,
		Handover:           c.HandoverStats(),
	}
}

func tenantFromCacheKey(key string) string {
	if strings.HasPrefix(key, "__") {
		return ""
	}
	parts := strings.SplitN(key, ":", 3)
	if len(parts) < 3 {
		return ""
	}
	switch parts[0] {
	case "query_range",
		"query_range_window",
		"query_range_window_has_hits",
		"query",
		"series",
		"labels",
		"label_values",
		"volume",
		"volume_range",
		"detected_fields",
		"detected_labels",
		"detected_field_values",
		"patterns",
		"patterns_window",
		"label_inventory":
		return parts[1]
	default:
		return ""
	}
}
