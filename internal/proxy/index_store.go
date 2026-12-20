package proxy

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The proxy's index layer.
//
// An index is data the proxy derives from VictoriaLogs reads and keeps per
// tenant and auth scope as sealed time-bucket segments, so that an answer over
// a window merges stored segments instead of reading VictoriaLogs again. The
// layer stores opaque segments. Each index kind brings its own codec, merge and
// freshness rule, and names itself in the key:
//
//   - "lv": metadata inventory buckets of label value listings larger than
//     indexSegmentMinBytes (metadata_inventory.go). The read cache keeps the
//     smaller ones. The inventory revalidates both the same way: by row
//     counts, sealed buckets only, the open hour live.
//
// Storage: a dedicated cache.Cache. It has its own memory budget
// (-index-store-memory-bytes) and its own disk file
// (<-disk-cache-path>.index, -index-store-max-disk-bytes), built by the disk
// cache's constructor, so it has the same codec and file mode (0600). The
// peer cache is its third tier: every key starts with indexKeyPrefix, and the
// peer routes serve those keys from this store, so a replica reads another
// replica's segments instead of VictoriaLogs. Without the disk cache the store
// is not built and every index kind takes its path without the index.
//
// Bounds:
//   - the cache's own LRU over its memory and disk budgets;
//   - a per-tenant ledger of the bytes this replica wrote
//     (-index-store-tenant-max-bytes). A write that would take a tenant past
//     its cap is refused, after the tenant's expired entries are dropped. The
//     caller then takes its path without the index.
//
// The ledger starts empty after a restart: segments restored from disk are
// bounded by the disk budget and age out with their TTL.
//
// Invalidation:
//   - an admin cache flush purges the store;
//   - a delete request bumps its tenant's epoch, which every key carries, so
//     the tenant's segments are not read again. The epoch is an entry of the
//     store itself: on the replica's disk (so it survives a restart) and, with
//     peer write-through, on its owner, where every replica rereads it within
//     indexEpochRecheck plus the peer shadow TTL. Without write-through other
//     replicas see the delete through the inventory's row-count revalidation,
//     as for the read cache.
//
// Versions: indexKeyPrefix carries the layer's format version. A build that
// changes a segment format changes it, so an older or newer build never reads
// a segment it does not know. Rolling back leaves the newer segments unread on
// disk until they age out.
const (
	indexKeyPrefix = "idx:v1:"
	// indexSegmentMinBytes is the smallest inventory bucket kept in the index
	// store rather than in the read cache: the size above which the values
	// warm used to skip a name (inventoryWarmMaxValuesAnswer).
	indexSegmentMinBytes = inventoryWarmMaxValuesAnswer
	// indexEpochTTL keeps a tenant's epoch longer than any segment
	// (metadataInventoryEntryTTL).
	indexEpochTTL = 2 * metadataInventoryEntryTTL
	// indexLedgerSweepTenants bounds the ledger's tenant map: past it, a write
	// drops every tenant whose entries have all expired.
	indexLedgerSweepTenants = 4096
	// indexEpochRecheck is how often a replica reads a tenant's epoch again.
	indexEpochRecheck = time.Minute
)

// Defaults of the index store's flags.
const (
	DefaultIndexStoreMaxDiskBytes   int64 = 1 << 30
	DefaultIndexStoreTenantMaxBytes int64 = 64 << 20
	DefaultIndexStoreMemoryBytes          = 64 << 20
)

// MetadataInventoryEntryTTL is how long an inventory bucket is kept: the
// index store's default TTL.
const MetadataInventoryEntryTTL = metadataInventoryEntryTTL

// IndexKindLabelValues names the label values index in keys and metrics.
const IndexKindLabelValues = "lv"

type indexLedgerEntry struct {
	size    int64
	expires int64
}

type indexEpoch struct {
	value  string
	readAt int64
}

type indexTenantLedger struct {
	bytes int64
	keys  map[string]indexLedgerEntry
}

// indexStore is the index layer's store. A nil *indexStore is a disabled
// store: every method then reports a miss or a refusal.
type indexStore struct {
	c         *cache.Cache
	tenantMax int64

	mu      sync.Mutex
	tenants map[string]*indexTenantLedger
	epochs  map[string]indexEpoch

	hits, misses, stores, refused, invalidations atomic.Uint64
}

func newIndexStore(c *cache.Cache, tenantMax int64) *indexStore {
	if c == nil {
		return nil
	}
	if tenantMax <= 0 {
		tenantMax = DefaultIndexStoreTenantMaxBytes
	}
	return &indexStore{c: c, tenantMax: tenantMax, tenants: map[string]*indexTenantLedger{}, epochs: map[string]indexEpoch{}}
}

// ownsKey reports whether a cache key belongs to the index store: the peer
// routes serve those keys from it.
func ownsIndexKey(key string) bool { return strings.HasPrefix(key, indexKeyPrefix) }

func indexEpochKey(org string) string { return indexKeyPrefix + "epoch:" + org }

// epoch is the tenant's current epoch. It is read from the store (memory,
// disk, then the peers) at most once per indexEpochRecheck per tenant, so a
// delete request on another replica reaches this one within that interval
// plus the peer cache's shadow TTL when write-through is on.
func (s *indexStore) epoch(org string) string {
	now := time.Now().UnixNano()
	s.mu.Lock()
	e, ok := s.epochs[org]
	s.mu.Unlock()
	if ok && now-e.readAt < int64(indexEpochRecheck) {
		return e.value
	}
	value := "0"
	if raw, found := s.c.Get(indexEpochKey(org)); found && len(raw) > 0 {
		value = string(raw)
	}
	s.mu.Lock()
	if cur, ok := s.epochs[org]; ok && cur.readAt > now {
		value = cur.value // a delete request set it meanwhile
	} else {
		s.epochs[org] = indexEpoch{value: value, readAt: now}
	}
	s.mu.Unlock()
	return value
}

// key is the store key of an index kind's key k for a tenant: the layer
// scopes every key by tenant and epoch itself, whatever k carries.
func (s *indexStore) key(kind, org, k string) string {
	return indexKeyPrefix + kind + ":" + url.QueryEscape(org) + ":" + s.epoch(org) + ":" + k
}

// mayHoldLocalSegment keeps replacements in their original tier even
// when the read cache lost the listing marker. It grants no read authority.
// Avoid resolving a tenant epoch (possibly on a peer) for an empty store.
func (s *indexStore) mayHoldLocalSegment(kind, org, key string) bool {
	return s != nil && s.c.HasLocalEntries() && s.c.MayContainLocal(s.key(kind, org, key))
}

// get reads a segment. peers asks the peer tier too; a background check of
// what this replica already holds passes false.
func (s *indexStore) get(kind, org, k string, peers bool) ([]byte, bool) {
	if s == nil {
		return nil, false
	}
	key := s.key(kind, org, k)
	var raw []byte
	var ok bool
	if peers {
		raw, ok = s.c.Get(key)
	} else {
		raw, ok = s.c.GetLocal(key)
	}
	if ok {
		s.hits.Add(1)
	} else {
		s.misses.Add(1)
	}
	return raw, ok
}

// put stores a segment for ttl. It reports false when the segment is larger
// than one entry may be, or when it would take the tenant past its cap.
func (s *indexStore) put(kind, org, k string, raw []byte, ttl time.Duration) bool {
	if s == nil {
		return false
	}
	key := s.key(kind, org, k)
	size := int64(len(key) + len(raw))
	if size > s.tenantMax || len(raw) > s.c.MaxEntrySizeBytes() {
		s.refused.Add(1)
		return false
	}
	now := cache.Now().UnixNano()
	s.mu.Lock()
	t := s.tenants[org]
	if t == nil {
		if len(s.tenants) >= indexLedgerSweepTenants {
			s.sweepLocked(now)
		}
		t = &indexTenantLedger{keys: map[string]indexLedgerEntry{}}
		s.tenants[org] = t
	}
	// A refusal leaves the old segment readable and charged. Pruning may
	// remove its charge, so check the replacement cost again afterwards.
	if t.bytes-t.keys[key].size+size > s.tenantMax {
		t.prune(now)
	}
	if t.bytes-t.keys[key].size+size > s.tenantMax {
		s.mu.Unlock()
		s.refused.Add(1)
		return false
	}
	// A segment another replica owns stays here only as a shadow copy, so the
	// ledger counts it for that long, not for the segment's TTL.
	t.bytes -= t.keys[key].size
	t.keys[key] = indexLedgerEntry{size: size, expires: now + int64(s.c.StoredTTL(key, raw, ttl))}
	t.bytes += size
	s.mu.Unlock()
	s.c.SetWithTTL(key, raw, ttl)
	s.stores.Add(1)
	return true
}

func (t *indexTenantLedger) prune(now int64) {
	for k, e := range t.keys {
		if e.expires <= now {
			t.bytes -= e.size
			delete(t.keys, k)
		}
	}
}

func (s *indexStore) sweepLocked(now int64) {
	for org, t := range s.tenants {
		t.prune(now)
		if len(t.keys) == 0 {
			delete(s.tenants, org)
		}
	}
}

// dropTenant bumps a tenant's epoch: its segments are not read again (a
// delete request). The new epoch is stored on this replica's memory and disk.
func (s *indexStore) dropTenant(org string) {
	if s == nil {
		return
	}
	now := time.Now().UnixNano()
	e := strconv.FormatInt(now, 36)
	s.mu.Lock()
	if cur := s.epochs[org]; cur.value == e {
		e += "x"
	}
	// readAt in the future keeps this epoch over a concurrent read of the
	// older one, and for one recheck interval.
	s.epochs[org] = indexEpoch{value: e, readAt: now + 1}
	delete(s.tenants, org)
	s.mu.Unlock()
	// Stored like any entry: on this replica's disk, and pushed to the key's
	// owner when peer write-through is on, where the other replicas read it.
	s.c.SetWithTTL(indexEpochKey(org), []byte(e), indexEpochTTL)
	s.invalidations.Add(1)
}

// dropTenantScopes drops a tenant and every multi-tenant scope ("a|b") this
// replica has seen that includes one of its tenants.
func (s *indexStore) dropTenantScopes(org string) {
	if s == nil {
		return
	}
	named := map[string]struct{}{org: {}}
	for _, t := range strings.Split(org, "|") {
		named[t] = struct{}{}
	}
	scopes := map[string]struct{}{org: {}}
	s.mu.Lock()
	for scope := range s.epochs {
		for _, t := range strings.Split(scope, "|") {
			if _, ok := named[t]; ok {
				scopes[scope] = struct{}{}
				break
			}
		}
	}
	s.mu.Unlock()
	for scope := range scopes {
		s.dropTenant(scope)
	}
}

// purge removes every segment and epoch from memory and disk (admin flush).
func (s *indexStore) purge() {
	if s == nil {
		return
	}
	s.c.PurgeAll()
	s.mu.Lock()
	s.tenants = map[string]*indexTenantLedger{}
	s.epochs = map[string]indexEpoch{}
	s.mu.Unlock()
	s.invalidations.Add(1)
}

// ledgerTotals returns the bytes and tenants the ledger counts.
func (s *indexStore) ledgerTotals() (bytes int64, tenants int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tenants {
		bytes += t.bytes
	}
	return bytes, len(s.tenants)
}

func (s *indexStore) metricsText() string {
	if s == nil {
		return ""
	}
	bytes, tenants := s.ledgerTotals()
	st := s.c.Stats()
	return fmt.Sprintf(
		"# HELP loki_vl_proxy_index_store_reads_total Index store segment reads by result.\n"+
			"# TYPE loki_vl_proxy_index_store_reads_total counter\n"+
			"loki_vl_proxy_index_store_reads_total{result=\"hit\"} %d\n"+
			"loki_vl_proxy_index_store_reads_total{result=\"miss\"} %d\n"+
			"# HELP loki_vl_proxy_index_store_writes_total Index store segment writes by result (refused: over the tenant cap or the entry size).\n"+
			"# TYPE loki_vl_proxy_index_store_writes_total counter\n"+
			"loki_vl_proxy_index_store_writes_total{result=\"stored\"} %d\n"+
			"loki_vl_proxy_index_store_writes_total{result=\"refused\"} %d\n"+
			"# HELP loki_vl_proxy_index_store_invalidations_total Index store invalidations (admin flushes and delete requests).\n"+
			"# TYPE loki_vl_proxy_index_store_invalidations_total counter\n"+
			"loki_vl_proxy_index_store_invalidations_total %d\n"+
			"# HELP loki_vl_proxy_index_store_ledger_bytes Bytes of live segments this replica wrote, as the per-tenant ledger counts them.\n"+
			"# TYPE loki_vl_proxy_index_store_ledger_bytes gauge\n"+
			"loki_vl_proxy_index_store_ledger_bytes %d\n"+
			"# HELP loki_vl_proxy_index_store_ledger_tenants Tenants in the per-tenant ledger.\n"+
			"# TYPE loki_vl_proxy_index_store_ledger_tenants gauge\n"+
			"loki_vl_proxy_index_store_ledger_tenants %d\n"+
			"# HELP loki_vl_proxy_index_store_bytes Bytes the index store holds, by tier (memory, disk).\n"+
			"# TYPE loki_vl_proxy_index_store_bytes gauge\n"+
			"loki_vl_proxy_index_store_bytes{tier=\"memory\"} %d\n"+
			"loki_vl_proxy_index_store_bytes{tier=\"disk\"} %d\n",
		s.hits.Load(), s.misses.Load(), s.stores.Load(), s.refused.Load(), s.invalidations.Load(), bytes, tenants, st.Bytes, st.DiskBytes,
	)
}
