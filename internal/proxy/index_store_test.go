package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

func openTestIndexCacheClosable(t testing.TB, path string) (*cache.Cache, func()) {
	t.Helper()
	c := cache.NewWithMaxBytes(MetadataInventoryEntryTTL, 10000, DefaultIndexStoreMemoryBytes)
	dc, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: path, MaxBytes: DefaultIndexStoreMaxDiskBytes, MaxEntryBytes: DefaultIndexStoreMemoryBytes / 10})
	if err != nil {
		t.Fatal(err)
	}
	c.SetL2(dc)
	closed := false
	closeFn := func() {
		if !closed {
			closed = true
			c.Close()
			_ = dc.Close()
		}
	}
	t.Cleanup(closeFn)
	return c, closeFn
}

func openTestIndexCache(t testing.TB, path string) *cache.Cache {
	c, _ := openTestIndexCacheClosable(t, path)
	return c
}

// sixHourListing is a field_values listing over the six hours before now:
// hour buckets of k values per minute, 60k values an hour.
func sixHourListing() url.Values {
	return sixHourListingEndingAt(time.Now())
}

func sixHourListingEndingAt(end time.Time) url.Values {
	return url.Values{"query": {"*"}, "field": {"pod"}, "start": {strconv.FormatInt(end.Add(-6*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
}

func indexStoredKeys(p *Proxy) int {
	n := 0
	p.indexStore.mu.Lock()
	for _, t := range p.indexStore.tenants {
		n += len(t.keys)
	}
	p.indexStore.mu.Unlock()
	return n
}

// A high-cardinality listing keeps its hour buckets in the index store, out
// of the read cache, and answers exactly what one VictoriaLogs call answers:
// on a repeat, after a restart over the same disk file, after a delete
// request (which drops the tenant's segments) and after an admin flush.
// conformance: semantics/label-values-index-store, semantics/label-inventory-exact-and-incremental
func TestIndexStore_LabelValuesBucketsExactAcrossRestartDeleteFlush(t *testing.T) {
	ref := &minuteListingVL{k: 120}
	refProxy := newGuardTestProxy(t, Config{BackendURL: ref.server(t).URL, MetadataInventoryParallelism: -1})
	// Keep both partial minutes and five whole hours, with the entire window
	// behind the seal. Otherwise a minute boundary during the restart can
	// replace four one-minute reads with one five-minute read after the flush.
	end := time.Now().Truncate(time.Hour).Add(-time.Hour + 5*time.Minute + 30*time.Second)
	params := sixHourListingEndingAt(end)
	want, err := refProxy.fetchVLListing(context.Background(), "/select/logsql/field_values", params)
	if err != nil {
		t.Fatal(err)
	}

	vl := &minuteListingVL{k: 120}
	srv := vl.server(t)
	path := filepath.Join(t.TempDir(), "cache.db.index")
	// The read cache has a disk too, as the index store requires one.
	readPath := filepath.Join(filepath.Dir(path), "cache.db")
	var closeIndex func()
	open := func() *Proxy {
		var c, rc *cache.Cache
		var closeRead func()
		c, closeIndex = openTestIndexCacheClosable(t, path)
		rc, closeRead = openTestIndexCacheClosable(t, readPath)
		closeStore := closeIndex
		closeIndex = func() { closeStore(); closeRead() }
		p, err := New(Config{BackendURL: srv.URL, IndexStore: c, Cache: rc, LogLevel: "error", LabelValuesIndexedCache: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		return p
	}
	ctx := context.WithValue(context.Background(), orgIDKey, "team-a")
	listing := func(p *Proxy) int64 {
		t.Helper()
		before := vl.calls.Load()
		got, err := p.fetchVLListing(ctx, "/select/logsql/field_values", params)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(listingValues(got), listingValues(want)) {
			t.Fatalf("listing differs from one VictoriaLogs call: %d values, want %d", len(got), len(want))
		}
		return vl.calls.Load() - before
	}

	p := open()
	first := listing(p)
	if n := indexStoredKeys(p); n < 4 {
		t.Fatalf("index store holds %d buckets, want the sealed hours", n)
	}
	for k := range p.indexStore.tenants["team-a"].keys {
		parts := strings.SplitN(strings.TrimPrefix(k, indexKeyPrefix+IndexKindLabelValues+":"), ":", 3)
		inner := parts[len(parts)-1]
		if _, inReadCache := p.cache.Peek(inner); inReadCache {
			t.Fatalf("bucket %q is in the read cache too", inner)
		}
	}
	repeat := listing(p)
	if repeat >= first || repeat > 4 {
		t.Fatalf("repeat made %d VictoriaLogs calls (first %d), want only the live edges", repeat, first)
	}
	stored := indexStoredKeys(p)
	closeIndex()

	// Every hour bucket comes from the index store's disk.
	p = open()
	// The listing still counts as held after the restart (marker and segments
	// on disk), so a window of 3h or more reads them instead of the stream proof.
	if !p.inventoryMiddleCached(ctx, "/select/logsql/field_values", params) {
		t.Fatal("after a restart the listing's stored hours are not seen: the stream proof would answer it")
	}
	restarted := listing(p)
	if hits, stores := p.indexStore.hits.Load(), p.indexStore.stores.Load(); restarted >= first || int(hits) < stored || stores != 0 {
		t.Fatalf("after a restart: %d calls (first %d), %d index hits for %d stored buckets, %d rewritten", restarted, first, hits, stored, stores)
	}

	// A delete request and a flush each make every hour bucket read again.
	p.indexStore.dropTenantScopes("team-a")
	storesBefore := p.indexStore.stores.Load()
	if dropped := listing(p); int(p.indexStore.stores.Load()-storesBefore) < stored || dropped < int64(stored) {
		t.Fatalf("after a delete request: %d calls, %d buckets rewritten, want %d", dropped, p.indexStore.stores.Load()-storesBefore, stored)
	}
	// The epoch the delete set survives a restart.
	closeIndex()
	p = open()
	if p.indexStore.epoch("team-a") == "0" {
		t.Fatal("the tenant's epoch was not kept on disk")
	}
	p.purgeLocalCaches()
	storesBefore = p.indexStore.stores.Load()
	if flushed := listing(p); int(p.indexStore.stores.Load()-storesBefore) < stored || flushed != first {
		t.Fatalf("after a flush: %d calls (first %d), %d buckets rewritten, want %d", flushed, first, p.indexStore.stores.Load()-storesBefore, stored)
	}
}

// Tenants never read each other's segments, and a tenant past its cap is
// refused while another tenant still stores.
// conformance: semantics/label-values-index-store, semantics/label-inventory-exact-and-incremental
func TestIndexStore_TenantScopeAndCap(t *testing.T) {
	s := newIndexStore(openTestIndexCache(t, filepath.Join(t.TempDir(), "i")), 300<<10)
	seg := make([]byte, 100<<10)
	for i := 0; i < 2; i++ {
		if !s.put(IndexKindLabelValues, "a", "k"+strconv.Itoa(i), seg, time.Hour) {
			t.Fatalf("segment %d refused under the cap", i)
		}
	}
	if !s.put(IndexKindLabelValues, "a", "k0", seg, time.Hour) {
		t.Fatal("rewriting a segment counted it twice")
	}
	before, _ := s.ledgerTotals()
	if s.put(IndexKindLabelValues, "a", "k0", append(seg, seg...), time.Hour) {
		t.Fatal("an oversized replacement was accepted")
	}
	if after, _ := s.ledgerTotals(); after != before {
		t.Fatalf("refused replacement changed the charge for the retained entry: %d → %d", before, after)
	}
	if s.put(IndexKindLabelValues, "a", "k2", append(seg, seg...), time.Hour) {
		t.Fatal("a segment past the tenant's cap was stored")
	}
	if !s.put(IndexKindLabelValues, "b", "k2", seg, time.Hour) {
		t.Fatal("another tenant was refused")
	}
	if _, ok := s.get(IndexKindLabelValues, "b", "k0", false); ok {
		t.Fatal("tenant b read tenant a's segment")
	}
	if _, ok := s.get(IndexKindLabelValues, "a", "k1", false); !ok {
		t.Fatal("tenant a lost its segment")
	}
	if bytes, tenants := s.ledgerTotals(); tenants != 2 || bytes < 300<<10 {
		t.Fatalf("ledger = %d bytes over %d tenants", bytes, tenants)
	}
	s.dropTenantScopes("a")
	if _, ok := s.get(IndexKindLabelValues, "a", "k1", false); ok {
		t.Fatal("a dropped tenant's segment was read")
	}
	if _, ok := s.get(IndexKindLabelValues, "b", "k2", false); !ok {
		t.Fatal("dropping tenant a dropped tenant b")
	}
	if m := s.metricsText(); !strings.Contains(m, `loki_vl_proxy_index_store_writes_total{result="refused"} 2`) ||
		!strings.Contains(m, `loki_vl_proxy_index_store_bytes{tier="memory"} `) || strings.Contains(m, `loki_vl_proxy_index_store_bytes{tier="memory"} 0`+"\n") {
		t.Fatalf("metrics:\n%s", m)
	}
	var off *indexStore
	if off.put(IndexKindLabelValues, "a", "k", seg, time.Hour) || off.metricsText() != "" {
		t.Fatal("a disabled store stored or reported")
	}
	off.purge()
	off.dropTenantScopes("a")
}

// A multi-tenant scope that includes a deleted tenant is dropped with it.
// conformance: semantics/label-values-index-store, semantics/label-inventory-exact-and-incremental
func TestIndexStore_DeleteDropsMultiTenantScopes(t *testing.T) {
	s := newIndexStore(openTestIndexCache(t, filepath.Join(t.TempDir(), "i")), 0)
	for _, org := range []string{"a|b", "b|c", "c"} {
		s.put(IndexKindLabelValues, org, "k", []byte("x"), time.Hour)
	}
	s.dropTenantScopes("b")
	for org, kept := range map[string]bool{"a|b": false, "b|c": false, "c": true} {
		if _, ok := s.get(IndexKindLabelValues, org, "k", false); ok != kept {
			t.Fatalf("scope %q kept = %v, want %v", org, ok, kept)
		}
	}
}

// The peer routes serve index keys from the index store and every other key
// from the read cache.
// conformance: semantics/label-values-index-store, semantics/label-inventory-exact-and-incremental
func TestIndexStore_PeerRoutesServeIndexKeys(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://unused", IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "i"))})
	for target, want := range map[string]*cache.Cache{
		"/_cache/get?key=" + url.QueryEscape(indexKeyPrefix+"lv:0:x"): p.indexStore.c,
		"/_cache/get?key=other": p.cache,
		"/_cache/has?keys=" + url.QueryEscape(indexKeyPrefix+"lv:0:x,b"): p.indexStore.c,
		"/_cache/set?key=" + url.QueryEscape("label_values:x"):           p.cache,
	} {
		if got := p.peerServedCache(httptest.NewRequest("GET", target, nil)); got != want {
			t.Fatalf("%s served from the wrong cache", target)
		}
	}
}

// A listing whose buckets all fit the read cache makes no index store read,
// so the store costs nothing to the listings that never use it; and a bucket
// that grows past indexSegmentMinBytes is read from the index store, never
// from the smaller copy the read cache still holds.
// conformance: semantics/label-values-index-store
func TestIndexStore_SmallListingsUntouchedAndGrownBucketReadFromIndex(t *testing.T) {
	vl := &minuteListingVL{k: 10}
	p := newGuardTestProxy(t, Config{BackendURL: vl.server(t).URL, IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "i"))})
	ctx := context.WithValue(context.Background(), orgIDKey, "team-a")
	for i := 0; i < 2; i++ {
		if _, err := p.fetchVLListing(ctx, "/select/logsql/field_values", sixHourListing()); err != nil {
			t.Fatal(err)
		}
	}
	if reads := p.indexStore.hits.Load() + p.indexStore.misses.Load(); reads != 0 || p.indexStore.stores.Load() != 0 {
		t.Fatalf("a small listing made %d index reads and %d writes", reads, p.indexStore.stores.Load())
	}

	if misses := p.indexStore.c.Misses.Load(); misses != 0 {
		t.Fatalf("small listing made %d lookups against an empty index", misses)
	}

	base := "vlinv-test:/select/logsql/field_values:team-a:x"
	key := inventoryBucketKey(base, inventorySegment{start: 0, end: int64(time.Hour), level: 1})
	small := newInventoryEntry([]vlValueHits{{Value: "old", Hits: 1}}, -1, time.Now())
	if err := p.storeInventoryEntry(ctx, key, small); err != nil {
		t.Fatal(err)
	}
	var grown []vlValueHits
	for i := 0; i < 5000; i++ {
		grown = append(grown, vlValueHits{Value: "pod-" + strconv.Itoa(i) + "-abcdefghijk", Hits: 1})
	}
	if err := p.storeInventoryEntry(ctx, key, newInventoryEntry(grown, -1, time.Now())); err != nil {
		t.Fatal(err)
	}
	listingCtx, oversize := p.inventoryListingMarker(ctx, base)
	if oversize || !isInventoryIndexed(listingCtx) {
		t.Fatalf("the listing is not marked as reading the index store (oversize %v)", oversize)
	}
	if e, ok := p.loadInventoryEntry(listingCtx, key); !ok || len(e.Values) != len(grown) {
		t.Fatalf("loaded %d values (ok %v), want the grown bucket's %d", len(e.Values), ok, len(grown))
	}
}

// Two replicas on a peer ring: B answers the listing A filled from A's index
// segments (the peer routes serve index keys from the index store), so the
// fleet reads each sealed hour from VictoriaLogs once; a delete request on A
// reaches B within the epoch recheck.
// conformance: semantics/label-values-index-store
func TestIndexStore_PeerReplicaReadsSegments(t *testing.T) {
	vl := &minuteListingVL{k: 120}
	backend := vl.server(t).URL
	type replica struct {
		p   *Proxy
		srv *httptest.Server
	}
	var reps [2]*replica
	for i := range reps {
		r := &replica{}
		r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			r.p.peerCache.ServeHTTP(w, req, r.p.peerServedCache(req))
		}))
		t.Cleanup(r.srv.Close)
		reps[i] = r
	}
	addrs := strings.TrimPrefix(reps[0].srv.URL, "http://") + "," + strings.TrimPrefix(reps[1].srv.URL, "http://")
	for _, r := range reps {
		pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: strings.TrimPrefix(r.srv.URL, "http://"), DiscoveryType: "static", StaticPeers: addrs, Timeout: 5 * time.Second, WriteThrough: true})
		t.Cleanup(pc.Close)
		rc := cache.NewWithMaxBytes(time.Hour, 10000, 64<<20)
		idx := openTestIndexCache(t, filepath.Join(t.TempDir(), "i"))
		rc.SetL3(pc)
		idx.SetL3(pc)
		p, err := New(Config{BackendURL: backend, Cache: rc, IndexStore: idx, PeerCache: pc, LogLevel: "error"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		r.p = p
	}
	ctx := context.WithValue(context.Background(), orgIDKey, "team-a")
	params := sixHourListing()
	list := func(p *Proxy) ([]string, int64) {
		t.Helper()
		before := vl.calls.Load()
		got, err := p.fetchVLListing(ctx, "/select/logsql/field_values", params)
		if err != nil {
			t.Fatal(err)
		}
		return listingValues(got), vl.calls.Load() - before
	}
	a, aCalls := list(reps[0].p)
	b, bCalls := list(reps[1].p)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("replica B answered %d values, A %d", len(b), len(a))
	}
	if reps[0].p.indexStore.stores.Load() == 0 || bCalls*3 > aCalls || reps[1].p.indexStore.hits.Load() == 0 {
		t.Fatalf("A: %d calls, %d segments stored; B: %d calls, %d index hits", aCalls, reps[0].p.indexStore.stores.Load(), bCalls, reps[1].p.indexStore.hits.Load())
	}

	// Read a replacement from the owner on a replica that never cached
	// the original. This isolates publication from the shadow TTL.
	base := "vlinv-test:/select/logsql/stream_field_values:team-a:peer"
	key := inventoryBucketKey(base, inventorySegment{start: 0, end: int64(time.Hour), level: 1})
	writer, reader := reps[0].p, reps[1].p
	if !writer.peerCache.IsOwner(writer.indexStore.key(IndexKindLabelValues, "team-a", key)) {
		writer, reader = reader, writer
	}
	large := newInventoryEntry([]vlValueHits{{Value: strings.Repeat("x", indexSegmentMinBytes), Hits: 1}}, 1, time.Now())
	if err := writer.storeInventoryEntry(ctx, key, large); err != nil {
		t.Fatal(err)
	}
	indexed, _ := writer.inventoryListingMarker(ctx, base)
	small, found := writer.loadInventoryEntry(indexed, key)
	if !found {
		t.Fatal("original segment missing")
	}
	small.Values = []string{"new"}
	small.Checked++
	if err := writer.storeInventoryEntry(indexed, key, small); err != nil {
		t.Fatal(err)
	}
	if _, found := reader.peekLocalInventoryEntry(indexed, key); found {
		t.Fatal("expected a cold peer reader")
	}
	if got, ok := reader.loadInventoryEntry(indexed, key); !ok || !reflect.DeepEqual(got, small) {
		t.Fatalf("peer did not read the smaller replacement (found %v, checked %d)", ok, got.Checked)
	}

	before := reps[1].p.indexStore.epoch("team-a")
	reps[0].p.indexStore.dropTenantScopes("team-a")
	// B's earlier copy of the epoch entry is a peer shadow of at most 30s.
	defer cache.AdvanceClockForTesting(31 * time.Second)()
	// The push to the key's owner is asynchronous: B rereads the epoch once
	// its recheck interval has passed (forced here) until the push landed.
	bStore := reps[1].p.indexStore
	deadline := time.Now().Add(10 * time.Second)
	for after := before; after == before; {
		if time.Now().After(deadline) {
			t.Fatalf("replica B still reads epoch %q after A's delete request", after)
		}
		bStore.mu.Lock()
		e := bStore.epochs["team-a"]
		e.readAt -= int64(indexEpochRecheck)
		bStore.epochs["team-a"] = e
		bStore.mu.Unlock()
		after = bStore.epoch("team-a")
		if after == before {
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// conformance: semantics/label-values-index-store
// A segment another replica owns stays on the writer only as a shadow copy:
// the ledger frees its bytes when the copy expires, not after the segment's TTL.
func TestIndexStore_LedgerCountsShadowCopiesForTheirTTL(t *testing.T) {
	c := openTestIndexCache(t, filepath.Join(t.TempDir(), "i"))
	pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: "a:3100", DiscoveryType: "static", StaticPeers: "a:3100,b:3100", WriteThrough: true, ReplicationFactor: 1})
	t.Cleanup(pc.Close)
	c.SetL3(pc)
	s := newIndexStore(c, 250<<10)
	seg := make([]byte, 100<<10)
	var shadowed []string
	for i := 0; len(shadowed) < 3; i++ {
		k := "k" + strconv.Itoa(i)
		if c.StoredTTL(s.key(IndexKindLabelValues, "a", k), seg, time.Hour) < time.Hour {
			shadowed = append(shadowed, k)
		}
	}
	for _, k := range shadowed[:2] {
		if !s.put(IndexKindLabelValues, "a", k, seg, time.Hour) {
			t.Fatalf("segment %s refused under the cap", k)
		}
	}
	if s.put(IndexKindLabelValues, "a", shadowed[2], seg, time.Hour) {
		t.Fatal("a segment past the tenant's cap was stored")
	}
	defer cache.AdvanceClockForTesting(31 * time.Second)()
	if !s.put(IndexKindLabelValues, "a", shadowed[2], seg, time.Hour) {
		t.Fatal("expired shadow copies still count against the tenant")
	}
}

// conformance: semantics/label-values-index-store
func TestIndexStore_ShrinkingInventorySurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/stream_field_values" {
			t.Errorf("unexpected backend path %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"values":[{"value":"new","hits":1}]}`))
	}))
	defer vl.Close()
	open := func() (*Proxy, func()) {
		c, closeIndex := openTestIndexCacheClosable(t, filepath.Join(dir, "i"))
		rc, closeRead := openTestIndexCacheClosable(t, filepath.Join(dir, "r"))
		p, err := New(Config{BackendURL: vl.URL, Cache: rc, IndexStore: c, LogLevel: "error"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		return p, func() { closeRead(); closeIndex() }
	}
	ctx := context.WithValue(t.Context(), orgIDKey, "team-a")
	path := "/select/logsql/stream_field_values"
	params := sixHourListing()
	p, closeFirst := open()
	base := p.inventoryKeyBase(ctx, path, params)
	end := time.Now().Truncate(time.Hour).Add(-12 * time.Hour)
	seg := inventorySegment{start: end.Add(-time.Hour).UnixNano(), end: end.UnixNano(), level: 1}
	key := inventoryBucketKey(base, seg)
	large := newInventoryEntry([]vlValueHits{{Value: strings.Repeat("x", indexSegmentMinBytes), Hits: 1}}, 1, time.Now())
	if err := p.storeInventoryEntry(ctx, key, large); err != nil {
		t.Fatal(err)
	}
	indexed, _ := p.inventoryListingMarker(ctx, base)
	if !isInventoryIndexed(indexed) {
		t.Fatal("expected an indexed listing")
	}
	want := []vlValueHits{{Value: "new", Hits: 1}}
	items, outcome, err := p.fetchInventorySegment(indexed, path, params, base, seg, false, false, true)
	if err != nil || outcome != "scanned" || !reflect.DeepEqual(items, want) {
		t.Fatalf("forced refresh returned %s, %v, %v", outcome, items, err)
	}
	check := func(stage string) {
		t.Helper()
		listing, _ := p.inventoryListingMarker(ctx, base)
		got, ok := p.loadInventoryEntry(listing, key)
		if !isInventoryIndexed(listing) || !ok || !reflect.DeepEqual(got.items(), want) {
			t.Errorf("%s: expected the smaller indexed segment, found %v with %d values", stage, ok, len(got.Values))
		}
	}
	check("memory")
	closeFirst()
	p, _ = open()
	check("disk")

	// The listing marker lives in the read cache and can be evicted
	// independently of the indexed segment.
	if err := p.storeInventoryEntry(ctx, key, large); err != nil {
		t.Fatal(err)
	}
	p.cache.PurgeAll()
	unmarked, _ := p.inventoryListingMarker(ctx, base)
	if isInventoryIndexed(unmarked) {
		t.Fatal("expected the listing marker to be evicted")
	}
	items, outcome, err = p.fetchInventorySegment(unmarked, path, params, base, seg, false, false, true)
	if err != nil || outcome != "scanned" || !reflect.DeepEqual(items, want) {
		t.Fatalf("refresh after marker eviction returned %s, %v, %v", outcome, items, err)
	}
	// A large sibling restores the marker for every bucket in the listing.
	next := inventorySegment{start: seg.end, end: seg.end + int64(time.Hour), level: seg.level}
	if err := p.storeInventoryEntry(ctx, inventoryBucketKey(base, next), large); err != nil {
		t.Fatal(err)
	}
	check("restored marker")
}
