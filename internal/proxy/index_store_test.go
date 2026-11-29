package proxy

import (
	"context"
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

func openTestIndexCacheClosable(t *testing.T, path string) (*cache.Cache, func()) {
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

func openTestIndexCache(t *testing.T, path string) *cache.Cache {
	c, _ := openTestIndexCacheClosable(t, path)
	return c
}

// sixHourListing is a field_values listing over the six hours before now:
// hour buckets of k values per minute, 60k values an hour.
func sixHourListing() url.Values {
	now := time.Now()
	return url.Values{"query": {"*"}, "field": {"pod"}, "start": {strconv.FormatInt(now.Add(-6*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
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
	params := sixHourListing()
	want, err := refProxy.fetchVLListing(context.Background(), "/select/logsql/field_values", params)
	if err != nil {
		t.Fatal(err)
	}

	vl := &minuteListingVL{k: 120}
	srv := vl.server(t)
	path := filepath.Join(t.TempDir(), "cache.db.index")
	var closeIndex func()
	open := func() *Proxy {
		var c *cache.Cache
		c, closeIndex = openTestIndexCacheClosable(t, path)
		return newGuardTestProxy(t, Config{BackendURL: srv.URL, IndexStore: c})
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

	// The read cache of this test has no disk, so the sub-hour pieces are
	// read again; every hour bucket comes from the index store's disk.
	p = open()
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
	if flushed := listing(p); int(p.indexStore.stores.Load()-storesBefore) < stored || flushed < first-1 {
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
	if !strings.Contains(s.metricsText(), `loki_vl_proxy_index_store_writes_total{result="refused"} 1`) {
		t.Fatalf("metrics:\n%s", s.metricsText())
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
