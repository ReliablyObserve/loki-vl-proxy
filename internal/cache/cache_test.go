package cache

import (
	"bytes"
	"context"
	"fmt"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestCache_SetGet(t *testing.T) {
	c := New(1*time.Second, 100)
	c.Set("key1", []byte("value1"))
	v, ok := c.Get("key1")
	if !ok {
		t.Fatal("expected cache hit")
	}
	if string(v) != "value1" {
		t.Errorf("expected value1, got %s", v)
	}
}

func TestCache_Miss(t *testing.T) {
	c := New(1*time.Second, 100)
	_, ok := c.Get("nonexistent")
	if ok {
		t.Error("expected cache miss")
	}
}

func TestCache_TTLExpiry(t *testing.T) {
	c := New(50*time.Millisecond, 100)
	c.Set("key1", []byte("value1"))

	// Should hit
	_, ok := c.Get("key1")
	if !ok {
		t.Fatal("expected hit before expiry")
	}

	time.Sleep(60 * time.Millisecond)

	// Should miss after TTL
	_, ok = c.Get("key1")
	if ok {
		t.Error("expected miss after TTL expiry")
	}
}

func TestCache_SetWithTTL(t *testing.T) {
	c := New(1*time.Hour, 100) // long default TTL
	c.SetWithTTL("short", []byte("data"), 50*time.Millisecond)

	_, ok := c.Get("short")
	if !ok {
		t.Fatal("expected hit")
	}

	time.Sleep(60 * time.Millisecond)
	_, ok = c.Get("short")
	if ok {
		t.Error("expected miss after custom TTL")
	}
}

func TestCache_MaxEntries_Eviction(t *testing.T) {
	c := New(1*time.Hour, 5)

	for i := range 10 {
		c.Set(string(rune('a'+i)), []byte("data"))
	}

	entries, _ := c.Size()
	if entries > 5 {
		t.Errorf("expected <=5 entries after eviction, got %d", entries)
	}
}

func TestCache_MaxBytes_Eviction(t *testing.T) {
	c := NewWithMaxBytes(1*time.Hour, 1000, 100) // 100 bytes max

	// Insert 50-byte values
	c.Set("a", make([]byte, 50))
	c.Set("b", make([]byte, 50))

	_, bytes := c.Size()
	if bytes > 100 {
		t.Errorf("expected <=100 bytes, got %d", bytes)
	}
}

func TestCache_Invalidate(t *testing.T) {
	c := New(1*time.Hour, 100)
	c.Set("key1", []byte("data"))
	c.Set("key2", []byte("data"))

	c.Invalidate("key1")
	_, ok := c.Get("key1")
	if ok {
		t.Error("expected miss after invalidate")
	}

	_, ok = c.Get("key2")
	if !ok {
		t.Error("expected hit for non-invalidated key")
	}
}

func TestCache_InvalidatePrefix(t *testing.T) {
	c := New(1*time.Hour, 100)
	c.Set("labels:start=1", []byte("data"))
	c.Set("labels:start=2", []byte("data"))
	c.Set("series:match=x", []byte("data"))

	c.InvalidatePrefix("labels:")

	_, ok := c.Get("labels:start=1")
	if ok {
		t.Error("expected miss after prefix invalidation")
	}
	_, ok = c.Get("labels:start=2")
	if ok {
		t.Error("expected miss after prefix invalidation")
	}
	_, ok = c.Get("series:match=x")
	if !ok {
		t.Error("expected hit for non-matching prefix")
	}
}

func TestCache_Size(t *testing.T) {
	c := New(1*time.Hour, 100)
	c.Set("a", []byte("12345"))
	c.Set("b", []byte("67890"))

	entries, bytes := c.Size()
	if entries != 2 {
		t.Errorf("expected 2 entries, got %d", entries)
	}
	if bytes != 12 { // two keys of one byte and two values of five
		t.Errorf("expected 12 bytes, got %d", bytes)
	}
}

func TestCache_Stats(t *testing.T) {
	c := New(1*time.Hour, 100)
	c.Set("key", []byte("val"))

	c.Get("key")  // hit
	c.Get("miss") // miss

	if c.Hits.Load() != 1 {
		t.Errorf("expected 1 hit, got %d", c.Hits.Load())
	}
	if c.Misses.Load() != 1 {
		t.Errorf("expected 1 miss, got %d", c.Misses.Load())
	}
}

func TestCache_LargeValueRejected(t *testing.T) {
	c := NewWithMaxBytes(1*time.Hour, 100, 1000) // 1KB max

	// Value >10% of max (>100 bytes) should be rejected
	c.Set("large", make([]byte, 200))
	_, ok := c.Get("large")
	if ok {
		t.Error("expected large value to be rejected (>10% of maxBytes)")
	}
}

func TestCache_EvictionStats(t *testing.T) {
	c := New(50*time.Millisecond, 3)

	c.Set("a", []byte("1"))
	c.Set("b", []byte("2"))
	c.Set("c", []byte("3"))

	// Wait for expiry
	time.Sleep(60 * time.Millisecond)

	// This should trigger eviction of expired entries
	c.Set("d", []byte("4"))
	c.Set("e", []byte("5"))
	c.Set("f", []byte("6"))

	entries, _ := c.Size()
	if entries > 3 {
		t.Errorf("expected <=3, got %d", entries)
	}
}

func TestCache_EvictWhenFullNoExpired(t *testing.T) {
	c := New(1*time.Hour, 3) // long TTL, small max

	c.Set("a", []byte("1"))
	c.Set("b", []byte("2"))
	c.Set("c", []byte("3"))

	// Force eviction — no expired entries, so random eviction happens
	c.Set("d", []byte("4"))

	entries, _ := c.Size()
	if entries > 3 {
		t.Errorf("expected <=3 after forced eviction, got %d", entries)
	}

	// New key should be present
	_, ok := c.Get("d")
	if !ok {
		t.Error("expected new key 'd' to be present")
	}
}

func TestCache_ReplaceExistingKey(t *testing.T) {
	c := New(1*time.Hour, 100)
	c.Set("key", []byte("old"))
	c.Set("key", []byte("new"))

	v, ok := c.Get("key")
	if !ok {
		t.Fatal("expected hit")
	}
	if string(v) != "new" {
		t.Errorf("expected 'new', got %q", v)
	}

	entries, bytes := c.Size()
	if entries != 1 {
		t.Errorf("expected 1 entry (replaced), got %d", entries)
	}
	if want := len("new") + len("key"); bytes != want {
		t.Errorf("expected %d bytes (the key and 'new'), got %d", want, bytes)
	}
}

func TestCache_TopHotKeys_LimitIsBounded(t *testing.T) {
	c := New(5*time.Minute, 10000)
	defer c.Close()

	for i := range maxHotIndexQueryLimit + 100 {
		k := fmt.Sprintf("query_range:tenant-a:key-%d", i)
		c.SetWithTTL(k, []byte("value"), 2*time.Minute)
	}

	hot := c.TopHotKeys(1_000_000, 0, 0)
	if len(hot) > maxHotIndexQueryLimit {
		t.Fatalf("expected bounded hot index size <= %d, got %d", maxHotIndexQueryLimit, len(hot))
	}
}

func TestCache_TopHotKeys_DisabledWhenReadAheadOff(t *testing.T) {
	c := New(5*time.Minute, 100)
	defer c.Close()

	c.Set("query_range:tenant-a:key-1", []byte("value"))
	_, _ = c.Get("query_range:tenant-a:key-1")

	if hot := c.TopHotKeys(10, 0, 0); len(hot) != 0 {
		t.Fatalf("expected no hot keys when read-ahead tracking is disabled, got %d", len(hot))
	}
}

func TestCache_TopHotKeys_EnabledWhenReadAheadOn(t *testing.T) {
	c := New(5*time.Minute, 100)
	defer c.Close()

	pc := NewPeerCache(PeerConfig{
		SelfAddr:          "self:3100",
		ReadAheadEnabled:  true,
		ReadAheadInterval: time.Hour,
	})
	defer pc.Close()
	c.SetL3(pc)

	c.SetWithTTL("query_range:tenant-a:key-1", []byte("value"), 2*time.Minute)
	_, _ = c.Get("query_range:tenant-a:key-1")
	c.drainPromotions() // flush deferred hot-index update

	hot := c.TopHotKeys(10, 0, 0)
	if len(hot) == 0 {
		t.Fatal("expected hot keys when read-ahead tracking is enabled")
	}
}

func TestCache_SetL2_Fallback(t *testing.T) {
	dc, err := NewDiskCache(DiskCacheConfig{Path: t.TempDir() + "/test.db"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dc.Close() }()

	// L1 has short TTL (50ms), L2 has long TTL (1h via DiskCache.Set)
	c := New(50*time.Millisecond, 100)
	defer c.Close()
	c.SetL2(dc)

	// Write directly to L2 with a long TTL to simulate L1 eviction
	dc.Set("key1", []byte("hello"), 1*time.Hour)
	dc.Flush()

	// L1 doesn't have it, L2 should
	v, ok := c.Get("key1")
	if !ok {
		t.Fatal("expected L2 fallback hit")
	}
	if string(v) != "hello" {
		t.Errorf("expected hello, got %q", v)
	}
}

func TestCache_Close(t *testing.T) {
	c := New(1*time.Hour, 100)
	c.Set("k", []byte("v"))
	c.Close()
	// After close, cache still works for reads (just cleanup goroutine stopped)
	v, ok := c.Get("k")
	if !ok || string(v) != "v" {
		t.Error("expected cache to still be readable after Close")
	}
	// Double close should not panic
	c.Close()
}

// New starts a cleanup goroutine and a promoter goroutine; Close must stop both,
// and a second Close must be harmless. Many caches built and closed in a row
// must not accumulate goroutines.
// conformance: shutdown-releases-background-work
func TestCache_CloseStopsBackgroundGoroutines(t *testing.T) {
	// The caches are built under a pprof label, which their goroutines inherit,
	// so the test counts exactly its own goroutines: the process total also
	// moves with caches other tests open and close.
	const label = "TestCache_CloseStopsBackgroundGoroutines"
	const caches = 20
	built := make([]*Cache, 0, caches)
	pprof.Do(context.Background(), pprof.Labels("cache-test", label), func(context.Context) {
		for i := 0; i < caches; i++ {
			if i%2 == 0 {
				built = append(built, New(time.Hour, 100))
			} else {
				built = append(built, NewWithMaxBytes(time.Hour, 100, 1<<20))
			}
		}
	})
	if running := labelledGoroutines(label); running != 2*caches {
		t.Fatalf("expected %d goroutines from %d caches, have %d", 2*caches, caches, running)
	}

	for _, c := range built {
		c.Close()
		c.Close() // a second Close must not panic
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		left := labelledGoroutines(label)
		if left == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Close left %d cache goroutines running", left)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// labelledGoroutines counts the live goroutines carrying the cache-test pprof
// label with the given value (the goroutine profile groups identical stacks
// under a count line followed by their labels).
func labelledGoroutines(value string) int {
	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 1); err != nil {
		return -1
	}
	want := fmt.Sprintf("%q:%q", "cache-test", value)
	total, count := 0, 0
	for _, line := range strings.Split(buf.String(), "\n") {
		if n, _, ok := strings.Cut(line, " @ "); ok {
			count, _ = strconv.Atoi(n)
			continue
		}
		if strings.HasPrefix(line, "# labels: ") && strings.Contains(line, want) {
			total += count
			count = 0
		}
	}
	return total
}

// A key as long as a query is memory the entry holds: it counts toward the
// byte budget, so a helper entry keyed by a long query cannot hide behind a
// one-byte value, and the budget evicts it.
func TestCache_SizeCountsTheKey(t *testing.T) {
	c := NewWithMaxBytes(time.Hour, 100, 1000)
	long := strings.Repeat("q", 60)
	c.Set(long, []byte("1"))
	if _, bytes := c.Size(); bytes != 61 {
		t.Fatalf("a 60-byte key and a 1-byte value: %d bytes, want 61", bytes)
	}
	c.Set(strings.Repeat("r", 150), []byte("1")) // over a tenth of the budget: not stored
	if entries, _ := c.Size(); entries != 1 {
		t.Fatalf("an entry whose key alone is over the per-entry limit was stored: %d entries", entries)
	}
}

// conformance: observability-slow-query-log
func TestCache_ResidentDoesNotPromoteOrCount(t *testing.T) {
	disk, err := NewDiskCache(DiskCacheConfig{Path: t.TempDir() + "/cache.db"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	c := New(time.Minute, 10)
	defer c.Close()
	c.SetL2(disk)
	disk.Set("disk", []byte("value"), time.Minute)
	c.Set("memory", []byte("live"))
	c.Set("expired", []byte("old"))
	c.mu.Lock()
	e := c.entries["expired"]
	e.expiresAt = time.Now().Add(-time.Minute)
	c.entries["expired"] = e
	c.mu.Unlock()
	for _, key := range []string{"disk", "expired", "missing", "memory", "disk"} {
		if c.Resident([]byte(key)) != (key == "memory") {
			t.Fatalf("unexpected residency of %q", key)
		}
	}
	if c.Hits.Load() != 0 || c.Misses.Load() != 0 {
		t.Fatal("residency affected hits or misses")
	}
	if _, ok := c.GetLocal("disk"); !ok || !c.Resident([]byte("disk")) {
		t.Fatal("normal read did not promote the disk control")
	}
}
