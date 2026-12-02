package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingVL wraps the fake VictoriaLogs: it can refuse or corrupt the batched hour counts, delays every call, and
// records the listing calls in flight at once.
type countingVL struct {
	inner      *fakeVictoriaLogs
	delay      time.Duration
	batch      string        // "", "fail" or "shifted"
	batchDelay time.Duration // more delay for every count by hour
	cur, peak  atomic.Int64
	batchCalls atomic.Int64
	all        atomic.Int64 // every call but /health and /metrics
}

func (c *countingVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	if r.URL.Path != "/health" && r.URL.Path != "/metrics" {
		c.all.Add(1)
	}
	if strings.HasSuffix(r.Form.Get("query"), "| stats by (_time:1h) count() as rows") {
		c.batchCalls.Add(1)
		time.Sleep(c.batchDelay)
		switch c.batch {
		case "fail":
			http.Error(w, "refused", http.StatusBadRequest)
			return
		case "shifted":
			_, _ = w.Write([]byte(`{"_time":"2026-03-10T10:30:00Z","rows":"5"}` + "\n"))
			return
		}
	}
	// Bucket listings only: the unaligned edges (under a minute here) take no read slot.
	a, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
	b, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
	listing := (strings.HasSuffix(r.URL.Path, "_names") || strings.HasSuffix(r.URL.Path, "_values")) && b-a >= int64(time.Minute)
	if listing {
		n := c.cur.Add(1)
		for p := c.peak.Load(); n > p && !c.peak.CompareAndSwap(p, n); p = c.peak.Load() {
		}
		defer c.cur.Add(-1)
	}
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	c.inner.ServeHTTP(w, r)
}

func newCountingProxy(t *testing.T, c *countingVL, reads int) *Proxy {
	t.Helper()
	p := newInventoryTestProxy(t, c, 4)
	p.metadataMaxStaleness = 10 * time.Second
	p.metadataInventoryPrefetch = true
	p.metadataCacheFreshness = 24 * time.Hour
	p.inventoryReads = newInventoryReadLimiter(reads)
	return p
}

func askLabels(t testing.TB, p *Proxy, org, name string, start, end time.Time) string {
	t.Helper()
	q := url.Values{"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	path, h := "/loki/api/v1/labels", p.handleLabels
	if name != "" {
		path, h = "/loki/api/v1/label/"+name+"/values", p.handleLabelValues
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", org)
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
	}
	return rec.Body.String()
}

// rowsInHour counts the fake's rows in [h, h+1h).
func rowsInHour(f *fakeVictoriaLogs, h int64) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var n int64
	for _, r := range f.rows {
		if r.ts >= h && r.ts < h+int64(time.Hour) {
			n++
		}
	}
	return n
}

// A cold listing counts the hour and day buckets it scans with one VictoriaLogs call per contiguous run instead of
// one per bucket, with the same answer, and every bucket keeps the row count a single-bucket count gives. A refused
// or unusable batch falls back to the per-bucket counts.
//
// conformance: semantics/label-browser-cold-first-listing, semantics/label-inventory-exact-and-incremental, loki_api_v1_labels, loki_api_v1_label_name_values
func TestInventoryHourCounts_OneCallPerRun(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	reference := map[string]string{}
	perBucket := map[string]int{}
	// "fail" (per-bucket counts, as before) answers first and is the reference.
	for _, mode := range []string{"fail", "", "shifted"} {
		for _, name := range []string{"", "env"} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				c := &countingVL{inner: vl, batch: mode}
				p := newCountingProxy(t, c, 0)
				p.metadataCacheFreshness = time.Since(now) + 24*time.Hour
				_, _ = vl.reset()
				body := askLabels(t, p, "0", name, now.Add(-24*time.Hour), now)
				settleBackground(t, p)
				calls, _ := vl.reset()
				if want, ok := reference[name]; ok && body != want {
					t.Fatalf("answer %s, want %s", body, want)
				}
				reference[name] = body
				counts := calls["/select/logsql/query"]
				switch mode {
				case "fail":
					perBucket[name] = counts
					if counts < 20 {
						t.Fatalf("with the batch refused the buckets were not counted one by one: %d counts", counts)
					}
				case "":
					if c.batchCalls.Load() != 1 || counts+18 > perBucket[name] {
						t.Fatalf("a cold 24h listing made %d row counts (%d batched) against %d counted one by one", counts, c.batchCalls.Load(), perBucket[name])
					}
				default:
					if counts < 20 {
						t.Fatalf("with an unusable batch the buckets were not counted one by one: %d counts", counts)
					}
				}
				t.Logf("%d row counts (%d batched calls), listing calls %d", counts, c.batchCalls.Load(), calls["/select/logsql/stream_field_names"]+calls["/select/logsql/stream_field_values"]+calls["/select/logsql/field_names"])
				// Every scanned hour bucket carries the rows of its hour.
				params, err := p.metadataQueryParams(p.inventoryWarmlessCtx("0"), metadataQueryCandidates("")[0], "", "", "", "")
				if err != nil {
					t.Fatal(err)
				}
				path := "/select/logsql/stream_field_names"
				if name != "" {
					path = "/select/logsql/stream_field_values"
					params.Set("field", "env")
				}
				base := p.inventoryKeyBase(p.inventoryWarmlessCtx("0"), path, params)
				checked := 0
				for h := now.Add(-23 * time.Hour).Truncate(time.Hour).UnixNano(); h < now.Truncate(time.Hour).UnixNano(); h += int64(time.Hour) {
					e, ok := p.peekInventoryEntry(inventoryBucketKey(base, inventorySegment{start: h, end: h + int64(time.Hour), level: 1}))
					if !ok {
						continue
					}
					checked++
					if want := rowsInHour(vl, h); e.Rows != want {
						t.Fatalf("hour %s: entry rows %d, want %d", time.Unix(0, h).UTC(), e.Rows, want)
					}
				}
				if checked < 20 {
					t.Fatalf("only %d hour buckets cached", checked)
				}
			})
		}
	}
}

// inventoryWarmlessCtx is the context a header-carrying /labels request of org has at the listing.
func (p *Proxy) inventoryWarmlessCtx(org string) context.Context {
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil)
	req.Header.Set("X-Scope-OrgID", org)
	return p.withRequestScope(req).Context()
}

// The inventory's listing reads in flight on one replica stay within -metadata-inventory-max-concurrent-reads
// across concurrent cold listings of several tenants, every listing answers, and the answers are those of an
// unbounded replica; background work never waits for a slot.
//
// conformance: semantics/label-browser-cold-first-listing, limits/concurrent-full-retention-scans-exhaust-backend, loki_api_v1_labels
func TestInventoryReads_BoundedPerReplica(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	run := func(reads int) (map[string]string, int64) {
		c := &countingVL{inner: vl, delay: 5 * time.Millisecond}
		p := newCountingProxy(t, c, reads)
		p.metadataCacheFreshness = time.Since(now) + 24*time.Hour
		out := map[string]string{}
		var mu sync.Mutex
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			org := strconv.Itoa(i + 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				body := askLabels(t, p, org, "", now.Add(-6*time.Hour), now)
				mu.Lock()
				out[org] = body
				mu.Unlock()
			}()
		}
		wg.Wait()
		settleBackground(t, p)
		return out, c.peak.Load()
	}
	unbounded, peakFree := run(0)
	bounded, peak := run(2)
	if peak > 2 {
		t.Fatalf("%d listing reads in flight with a bound of 2", peak)
	}
	if peakFree <= 2 {
		t.Fatalf("unbounded peak %d: four concurrent cold listings should exceed the bound, the case tests nothing", peakFree)
	}
	for org, body := range unbounded {
		if bounded[org] != body {
			t.Fatalf("tenant %s: bounded %s, unbounded %s", org, bounded[org], body)
		}
	}

	c := &countingVL{inner: vl}
	p := newCountingProxy(t, c, 1)
	release, err := p.inventoryReads.acquireUntil(context.Background(), "x", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	params := url.Values{"query": {"*"}, "start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
	_, _ = vl.reset()
	if _, err := p.fetchInventoryRead(withBackgroundInventory(context.Background()), "/select/logsql/stream_field_names", params); !isHeavyQueryQueueFull(err) {
		t.Fatalf("a background read with every slot taken: %v, want skipped", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := p.fetchInventoryRead(context.Background(), "/select/logsql/stream_field_names", params)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a request read without a slot: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("the waiting request failed once the slot was free: %v", err)
	}
	if calls, _ := vl.reset(); calls["/select/logsql/stream_field_names"] != 1 {
		t.Fatalf("calls %v, want only the request's", calls)
	}
}
