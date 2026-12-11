package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// countBackend is a VictoriaLogs stand-in whose stream_field_names answers at
// once and whose row counts (the inventory's validation reads) take
// countDelay, as they can on a large tenant (seconds, against well under two
// seconds for the listing itself).
type countBackend struct {
	countDelay time.Duration
	counts     atomic.Int64
	listings   atomic.Int64
	abandoned  atomic.Int64
}

func (b *countBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	switch {
	case strings.HasSuffix(r.URL.Path, "/stream_field_names"):
		b.listings.Add(1)
		_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":3},{"value":"env","hits":3}]}`))
	case r.URL.Path == "/select/logsql/query" && strings.Contains(r.Form.Get("query"), "count()"):
		b.counts.Add(1)
		select {
		case <-time.After(b.countDelay):
		case <-r.Context().Done():
			b.abandoned.Add(1)
			return
		}
		if strings.Contains(r.Form.Get("query"), "_time:1h") {
			return // no hour holds a row
		}
		_, _ = w.Write([]byte(`{"rows":"0"}` + "\n"))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// inventoryTestBudget is -inventory-count-budget's default.
const inventoryTestBudget = DefaultInventoryCountBudget

func labelsRequest(p *Proxy, start, end time.Time) *httptest.ResponseRecorder {
	q := "/loki/api/v1/labels?start=" + strconv.FormatInt(start.UnixNano(), 10) + "&end=" + strconv.FormatInt(end.UnixNano(), 10)
	req := httptest.NewRequest(http.MethodGet, q, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	w := httptest.NewRecorder()
	p.handleLabels(w, req)
	return w
}

// /labels answers within its own listing time even when VictoriaLogs counts
// rows slowly: the validation count of a bucket gets a short budget, past it
// the bucket is listed without a count (it follows its revalidation schedule,
// as the buckets of a listing that cannot be counted do), and the tenant's
// counts are not started again for -inventory-count-slow-for. /labels from Explore used to wait
// for such a count and could answer 504 at the client's timeout.
//
// conformance: semantics/inventory-count-budget
func TestInventoryCountBudget_SlowCountDoesNotHoldLabels(t *testing.T) {
	b := &countBackend{countDelay: 3 * time.Second}
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	now := time.Now()
	begin := time.Now()
	w := labelsRequest(p, now.Add(-6*time.Hour), now)
	first := time.Since(begin)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"app"`) {
		t.Fatalf("first /labels: %d %s", w.Code, w.Body.String())
	}
	countsFirst := b.counts.Load()
	begin = time.Now()
	w = labelsRequest(p, now.Add(-6*time.Hour+time.Minute), now.Add(time.Minute))
	second := time.Since(begin)
	if w.Code != http.StatusOK {
		t.Fatalf("second /labels: %d %s", w.Code, w.Body.String())
	}
	t.Logf("first %s (%d counts), moved window %s (%d more counts), listings %d, counts abandoned %d",
		first.Round(time.Millisecond), countsFirst, second.Round(time.Millisecond), b.counts.Load()-countsFirst, b.listings.Load(), b.abandoned.Load())
	// The first listing waits the budget (2s) for the count, then lists.
	if first < inventoryTestBudget || first > inventoryTestBudget+time.Second {
		t.Errorf("first /labels took %s, want the budget %s and the listing", first, inventoryTestBudget)
	}
	if second > time.Second {
		t.Errorf("moved-window /labels took %s, want under 1 s", second)
	}
	if n := b.counts.Load() - countsFirst; n != 0 {
		t.Errorf("the moved window started %d more counts", n)
	}
	for _, status := range []int{499, 504} {
		if n := upstreamStatusCount(p, "/select/logsql/query", status); n != 0 {
			t.Errorf("upstream count %d recorded %v times", status, n)
		}
	}
}

// While a scope's counts are slow, a stream backfilled into a cached bucket
// inside -max-metadata-cache-freshness still appears: at the latest once the
// bucket's last read is -inventory-count-slow-for old, instead of on the next
// request (the bound documented in the limits registry). No count is started
// while the scope is marked slow.
//
// conformance: semantics/inventory-count-budget, quality/labels-backfill-into-cached-bucket
func TestInventoryCountBudget_BackfillAppearsWithinTheSlowBound(t *testing.T) {
	const slowFor = 2 * time.Second
	now := time.Now()
	start := now.Add(-6 * time.Hour).Truncate(time.Hour).Add(7*time.Minute + 30*time.Second)
	end := sealedWindowEnd(now)
	hour := now.Add(-3 * time.Hour).Truncate(time.Hour)
	vl := &backfillVL{held: hour.Add(5 * time.Minute).UnixNano(), ts: hour.Add(40 * time.Minute).UnixNano(), countDelay: 300 * time.Millisecond}
	p, err := New(Config{
		BackendURL:                    vl.server(t).URL,
		Cache:                         cache.New(60*time.Second, 10000),
		LogLevel:                      "error",
		MetadataCacheFreshness:        24 * time.Hour,
		RecentTailRefreshMaxStaleness: 150 * time.Millisecond,
		ExecutionLimits:               ExecutionLimitsConfig{InventoryCountBudget: 50 * time.Millisecond, InventoryCountSlowFor: slowFor},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	path := fmt.Sprintf("/loki/api/v1/labels?start=%d&end=%d", start.UnixNano(), end.UnixNano())

	if got := getMetadataList(t, mux, path); !contains(got, "held_label") || contains(got, "backfill_label") {
		t.Fatalf("before the backfill: %v", got)
	}
	if n := internalOperationCount(p, "metadata_inventory_count", "over_budget"); n == 0 {
		t.Fatal("the slow count was not cut at the budget")
	}
	vl.backfilled.Store(true)
	time.Sleep(200 * time.Millisecond)
	counts := vl.counts.Load()
	early := getMetadataList(t, mux, path)
	if d := vl.counts.Load() - counts; d != 0 {
		t.Errorf("a slow scope started %d counts", d)
	}
	t.Logf("inside the bound: backfill listed %v", contains(early, "backfill_label"))

	restore := cache.AdvanceClockForTesting(slowFor + time.Second)
	defer restore()
	if got := getMetadataList(t, mux, path); !contains(got, "backfill_label") || !contains(got, "held_label") {
		t.Fatalf("past -inventory-count-slow-for the backfilled stream is still missing: %v", got)
	}
}

// countVsListing runs, in a synctest bubble, one budgeted count of the query
// "*" that takes count, on a new proxy with the default count budget (2s),
// after setup has run its listings; check gets what the count returned, how
// long it ran, whether the scope's counts are then marked slow, and the proxy.
func countVsListing(t *testing.T, setup func(p *Proxy, ctx context.Context), count time.Duration, check func(t *testing.T, err error, ran time.Duration, slow bool, p *Proxy)) {
	t.Helper()
	p := newTestProxy(t, "http://unused")
	synctest.Test(t, func(t *testing.T) {
		ran, slow, err := runCountVsListing(p, setup, count)
		time.Sleep(time.Minute) // a listing still running ends
		check(t, err, ran, slow, p)
	})
}

func runCountVsListing(p *Proxy, setup func(p *Proxy, ctx context.Context), count time.Duration) (ran time.Duration, slow bool, err error) {
	ctx := context.Background()
	if setup != nil {
		setup(p, ctx)
	}
	began := time.Now()
	err = p.budgetedInventoryCount(ctx, "*", func(cctx context.Context) error {
		select {
		case <-time.After(count):
			return nil
		case <-cctx.Done():
			return context.Cause(cctx)
		}
	})
	return time.Since(began), p.inventoryCountSlow(ctx, "*"), err
}

// listingFor runs one listing of the query "*" that takes d (in the
// background when async).
func listingFor(p *Proxy, ctx context.Context, d time.Duration, async bool) {
	run := func() {
		done := p.startInventoryListing(ctx, "*")
		time.Sleep(d)
		done(true)
	}
	if async {
		go run()
		synctest.Wait()
		return
	}
	run()
}

// A count is cut only once it runs longer than the listing it replaces
// (owner decision 2026-12-09): with the scope's listing known, a count as
// slow as the listing finishes and the scope stays counted; a count slower
// than the listing by more than the budget is cut and the scope is marked
// slow (a large tenant: listing in milliseconds, counts in seconds).
//
// conformance: semantics/inventory-count-budget
func TestInventoryCountBudget_ListingKnownFirst(t *testing.T) {
	countVsListing(t, func(p *Proxy, ctx context.Context) { listingFor(p, ctx, 4*time.Second, false) }, 3*time.Second, func(t *testing.T, err error, ran time.Duration, slow bool, _ *Proxy) {
		if err != nil || ran != 3*time.Second || slow {
			t.Fatalf("a count faster than the listing (4s) past the budget: err %v after %s, slow %v; want it to finish", err, ran, slow)
		}
	})
	countVsListing(t, func(p *Proxy, ctx context.Context) { listingFor(p, ctx, 4*time.Second, false) }, 7*time.Second, func(t *testing.T, err error, ran time.Duration, slow bool, _ *Proxy) {
		if !errors.Is(err, errInventoryCountSlow) || ran != DefaultInventoryCountBudget+4*time.Second || !slow {
			t.Fatalf("a count slower than the listing (4s) by more than the budget: err %v after %s, slow %v; want cut at budget+listing and marked", err, ran, slow)
		}
	})
	countVsListing(t, func(p *Proxy, ctx context.Context) { listingFor(p, ctx, 100*time.Millisecond, false) }, 30*time.Second, func(t *testing.T, err error, ran time.Duration, slow bool, _ *Proxy) {
		if !errors.Is(err, errInventoryCountSlow) || ran != DefaultInventoryCountBudget+100*time.Millisecond || !slow {
			t.Fatalf("large tenant (listing 100ms, count 30s): err %v after %s, slow %v; want cut just past the budget and marked", err, ran, slow)
		}
	})
}

// The other order: the count starts before any listing time of the scope or
// tenant is known. Past the budget it waits for a listing already running
// and compares with that listing's time; with none running it is cut at the
// budget, the scope starts no other count until its next listing ends, and
// that listing decides: faster than the cut count marks the scope slow,
// slower clears it and the next count waits for its time.
//
// conformance: semantics/inventory-count-budget
func TestInventoryCountBudget_CountFirst(t *testing.T) {
	countVsListing(t, func(p *Proxy, ctx context.Context) { listingFor(p, ctx, 4*time.Second, true) }, 3*time.Second, func(t *testing.T, err error, ran time.Duration, slow bool, _ *Proxy) {
		if err != nil || ran != 3*time.Second || slow {
			t.Fatalf("a count past the budget while a 4s listing runs: err %v after %s, slow %v; want it to finish", err, ran, slow)
		}
	})
	countVsListing(t, func(p *Proxy, ctx context.Context) { listingFor(p, ctx, 4*time.Second, true) }, 30*time.Second, func(t *testing.T, err error, ran time.Duration, slow bool, _ *Proxy) {
		if !errors.Is(err, errInventoryCountSlow) || ran != DefaultInventoryCountBudget+4*time.Second || !slow {
			t.Fatalf("a 30s count while a 4s listing runs: err %v after %s, slow %v; want cut at budget+listing and marked", err, ran, slow)
		}
	})
	for _, tc := range []struct {
		name     string
		listing  time.Duration
		wantSlow bool
	}{{"listing faster than the cut count", 100 * time.Millisecond, true}, {"listing slower than the cut count", 4 * time.Second, false}} {
		t.Run(tc.name, func(t *testing.T) {
			countVsListing(t, nil, 30*time.Second, func(t *testing.T, err error, ran time.Duration, slow bool, p *Proxy) {
				if !errors.Is(err, errInventoryCountSlow) || ran != DefaultInventoryCountBudget || slow {
					t.Fatalf("a count with no listing known or running: err %v after %s, slow %v; want cut at the budget, not marked yet", err, ran, slow)
				}
				ctx := context.Background()
				started := false
				if err := p.budgetedInventoryCount(ctx, "*", func(context.Context) error { started = true; return nil }); !errors.Is(err, errInventoryCountSlow) || started {
					t.Fatalf("a count before the next listing ended: err %v, started %v; want none started", err, started)
				}
				listingFor(p, ctx, tc.listing, false)
				if got := p.inventoryCountSlow(ctx, "*"); got != tc.wantSlow {
					t.Fatalf("after a %s listing the scope slow = %v, want %v", tc.listing, got, tc.wantSlow)
				}
				if tc.wantSlow {
					return
				}
				began := time.Now()
				err = p.budgetedInventoryCount(ctx, "*", func(context.Context) error { time.Sleep(3 * time.Second); return nil })
				if err != nil || time.Since(began) != 3*time.Second {
					t.Fatalf("the next count (3s, listing 4s): err %v after %s; want it to finish", err, time.Since(began))
				}
			})
		})
	}
}
