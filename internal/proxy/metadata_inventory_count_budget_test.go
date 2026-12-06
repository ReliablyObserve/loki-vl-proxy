package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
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
