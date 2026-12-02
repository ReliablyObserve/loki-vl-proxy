package proxy

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The live run of a 24h window holds the 23 hours from 13:00 to 12:00 of a
// pinned past day (labelBrowserEnd): every one carries the row count of its
// scan and ended more than an hour ago, so each listing confirms them with
// one count over the run.
func runHoursWindow() (start, end time.Time) {
	end = labelBrowserEnd(12, 31)
	return end.Add(-24 * time.Hour), end
}

// newRunHoursProxy is a proxy over c that answers every request from the
// inventory path: memory answers and prefetch off (the harness turns them
// on), -recent-tail-refresh-max-staleness 2s, the live window reaching the
// pinned day, and the request's VictoriaLogs calls in a header.
func newRunHoursProxy(t testing.TB, c http.Handler, end time.Time) (*Proxy, *http.ServeMux) {
	t.Helper()
	return newRunHoursProxyOn(t, httptest.NewServer(c), end, cache.New(time.Hour, 100000))
}

// newRunHoursProxyOn is newRunHoursProxy over a given VictoriaLogs server and
// cache: two proxies over one server and one cache are two replicas of a
// fleet that load each other's entries (the disk or peer tier), each with no
// state of its own in memory. The server is closed with the test.
func newRunHoursProxyOn(t testing.TB, srv *httptest.Server, end time.Time, ch *cache.Cache) (*Proxy, *http.ServeMux) {
	t.Helper()
	t.Cleanup(srv.Close)
	p, err := New(Config{
		BackendURL:                    srv.URL,
		Cache:                         ch,
		LogLevel:                      "error",
		MetadataInventoryParallelism:  4,
		RecentTailRefreshMaxStaleness: 2 * time.Second,
		DebugVLCallsHeader:            true,
		CacheKeySecret:                "replicas-share-this-secret",
		TenantMap: map[string]TenantMapping{
			"a": {AccountID: "10", ProjectID: "0"},
			"b": {AccountID: "20", ProjectID: "0"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.metadataCacheFreshness = time.Since(end) + 24*time.Hour
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return p, mux
}

// askCounted asks /labels (name "") or /label/{name}/values over [start, end]
// for org and returns the body and the request's own VictoriaLogs calls.
func askCounted(t testing.TB, mux *http.ServeMux, org, name string, start, end time.Time) (string, int) {
	t.Helper()
	q := url.Values{"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	path := "/loki/api/v1/labels"
	if name != "" {
		path = "/loki/api/v1/label/" + name + "/values"
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", org)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
	}
	calls, err := strconv.Atoi(rec.Header().Get(vlBackendCallsHeader))
	if err != nil {
		t.Fatalf("%s: no %s header", path, vlBackendCallsHeader)
	}
	return rec.Body.String(), calls
}

// addLateRows writes one row with old timestamps into each of k hours of the
// live run of runHoursWindow, spread over the run, each with a label of its
// own, as a shipper that delivers a backlog does. It returns the hours.
func addLateRows(vl *fakeVictoriaLogs, k int, tag string) []int64 {
	start, _ := runHoursWindow()
	first := start.Truncate(time.Hour).Add(time.Hour)
	var hours []int64
	for i := 0; i < k; i++ {
		h := first.Add(time.Duration(i*23/k) * time.Hour)
		hours = append(hours, h.UnixNano())
		vl.add(fakeVLRow{ts: h.Add(17*time.Minute + 3*time.Second).UnixNano(), stream: map[string]string{"app": "api", "late_" + tag + strconv.Itoa(i): "1"}})
	}
	return hours
}

// hourScans counts the listing calls of one hour in spans (fakeVictoriaLogs.reset).
func hourScans(spans []time.Duration) int {
	n := 0
	for _, s := range spans {
		if s == time.Hour {
			n++
		}
	}
	return n
}

// coldAnswer is the answer of a proxy with no cache over vl.
func coldAnswer(t *testing.T, vl *fakeVictoriaLogs, name string, start, end time.Time) string {
	t.Helper()
	_, mux := newRunHoursProxy(t, &countingVL{inner: vl}, end)
	body, _ := askCounted(t, mux, "0", name, start, end)
	return body
}

// Rows written with old timestamps into k of the 23 settled hours of a 24h
// window: the next listing finds them with the run's count and one count by
// hour, two counts whatever k is, where halving the run sent one count per
// half one after another (about 2k*log2(23/k) of them, 45 when every hour
// changed). It rescans exactly the k hours, and the answer is the answer of a
// proxy with no cache. The rescans reuse the hour counts: no other count is
// sent.
//
// conformance: quality/labels-backfill-into-cached-bucket, semantics/metadata-answers-include-last-24h-like-loki, loki_api_v1_labels, loki_api_v1_label_name_values
func TestInventoryRunCounts_ChangedHoursFoundWithOneHourCount(t *testing.T) {
	start, end := runHoursWindow()
	for _, name := range []string{"", "env"} {
		for _, k := range []int{1, 6, 16, 23} {
			t.Run(fmt.Sprintf("%q/%d", name, k), func(t *testing.T) {
				vl := &fakeVictoriaLogs{}
				seedStableLabels(vl, end.Add(time.Hour))
				c := &countingVL{inner: vl}
				_, mux := newRunHoursProxy(t, c, end)
				_, _ = askCounted(t, mux, "0", name, start, end)
				addLateRows(vl, k, "")
				defer cache.AdvanceClockForTesting(30 * time.Second)() // past the staleness of the run's count
				_, _ = vl.reset()
				batches := c.batchCalls.Load()
				began := time.Now()
				body, calls := askCounted(t, mux, "0", name, start, end)
				took := time.Since(began)
				got, spans := vl.reset()
				counts := got["/select/logsql/query"]
				t.Logf("%d calls (%d counts, %d by hour, %d hour rescans) in %s", calls, counts, c.batchCalls.Load()-batches, hourScans(spans), took)
				if counts > 2 || c.batchCalls.Load()-batches != 1 {
					t.Fatalf("%d counts (%d by hour) for %d changed hours, want the run's count and one count by hour", counts, c.batchCalls.Load()-batches, k)
				}
				// A label's values are two listings of each bucket (its field
				// names and its values): each rescans the changed hours.
				listings := 1
				if name != "" {
					listings = 2
				}
				if n := hourScans(spans); n != listings*k {
					t.Fatalf("%d hour rescans, want %d listings of the %d hours that received rows", n, listings, k)
				}
				if want := coldAnswer(t, vl, name, start, end); body != want {
					t.Fatalf("answer %s, want %s", body, want)
				}
				if name == "" && !strings.Contains(body, "late_0") {
					t.Fatalf("the rows written late are not listed: %s", body)
				}
			})
		}
	}
}

// The count by hour finds the buckets the halving finds, on runs that start
// inside an hour (empty minute and 5-minute buckets), hold an empty hour and
// several changed buckets in one hour, with random rows written late into
// hour, 5-minute and minute buckets. The halving is the reference: the same
// proxy with the count by hour refused. The count by hour never sends more
// calls than the halving, and every run of two hours or more that changed
// uses it.
//
// conformance: quality/labels-backfill-into-cached-bucket, semantics/metadata-answers-include-last-24h-like-loki
func TestInventoryRunCounts_SameBucketsAsTheHalving(t *testing.T) {
	const path = "/select/logsql/stream_field_names"
	h0 := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	start, end := h0.Add(7*time.Minute+30*time.Second), h0.Add(12*time.Hour)
	vl := &fakeVictoriaLogs{}
	// No rows in the first hour (empty minute and 5-minute buckets) nor in
	// hour 5 (an empty hour bucket).
	for ts := h0.Add(time.Hour); ts.Before(end); ts = ts.Add(40 * time.Second) {
		if ts.Sub(h0)/time.Hour != 5 {
			vl.add(fakeVLRow{ts: ts.UnixNano(), stream: map[string]string{"app": "api"}})
		}
	}
	params := url.Values{"query": {"*"}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(7, 11))
	used, grouped := 0, 0
	for trial := 0; trial < 24; trial++ {
		type side struct {
			p *Proxy
			c *countingVL
		}
		sides := map[string]side{}
		for _, mode := range []string{"", "fail"} {
			c := &countingVL{inner: vl, batch: mode}
			p, _ := newRunHoursProxy(t, c, end)
			if _, err := p.fetchVLListing(ctx, path, params); err != nil {
				t.Fatal(err)
			}
			sides[mode] = side{p, c}
		}
		// The run of this trial, as the listing sees it.
		p := sides[""].p
		plan, _ := p.inventoryPlan(path, params, time.Now())
		base := p.inventoryKeyBase(ctx, path, params)
		var run []inventorySegment
		for _, seg := range plan {
			if seg.level < 0 {
				continue
			}
			e, ok := p.loadInventoryEntry(ctx, inventoryBucketKey(base, seg))
			if ok && (len(e.Values) == 0 && e.Rows <= 0 || e.Rows > 0) {
				run = append(run, seg)
			}
		}
		// Rows written late into a random set of the run's buckets, sometimes
		// none, sometimes several in one hour.
		want := map[string]bool{}
		for _, seg := range run {
			if rng.IntN(4) == 0 {
				vl.add(fakeVLRow{ts: seg.start + rng.Int64N(seg.end-seg.start), stream: map[string]string{"app": "late"}})
				want[fmt.Sprintf("%d/%d", seg.level, seg.start)] = true
			}
		}
		restore := cache.AdvanceClockForTesting(30 * time.Second)
		calls, byHour := map[string]int64{}, map[string]int64{}
		for mode, s := range sides {
			before, hours := s.c.all.Load(), s.c.batchCalls.Load()
			sideBase := s.p.inventoryKeyBase(ctx, path, params)
			rescan := s.p.revalidateLiveRuns(ctx, path, params, sideBase, plan)
			calls[mode], byHour[mode] = s.c.all.Load()-before, s.c.batchCalls.Load()-hours
			got := map[string]bool{}
			for _, seg := range plan {
				if seg.level < 0 {
					continue
				}
				if _, ok := rescan[inventoryBucketKey(sideBase, seg)]; ok {
					got[fmt.Sprintf("%d/%d", seg.level, seg.start)] = true
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("trial %d mode %q: rescan %v, want %v (run of %d buckets)", trial, mode, keysOf(got), keysOf(want), len(run))
			}
		}
		restore()
		// The refused hour count is one call of the reference that the
		// halving alone does not make.
		if halving := calls["fail"] - byHour["fail"]; calls[""] > halving {
			t.Fatalf("trial %d: %d calls with the count by hour, %d halving", trial, calls[""], halving)
		}
		if len(want) > 0 {
			used++
			if byHour[""] > 0 {
				grouped++
			}
		}
		t.Logf("trial %d: run %d buckets, %d changed: %d calls with the count by hour, %d halving", trial, len(run), len(want), calls[""], calls["fail"])
	}
	// A trial whose changed buckets all lie in runs inside one hour (a run
	// breaks where an earlier trial's late row made a fine bucket hold rows)
	// is halved: its hour count would repeat the run's count.
	if used < 10 || grouped < used-3 {
		t.Fatalf("%d trials changed a bucket, %d used the count by hour", used, grouped)
	}
}

func keysOf(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// A count by hour that VictoriaLogs refuses, answers with hours outside the run
// or answers slowly changes no answer and no rescan: the first two leave the
// run to the halving, the slow one delays the listing by its own time only.
//
// conformance: quality/labels-backfill-into-cached-bucket
func TestInventoryRunCounts_FailedOrSlowHourCount(t *testing.T) {
	start, end := runHoursWindow()
	for _, tc := range []struct {
		mode  string
		delay time.Duration
	}{{"fail", 0}, {"shifted", 0}, {"", 300 * time.Millisecond}} {
		t.Run(tc.mode+tc.delay.String(), func(t *testing.T) {
			vl := &fakeVictoriaLogs{}
			seedStableLabels(vl, end.Add(time.Hour))
			c := &countingVL{inner: vl, batch: tc.mode, batchDelay: tc.delay}
			_, mux := newRunHoursProxy(t, c, end)
			_, _ = askCounted(t, mux, "0", "", start, end)
			addLateRows(vl, 6, "")
			defer cache.AdvanceClockForTesting(30 * time.Second)()
			_, _ = vl.reset()
			began := time.Now()
			body, calls := askCounted(t, mux, "0", "", start, end)
			took := time.Since(began)
			got, spans := vl.reset()
			t.Logf("%d calls, %d counts, %d hour rescans in %s", calls, got["/select/logsql/query"], hourScans(spans), took)
			if n := hourScans(spans); n != 6 {
				t.Fatalf("%d hour rescans, want 6", n)
			}
			if want := coldAnswer(t, vl, "", start, end); body != want {
				t.Fatalf("answer %s, want %s", body, want)
			}
			if tc.mode != "" && got["/select/logsql/query"] <= 3 {
				t.Fatalf("%d counts: the refused count by hour did not leave the run to the halving", got["/select/logsql/query"])
			}
			if tc.delay > 0 && (got["/select/logsql/query"] > 2 || took < tc.delay || took > tc.delay+5*time.Second) {
				t.Fatalf("slow count by hour: %d counts in %s", got["/select/logsql/query"], took)
			}
		})
	}
}

// Two tenants with the same changed run: each sends its own counts with its
// own AccountID header, and one never takes the other's count.
//
// conformance: quality/labels-backfill-into-cached-bucket
func TestInventoryRunCounts_TenantsKeepTheirOwnCounts(t *testing.T) {
	now := inventoryClockAt(t, 12*time.Hour+34*time.Minute+56*time.Second)
	start := now.Add(-6 * time.Hour).Truncate(time.Hour).Add(7*time.Minute + 30*time.Second)
	end := sealedWindowEnd(now)
	vl := &backfillVL{now: now, held: now.Add(-4 * time.Hour).Truncate(time.Hour).Add(5 * time.Minute).UnixNano(), ts: now.Add(-3 * time.Hour).Truncate(time.Hour).Add(40 * time.Minute).UnixNano()}
	_, mux := newFreshnessProxy(t, vl.server(t).URL, 24*time.Hour)
	ask := func(org string) []string {
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/loki/api/v1/labels?start=%d&end=%d", start.UnixNano(), end.UnixNano()), nil)
		req.Header.Set("X-Scope-OrgID", org)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", org, rec.Code, rec.Body.String())
		}
		vl.mu.Lock()
		defer vl.mu.Unlock()
		accounts := vl.accounts
		vl.accounts = nil
		return accounts
	}
	_, _ = ask("a"), ask("b")
	vl.backfilled.Store(true)
	time.Sleep(200 * time.Millisecond) // past the staleness of the run's count
	for _, tc := range []struct{ org, account string }{{"a", "10"}, {"b", "20"}} {
		hours := vl.counts.Load()
		accounts := ask(tc.org)
		if len(accounts) < 2 {
			t.Fatalf("tenant %s: %d counts, want its own run count and count by hour", tc.org, len(accounts))
		}
		for _, a := range accounts {
			if a != tc.account {
				t.Fatalf("tenant %s: a count carried AccountID %q, want %q (all %v)", tc.org, a, tc.account, accounts)
			}
		}
		t.Logf("tenant %s: %d counts (%d calls)", tc.org, len(accounts), vl.counts.Load()-hours)
	}
}

// BenchmarkRevalidateLiveRuns times the confirmation of the 23-hour live run
// of a 24h /labels against an in-process fake VictoriaLogs with no delay:
// unchanged (one count) and with rows written late into 6 and 23 hours (the
// count by hour, or the halving on base). Every iteration counts again.
func BenchmarkRevalidateLiveRuns(b *testing.B) {
	const path = "/select/logsql/stream_field_names"
	start, end := runHoursWindow()
	for _, k := range []int{0, 6, 23} {
		b.Run("changed="+strconv.Itoa(k), func(b *testing.B) {
			vl := &fakeVictoriaLogs{}
			seedStableLabels(vl, end.Add(time.Hour))
			p, _ := newRunHoursProxy(b, &countingVL{inner: vl}, end)
			ctx := context.Background()
			params := url.Values{"query": {"*"}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
			if _, err := p.fetchVLListing(ctx, path, params); err != nil {
				b.Fatal(err)
			}
			addLateRows(vl, k, "")
			plan, _ := p.inventoryPlan(path, params, time.Now())
			base := p.inventoryKeyBase(ctx, path, params)
			// No count is reused: every iteration counts.
			p.recentTailRefreshMaxStaleness = -time.Hour
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if rescan := p.revalidateLiveRuns(ctx, path, params, base, plan); len(rescan) != k {
					b.Fatalf("%d buckets to rescan, want %d", len(rescan), k)
				}
			}
		})
	}
}

// TestInventoryRunCountsHarness measures, with every VictoriaLogs call delayed
// 100 ms, the calls and the time of 24h /labels and /label/env/values
// requests: cold, an exact repeat, a refresh of unchanged data, a refresh
// after rows were written late into 16 settled hours (as a replica that loads
// the buckets with older row counts sees them), 20 windows each moved 5
// minutes, and 20 more with rows written late into two settled hours before
// each. It runs with -metadata-max-staleness=0 (every request waits for its
// own reads) and as shipped (10s, with the prefetch). The request's calls are
// its own (X-Loki-VL-Backend-Calls); background calls are the rest, counted
// once the fake VictoriaLogs is quiet. LVP_RUN_HOURS_HARNESS=1 runs it.
func TestInventoryRunCountsHarness(t *testing.T) {
	if os.Getenv("LVP_RUN_HOURS_HARNESS") != "1" {
		t.Skip("LVP_RUN_HOURS_HARNESS=1 runs the measurement")
	}
	start0, end0 := runHoursWindow()
	for _, staleness := range []time.Duration{0, 10 * time.Second} {
		for _, name := range []string{"", "env"} {
			vl := &fakeVictoriaLogs{}
			seedStableLabels(vl, end0.Add(4*time.Hour))
			c := &countingVL{inner: vl, delay: 100 * time.Millisecond}
			p, mux := newRunHoursProxy(t, c, end0)
			p.metadataMaxStaleness = staleness
			p.metadataInventoryPrefetch = staleness > 0
			p.metadataEdgeRefreshBudget = 100 * time.Millisecond
			// quiet waits until no call reached the fake for 400 ms.
			quiet := func() {
				settleBackground(t, p)
				for last, still := c.all.Load(), 0; still < 4; still++ {
					time.Sleep(100 * time.Millisecond)
					if now := c.all.Load(); now != last {
						last, still = now, -1
					}
				}
			}
			var restores []func()
			advance := func(d time.Duration) { restores = append(restores, cache.AdvanceClockForTesting(d)) }
			type row struct {
				step         string
				calls, bg    int64
				wall, maxDur time.Duration
				n            int
			}
			var rows []row
			measure := func(step string, n int, before func(i int), window func(i int) (time.Time, time.Time)) {
				r := row{step: step, n: n}
				for i := 0; i < n; i++ {
					before(i)
					quiet()
					all := c.all.Load()
					s, e := window(i)
					began := time.Now()
					_, calls := askCounted(t, mux, "0", name, s, e)
					d := time.Since(began)
					quiet()
					r.calls += int64(calls)
					r.bg += c.all.Load() - all - int64(calls)
					r.wall += d
					r.maxDur = max(r.maxDur, d)
				}
				rows = append(rows, r)
			}
			fixed := func(int) (time.Time, time.Time) { return start0, end0 }
			none := func(int) {}
			measure("cold", 1, none, fixed)
			measure("exact repeat", 1, none, fixed)
			measure("refresh, unchanged", 1, func(int) { advance(30 * time.Second) }, fixed)
			measure("refresh, 16 hours changed", 1, func(int) { addLateRows(vl, 16, "r"); advance(30 * time.Second) }, fixed)
			moved := func(i int) (time.Time, time.Time) {
				d := time.Duration(i+1) * 5 * time.Minute
				return start0.Add(d), end0.Add(d)
			}
			measure("20 moves of 5m", 20, func(int) { advance(5 * time.Minute) }, moved)
			movedMore := func(i int) (time.Time, time.Time) {
				d := time.Duration(i+21) * 5 * time.Minute
				return start0.Add(d), end0.Add(d)
			}
			rng := rand.New(rand.NewPCG(3, 5))
			measure("20 moves, 2 hours changed each", 20, func(int) {
				for j := 0; j < 2; j++ {
					h := start0.Truncate(time.Hour).Add(time.Duration(3+rng.IntN(18)) * time.Hour)
					vl.add(fakeVLRow{ts: h.Add(time.Duration(rng.IntN(3600)) * time.Second).UnixNano(), stream: map[string]string{"app": "api", "env": "prod"}})
				}
				advance(5 * time.Minute)
			}, movedMore)
			for _, r := range slices.Backward(restores) {
				r()
			}
			route := "/labels"
			if name != "" {
				route = "/label/" + name + "/values"
			}
			for _, r := range rows {
				t.Logf("HARNESS staleness=%s | %s | %s | requests %d | request calls %d (%.1f each) | background calls %d | wall %s (mean %s, max %s)",
					staleness, route, r.step, r.n, r.calls, float64(r.calls)/float64(r.n), r.bg, r.wall.Round(time.Millisecond), (r.wall / time.Duration(r.n)).Round(time.Millisecond), r.maxDur.Round(time.Millisecond))
			}
		}
	}
}

// A replica that loads the buckets another replica stored (a shared cache
// stands for the disk or peer tier), while rows were written late into some of
// their hours since, is a replica whose entries hold older row counts: its
// first listing makes the run's count and one count by hour, rescans exactly
// the changed hours and answers what a proxy with no cache answers.
//
// conformance: quality/labels-backfill-into-cached-bucket, semantics/metadata-answers-include-last-24h-like-loki
func TestInventoryRunCounts_ReplicaLoadingOlderRowCounts(t *testing.T) {
	start, end := runHoursWindow()
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, end.Add(time.Hour))
	c := &countingVL{inner: vl}
	shared, srv := cache.New(time.Hour, 100000), httptest.NewServer(c)
	// Replicas of one fleet share the cache key secret and the backend; the
	// key of an entry names both, so a replica of another fleet finds none.
	_, muxA := newRunHoursProxyOn(t, srv, end, shared)
	_, _ = askCounted(t, muxA, "0", "", start, end)
	addLateRows(vl, 16, "")
	defer cache.AdvanceClockForTesting(30 * time.Second)()
	pB, muxB := newRunHoursProxyOn(t, srv, end, shared)
	runHoursOK := func() string {
		rec := httptest.NewRecorder()
		pB.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		for _, l := range strings.Split(rec.Body.String(), "\n") {
			if strings.HasPrefix(l, "loki_vl_proxy_internal_operation_total{") && strings.Contains(l, `operation="metadata_inventory_run_hours"`) && strings.Contains(l, `outcome="ok"`) {
				return l[strings.LastIndex(l, " ")+1:]
			}
		}
		return "none"
	}
	_, _ = vl.reset()
	body, _ := askCounted(t, muxB, "0", "", start, end)
	got, spans := vl.reset()
	if n := got["/select/logsql/query"]; n != 2 {
		t.Fatalf("replica B: %d counts for 16 changed hours, want the run's count and one count by hour", n)
	}
	if n := runHoursOK(); n != "1" {
		t.Fatalf("replica B: count by hour outcome ok = %s, want 1", n)
	}
	if n := hourScans(spans); n != 16 {
		t.Fatalf("replica B: %d hour rescans, want the 16 changed hours", n)
	}
	if want := coldAnswer(t, vl, "", start, end); body != want {
		t.Fatalf("replica B answer %s, want %s", body, want)
	}
}

// The outcome of a count by hour is told apart in the operation counter.
func TestRunHoursOutcome(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		err  error
		want string
	}{
		{context.Background(), nil, "ok"},
		{context.Background(), fmt.Errorf("%w: status 500", errHourCountRefused), "refused"},
		{context.Background(), fmt.Errorf("%w: bucket", errHourCountUnexpected), "unexpected"},
		{context.Background(), context.Canceled, "cancelled"},
		{cancelled, errHourCountRefused, "cancelled"},
		{context.Background(), fmt.Errorf("dial tcp"), "error"},
	} {
		if got := runHoursOutcome(tc.ctx, tc.err); got != tc.want {
			t.Errorf("%v: %q, want %q", tc.err, got, tc.want)
		}
	}
}
