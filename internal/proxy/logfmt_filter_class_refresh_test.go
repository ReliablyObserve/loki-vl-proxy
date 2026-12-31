package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// unstoredLevelFront answers the unstored-level probe of the logfmt filter class: no row, or one row once found is
// set. It records the window of every probe.
type unstoredLevelFront struct {
	mu      sync.Mutex
	found   bool
	windows []time.Duration
	other   int
}

func (f *unstoredLevelFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	form, _ := url.ParseQuery(string(body))
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.Contains(form.Get("query"), `level:"" OR detected_level:*`) {
		f.other++
		return
	}
	start, err1 := time.Parse(time.RFC3339Nano, form.Get("start"))
	end, err2 := time.Parse(time.RFC3339Nano, form.Get("end"))
	if err1 != nil || err2 != nil {
		http.Error(w, "bad window", http.StatusBadRequest)
		return
	}
	f.windows = append(f.windows, end.Sub(start))
	if f.found {
		_, _ = io.WriteString(w, `{"_msg":"level=info msg=x","_time":"2026-01-01T00:00:00Z"}`+"\n")
	}
}

func (f *unstoredLevelFront) take() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.windows
	f.windows = nil
	return out
}

// A logfmt filter class request with stored levels probes for one row without a stored level before its stats. An
// unmatched probe reads every row of its window, and it was asked over the whole window on every request, so a
// dashboard refresh of a 24h logs volume read 24 hours again (semantics/logfmt-filter-native-guards). A window found
// without such a row is now remembered like the parse-risk probes' windows: a moved window probes only the part the
// remembered one lacks and the part younger than the settle horizon. A found row still sends the request to the chain
// at once, and is never remembered as a clean window.
//
// conformance: semantics/logfmt-filter-native-guards
func TestUnstoredLevelProbeRemembersACleanWindow(t *testing.T) {
	front := &unstoredLevelFront{}
	srv := httptest.NewServer(front)
	t.Cleanup(srv.Close)
	p := newSlidingTestProxy(t, srv.URL)
	plan := &orderedJSONMetricPlan{logfmtGuard: &logfmtFilterClass{key: "caller"}}
	const base = `app:="payment-service"`
	query := base + " | stats count()"
	now := cache.Now()
	ask := func(shift time.Duration) {
		t.Helper()
		p.probeUnstoredLevel(context.Background(), plan, true, base, query, now.Add(-24*time.Hour+shift), now.Add(shift))
	}
	ask(0)
	if got := front.take(); len(got) != 1 || got[0] < 24*time.Hour {
		t.Fatalf("the first request probes its whole window once: %v", got)
	}
	for i, moved := range []time.Duration{time.Minute, 2 * time.Minute, 3 * time.Minute} {
		ask(moved)
		got := front.take()
		// the settle horizon, the time the window moved, and a second of slack
		if limit := p.parseRiskProbeSettle + moved + time.Second; len(got) != 1 || got[0] > limit {
			t.Fatalf("refresh %d probes %v, where the remembered window leaves at most %v", i+1, got, limit)
		}
	}
	if p.levelNeedsChain(context.Background(), base) {
		t.Fatal("a clean window marked the chain")
	}
	// A row without a stored level in the new part: the request goes to the chain, and the next asks nothing.
	front.mu.Lock()
	front.found = true
	front.mu.Unlock()
	ask(4 * time.Minute)
	if got := front.take(); len(got) != 1 {
		t.Fatalf("the refresh with the row probes once: %v", got)
	}
	if !p.levelNeedsChain(context.Background(), base) {
		t.Fatal("the row without a stored level did not mark the chain")
	}
	ask(5 * time.Minute)
	if got := front.take(); len(got) != 0 {
		t.Fatalf("a marked chain needs no probe: %v", got)
	}
	// Another tenant remembers nothing of this one's window.
	other := context.WithValue(context.Background(), orgIDKey, "other")
	p.probeUnstoredLevel(other, plan, true, base, query, now.Add(-24*time.Hour), now)
	if got := front.take(); len(got) != 1 || got[0] < 24*time.Hour {
		t.Fatalf("another tenant probes its whole window: %v", got)
	}
	// A plan outside the class, or one that reads the level with the chain, asks nothing.
	p.probeUnstoredLevel(context.Background(), &orderedJSONMetricPlan{}, true, `app:="x"`, query, now.Add(-time.Hour), now)
	p.probeUnstoredLevel(context.Background(), plan, false, `app:="x"`, query, now.Add(-time.Hour), now)
	if got := front.take(); len(got) != 0 {
		t.Fatalf("no probe outside the class's stored-level attempt: %v", got)
	}
}

// The logfmt class's full parse-risk probe that its grace ends gives no verdict, and none is remembered, so it ran
// again over every request of the window, each waiting for the grace (semantics/logfmt-filter-native-guards). The
// window length it ran out of time on is now remembered per tenant and selector: a window as long or longer starts no
// probe, a shorter one still does, and a proxy without the probe cache remembers nothing. A run of the route-parity
// harness (deterministic probes) never reads the entry. TestSlowLegacyProbeIsNotRepeatedAndMatchesLoki holds the
// answers to Loki's.
//
// conformance: semantics/logfmt-filter-native-guards
func TestClassLegacyProbeUndecidedSkipsTheProbe(t *testing.T) {
	var calls int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	p := newSlidingTestProxy(t, srv.URL)
	plan := &orderedJSONMetricPlan{logfmtGuard: &logfmtFilterClass{key: "caller"}}
	const base = `app:="payment-service"`
	ctx := context.Background()
	key := func(ctx context.Context) string {
		return p.windowProbeKey(ctx, classLegacyUndecidedKeyPrefix+getOrgID(ctx)+":"+base+riskRestriction(ctx))
	}
	p.markClassLegacyProbeUndecided(key(ctx), 6*time.Hour)
	for _, c := range []struct {
		window time.Duration
		want   bool
	}{{6 * time.Hour, true}, {24 * time.Hour, true}, {time.Hour, false}} {
		if got := p.classLegacyProbeUndecided(ctx, key(ctx), c.window); got != c.want {
			t.Errorf("window %v: undecided %t, want %t", c.window, got, c.want)
		}
	}
	other := context.WithValue(ctx, orgIDKey, "other")
	if p.classLegacyProbeUndecided(other, key(other), 24*time.Hour) {
		t.Error("another tenant reads the entry")
	}
	var running sync.WaitGroup
	end := cache.Now()
	lp, risky := p.startClassLegacyProbe(ctx, &running, plan, base, nil, nil, nil, nil, false, end.Add(-24*time.Hour), end)
	running.Wait()
	mu.Lock()
	sent := calls
	mu.Unlock()
	if lp != nil || risky || sent != 0 {
		t.Fatalf("a window remembered undecided started the probe (probe %v, risky %t, calls %d)", lp != nil, risky, sent)
	}
	if lp.wait() {
		t.Fatal("no probe is no verdict")
	}
	p.parseRiskProbeCacheTTL = 0
	p.markClassLegacyProbeUndecided(key(other), time.Hour)
	if p.classLegacyProbeUndecided(other, key(other), 24*time.Hour) {
		t.Error("a proxy without the probe cache remembered the window")
	}
}

// A Logs Drilldown request of the logfmt class starts no full parse-risk probe: its route is the class's alone,
// decided by the rows the guarded stats mark, so it is the same whichever call answers first. An Explore request
// of the same plan still starts it, as before the class (semantics/logfmt-filter-native-guards).
//
// conformance: semantics/logfmt-filter-native-guards
func TestClassLegacyProbeLeavesDrilldownOut(t *testing.T) {
	var calls int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	p := newSlidingTestProxy(t, srv.URL)
	plan := &orderedJSONMetricPlan{logfmtGuard: &logfmtFilterClass{key: "caller"}}
	const base = `app:="payment-service"`
	end := cache.Now()
	start := func(ctx context.Context) (*logfmtLegacyProbe, int) {
		var running sync.WaitGroup
		mu.Lock()
		calls = 0
		mu.Unlock()
		lp, _ := p.startClassLegacyProbe(ctx, &running, plan, base, nil, nil, nil, nil, false, end.Add(-time.Hour), end)
		running.Wait()
		lp.cancelProbe()
		mu.Lock()
		defer mu.Unlock()
		return lp, calls
	}
	drilldown := context.WithValue(context.Background(), seriesLimitScopeKey{}, &seriesLimitScope{drilldown: true})
	if lp, sent := start(drilldown); lp != nil || sent != 0 {
		t.Fatalf("a Drilldown request started the probe (probe %v, calls %d)", lp != nil, sent)
	}
	if lp, _ := start(context.Background()); lp == nil {
		t.Fatal("an Explore request started no probe")
	}
}
