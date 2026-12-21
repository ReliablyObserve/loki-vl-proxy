package proxy

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// newWarmHorizonProxy is newPinnedLabelProxy with the warm horizon on and its clock pinned to now.
func newWarmHorizonProxy(t *testing.T, vl *fakeVictoriaLogs, now time.Time, horizon time.Duration, names int) *Proxy {
	t.Helper()
	p := newPinnedLabelProxy(t, vl, 10*time.Second, now)
	if horizon > 0 {
		p.inventoryWarm = newInventoryWarmRegistry(horizon, 0, names)
		p.inventoryWarm.clock = func() time.Time { return now }
	}
	return p
}

// warmLabelsRequest asks p's /labels (or /label/{name}/values when name is set) over [start, end] as tenant org
// (no header when org is empty) with the given header pairs, and returns the status and the body.
func warmLabelsRequest(t testing.TB, p *Proxy, org, name string, start, end time.Time, headers ...string) (int, string) {
	t.Helper()
	q := url.Values{"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	path, handler := "/loki/api/v1/labels", p.handleLabels
	if name != "" {
		path, handler = "/loki/api/v1/label/"+name+"/values", p.handleLabelValues
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
	if org != "" {
		req.Header.Set("X-Scope-OrgID", org)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec.Code, rec.Body.String()
}

// runWarm runs one keep-warm tick of the warm horizon and waits for its background reads.
func runWarm(t testing.TB, p *Proxy) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p.warmInventoryHorizon(ctx, false)
	settleBackground(t, p)
}

func callTotal(calls map[string]int) int {
	n := 0
	for _, c := range calls {
		n += c
	}
	return n
}

// warmShape is a first listing of a window this proxy has not answered before.
type warmShape struct {
	name       string
	label      string
	start, end time.Time
}

func warmShapes(now time.Time) []warmShape {
	minuteAgo := now.Add(-time.Minute).Truncate(time.Minute)
	return []warmShape{
		{"labels 24h ending now", "", now.Add(-24 * time.Hour), now},
		{"labels 24h ending a minute ago", "", minuteAgo.Add(-24 * time.Hour), minuteAgo},
		{"labels 6h ending 2h ago", "", now.Add(-8 * time.Hour), now.Add(-2 * time.Hour)},
		{"values env 24h ending now", "env", now.Add(-24 * time.Hour), now},
	}
}

// firstListing answers shape on a fresh proxy, warmed first when horizon > 0, and returns the answer and the
// VictoriaLogs calls the listing made (background reads it started included).
func firstListing(t *testing.T, vl *fakeVictoriaLogs, now time.Time, horizon time.Duration, names int, shape warmShape) (string, map[string]int) {
	t.Helper()
	p := newWarmHorizonProxy(t, vl, now, horizon, names)
	if p.inventoryWarm != nil {
		p.inventoryWarm.observe("0", "", now)
		p.inventoryWarm.observe("0", "env", now)
		runWarm(t, p)
	}
	_, _ = vl.reset()
	code, body := warmLabelsRequest(t, p, "0", shape.label, shape.start, shape.end)
	if code != http.StatusOK {
		t.Fatalf("%s: %d %s", shape.name, code, body)
	}
	settleBackground(t, p)
	calls, _ := vl.reset()
	return body, calls
}

// Gate: with the warm horizon on, the first /labels of a new window inside it reads only the pieces no warm holds
// (the run count over the live window, the unaligned edges, the open hour), and a window that ended before the open
// hour is answered from memory while the warmed buckets are within -metadata-max-staleness of their read (later, a
// row count confirms them); /label/{name}/values of a warmed name reads only its edges and fine pieces. The answers
// are byte-identical to the cold proxy's. Off (horizon 0, the default) the same listings read every hour: the gate
// goes red without the warm. The windows are pinned in the past, so the hour of their end counts as sealed; on the
// wall clock the open hour's pieces are read too.
//
// conformance: semantics/label-browser-cold-first-listing, semantics/label-inventory-warm-horizon, loki_api_v1_labels, loki_api_v1_label_name_values
func TestInventoryWarmHorizon_FirstListingReadsOnlyLivePieces(t *testing.T) {
	for _, minute := range []int{2, 31, 58} {
		now := labelBrowserEnd(12, minute)
		vl := &fakeVictoriaLogs{}
		seedStableLabels(vl, now.Add(time.Hour))
		limits := map[string]int{"labels 24h ending now": 8, "labels 24h ending a minute ago": 8, "labels 6h ending 2h ago": 0, "values env 24h ending now": 40}
		for _, shape := range warmShapes(now) {
			t.Run(fmt.Sprintf(":%02d/%s", minute, shape.name), func(t *testing.T) {
				coldBody, cold := firstListing(t, vl, now, 0, 0, shape)
				warmBody, warm := firstListing(t, vl, now, 24*time.Hour, 1, shape)
				if warmBody != coldBody {
					t.Fatalf("answers differ:\ncold %s\nwarm %s", coldBody, warmBody)
				}
				if callTotal(warm) > limits[shape.name] {
					t.Fatalf("warm first listing made %d VictoriaLogs calls (%v), want at most %d", callTotal(warm), warm, limits[shape.name])
				}
				if callTotal(cold) < 20 {
					t.Fatalf("cold first listing made %d VictoriaLogs calls (%v): the gate cannot fail", callTotal(cold), cold)
				}
				t.Logf("cold %d calls %v, warm %d calls %v", callTotal(cold), cold, callTotal(warm), warm)
			})
		}
	}
}

// Label values are warmed only for the names a tenant asked values for, up to -metadata-inventory-warm-label-values;
// with 0 the warm reads names only.
//
// conformance: semantics/label-inventory-warm-horizon, loki_api_v1_label_name_values, semantics/label-values-warm-most-requested
func TestInventoryWarmHorizon_LabelValuesOnlyWhenAsked(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	for _, names := range []int{0, 1} {
		p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, names)
		p.inventoryWarm.observe("0", "", now)
		p.inventoryWarm.observe("0", "env", now)
		p.inventoryWarm.observe("0", "app", now.Add(time.Second)) // the cap keeps the newest name
		_, _ = vl.reset()
		runWarm(t, p)
		calls, _ := vl.reset()
		if calls["/select/logsql/stream_field_names"] != 24 || calls["/select/logsql/query"] != 1 {
			t.Fatalf("names=%d: the warm of a 24h horizon read %v, want 24 hour listings and one batched count", names, calls)
		}
		values := calls["/select/logsql/stream_field_values"]
		switch {
		case names == 0 && (values != 0 || calls["/select/logsql/field_names"] != 0):
			t.Fatalf("names=0: the warm read values listings: %v", calls)
		case names == 1 && values != 24:
			t.Fatalf("names=1: the warm read %d value listings, want the 24 hours of one name: %v", values, calls)
		}
	}
}

// The warm writes the buckets a user's header-free listing of the same tenant reads, in every tenancy mode: after
// it, /labels over the warmed window makes no listing call (only the run count Loki's freshness needs).
//
// conformance: semantics/label-inventory-warm-horizon, tenant-label-isolation, loki_api_v1_labels
func TestInventoryWarmHorizon_KeysMatchUserRequests(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	modes := []struct {
		name string
		org  string
		set  func(*Proxy)
	}{
		{"default tenant", "", func(*Proxy) {}},
		{"org header", "0", func(*Proxy) {}},
		{"tenant map", "team-a", func(p *Proxy) {
			p.tenantMap = map[string]TenantMapping{"team-a": {AccountID: "7", ProjectID: "1"}}
			p.routingNamespace = p.buildRoutingNamespace(p.routingForContext(context.Background()))
		}},
		{"strict tenant routing", "team-a", func(p *Proxy) {
			p.tenantMap = map[string]TenantMapping{"team-a": {AccountID: "7", ProjectID: "1"}}
			p.strictTenantRouting = true
			p.routingNamespace = p.buildRoutingNamespace(p.routingForContext(context.Background()))
		}},
		{"tenant label", "team-a", func(p *Proxy) {
			p.tenantLabel = "tenant"
			p.routingNamespace = p.buildRoutingNamespace(p.routingForContext(context.Background()))
		}},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, 0)
			mode.set(p)
			p.inventoryWarm.observe(mode.org, "", now)
			runWarm(t, p)
			start, end := p.inventoryWarm.window(now)
			_, _ = vl.reset()
			code, body := warmLabelsRequest(t, p, mode.org, "", time.Unix(0, start), time.Unix(0, end-int64(time.Millisecond)))
			calls, _ := vl.reset()
			if code != http.StatusOK {
				t.Fatalf("/labels: %d %s", code, body)
			}
			if n := calls["/select/logsql/stream_field_names"]; n != 0 {
				t.Fatalf("a user listing of the warmed window made %d listing calls (%v): the warm wrote other keys", n, calls)
			}
		})
	}
}

// A tenant is recorded only from a non-empty, single-tenant answer to a request that forwards no user identity (a
// multi-tenant request records each of its tenants from its per-tenant listing), so the warm never reads with
// credentials; the buckets one tenant's warm fills never answer another tenant.
//
// conformance: semantics/label-inventory-warm-horizon, tenant-label-isolation
func TestInventoryWarmHorizon_TenantIsolationAndIdentity(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	window := func() (time.Time, time.Time) { return now.Add(-6 * time.Hour), now.Add(-2 * time.Hour) }

	t.Run("another tenant stays cold", func(t *testing.T) {
		p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, 0)
		p.inventoryWarm.observe("a", "", now)
		runWarm(t, p)
		_, _ = vl.reset()
		start, end := window()
		warmLabelsRequest(t, p, "b", "", start, end)
		settleBackground(t, p)
		if calls, _ := vl.reset(); calls["/select/logsql/stream_field_names"] == 0 {
			t.Fatalf("tenant b's listing was answered from tenant a's warm: %v", calls)
		}
	})

	t.Run("recording rules", func(t *testing.T) {
		p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, 4)
		p.forwardHeaders = []string{"X-Forwarded-User"}
		start, end := window()
		warmLabelsRequest(t, p, "with-identity", "", start, end, "X-Forwarded-User", "alice")
		warmLabelsRequest(t, p, "a|b", "", start, end)
		warmLabelsRequest(t, p, "empty", "", now.Add(-200*time.Hour), now.Add(-199*time.Hour)) // no rows: empty answer
		warmLabelsRequest(t, p, "plain", "", start, end)
		warmLabelsRequest(t, p, "plain", "env", start, end)
		warmLabelsRequest(t, p, "plain", detectedLevelLabel, start, end)
		var orgs []string
		for _, target := range p.inventoryWarm.targets(now, false) {
			orgs = append(orgs, target.org+":"+strings.Join(target.names, ","))
		}
		// A multi-tenant request is answered by one single-tenant listing per tenant, each recorded as that tenant.
		if got := strings.Join(orgs, " "); got != "a: b: plain:env" {
			t.Fatalf("recorded %q, want only the header-free, single-tenant, non-empty listings (a: b: plain:env)", got)
		}
	})
}

// The registry is bounded: at most maxTenants tenants (the least recently seen leaves), maxNames names per tenant,
// idle ones dropped after the horizon, at most inventoryWarmFirstFillsPerTick first warms per tick, a failing tenant
// backed off from one interval doubling to an hour, and a deferral (busy backend) never counted as a failure.
//
// conformance: semantics/label-inventory-warm-horizon
func TestInventoryWarmRegistry_Bounds(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	r := newInventoryWarmRegistry(90*time.Minute, 3, 2)
	if r.horizon != 2*time.Hour {
		t.Fatalf("horizon %s, want whole hours (2h)", r.horizon)
	}
	for i, org := range []string{"a", "b", "c"} {
		r.observe(org, "", now.Add(time.Duration(i)*time.Second))
	}
	if added, evicted := r.observe("d", "", now.Add(5*time.Second)); !added || !evicted {
		t.Fatalf("a fourth tenant: added %v evicted %v", added, evicted)
	}
	if n, evicted := r.size(); n != 3 || evicted != 1 {
		t.Fatalf("size %d evicted %d", n, evicted)
	}
	for _, target := range r.targets(now.Add(5*time.Second), false) {
		if target.org == "a" {
			t.Fatal("the least recently seen tenant was kept at the cap")
		}
	}
	for i, name := range []string{"x", "y", "z"} {
		r.observe("d", name, now.Add(time.Duration(10+i)*time.Second))
	}
	for _, target := range r.targets(now.Add(20*time.Second), false) {
		if target.org == "d" && strings.Join(target.names, ",") != "x,y" {
			t.Fatalf("names %v, want the two asked first (incumbents keep a tie)", target.names)
		}
	}
	if added, _ := r.observe("d", "y", now.Add(30*time.Second)); added {
		t.Fatal("a name already in the warm set reported as entering it")
	}
	if !r.recent("d", "y", now.Add(31*time.Second)) || r.recent("d", "w", now.Add(31*time.Second)) || r.recent("d", "x", now.Add(71*time.Second)) {
		t.Fatal("recent: wrong answer")
	}
	if got := r.targets(now.Add(5*time.Second+2*time.Hour+time.Minute), false); len(got) != 0 {
		t.Fatalf("idle tenants kept past the horizon: %v", got)
	}

	r = newInventoryWarmRegistry(time.Hour, 100, 0)
	for i := 0; i < 10; i++ {
		r.observe(strconv.Itoa(i), "", now)
	}
	if got := r.targets(now, true); len(got) != 10 || !got[0].first {
		t.Fatalf("new tenants: %v", got)
	}
	r.finished("0", nil, nil, now, now, time.Minute)
	if got := r.targets(now, true); len(got) != 9 {
		t.Fatalf("onlyNew kept a warmed tenant: %d", len(got))
	}
	r.finished("1", nil, errInventoryWarmDeferred, now, now, time.Minute)
	r.finished("2", nil, errors.New("boom"), now, now, time.Minute)
	r.finished("2", nil, errors.New("boom"), now, now, time.Minute)
	for _, target := range r.targets(now.Add(90*time.Second), false) {
		if target.org == "2" {
			t.Fatal("a tenant that failed twice was retried before twice the interval")
		}
	}
	found1, found2 := false, false
	for _, target := range r.targets(now.Add(121*time.Second), false) {
		found1 = found1 || target.org == "1"
		found2 = found2 || target.org == "2"
	}
	if !found1 || !found2 {
		t.Fatalf("deferred tenant due %v, failed tenant due after its backoff %v", found1, found2)
	}
}

// The names a tenant's values are warmed for are its most requested (one ask per minute at most, halved every
// horizon), not its most recent, and ties keep the incumbent: a client stepping once through many names neither
// enters the warm set nor pushes out names asked again and again, and the candidates kept are bounded at four times
// the warm set.
//
// conformance: semantics/label-inventory-warm-horizon, semantics/label-values-warm-most-requested
func TestInventoryWarmRegistry_MostRequestedNames(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	r := newInventoryWarmRegistry(24*time.Hour, 10, 2)
	for i, name := range []string{"a", "a", "a", "b", "b"} {
		r.observe("t", name, now.Add(time.Duration(i)*time.Minute))
	}
	for i := 0; i < 50; i++ {
		if added, _ := r.observe("t", "sweep"+strconv.Itoa(i), now.Add(5*time.Minute+time.Duration(i)*time.Second)); added {
			t.Fatalf("a name asked once (sweep%d) entered the warm set over names asked two and three times", i)
		}
	}
	got := r.targets(now.Add(10*time.Minute), false)
	if len(got) != 1 || strings.Join(got[0].names, ",") != "a,b" || strings.Join(got[0].fresh, ",") != "a,b" {
		t.Fatalf("targets %+v, want t with names a,b (both unwarmed)", got)
	}
	if n := len(r.tenants["t"].names); n != inventoryWarmNameCandidates(2) {
		t.Fatalf("%d candidate names kept, want the bound %d", n, inventoryWarmNameCandidates(2))
	}
	r.finished("t", got[0].names, nil, now, now, time.Minute)
	if got := r.targets(now.Add(10*time.Minute), true); len(got) != 0 {
		t.Fatalf("onlyNew returned a tenant whose warm set is warmed: %+v", got)
	}
	// c asked twice ties b (2 asks): the incumbent b stays; a third ask out-asks it.
	for i, wantAdded := range []bool{false, false, true} {
		if added, _ := r.observe("t", "c", now.Add(23*time.Hour+time.Duration(50+i)*time.Minute)); added != wantAdded {
			t.Fatalf("c ask %d: added %v, want %v", i+1, added, wantAdded)
		}
	}
	// A day later the asks are halved (a 3->2, c 3->2, b 2->1): a and c stay, c still to be warmed.
	got = r.targets(now.Add(24*time.Hour+time.Minute), false)
	if len(got) != 1 || strings.Join(got[0].names, ",") != "a,c" || strings.Join(got[0].fresh, ",") != "c" {
		t.Fatalf("after a horizon: %+v, want names a,c with c fresh", got)
	}
	if n := len(r.tenants["t"].names); n > inventoryWarmNameCandidates(2) {
		t.Fatalf("%d candidates after a horizon, over the bound %d", n, inventoryWarmNameCandidates(2))
	}
}

// A client stepping through many names costs bounded VictoriaLogs work: at most inventoryWarmFreshNamesPerTick
// names get their first values warm per tick (24 hour listings each over a 24h horizon), the warm set never holds
// more than -metadata-inventory-warm-label-values names, and once it is warm a tick reads no value listing.
//
// conformance: semantics/label-inventory-warm-horizon, semantics/label-values-warm-most-requested
func TestInventoryWarmHorizon_NameSweepBounded(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	const names = 12
	p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, names)
	p.inventoryWarm.observe("0", "", now)
	for i := 0; i < 50; i++ {
		p.inventoryWarm.observe("0", "n"+strconv.Itoa(i), now.Add(-time.Duration(50-i)*time.Second))
	}
	_, _ = vl.reset()
	_, interval, _ := p.labelKeepWarmSchedule()
	var perTick []int
	for tick := 0; tick < 3; tick++ {
		at := now.Add(time.Duration(tick) * interval)
		p.inventoryWarm.clock = func() time.Time { return at }
		runWarm(t, p)
		runWarm(t, p) // a second pass in the same interval (a kick) gets no budget of its own
		calls, _ := vl.reset()
		perTick = append(perTick, calls["/select/logsql/stream_field_values"])
	}
	want := []int{inventoryWarmFreshNamesPerTick * 24, (names - inventoryWarmFreshNamesPerTick) * 24, 0}
	if fmt.Sprint(perTick) != fmt.Sprint(want) {
		t.Fatalf("value listings per tick %v, want %v (at most %d fresh names a tick, %d names in all)", perTick, want, inventoryWarmFreshNamesPerTick, names)
	}
}

// Asks arriving through the handlers, each followed by the kicked pass it triggers, cost a bounded number of value
// listings: a client stepping through 30 names, one ask each a minute apart, fills only the first warm set's names.
//
// conformance: semantics/label-inventory-warm-horizon, semantics/label-values-warm-most-requested
func TestInventoryWarmHorizon_NameSweepThroughRequestsBounded(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	stream := map[string]string{}
	for i := 0; i < 30; i++ {
		stream["l"+strconv.Itoa(i)] = "v"
	}
	for ts := now.Add(-26 * time.Hour).Truncate(time.Hour); ts.Before(now.Add(time.Hour)); ts = ts.Add(10 * time.Minute) {
		vl.add(fakeVLRow{ts: ts.UnixNano(), stream: stream})
	}
	const names = 4
	// sweep asks 30 names once each, a minute apart, running the kicked pass after each, and returns the value
	// listings made.
	sweep := func(horizon time.Duration) (*Proxy, int, time.Time) {
		p := newWarmHorizonProxy(t, vl, now, horizon, names)
		at := now
		if p.inventoryWarm != nil {
			p.inventoryWarm.clock = func() time.Time { return at }
		}
		_, _ = vl.reset()
		for i := 0; i < 30; i++ {
			at = now.Add(time.Duration(i) * (inventoryWarmSeenEvery + time.Second))
			start := now.Add(-25*time.Hour - time.Duration(i)*time.Minute)
			if code, body := warmLabelsRequest(t, p, "0", "l"+strconv.Itoa(i), start, start.Add(10*time.Minute)); code != http.StatusOK || !strings.Contains(body, `"v"`) {
				t.Fatalf("l%d: %d %s", i, code, body)
			}
			settleBackground(t, p)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			p.warmInventoryHorizon(ctx, true)
			cancel()
			settleBackground(t, p)
		}
		calls, _ := vl.reset()
		return p, calls["/select/logsql/stream_field_values"], at
	}
	_, asks, _ := sweep(0)
	p, got, at := sweep(24 * time.Hour)
	if warm := got - asks; warm > names*24 {
		t.Fatalf("30 names asked once each made %d value listings beyond the asks' own %d, want at most %d (24 hours of the first %d names)", warm, asks, names*24, names)
	}
	set := p.inventoryWarm.targets(at, false)
	if len(set) != 1 || strings.Join(set[0].names, ",") != "l0,l1,l2,l3" || len(set[0].fresh) != 0 {
		t.Fatalf("warm set %+v, want the first four names, all warmed", set)
	}
}

// Only an unscoped /label/{name}/values answer records its name: the warm fills unscoped listings, so a listing
// under a selector (Drilldown, the query builder) records its tenant only. In tenant-label mode an unscoped listing
// still records its name; a browse window or a high-cardinality name (an answer over inventoryWarmMaxValuesAnswer)
// is not warmed.
//
// conformance: semantics/label-inventory-warm-horizon, loki_api_v1_label_name_values, semantics/label-values-warm-most-requested
func TestInventoryWarmHorizon_ScopedListingRecordsTenantOnly(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	// A dropped selector would also return the worker environment.
	vl.add(fakeVLRow{ts: now.Add(-3 * time.Hour).UnixNano(), stream: map[string]string{"app": "worker", "env": "staging"}})
	p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, 4)
	q := url.Values{"start": {strconv.FormatInt(now.Add(-6*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.Add(-2*time.Hour).UnixNano(), 10)}, "query": {`{app="api"}`}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/env/values?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "scoped")
	rec := httptest.NewRecorder()
	p.handleLabelValues(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "prod") || strings.Contains(rec.Body.String(), "staging") {
		t.Fatalf("scoped listing: %d %s", rec.Code, rec.Body.String())
	}
	got := p.inventoryWarm.targets(now, false)
	if len(got) != 1 || got[0].org != "scoped" || len(got[0].names) != 0 {
		t.Fatalf("targets %+v, want tenant scoped with no names", got)
	}

	// The unscoped listing records its name, in tenant-label mode too (the scoping adds the tenant filter, not a
	// query).
	for ts := now.Add(-6 * time.Hour); ts.Before(now); ts = ts.Add(time.Minute) {
		vl.add(fakeVLRow{ts: ts.UnixNano(), stream: map[string]string{"tenant": "team-a", "env": "prod"}})
	}
	p = newWarmHorizonProxy(t, vl, now, 24*time.Hour, 4)
	p.tenantLabel = "tenant"
	p.routingNamespace = p.buildRoutingNamespace(p.routingForContext(context.Background()))
	if code, body := warmLabelsRequest(t, p, "team-a", "env", now.Add(-6*time.Hour), now.Add(-2*time.Hour)); code != http.StatusOK || !strings.Contains(body, "prod") {
		t.Fatalf("tenant-label listing: %d %s", code, body)
	}
	got = p.inventoryWarm.targets(now, false)
	if len(got) != 1 || got[0].org != "team-a" || strings.Join(got[0].names, ",") != "env" {
		t.Fatalf("tenant-label mode: targets %+v, want team-a with env", got)
	}

	// A browse window (limit, offset, search with the browse extensions) answers a part of the listing: it records
	// the tenant, not the name, so a high-cardinality name asked with a limit is never warmed whole.
	p = newWarmHorizonProxy(t, vl, now, 24*time.Hour, 4)
	p.labelBrowse = true
	for _, q := range []string{"limit=5", "search=pr", "q=pr", "offset=1"} {
		req = httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/env/values?"+q, nil)
		req.Header.Set("X-Scope-OrgID", "browse")
		p.noteInventoryWarmTenant(req, "env", []byte(`{"status":"success","data":["prod"]}`))
	}
	got = p.inventoryWarm.targets(now, false)
	if len(got) != 1 || got[0].org != "browse" || len(got[0].names) != 0 {
		t.Fatalf("browse windows: targets %+v, want tenant browse with no names", got)
	}

	// A values answer over inventoryWarmMaxValuesAnswer (a high-cardinality name) is not warmed and drops the name.
	p = newWarmHorizonProxy(t, vl, now, 24*time.Hour, 4)
	req = httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/pod/values", nil)
	req.Header.Set("X-Scope-OrgID", "big")
	p.noteInventoryWarmTenant(req, "pod", []byte(`{"status":"success","data":["a"]}`))
	big := `{"status":"success","data":["` + strings.Repeat("x", inventoryWarmMaxValuesAnswer) + `"]}`
	p.inventoryWarm.clock = func() time.Time { return now.Add(2 * inventoryWarmSeenEvery) }
	p.noteInventoryWarmTenant(req, "pod", []byte(big))
	got = p.inventoryWarm.targets(now.Add(2*inventoryWarmSeenEvery), false)
	if len(got) != 1 || got[0].org != "big" || len(got[0].names) != 0 {
		t.Fatalf("high-cardinality name: targets %+v, want tenant big with no names", got)
	}
}

// At most inventoryWarmFirstFillsPerTick tenants get their first warm in one tick.
//
// conformance: semantics/label-inventory-warm-horizon
func TestInventoryWarmHorizon_FirstWarmsPerTickBounded(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	p := newWarmHorizonProxy(t, vl, now, time.Hour, 0)
	for i := 0; i < inventoryWarmFirstFillsPerTick+3; i++ {
		p.inventoryWarm.observe("t"+strconv.Itoa(i), "", now)
	}
	_, _ = vl.reset()
	runWarm(t, p)
	calls, _ := vl.reset()
	if got := calls["/select/logsql/stream_field_names"]; got != inventoryWarmFirstFillsPerTick {
		t.Fatalf("one tick warmed %d tenant hours, want %d (one hour each, first-warm cap)", got, inventoryWarmFirstFillsPerTick)
	}
}

// Background work is lower priority than queries: a warm defers (no listing call) while the metadata-scan limiter
// reports VictoriaLogs out of select slots, and waits for this replica's select calls to drain before each bucket.
//
// conformance: semantics/label-inventory-warm-horizon, limits/metadata-scan-queue-429
func TestInventoryWarmHorizon_YieldsToQueriesAndBusyBackend(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))

	t.Run("busy backend", func(t *testing.T) {
		p := newWarmHorizonProxy(t, vl, now, 6*time.Hour, 0)
		p.metadataScanLimiter = newMetadataScanLimiter(2, 1, time.Second, 0.4, 1.5, func(context.Context) backendSignals {
			return backendSignals{concOK: true, selectCurrent: 8, selectCapacity: 8, at: time.Now()}
		})
		p.inventoryWarm.observe("0", "", now)
		_, _ = vl.reset()
		runWarm(t, p)
		if calls, _ := vl.reset(); callTotal(calls) != 0 {
			t.Fatalf("a busy VictoriaLogs got warm calls: %v", calls)
		}
		if got := p.inventoryWarm.targets(now, true); len(got) != 1 {
			t.Fatal("a deferred warm counted as done")
		}
	})

	t.Run("queries in flight", func(t *testing.T) {
		p := newWarmHorizonProxy(t, vl, now, 6*time.Hour, 0)
		p.selectCallsInFlight.Add(1)
		done := make(chan error, 1)
		go func() { done <- p.inventoryWarmYield(context.Background()) }()
		select {
		case <-done:
			t.Fatal("the warm went ahead while a select call was in flight")
		case <-time.After(150 * time.Millisecond):
		}
		p.selectCallsInFlight.Add(-1)
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the warm did not go ahead once the select calls drained")
		}
		p.selectCallsInFlight.Add(1)
		defer p.selectCallsInFlight.Add(-1)
		began := time.Now()
		if err := p.inventoryWarmYield(context.Background()); err != nil || time.Since(began) < inventoryWarmYieldMax {
			t.Fatalf("under constant load the warm waited %s (err %v), want %s then one call beside the queries", time.Since(began), err, inventoryWarmYieldMax)
		}
	})
}

// A warm fill never makes a full-range call and never stores an answer: a listing the inventory does not split into
// buckets reads nothing, and the exact-window field-name caches stay empty.
//
// conformance: semantics/label-inventory-warm-horizon
func TestInventoryWarmHorizon_NeverFullRangeNorAnswerCache(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	p := newWarmHorizonProxy(t, vl, now, 6*time.Hour, 0)
	ctx := withInventoryWarm(withBackgroundInventory(context.Background()))
	_, _ = vl.reset()
	_, err := p.fetchVLListing(ctx, "/select/logsql/stream_field_names", url.Values{"query": {"*"},
		"start": {strconv.FormatInt(now.Add(-5*time.Minute).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}})
	if !errors.Is(err, errInventoryWarmUnplanned) {
		t.Fatalf("unplanned warm listing: %v", err)
	}
	if calls, _ := vl.reset(); callTotal(calls) != 0 {
		t.Fatalf("an unplanned warm listing read VictoriaLogs: %v", calls)
	}
	p.inventoryWarm.observe("0", "", now)
	runWarm(t, p)
	if n, _ := p.streamFieldNamesCache.Size(); n != 0 {
		t.Fatalf("the warm stored %d exact-window field-name answers", n)
	}
}

// Differential: over random windows of three days, a warmed proxy answers /labels and /label/env/values exactly as a
// cold one.
//
// conformance: semantics/label-inventory-warm-horizon, semantics/label-inventory-exact-and-incremental
func TestInventoryWarmHorizon_AnswersEqualColdOnRandomWindows(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedRows(vl, now.Add(time.Hour), rand.New(rand.NewPCG(7, 11)))
	rng := rand.New(rand.NewPCG(3, 5))
	warm := newWarmHorizonProxy(t, vl, now, 48*time.Hour, 2)
	warm.inventoryWarm.observe("0", "", now)
	warm.inventoryWarm.observe("0", "app", now)
	runWarm(t, warm)
	for i := 0; i < 40; i++ {
		end := now.Add(-time.Duration(rng.Int64N(int64(30 * time.Hour))))
		start := end.Add(-time.Duration(10*time.Minute) - time.Duration(rng.Int64N(int64(26*time.Hour))))
		name := []string{"", "app", "pod"}[rng.IntN(3)]
		cold := newWarmHorizonProxy(t, vl, now, 0, 0)
		_, want := warmLabelsRequest(t, cold, "0", name, start, end)
		_, got := warmLabelsRequest(t, warm, "0", name, start, end)
		if got != want {
			t.Fatalf("[%s, %s] %q: warm %s, cold %s", start.Format(time.RFC3339), end.Format(time.RFC3339), name, got, want)
		}
	}
}

// The warm loop starts with the horizon on even where the preset warm-up does not run (strict tenant routing), warms
// a new tenant a moment after its first listing, and stops with every goroutine at Shutdown.
//
// conformance: semantics/label-inventory-warm-horizon, shutdown-releases-background-work
func TestInventoryWarmHorizon_LoopWarmsNewTenantAndStopsAtShutdown(t *testing.T) {
	old := inventoryWarmKickMaxDelay
	inventoryWarmKickMaxDelay = time.Millisecond
	t.Cleanup(func() { inventoryWarmKickMaxDelay = old })
	runtime.GC()
	baseline := runtime.NumGoroutine()
	before := goroutineCreators()

	now := time.Now()
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now)
	srv := httptest.NewServer(vl)
	c := cache.New(time.Hour, 100000)
	p, err := New(Config{
		BackendURL: srv.URL, Cache: c, LogLevel: "error", MetadataInventoryParallelism: 4,
		StrictTenantRouting: true, TenantMap: map[string]TenantMapping{"team-a": {AccountID: "7", ProjectID: "1"}},
		MetadataInventoryWarmHorizon: 3 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.presetLabelWarmAllowed() {
		t.Fatal("strict tenant routing allows the preset warm-up: the case tests nothing")
	}
	p.Init()
	code, body := warmLabelsRequest(t, p, "team-a", "", now.Add(-30*time.Minute), now)
	if code != http.StatusOK {
		t.Fatalf("/labels: %d %s", code, body)
	}
	start, end := p.inventoryWarm.window(time.Now())
	params, err := p.metadataQueryParams(p.inventoryWarmRequest("team-a").Context(), metadataQueryCandidates("")[0], "", "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	base := p.inventoryKeyBase(p.inventoryWarmRequest("team-a").Context(), "/select/logsql/stream_field_names", params)
	deadline := time.Now().Add(10 * time.Second)
	for h := start; h < end; h += int64(time.Hour) {
		key := inventoryBucketKey(base, inventorySegment{start: h, end: h + int64(time.Hour), level: 1})
		for {
			if _, ok := p.cache.Peek(key); ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the hour at %s was not warmed after the tenant's first listing", time.Unix(0, h).UTC())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	c.Close()
	srv.Close()
	if report := settleGoroutines(baseline, before); report != "" {
		t.Fatalf("warm horizon leaked: %s", report)
	}
}

// The Config zero value keeps the warm off (the -metadata-inventory-warm-horizon flag defaults to
// DefaultMetadataInventoryWarmHorizon, 24h): no registry, nothing recorded, no loop.
//
// conformance: semantics/label-inventory-warm-horizon
func TestInventoryWarmHorizon_OffInTheConfigZeroValue(t *testing.T) {
	if DefaultMetadataInventoryWarmHorizon != 24*time.Hour {
		t.Fatalf("flag default %s, want 24h (owner 2026-11-28)", DefaultMetadataInventoryWarmHorizon)
	}
	p := newInventoryTestProxy(t, &fakeVictoriaLogs{}, 4)
	if p.inventoryWarm != nil {
		t.Fatal("the warm horizon is on without -metadata-inventory-warm-horizon")
	}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil)
	p.noteInventoryWarmTenant(req, "", []byte(`{"status":"success","data":["a"]}`))
	p.warmInventoryHorizon(context.Background(), false)
}

// BenchmarkInventoryWarmRecordTenant is what a /labels answer pays to record its tenant for the warm horizon: nothing
// with the horizon off (the default), a map lookup for a tenant seen within a minute, and the two fingerprints of the
// identity check otherwise.
func BenchmarkInventoryWarmRecordTenant(b *testing.B) {
	vl := &fakeVictoriaLogs{}
	answer := []byte(`{"status":"success","data":["app","env","pod"]}`)
	for _, mode := range []string{"off", "on/recent", "on/check"} {
		b.Run(mode, func(b *testing.B) {
			srv := httptest.NewServer(vl)
			defer srv.Close()
			cfg := Config{BackendURL: srv.URL, Cache: cache.New(time.Hour, 1000), LogLevel: "error"}
			if mode != "off" {
				cfg.MetadataInventoryWarmHorizon = 24 * time.Hour
			}
			p, err := New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil)
			req.Header.Set("X-Scope-OrgID", "0")
			p.noteInventoryWarmTenant(req, "", answer)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if mode == "on/check" {
					p.inventoryWarm.mu.Lock()
					p.inventoryWarm.tenants["0"].seen = time.Time{}
					p.inventoryWarm.mu.Unlock()
				}
				p.noteInventoryWarmTenant(req, "", answer)
			}
		})
	}
}

// BenchmarkInventoryWarmObserveName is the registry's cost of one recorded values ask with a full candidate set (the
// ask a request pays at most once a minute per name): 8 warmed names, 32 candidates.
func BenchmarkInventoryWarmObserveName(b *testing.B) {
	now := labelBrowserEnd(12, 31)
	r := newInventoryWarmRegistry(24*time.Hour, 100, 8)
	for i := 0; i < 32; i++ {
		r.observe("0", "name"+strconv.Itoa(i), now.Add(time.Duration(i)*time.Second))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.observe("0", "name"+strconv.Itoa(i%32), now.Add(time.Minute+time.Duration(i)*time.Second))
	}
}

// conformance: semantics/label-inventory-warm-horizon
func TestInventoryWarmHorizon_FirstFillRecovers(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	p := newWarmHorizonProxy(t, vl, now, 6*time.Hour, 0)
	var samples atomic.Int32
	p.metadataScanLimiter = newMetadataScanLimiter(2, 1, time.Second, 0.4, 1.5, func(context.Context) backendSignals {
		s := backendSignals{concOK: true, selectCapacity: 8, memOK: true, available: 1 << 30, at: time.Now()}
		if samples.Add(1) == 1 {
			s.selectCurrent = 8
		}
		return s
	})
	p.inventoryWarm.observe("0", "", now)
	p.warmInventoryHorizon(t.Context(), true)
	settleBackground(t, p)
	if calls, _ := vl.reset(); callTotal(calls) != 0 || len(p.inventoryWarm.resume) != 0 {
		t.Fatal("retried without demand")
	}
	if p.inventoryWarm.requestResume("other", now) {
		t.Fatal("crossed tenants")
	}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil)
	req.Header.Set("X-Scope-OrgID", "0")
	answer := []byte(`{"status":"success","data":["env"]}`)
	p.noteInventoryWarmTenant(req, "env", answer)
	p.noteInventoryWarmTenant(req, "", []byte(`{"status":"success"}`))
	if len(p.inventoryWarm.resume) != 0 {
		t.Fatal("unrelated or empty listing resumed the fill")
	}
	p.noteInventoryWarmTenant(req, "", answer)
	p.noteInventoryWarmTenant(req, "", answer)
	if len(p.inventoryWarm.resume) != 1 {
		t.Fatal("expected one recovery")
	}
	select {
	case target := <-p.inventoryWarm.resume:
		p.resumeInventoryWarm(t.Context(), target)
		p.resumeInventoryWarm(t.Context(), target)
	default:
		t.Fatal("missing recovery")
	}
	settleBackground(t, p)
	if got := p.inventoryWarm.targets(now, true); len(got) != 0 {
		t.Fatal("the first fill did not recover after the backend freed its slots")
	}
	if calls, _ := vl.reset(); callTotal(calls) == 0 {
		t.Fatal("no inventory work after recovery")
	}
}

// conformance: semantics/label-inventory-warm-horizon
func TestInventoryWarmHorizon_RecoveryRequiresRoom(t *testing.T) {
	l := newMetadataScanLimiter(2, 1, time.Second, 0.4, 1.5, nil)
	free := backendSignals{concOK: true, selectCapacity: 8, memOK: true, available: 100, inUse: 20}
	if !l.backgroundRoom(free, true) {
		t.Fatal("healthy sample refused")
	}
	for name, change := range map[string]func(*backendSignals){
		"missing slots":  func(s *backendSignals) { s.concOK = false },
		"missing memory": func(s *backendSignals) { s.memOK = false },
		"busy":           func(s *backendSignals) { s.selectCurrent = s.selectCapacity },
		"memory":         func(s *backendSignals) { s.inUse = 80 },
		"failed":         func(s *backendSignals) { s.failed = true },
	} {
		s := free
		change(&s)
		if l.backgroundRoom(s, true) {
			t.Errorf("%s allowed a recheck", name)
		}
	}
	l.waiters = 1
	if l.backgroundRoom(free, true) {
		t.Fatal("recovery bypassed foreground waiter")
	}
	if !l.backgroundRoom(backendSignals{}, false) {
		t.Fatal("changed normal admission without signals")
	}
}
