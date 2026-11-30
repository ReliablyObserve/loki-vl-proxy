package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// seedHighCardinalityLabels writes three days of rows ending at now: 100 pods every hour (one row each 20 s,
// pod-0..pod-99 in turn), two envs and one app, so pod is the only stream field over the stream proof's 64 values.
func seedHighCardinalityLabels(f *fakeVictoriaLogs, now time.Time) {
	start := now.Add(-3 * 24 * time.Hour).Truncate(time.Hour)
	i := 0
	for ts := start; ts.Before(now); ts = ts.Add(20 * time.Second) {
		f.add(fakeVLRow{ts: ts.UnixNano(), stream: map[string]string{
			"app": "api", "env": "env-" + strconv.Itoa(i%2), "pod": "pod-" + strconv.Itoa(i%100),
		}})
		i++
	}
}

// newHighCardProxy is newWarmHorizonProxy with an index store (on its own disk file under dir) and k names per
// tenant chosen by cardinality.
func newHighCardProxy(t *testing.T, vl *fakeVictoriaLogs, now time.Time, k int, dir string) *Proxy {
	t.Helper()
	p := newWarmHorizonProxy(t, vl, now, 24*time.Hour, 8)
	if dir != "" {
		p.indexStore = newIndexStore(openTestIndexCache(t, filepath.Join(dir, "cache.db.index")), 0)
	}
	p.inventoryWarmHighCard = k
	return p
}

// runKickedWarm runs the pass a kick starts (first warms of new tenants and names only) when the loop was kicked.
func runKickedWarm(t testing.TB, p *Proxy) bool {
	t.Helper()
	select {
	case <-p.inventoryWarm.kick:
	default:
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p.warmInventoryHorizon(ctx, true)
	settleBackground(t, p)
	return true
}

// Gate: a tenant learned from /labels alone gets its high-cardinality stream label (pod: 100 values an hour, over
// the stream proof's 64) warmed without any values ask: one streams listing of the last sealed hour picks it, the
// kicked pass fills its 24 hour buckets, and the first unscoped pod listing over 24 h then reads no more than its
// edges and fine pieces from VictoriaLogs, with the cold proxy's exact answer. Off (k 0) or without the index store
// the warm makes no streams call and pod stays cold: the gate goes red without the feature.
//
// conformance: semantics/label-values-warm-high-cardinality, semantics/label-inventory-warm-horizon, loki_api_v1_label_name_values
func TestInventoryWarmHighCardinality_WarmsPodWithoutAnAsk(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedHighCardinalityLabels(vl, now.Add(time.Hour))

	cold := newHighCardProxy(t, vl, now, 0, "")
	_, _ = vl.reset()
	code, want := warmLabelsRequest(t, cold, "0", "pod", now.Add(-24*time.Hour), now)
	if code != http.StatusOK {
		t.Fatalf("cold pod listing: %d %s", code, want)
	}
	settleBackground(t, cold)
	coldCalls, _ := vl.reset()
	if coldCalls["/select/logsql/stream_field_values"] < 20 {
		t.Fatalf("the cold listing read %v; the gate needs a cold listing that reads the hours", coldCalls)
	}

	for _, tc := range []struct {
		name  string
		k     int
		index bool
		warm  bool
	}{
		{"on", 2, true, true},
		{"off", 0, true, false},
		{"no index store", 2, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := ""
			if tc.index {
				dir = t.TempDir()
			}
			p := newHighCardProxy(t, vl, now, tc.k, dir)
			p.inventoryWarm.observe("0", "", now) // learned from /labels only: no values ask
			_, _ = vl.reset()
			runWarm(t, p)
			first, _ := vl.reset()
			kicked := runKickedWarm(t, p)
			second, _ := vl.reset()
			if probes := first["/select/logsql/streams"]; (probes == 1) != tc.warm || probes > 1 {
				t.Fatalf("the warm made %d streams calls (%v)", probes, first)
			}
			if tc.warm && (!kicked || second["/select/logsql/stream_field_values"] != 24) {
				t.Fatalf("kicked %v; the pass after the probe read %v, want the 24 hours of pod", kicked, second)
			}
			code, got := warmLabelsRequest(t, p, "0", "pod", now.Add(-24*time.Hour), now)
			if code != http.StatusOK || got != want {
				t.Fatalf("pod listing: %d, answer equal to the cold proxy's: %v", code, got == want)
			}
			settleBackground(t, p)
			calls, _ := vl.reset()
			read := calls["/select/logsql/stream_field_values"]
			if tc.warm && read > 4 {
				t.Fatalf("the first pod listing after the warm read %d value listings (%v), want only its edges", read, calls)
			}
			if !tc.warm && read < 20 {
				t.Fatalf("without the feature the pod listing read only %d value listings (%v)", read, calls)
			}
		})
	}
}

// The probe's answer is kept in the index store (tenant scope and epoch) for half the horizon: a second replica
// sharing the store, or this one on its next probe within that time, makes no streams call; another tenant does.
//
// conformance: semantics/label-values-warm-high-cardinality, tenant-label-isolation
func TestInventoryWarmHighCardinality_ProbeSharedAndTenantScoped(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedHighCardinalityLabels(vl, now.Add(time.Hour))
	a := newHighCardProxy(t, vl, now, 2, t.TempDir())
	ctx := context.Background()
	end := now.Add(-metadataInventorySealLag).Truncate(time.Hour).UnixNano()
	_, _ = vl.reset()
	for _, org := range []string{"0", "0", "1"} {
		a.inventoryWarm.observe(org, "", now)
		names, err := a.probeHighCardinality(ctx, org, end)
		if err != nil || len(names) != 1 || names[0] != "pod" {
			t.Fatalf("tenant %s: probe %v, %v", org, names, err)
		}
	}
	if calls, _ := vl.reset(); calls["/select/logsql/streams"] != 2 {
		t.Fatalf("three probes of two tenants made %d streams calls, want one per tenant", calls["/select/logsql/streams"])
	}
	b := newHighCardProxy(t, vl, now, 2, "")
	b.indexStore = a.indexStore // a peer reading the owner's entry
	if _, err := b.probeHighCardinality(ctx, "0", end); err != nil {
		t.Fatal(err)
	}
	if calls, _ := vl.reset(); calls["/select/logsql/streams"] != 0 {
		t.Fatalf("a replica sharing the store probed again: %v", calls)
	}
	a.inventoryWarm.clock = func() time.Time { return now.Add(13 * time.Hour) } // past half the horizon
	if _, err := a.probeHighCardinality(ctx, "0", end); err != nil {
		t.Fatal(err)
	}
	if calls, _ := vl.reset(); calls["/select/logsql/streams"] != 1 {
		t.Fatalf("an expired probe answer was reused: %v", calls)
	}
}

// Seeded names have no asks: they fill only warm-set places no asked name holds, never displace one, and find no
// place when the candidates are full; a probe is due once per half horizon.
//
// conformance: semantics/label-values-warm-high-cardinality, semantics/label-values-warm-most-requested
func TestInventoryWarmRegistry_SeededNamesRankBelowAsks(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	r := newInventoryWarmRegistry(24*time.Hour, 0, 2)
	r.clock = func() time.Time { return now }
	if r.seed("t", []string{"pod"}, now) {
		t.Fatal("a tenant not recorded got a seeded name")
	}
	r.observe("t", "a", now)
	r.observe("t", "b", now)
	if r.seed("t", []string{"pod"}, now) {
		t.Fatal("a seeded name entered a warm set full of asked names")
	}
	if got := r.tenants["t"].warmSet(2); got[0] != "a" || got[1] != "b" {
		t.Fatalf("warm set %v, want the asked names", got)
	}
	r2 := newInventoryWarmRegistry(24*time.Hour, 0, 2)
	r2.observe("t", "a", now)
	if !r2.seed("t", []string{"pod", "trace"}, now) {
		t.Fatal("a seeded name did not take the free warm-set place")
	}
	if got := r2.tenants["t"].warmSet(2); got[0] != "a" || got[1] != "pod" {
		t.Fatalf("warm set %v, want the asked name, then the first seeded", got)
	}
	r2.observe("t", "c", now.Add(time.Minute))
	r2.observe("t", "c", now.Add(2*time.Minute))
	if got := r2.tenants["t"].warmSet(2); got[0] != "c" || got[1] != "a" {
		t.Fatalf("warm set %v: an asked name did not displace a seeded one", got)
	}
	for i := 0; i < inventoryWarmNameCandidates(2); i++ {
		r2.observe("t", "n"+strconv.Itoa(i), now)
	}
	if r2.seed("t", []string{"new-high-card"}, now) || r2.tenants["t"].names["new-high-card"] != nil {
		t.Fatal("a seeded name entered full candidates")
	}
	if !r2.probeDue("t", now) {
		t.Fatal("a first probe was not due")
	}
	r2.probeDone("t", now)
	if r2.probeDue("t", now.Add(11*time.Hour)) || !r2.probeDue("t", now.Add(12*time.Hour)) {
		t.Fatal("the probe is not due once per half horizon")
	}
}

// The probe ranks stream fields by distinct values, keeps those over 64, maps them to Loki names (underscore
// mode), leaves service_name and detected_level out and returns at most k.
//
// conformance: semantics/label-values-warm-high-cardinality
func TestHighCardinalityNames_RanksAndFilters(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	p.labelTranslator = NewLabelTranslator("underscores", nil)
	var streams []vlValueHits
	for i := 0; i < 300; i++ {
		streams = append(streams, vlValueHits{Value: `{k8s.pod.name="p` + strconv.Itoa(i) + `",trace="t` + strconv.Itoa(i%90) +
			`",service_name="s` + strconv.Itoa(i) + `",detected_level="l` + strconv.Itoa(i) + `",env="prod",small="x` + strconv.Itoa(i%64) + `"}`})
	}
	if got := p.highCardinalityNames(streams, 2); len(got) != 2 || got[0] != "k8s_pod_name" || got[1] != "trace" {
		t.Fatalf("got %v, want [k8s_pod_name trace]", got)
	}
	if got := p.highCardinalityNames(streams, 1); len(got) != 1 || got[0] != "k8s_pod_name" {
		t.Fatalf("k=1: got %v", got)
	}
	if got := p.highCardinalityNames(nil, 2); len(got) != 0 {
		t.Fatalf("no streams: got %v", got)
	}
}

// Learned tenants survive a restart as one index store entry of tenant IDs and last-seen times: a restarted proxy
// records them at startup with their stored times (no request), drops the ones not seen within the horizon, keeps the
// cap, never records a multi-tenant scope, and warms them on the kicked pass.
//
// conformance: semantics/label-values-warm-high-cardinality, semantics/label-inventory-warm-horizon
func TestInventoryWarmTenants_PersistedAndRestored(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedHighCardinalityLabels(vl, now.Add(time.Hour))
	dir := t.TempDir()
	path := filepath.Join(dir, "cache.db.index")
	c, closeIndex := openTestIndexCacheClosable(t, path)
	a := newHighCardProxy(t, vl, now, 2, "")
	a.indexStore = newIndexStore(c, 0)
	a.inventoryWarm.observe("0", "", now.Add(-2*time.Hour))
	a.inventoryWarm.observe("team-b", "", now)
	a.persistInventoryWarmTenants(context.Background())
	raw, ok := c.Get(inventoryWarmTenantsKey)
	var stored []warmTenantRecord
	if !ok || json.Unmarshal(raw, &stored) != nil || len(stored) != 2 || stored[0].Org != "team-b" {
		t.Fatalf("stored %s (%v)", raw, ok)
	}
	// Another replica's list merges in: an expired tenant and a multi-tenant scope written by hand are dropped.
	stored = append(stored, warmTenantRecord{Org: "old", Seen: now.Add(-25 * time.Hour).UnixNano()}, warmTenantRecord{Org: "a|b", Seen: now.UnixNano()},
		warmTenantRecord{Org: "peer", Seen: now.Add(-time.Hour).UnixNano()})
	raw, _ = json.Marshal(stored)
	c.SetWithTTL(inventoryWarmTenantsKey, raw, time.Hour)
	closeIndex()

	c2 := openTestIndexCache(t, path)
	b := newHighCardProxy(t, vl, now, 2, "")
	b.indexStore = newIndexStore(c2, 0)
	b.inventoryWarm.maxTenants = 2
	b.restoreInventoryWarmTenants(context.Background())
	if n, _ := b.inventoryWarm.size(); n != 2 || b.inventoryWarm.tenants["team-b"] == nil || b.inventoryWarm.tenants["peer"] == nil {
		t.Fatalf("restored %d tenants: %v", n, b.inventoryWarm.tenants)
	}
	if seen := b.inventoryWarm.tenants["peer"].seen; !seen.Equal(now.Add(-time.Hour)) {
		t.Fatalf("restored last-seen %v, want the stored one", seen)
	}
	_, _ = vl.reset()
	if !runKickedWarm(t, b) {
		t.Fatal("the restore did not kick a warm")
	}
	if calls, _ := vl.reset(); calls["/select/logsql/stream_field_names"] < 24 || calls["/select/logsql/streams"] != 2 {
		t.Fatalf("the restored tenants' first warm read %v, want their names hours and one probe each", calls)
	}
	// An unchanged tenant set is written again only after an hour.
	b.persistInventoryWarmTenants(context.Background())
	c2.SetWithTTL(inventoryWarmTenantsKey, []byte(`[]`), time.Hour)
	b.persistInventoryWarmTenants(context.Background())
	if raw, _ := c2.Get(inventoryWarmTenantsKey); string(raw) != `[]` {
		t.Fatalf("an unchanged set was written again: %s", raw)
	}
}

// mergeWarmTenants keeps the latest last-seen per tenant, drops idle and invalid tenant IDs, and keeps the most
// recently seen up to the cap.
//
// conformance: semantics/label-values-warm-high-cardinality
func TestMergeWarmTenants(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	at := func(d time.Duration) int64 { return now.Add(-d).UnixNano() }
	got := mergeWarmTenants(now, 24*time.Hour, 2,
		[]warmTenantRecord{{"a", at(3 * time.Hour)}, {"b", at(time.Hour)}, {"c", at(25 * time.Hour)}, {"x|y", at(0)}, {"bad\n", at(0)}, {"", at(0)}},
		[]warmTenantRecord{{"a", at(0)}, {"d", at(2 * time.Hour)}})
	if len(got) != 2 || got[0].Org != "a" || got[0].Seen != at(0) || got[1].Org != "b" {
		t.Fatalf("got %+v", got)
	}
}

// BenchmarkHighCardinalityNames is the probe's counting over a full answer of 1,000 streams with six stream fields
// (one unique per stream), as the e2e stack's last sealed hour gives it.
func BenchmarkHighCardinalityNames(b *testing.B) {
	p := &Proxy{labelTranslator: NewLabelTranslator("underscores", nil)}
	streams := make([]vlValueHits, inventoryWarmProbeStreams)
	for i := range streams {
		streams[i] = vlValueHits{Value: `{app="a` + strconv.Itoa(i%15) + `",cluster="c` + strconv.Itoa(i%2) + `",container="k` + strconv.Itoa(i%15) +
			`",env="prod",namespace="n` + strconv.Itoa(i%6) + `",pod="api-gateway-` + strconv.Itoa(i) + `-7f9c"}`}
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = p.highCardinalityNames(streams, 2)
	}
}

// A replica that finds no stored tenant list at startup (its peer was not reachable yet) tries again on its keep-warm
// ticks and restores the list once it appears; after it found the entry once it never reads it again.
//
// conformance: semantics/label-values-warm-high-cardinality
func TestInventoryWarmTenants_RestoreRetriedUntilFound(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	p := newHighCardProxy(t, vl, now, 2, t.TempDir())
	ctx := context.Background()
	p.restoreInventoryWarmTenants(ctx)
	if n, _ := p.inventoryWarm.size(); n != 0 || p.inventoryWarmRestored.Load() {
		t.Fatalf("a missing list restored %d tenants (found %v)", n, p.inventoryWarmRestored.Load())
	}
	raw, _ := json.Marshal([]warmTenantRecord{{Org: "team-a", Seen: now.Add(-time.Hour).UnixNano()}})
	p.indexStore.c.SetWithTTL(inventoryWarmTenantsKey, raw, time.Hour)
	p.restoreInventoryWarmTenants(ctx) // a later tick
	if n, _ := p.inventoryWarm.size(); n != 1 || !p.inventoryWarmRestored.Load() {
		t.Fatalf("the list written later restored %d tenants", n)
	}
	raw, _ = json.Marshal([]warmTenantRecord{{Org: "team-b", Seen: now.UnixNano()}})
	p.indexStore.c.SetWithTTL(inventoryWarmTenantsKey, raw, time.Hour)
	p.restoreInventoryWarmTenants(ctx)
	if p.inventoryWarm.tenants["team-b"] != nil {
		t.Fatal("the list was read again after it was found")
	}
}
