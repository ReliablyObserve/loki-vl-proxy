//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The warm horizon ring (compose profile "warmhorizon"): two replicas with
// -metadata-inventory-warm-horizon=3h and -metadata-inventory-warm-label-values=2
// in one peer ring of their own.
var warmHorizonRing = []replica{
	{"proxy-warm-a", envOr("FLEET_PROXY_WARM_A_URL", "http://localhost:3115")},
	{"proxy-warm-b", envOr("FLEET_PROXY_WARM_B_URL", "http://localhost:3116")},
}

// TestFleet_InventoryWarmHorizonSharedThroughPeers: the warm horizon of one
// replica is the other's, through the peer tier, so tens of replicas do not
// multiply its VictoriaLogs work, and it changes no answer:
//   - a's first listing of a tenant starts a's warm of the tenant's sealed
//     hours, which lists them from VictoriaLogs (one hour listing each);
//   - b learns the tenant from a label values request, which lists no label
//     names, and b's own warm then reads the tenant's hours from a's warm:
//     no stream_field_names call reaches VictoriaLogs from b, and b's peer
//     tier is read;
//   - b's first /labels over the horizon for the warmed tenant makes fewer
//     VictoriaLogs calls than for a tenant with the same rows that no replica
//     warmed, with the same answer;
//   - label values the same way: a learns the name from an unscoped values
//     listing and warms its hours; b, learning the same name, lists no value
//     hour from VictoriaLogs, and b's first values listing over the horizon
//     reads less for the warmed tenant, with the same answer.
//
// conformance: semantics/label-inventory-warm-horizon, semantics/label-values-warm-most-requested, semantics/label-browser-cold-first-listing, peer-cache-fleet-recovery
func TestFleet_InventoryWarmHorizonSharedThroughPeers(t *testing.T) {
	services := []string{warmHorizonRing[0].name, warmHorizonRing[1].name}
	fleetCompose(t, append([]string{"--profile", "warmhorizon", "up", "-d", "--no-deps", "--no-build", "--wait", "--wait-timeout", "120"}, services...)...)
	t.Cleanup(func() {
		fleetCompose(t, append([]string{"--profile", "warmhorizon", "rm", "--stop", "--force", "--volumes"}, services...)...)
	})
	a, b := warmHorizonRing[0], warmHorizonRing[1]
	for _, r := range warmHorizonRing {
		waitProxyReady(t, r.addr)
	}
	// The warms of a and b must see the same sealed hours: a new hour sealing between them is listed from
	// VictoriaLogs by b. The last sealed hour is read before step 1 and checked after step 2.
	sealed := func() time.Time { return time.Now().Add(-time.Minute).Truncate(time.Hour) }
	sealedAtStart := sealed()

	// Two numeric tenants (AccountID, -tenant.numeric-passthrough) of their own with the same rows: one
	// minute apart over the last 3.5 hours, three streams.
	base := 6_000_000 + rand.IntN(1_000_000)
	warmOrg, coldOrg := strconv.Itoa(base), strconv.Itoa(base+1)
	now := time.Now()
	for _, org := range []string{warmOrg, coldOrg} {
		var rows strings.Builder
		for ts := now.Add(-210 * time.Minute); ts.Before(now); ts = ts.Add(time.Minute) {
			for i, app := range []string{"api", "web", "db"} {
				row, _ := json.Marshal(map[string]string{
					"_time": ts.Add(time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano),
					"_msg":  "warm " + app, "app": app, "env": "prod", "zone": fmt.Sprintf("z%d", i),
				})
				rows.Write(row)
				rows.WriteByte('\n')
			}
		}
		req, _ := http.NewRequest(http.MethodPost, fleetVLURL+"/insert/jsonline?_stream_fields=app,env,zone", strings.NewReader(rows.String()))
		req.Header.Set("AccountID", org)
		req.Header.Set("ProjectID", "0")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("ingest: %d", resp.StatusCode)
		}
	}
	if resp, err := http.Post(fleetVLURL+"/internal/force_flush", "text/plain", nil); err == nil {
		resp.Body.Close()
	}

	ask := func(rep replica, org, path string, start, end time.Time) (string, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, rep.addr+path+"?"+fleetRange(start, end).Encode(), nil)
		req.Header.Set("X-Scope-OrgID", org)
		resp, err := fleetHTTP.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", rep.name, path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: %d %.400s", rep.name, path, resp.StatusCode, raw)
		}
		return string(raw), resp.Header.Get("X-Loki-VL-Backend-Calls")
	}
	warmed := func(rep replica) float64 {
		return scrapeMetrics(t, rep.addr).sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": "metadata_inventory_warm", "outcome": "warmed"})
	}
	waitWarmed := func(rep replica, over float64) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for warmed(rep) <= over {
			if time.Now().After(deadline) {
				t.Fatalf("%s did not finish a warm within 60s", rep.name)
			}
			time.Sleep(200 * time.Millisecond)
		}
		settleFleet(t, warmHorizonRing)
	}
	const (
		names  = "/select/logsql/stream_field_names"
		values = "/select/logsql/stream_field_values"
	)

	// 1. a's first listings of the tenant (names, and the unscoped values of app) start a's warm of both.
	before := settleFleet(t, warmHorizonRing)
	warmedA := warmed(a)
	_, _ = ask(a, warmOrg, "/loki/api/v1/labels", now.Add(-30*time.Minute), now)
	_, _ = ask(a, warmOrg, "/loki/api/v1/label/app/values", now.Add(-200*time.Minute), now.Add(-190*time.Minute))
	waitWarmed(a, warmedA)
	after := settleFleet(t, warmHorizonRing)
	if after[a.name].minus(before[a.name]).vlRoutes[values] < 3 {
		// The tenant's first warm ran before the values answer recorded app: the kicked warm of the name follows.
		waitWarmed(a, warmed(a))
		after = settleFleet(t, warmHorizonRing)
	}
	dA := after[a.name].minus(before[a.name])
	if dA.vlRoutes[names] < 3 || dA.vlRoutes[values] < 3 {
		t.Fatalf("a's listings and warm made %v stream_field_names and %v stream_field_values calls, want the three warmed hours of each at least", dA.vlRoutes[names], dA.vlRoutes[values])
	}

	// 2. b learns the tenant and the name from an unscoped values request (it lists no label names) and its warm
	// reads the hours of both from a's: only the request's own listings reach VictoriaLogs.
	before = settleFleet(t, warmHorizonRing)
	warmedB := warmed(b)
	_, ownCalls := ask(b, warmOrg, "/loki/api/v1/label/app/values", now.Add(-200*time.Minute), now.Add(-190*time.Minute))
	waitWarmed(b, warmedB)
	after = settleFleet(t, warmHorizonRing)
	d := after[b.name].minus(before[b.name])
	if !sealed().Equal(sealedAtStart) {
		t.Skip("an hour sealed between a's warm and b's: b listed it from VictoriaLogs; the step proves nothing this run")
	}
	if n := d.vlRoutes[names]; n != 0 {
		t.Fatalf("b's warm listed %v hours from VictoriaLogs that a had warmed (routes %v)", n, d.vlRoutes)
	}
	own, _ := strconv.Atoi(ownCalls)
	if n := d.vlRoutes[values] + d.vlRoutes["/select/logsql/field_names"]; int(n) > own {
		t.Fatalf("b made %v value and field-name listings, more than its values request's own %d: its warm read value hours a had warmed (routes %v)", n, own, d.vlRoutes)
	}
	// a's buckets reach b by a's write-through (memory hits of pushed copies on b) or by b's peer reads.
	if d.tierL3Hits == 0 && d.peerHits == 0 && d.tierL1Hits == 0 {
		t.Fatalf("b's warm read nothing a pushed or held: %+v", d)
	}

	// 3. b's first /labels over the horizon: the warmed tenant reads less than an unwarmed one, same answer.
	start, end := now.Add(-3*time.Hour), time.Now()
	warmBody, warmCalls := ask(b, warmOrg, "/loki/api/v1/labels", start, end)
	coldBody, coldCalls := ask(b, coldOrg, "/loki/api/v1/labels", start, end)
	if warmBody != coldBody {
		t.Fatalf("answers differ for equal rows: warmed %s, cold %s", warmBody, coldBody)
	}
	w, _ := strconv.Atoi(warmCalls)
	c, _ := strconv.Atoi(coldCalls)
	if w+4 > c {
		t.Fatalf("b's first /labels over 3h made %d VictoriaLogs calls for the warmed tenant and %d for the cold one, want at least 4 fewer", w, c)
	}
	t.Logf("first /labels over 3h on b: warmed tenant %d VictoriaLogs calls, cold tenant %d; answer %s", w, c, warmBody)

	// 4. b's first unscoped values listing of app just under 3h, the same way. From 3h on, a window whose buckets
	// are not in memory is answered by the stream proof (label_values_stream_proof.go) instead of its buckets.
	vStart := end.Add(-3*time.Hour + time.Minute)
	warmBody, warmCalls = ask(b, warmOrg, "/loki/api/v1/label/app/values", vStart, end)
	coldBody, coldCalls = ask(b, coldOrg, "/loki/api/v1/label/app/values", vStart, end)
	if warmBody != coldBody {
		t.Fatalf("values answers differ for equal rows: warmed %s, cold %s", warmBody, coldBody)
	}
	w, _ = strconv.Atoi(warmCalls)
	c, _ = strconv.Atoi(coldCalls)
	// Over the window only its whole sealed hours are warm (their value and field-name listings); the edges are read live.
	if w+2 > c {
		t.Fatalf("b's first app values under 3h made %d VictoriaLogs calls for the warmed tenant and %d for the cold one, want at least 2 fewer", w, c)
	}
	t.Logf("first app values under 3h on b: warmed tenant %d VictoriaLogs calls, cold tenant %d; answer %s", w, c, warmBody)
}

// TestFleet_LabelValuesIndexServedFromPeerSegments: the values of a
// high-cardinality label (a pod), whose hour buckets are larger than the read
// cache keeps, are kept in the index store, and one replica's warm of them is
// the other's, through the peer tier:
//   - a learns the name from an unscoped values listing and its warm stores
//     the name's sealed hours as index segments;
//   - b's first listing of the name over the horizon reads a's segments
//     (index store hits on b, none stored by b for the warmed tenant) and
//     makes fewer VictoriaLogs calls than for a tenant with the same rows
//     that no replica warmed, with the same answer.
//
// conformance: semantics/label-values-index-store, semantics/label-values-warm-most-requested, peer-cache-fleet-recovery
func TestFleet_LabelValuesIndexServedFromPeerSegments(t *testing.T) {
	services := []string{warmHorizonRing[0].name, warmHorizonRing[1].name}
	fleetCompose(t, append([]string{"--profile", "warmhorizon", "up", "-d", "--no-deps", "--no-build", "--wait", "--wait-timeout", "120"}, services...)...)
	t.Cleanup(func() {
		fleetCompose(t, append([]string{"--profile", "warmhorizon", "rm", "--stop", "--force", "--volumes"}, services...)...)
	})
	a, b := warmHorizonRing[0], warmHorizonRing[1]
	for _, r := range warmHorizonRing {
		waitProxyReady(t, r.addr)
	}
	sealed := func() time.Time { return time.Now().Add(-time.Minute).Truncate(time.Hour) }
	sealedAtStart := sealed()

	// Two tenants with the same rows: 2,500 pods an hour over the last 3.5 hours (about 110 KiB of values an hour,
	// past the 64 KiB the read cache keeps), one row each.
	base := 7_000_000 + rand.IntN(1_000_000)
	warmOrg, coldOrg := strconv.Itoa(base), strconv.Itoa(base+1)
	now := time.Now()
	for _, org := range []string{warmOrg, coldOrg} {
		var rows strings.Builder
		for h := 0; h < 4; h++ {
			hourStart := now.Add(-210*time.Minute + time.Duration(h)*time.Hour)
			for i := 0; i < 2500; i++ {
				ts := hourStart.Add(time.Duration(i) * time.Second)
				if ts.After(now) {
					break
				}
				row, _ := json.Marshal(map[string]string{
					"_time": ts.UTC().Format(time.RFC3339Nano), "_msg": "pod row", "app": "api",
					"pod": fmt.Sprintf("api-%d-%05d-7f9c6d5b8-x2k4q-pool-a", h, i),
				})
				rows.Write(row)
				rows.WriteByte('\n')
			}
		}
		req, _ := http.NewRequest(http.MethodPost, fleetVLURL+"/insert/jsonline?_stream_fields=app,pod", strings.NewReader(rows.String()))
		req.Header.Set("AccountID", org)
		req.Header.Set("ProjectID", "0")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("ingest: %d", resp.StatusCode)
		}
	}
	if resp, err := http.Post(fleetVLURL+"/internal/force_flush", "text/plain", nil); err == nil {
		resp.Body.Close()
	}
	ask := func(rep replica, org string, start, end time.Time) (string, int) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, rep.addr+"/loki/api/v1/label/pod/values?"+fleetRange(start, end).Encode(), nil)
		req.Header.Set("X-Scope-OrgID", org)
		resp, err := fleetHTTP.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", rep.name, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d %.400s", rep.name, resp.StatusCode, raw)
		}
		calls, _ := strconv.Atoi(resp.Header.Get("X-Loki-VL-Backend-Calls"))
		return string(raw), calls
	}
	index := func(rep replica, result string) float64 {
		m := scrapeMetrics(t, rep.addr)
		if result == "stored" {
			return m.sum("loki_vl_proxy_index_store_writes_total", map[string]string{"result": "stored"})
		}
		return m.sum("loki_vl_proxy_index_store_reads_total", map[string]string{"result": result})
	}

	// 1. a learns the name for the warmed tenant and its warm stores the name's sealed hours as segments.
	storedA := index(a, "stored")
	_, _ = ask(a, warmOrg, now.Add(-200*time.Minute), now.Add(-190*time.Minute))
	deadline := time.Now().Add(90 * time.Second)
	for index(a, "stored") < storedA+3 {
		if time.Now().After(deadline) {
			t.Fatalf("a stored %v index segments within 90s, want the three sealed hours", index(a, "stored")-storedA)
		}
		time.Sleep(200 * time.Millisecond)
	}
	settleFleet(t, warmHorizonRing)
	if !sealed().Equal(sealedAtStart) {
		t.Skip("an hour sealed during a's warm: b lists it from VictoriaLogs; the step proves nothing this run")
	}

	// 2. b's first listing just under 3h: the warmed tenant reads a's segments, same answer as the cold tenant.
	end := time.Now()
	start := end.Add(-3*time.Hour + time.Minute)
	storedB, hitsB := index(b, "stored"), index(b, "hit")
	warmBody, warmCalls := ask(b, warmOrg, start, end)
	if n := index(b, "hit") - hitsB; n < 3 {
		t.Fatalf("b read %v index segments for the warmed tenant, want a's three sealed hours", n)
	}
	if n := index(b, "stored") - storedB; n != 0 {
		t.Fatalf("b stored %v index segments for the warmed tenant: it listed hours a had warmed", n)
	}
	coldBody, coldCalls := ask(b, coldOrg, start, end)
	if warmBody != coldBody || !strings.Contains(warmBody, "api-1-02499-7f9c6d5b8-x2k4q-pool-a") {
		t.Fatalf("answers differ for equal rows or miss a pod: warmed %.300s, cold %.300s", warmBody, coldBody)
	}
	if warmCalls+2 > coldCalls {
		t.Fatalf("b's first pod values under 3h made %d VictoriaLogs calls for the warmed tenant and %d for the cold one, want at least 2 fewer", warmCalls, coldCalls)
	}
	t.Logf("first pod values under 3h on b: warmed tenant %d VictoriaLogs calls, cold tenant %d", warmCalls, coldCalls)
}
