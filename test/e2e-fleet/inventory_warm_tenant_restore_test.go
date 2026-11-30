//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFleet_InventoryWarmTenantAndProbeRestoredFromPeer: the two peer-shared
// index store entries of the high-cardinality warm reach a replica that lost its
// disk:
//   - a learns a tenant from a /labels request, probes its stream fields once
//     (one VictoriaLogs streams call), warms the pod hours it never was asked
//     for, and keeps the learned tenant;
//   - b restarts on a new disk and, with no request, restores the tenant from a,
//     reuses a's probe answer (peer hits, no streams call) and warms the tenant
//     without listing any hour from VictoriaLogs;
//   - b's first pod values listing under 3h stores no index segment (it scans no
//     warmed hour) and makes fewer VictoriaLogs calls than for a tenant with the
//     same rows that no replica warmed, with the same answer.
//
// conformance: semantics/label-values-warm-high-cardinality, semantics/label-values-index-store, peer-cache-fleet-recovery
func TestFleet_InventoryWarmTenantAndProbeRestoredFromPeer(t *testing.T) {
	if strings.Contains(os.Getenv("FLEET_PROXY_EXTRA_ARG"), "-peer-replication-factor=1") {
		t.Skip("RF 1 keeps one copy of a key: an entry the wiped replica owned was on its disk only, so it has no peer to restore from")
	}
	services := []string{warmHorizonRing[0].name, warmHorizonRing[1].name}
	fleetCompose(t, append([]string{"--profile", "warmhorizon", "up", "-d", "--no-deps", "--no-build", "--wait", "--wait-timeout", "120"}, services...)...)
	t.Cleanup(func() {
		fleetCompose(t, append([]string{"--profile", "warmhorizon", "rm", "--stop", "--force", "--volumes"}, services...)...)
	})
	a, b := warmHorizonRing[0], warmHorizonRing[1]
	for _, r := range warmHorizonRing {
		waitProxyReady(t, r.addr)
	}
	// Both warms must see the same sealed hours: an hour sealing between them is listed from VictoriaLogs by b.
	// A restart takes b through the steps below, so when an hour seals within the next minutes, wait for it
	// first (it keeps the skip below rare).
	sealed := func() time.Time { return time.Now().Add(-time.Minute).Truncate(time.Hour) }
	if left := time.Until(sealed().Add(time.Hour + time.Minute)); left < 3*time.Minute {
		time.Sleep(left + time.Second)
	}
	sealedAtStart := sealed()

	// Two tenants with the same rows: 2,500 pods an hour over the last 3.5 hours, one row each.
	base := 8_000_000 + rand.IntN(1_000_000)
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

	ask := func(rep replica, org, path string, start, end time.Time) (string, int) {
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
		calls, _ := strconv.Atoi(resp.Header.Get("X-Loki-VL-Backend-Calls"))
		return string(raw), calls
	}
	operation := func(rep replica, name, outcome string) float64 {
		return scrapeMetrics(t, rep.addr).sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": name, "outcome": outcome})
	}
	index := func(rep replica, series, result string) float64 {
		return scrapeMetrics(t, rep.addr).sum(series, map[string]string{"result": result})
	}
	const (
		streams = "/select/logsql/streams"
		names   = "/select/logsql/stream_field_names"
		values  = "/select/logsql/stream_field_values"
		fields  = "/select/logsql/field_names"
		writes  = "loki_vl_proxy_index_store_writes_total"
		reads   = "loki_vl_proxy_index_store_reads_total"
	)
	waitFor := func(rep replica, what string, done func() bool) {
		t.Helper()
		deadline := time.Now().Add(150 * time.Second)
		for !done() {
			if time.Now().After(deadline) {
				t.Fatalf("%s: no %s within 150s\n%s", rep.name, what, replicaDiagnostics(rep.addr))
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	// 1. a learns the tenant from /labels, probes it and warms the pod hours; no values were asked.
	before := settleFleet(t, warmHorizonRing)
	_, _ = ask(a, warmOrg, "/loki/api/v1/labels", now.Add(-30*time.Minute), now)
	waitFor(a, "probe, pod hours and kept tenant", func() bool {
		return operation(a, "metadata_inventory_warm_cardinality", "probed") >= 1 &&
			operation(a, "metadata_inventory_warm_tenants", "persisted") >= 1 &&
			scrapeAll(t, warmHorizonRing[:1])[a.name].vlRoutes[values]-before[a.name].vlRoutes[values] >= 3
	})
	after := settleFleet(t, warmHorizonRing)
	if n := after[a.name].minus(before[a.name]).vlRoutes[streams]; n != 1 {
		t.Fatalf("a probed with %v streams calls, want 1", n)
	}

	// 2. b restarts on a new disk. With no request it restores the tenant and warms it from a.
	fleetCompose(t, "--profile", "warmhorizon", "rm", "--stop", "--force", "--volumes", b.name)
	fleetCompose(t, "--profile", "warmhorizon", "up", "-d", "--no-deps", "--no-build", "--wait", "--wait-timeout", "120", b.name)
	waitProxyReady(t, b.addr)
	waitFor(b, "restored tenant and warm", func() bool {
		return operation(b, "metadata_inventory_warm_tenants", "restored") >= 1 &&
			operation(b, "metadata_inventory_warm_cardinality", "cached") >= 1 &&
			operation(b, "metadata_inventory_warm", "warmed") >= 1 &&
			index(b, reads, "hit") >= 4 // the probe answer and a's three sealed pod hours
	})
	// The counters of the new process: everything since its start.
	bc := settleFleet(t, warmHorizonRing)[b.name]
	if !sealed().Equal(sealedAtStart) {
		t.Skip("an hour sealed between a's warm and b's: b listed it from VictoriaLogs; the step proves nothing this run")
	}
	if n := operation(b, "metadata_inventory_warm_cardinality", "probed"); n != 0 || bc.vlRoutes[streams] != 0 {
		t.Fatalf("b probed %v times with %v streams calls, want a's answer (routes %v)", n, bc.vlRoutes[streams], bc.vlRoutes)
	}
	if n := bc.vlRoutes[names] + bc.vlRoutes[values] + bc.vlRoutes[fields]; n != 0 {
		t.Fatalf("b's warm listed %v hours from VictoriaLogs that a had warmed (routes %v)", n, bc.vlRoutes)
	}
	if bc.peerHits < 1 {
		t.Fatalf("b read nothing from its peer: %+v", bc)
	}
	t.Logf("b after a disk loss: %.0f peer hits, %.0f index store hits, VictoriaLogs routes %v", bc.peerHits, index(b, reads, "hit"), bc.vlRoutes)

	// 3. b's first pod values listing under 3h scans no warmed hour; same answer as the unwarmed tenant.
	end := time.Now()
	start := end.Add(-3*time.Hour + time.Minute)
	stored := index(b, writes, "stored")
	warmBody, warmCalls := ask(b, warmOrg, "/loki/api/v1/label/pod/values", start, end)
	if n := index(b, writes, "stored") - stored; n != 0 {
		t.Fatalf("b stored %v index segments for the warmed tenant: it listed hours a had warmed", n)
	}
	coldBody, coldCalls := ask(b, coldOrg, "/loki/api/v1/label/pod/values", start, end)
	if warmBody != coldBody || !strings.Contains(warmBody, "api-1-02499-7f9c6d5b8-x2k4q-pool-a") {
		t.Fatalf("answers differ for equal rows or miss a pod: warmed %.300s, cold %.300s", warmBody, coldBody)
	}
	if warmCalls+2 > coldCalls {
		t.Fatalf("b's first pod values under 3h made %d VictoriaLogs calls for the warmed tenant and %d for the cold one, want at least 2 fewer", warmCalls, coldCalls)
	}
	t.Logf("first pod values under 3h on b: warmed tenant %d VictoriaLogs calls, cold tenant %d", warmCalls, coldCalls)
}
