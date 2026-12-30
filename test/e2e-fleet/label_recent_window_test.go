//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A short listing has a shared exact response and local evidence for
// adjacent windows. A replica which only saw the shared response must
// establish its own evidence before answering a different window.
//
// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestFleet_RecentLabelNamesRespectWindow(t *testing.T) {
	for _, r := range fleetReplicas() {
		waitProxyReady(t, r.addr)
	}
	now := time.Now().UTC().Truncate(time.Second)
	org := strconv.FormatInt(100000+now.Unix()%1000000, 10)
	headers := map[string]string{"X-Scope-OrgID": org}
	rows := []string{
		fmt.Sprintf(`{"_time":%q,"_msg":"earlier","service_name":"nightly","job":"batch"}`, now.Add(-37*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"_time":%q,"_msg":"scheduled","service_name":"nightly","job":"batch"}`, now.Add(-21*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"_time":%q,"_msg":"active","service_name":"api","app":"web"}`, now.Add(-3*time.Minute).Format(time.RFC3339Nano)),
	}
	fleetRequest(t, http.MethodPost, fleetVLURL+"/insert/jsonline?_stream_fields=service_name,app,job", strings.Join(rows, "\n"), map[string]string{"AccountID": org, "ProjectID": "0"}, http.StatusOK)
	fleetRequest(t, http.MethodPost, fleetVLURL+"/internal/force_flush", "", nil, http.StatusOK)
	path := func(age time.Duration) string {
		end := now.Add(-age)
		return "/loki/api/v1/labels?" + fleetRange(end.Add(-15*time.Minute), end).Encode()
	}
	read := func(idx int, age time.Duration, want []string) fleetCounters {
		t.Helper()
		r := fleetReplica(idx)
		before := readCounters(t, r.addr)
		body := fleetRequest(t, http.MethodGet, r.addr+path(age), "", headers, http.StatusOK)
		d := readCounters(t, r.addr).minus(before)
		var got struct {
			Status string
			Data   []string
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil || got.Status != "success" || !slices.Equal(got.Data, want) || want == nil && got.Data != nil {
			t.Fatalf("%s age %s: %s, want %v", r.name, age, body, want)
		}
		t.Logf("%s age %s: VL %g, peer hits %g, L1 %g", r.name, age, d.vlSelect, d.peerHits, d.tierL1Hits)
		return d
	}
	want := []string{"app", "job", "service_name"}
	rf := fleetReplicationFactor(t)
	before := readCounters(t, proxyAddrs[replicaA])
	if d := read(replicaA, 0, want); d.vlSelect == 0 {
		t.Fatal("missing cold listing")
	}
	written := waitSettled(t, proxyAddrs[replicaA]).minus(before)
	t.Logf("RF %d, peer pushes %g, errors %g", rf, written.wtPushes, written.wtErrors)
	var hits, local float64
	for _, idx := range []int{replicaB, replicaC} {
		d := read(idx, 0, want)
		if d.vlSelect != 0 {
			t.Fatalf("replica %d fetched a shared listing from VictoriaLogs", idx)
		}
		hits += d.peerHits
		if d.tierL1Hits > 0 {
			local++
		}
	}
	// With RF2 both remote replicas can own the key. Write-through
	// then populated both before either GET, leaving no peer GET.
	if hits == 0 && !(rf == 2 && local == 2 && written.wtPushes > 0 && written.wtErrors == 0) {
		t.Fatal("neither peer reads nor confirmed replication to both remote memories")
	}
	// A's first cut at -15m is outside [-33m,-18m]. This read
	// sees rows on both sides. Moving a minute forward drops the
	// left cut, but still intersects the locally proven interval.
	if d := read(replicaA, 18*time.Minute, want); d.vlSelect == 0 {
		t.Fatal("missing proof for a disjoint window")
	}
	if d := read(replicaA, 17*time.Minute, want); d.vlSelect != 0 {
		t.Fatalf("shift inside local evidence read VL %g times", d.vlSelect)
	}
	for _, idx := range []int{replicaA, replicaB, replicaC} {
		read(idx, 45*time.Minute, nil)
	}
}
