//go:build e2e

package e2e_fleet

import (
	"fmt"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// TestFleet_LogfmtLineBoundEdgeHourReachesPeers: the distinct-line count of the hour that holds the settled edge
// (-query-range-freshness before now) is kept for the part before the edge (logfmt_line_bound_hours.go) and shared
// through the cache tiers like the counts of the settled hours, so a window near now that moves on another replica reads
// the rows since the kept count and the rows after the edge, not the hour again. On a fleet of three:
//   - replica a counts a window that ends near now: the part of the edge hour is stored;
//   - b and c answer shorter windows from a's kept part (a hit), as Loki does;
//   - c asks a window of b's length: b's route verdict reaches it, so it counts nothing and asks VictoriaLogs less;
//   - a and c down: b answers on its own copy or by counting, with the same answer;
//   - every replica loses its caches: the window is counted again with the first answer.
//
// The fixture is the dirty-index fixture (a stream of logfmt lines, one in 600 writing zone_code twice with a quoted
// value) over the two hours that end a minute ago.
//
// conformance: semantics/logfmt-duplicate-key-first-wins, peer-cache-fleet-recovery
func TestFleet_LogfmtLineBoundEdgeHourReachesPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
		now := time.Now().UTC()
		if edge := now.Add(-10 * time.Minute); edge.Sub(edge.Truncate(time.Hour)) < 2*time.Minute {
			t.Skip("the settled edge is in the first two minutes of its hour: no part of it to keep")
		}
		app := fmt.Sprintf("line-bound-edge-%d", now.UnixNano())
		s0 := now.Truncate(time.Second).Add(-2*time.Hour - time.Minute)
		ingestDirtyIndexFixture(t, app, s0)
		query := fmt.Sprintf(`sum by (zone_code) (count_over_time({app="%s"} | logfmt [1m]))`, app)
		ask := func(idx int, from, to time.Time, step string) []byte {
			t.Helper()
			params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
				"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {step}}
			return fleetGet(t, proxyAddrs[idx], "/loki/api/v1/query_range?"+params.Encode())
		}
		bound := func(idx int, outcome string) float64 {
			return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
				map[string]string{"operation": "logfmt_line_bound_hours", "outcome": outcome})
		}
		sameAsLoki := func(label string, got []byte, from, to time.Time, step string) {
			t.Helper()
			params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
				"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {step}}
			deadline := time.Now().Add(4 * time.Minute)
			for {
				loki := fleetGet(t, fleetLokiURL, "/loki/api/v1/query_range?"+params.Encode())
				err := sameMatrix(got, loki)
				if err == nil {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s against Loki: %v", label, err)
				}
				time.Sleep(2 * time.Second)
			}
		}

		requireFleetUp(t)
		settleFleet(t, fleetReplicas())
		// 1. Replica a counts a window that ends near now and keeps the part of the edge hour before the edge.
		// The windows are whole minutes and the steps divide one, so no step grid cuts a window's length.
		base := now.Truncate(time.Minute)
		from, to := base.Add(-80*time.Minute), base.Add(-2*time.Minute)
		storedBefore := bound(0, "partial_stored")
		first := ask(0, from, to, "60")
		if bound(0, "partial_stored") <= storedBefore {
			t.Fatalf("replica a: edge hour parts stored +%v, want at least one", bound(0, "partial_stored")-storedBefore)
		}
		settleFleet(t, fleetReplicas())

		// 2. b and c answer shorter windows from a's kept part: 75 and 71 minutes, lengths no replica asked, whose route
		// verdict (logfmt_identity_without.go, kept by window length) nobody holds, so their lines are counted.
		var counted float64
		for _, idx := range []int{1, 2} {
			f, e := from.Add(time.Duration(4*idx-1)*time.Minute), to
			hitsBefore, callsBefore := bound(idx, "partial_hit"), foregroundVLCalls(t, idx)
			step := strconv.Itoa(40 - 10*idx) // another grid: the answer is counted, not read from a's
			got := ask(idx, f, e, step)
			if idx == 1 {
				settleFleet(t, fleetReplicas())
				counted = foregroundVLCalls(t, idx) - callsBefore
			}
			if bound(idx, "partial_hit") <= hitsBefore {
				t.Fatalf("replica %d: edge hour part hits +%v, want the part read from a's (peers)", idx, bound(idx, "partial_hit")-hitsBefore)
			}
			requireSameMatrix(t, fmt.Sprintf("replica %d against a", idx), got, ask(0, f, e, step))
			sameAsLoki(fmt.Sprintf("replica %d", idx), got, f, e, step)
		}

		// c asks b's window length a minute earlier: b's verdict reaches it, so it counts no line and asks VictoriaLogs less.
		settleFleet(t, fleetReplicas())
		vf, ve := from.Add(2*time.Minute), to.Add(-time.Minute)
		requireVerdictFromPeer(t, 2, counted, func() []byte { return ask(2, vf, ve, "15") }, func() []byte { return ask(0, vf, ve, "15") })
		sameAsLoki("replica c on a peer's verdict", ask(2, vf, ve, "15"), vf, ve, "15")

		// 3. a and c down: b answers from its own copy (two copies a key) or by counting, with the same answer.
		fleetCompose(t, "stop", fleetServices[0], fleetServices[2])
		f, e := from.Add(20*time.Second), to.Add(20*time.Second)
		alone := ask(1, f, e, "40")
		fleetCompose(t, "start", fleetServices[0], fleetServices[2])
		waitProxyReady(t, proxyAddrs[0])
		waitProxyReady(t, proxyAddrs[2])
		requireSameMatrix(t, "replica b alone", alone, ask(2, f, e, "40"))
		sameAsLoki("replica b alone", alone, f, e, "40")

		// 4. Every replica loses its caches: the window is counted again with its first answer.
		recreateWithoutDisk(t, 0, 1, 2)
		settleFleet(t, fleetReplicas())
		rebuilt := ask(0, from, to, "60")
		requireSameMatrix(t, "rebuilt against the first answer", rebuilt, first)
		if bound(0, "partial_stored") == 0 {
			t.Fatal("replica a after every cache was lost: the edge hour part was not stored again")
		}
		sameAsLoki("rebuilt", rebuilt, from, to, "60")
	})
}
