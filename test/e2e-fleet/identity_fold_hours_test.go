//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFleet_IdentityFoldHoursReachPeers: a busy sum without (past the line read's ceiling of 2,000 distinct lines)
// keeps its folded buckets per split (identity_fold_hours, logfmt_identity_fold_hours.go), and its splits reach the
// other replicas through the peer tier like the stats extents. On a fleet of three:
//   - replica a reads the window and keeps its splits;
//   - a answers the window moved on by one step from its own splits, the calls a moved window costs;
//   - b answers the window moved on by one step more from a's splits (identity_fold_hours partial): one line read, of
//     the new minutes alone, and no more reads of lines than a made: the splits and the verdict that the window is past
//     the ceiling come from its peers. The new minutes' stored fields and the tenant's stream label names it lists
//     for itself;
//   - a and c down: b answers a window moved on again from its own copy (two copies a key) or by reading it;
//   - a loses its memory and its disk: it answers the window moved on again from its peers (a split it alone owned
//     is read again) and keeps its splits again;
//   - every answer is Loki's for the same window.
//
// The fixture is two hours of logfmt lines, one a second, over 600 streams (pod) and four lines: 2,400 distinct
// (stream, line) pairs past the ceiling, folded by `sum without (pod)` into four series.
//
// conformance: semantics/logfmt-identity-without-busy-service, peer-cache-fleet-recovery
func TestFleet_IdentityFoldHoursReachPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
		app := fmt.Sprintf("fold-hours-%d", time.Now().UnixNano())
		// Older than -query-range-freshness, inside VictoriaLogs' retention, on the 60s step grid.
		s0 := time.Now().UTC().Add(-5 * time.Hour).Truncate(time.Hour)
		ingestFoldHoursFixture(t, app, s0)
		query := fmt.Sprintf(`sum without (pod) (count_over_time({app="%s"} | logfmt [5m]))`, app)
		window := func(moved int) (time.Time, time.Time) {
			return s0.Add(10*time.Minute + time.Duration(moved)*time.Minute), s0.Add(110*time.Minute + time.Duration(moved)*time.Minute)
		}
		form := func(moved int) string {
			from, to := window(moved)
			return url.Values{"query": {query}, "start": {strconv.FormatInt(from.Unix(), 10)},
				"end": {strconv.FormatInt(to.Unix(), 10)}, "step": {"60"}}.Encode()
		}
		ask := func(idx, moved int) []byte {
			t.Helper()
			return fleetGet(t, proxyAddrs[idx], "/loki/api/v1/query_range?"+form(moved))
		}
		lineReads := func(idx int) float64 {
			return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
				map[string]string{"operation": "logfmt_identity_line_read", "outcome": "line"})
		}
		// VictoriaLogs calls that read lines, and the listings.
		calls := func(idx int) (reads, listings float64) {
			m := scrapeMetrics(t, proxyAddrs[idx])
			for _, route := range []string{"query", "stats_query", "stats_query_range"} {
				reads += m.sum("loki_vl_proxy_requests_total", map[string]string{"system": "vl", "route": "/select/logsql/" + route})
			}
			return reads, readCounters(t, proxyAddrs[idx]).vlSelect - reads
		}
		hours := func(idx int, outcome string) float64 {
			return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
				map[string]string{"operation": "identity_fold_hours", "outcome": outcome})
		}
		sameAsLoki := func(label string, got []byte, moved int) {
			t.Helper()
			loki := fleetGet(t, fleetLokiURL, "/loki/api/v1/query_range?"+form(moved))
			if err := sameMatrix(got, loki); err != nil {
				t.Fatalf("%s against Loki: %v", label, err)
			}
		}
		waitStored := func(idx int, before float64) {
			t.Helper()
			deadline := time.Now().Add(30 * time.Second)
			for hours(idx, "stored") <= before {
				if time.Now().After(deadline) {
					t.Fatalf("replica %d kept no split of the window", idx)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}

		requireFleetUp(t)
		settleFleet(t, fleetReplicas())
		// 1. Replica a reads the window and keeps its splits.
		storedBefore := hours(0, "stored")
		first := ask(0, 0)
		if !strings.Contains(string(first), `"path":"/a"`) {
			t.Fatalf("replica a: %.300s", first)
		}
		waitStored(0, storedBefore)
		sameAsLoki("replica a", first, 0)
		settleFleet(t, fleetReplicas())

		// 2. The window moved on by one step on a, then by one more on b, which never saw the query.
		storedBefore = hours(0, "stored")
		ownBefore, ownListed := calls(0)
		own := ask(0, 1)
		ownReads, ownListings := calls(0)
		ownReads, ownListings = ownReads-ownBefore, ownListings-ownListed
		waitStored(0, storedBefore)
		sameAsLoki("replica a moved", own, 1)
		settleFleet(t, fleetReplicas())
		partialBefore, missBefore := hours(1, "partial")+hours(1, "hit"), hours(1, "miss")
		linesBefore := lineReads(1)
		readsBefore, listedBefore := calls(1)
		resp, err := fleetHTTP.Get(proxyAddrs[1] + "/loki/api/v1/query_range?" + form(2))
		if err != nil {
			t.Fatal(err)
		}
		moved, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		// What the replica says it did (with -debug-vl-calls-header): its route, steps and VictoriaLogs calls.
		said := fmt.Sprintf("route %q, steps %q, calls %q", resp.Header.Get("X-Loki-VL-Route"), resp.Header.Get("X-Loki-VL-Query-Steps"), resp.Header.Get("X-Loki-VL-Backend-Calls"))
		if got := hours(1, "partial") + hours(1, "hit"); got <= partialBefore || hours(1, "miss") > missBefore {
			t.Fatalf("replica b: identity_fold_hours partial+hit %v -> %v, misses +%v: want a's splits read from its peers (%s)",
				partialBefore, got, hours(1, "miss")-missBefore, said)
		}
		if made := lineReads(1) - linesBefore; made > 1 {
			t.Fatalf("replica b made %v line reads, want at most the new minutes' (%s)", made, said)
		}
		reads, listings := calls(1)
		reads, listings = reads-readsBefore, listings-listedBefore
		t.Logf("VictoriaLogs calls for a window moved one step: replica a %v reads and %v listings, replica b %v and %v (%s)", ownReads, ownListings, reads, listings, said)
		if reads > ownReads {
			t.Errorf("replica b read lines %v times for a window moved one step, replica a %v (%s)", reads, ownReads, said)
		}
		sameAsLoki("replica b", moved, 2)

		// 3. a and c down: b answers the window moved on again, from its own copy or by reading it.
		fleetCompose(t, "stop", fleetServices[0], fleetServices[2])
		alone := ask(1, 3)
		fleetCompose(t, "start", fleetServices[0], fleetServices[2])
		waitProxyReady(t, proxyAddrs[0])
		waitProxyReady(t, proxyAddrs[2])
		sameAsLoki("replica b alone", alone, 3)

		// 4. a loses its memory and its disk: it answers from its peers and keeps its splits again.
		recreateWithoutDisk(t, 0)
		settleFleet(t, fleetReplicas())
		storedBefore = hours(0, "stored")
		peerBefore := hours(0, "partial") + hours(0, "hit")
		refilled := ask(0, 4)
		if got := hours(0, "partial") + hours(0, "hit"); got <= peerBefore && rf >= 2 {
			t.Fatalf("replica a after losing its disk: identity_fold_hours partial+hit %v -> %v, want its peers' splits", peerBefore, got)
		}
		waitStored(0, storedBefore)
		sameAsLoki("replica a refilled", refilled, 4)
		// The peers of a replica that was down suspend it for 10 s (the peer breaker's cooldown): with one copy a key,
		// the next test's entries would not reach their owner before that.
		time.Sleep(11 * time.Second)
		settleFleet(t, fleetReplicas())
	})
}

// ingestFoldHoursFixture writes two hours from s0 of one logfmt line a second to VictoriaLogs and Loki: pod p<i%600>,
// line path=<one of four>, 2,400 distinct (stream, line) pairs.
func ingestFoldHoursFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	paths := []string{"/a", "/b", "/c", "/d"}
	var vl strings.Builder
	streams := map[string][][]string{}
	for i := 0; i < 2*3600; i++ {
		at := s0.Add(time.Duration(i)*time.Second + 250*time.Millisecond)
		pod := fmt.Sprintf("p%03d", i%600)
		line := fmt.Sprintf("path=%s code=200", paths[(i/600)%4])
		encoded, _ := json.Marshal(map[string]string{"_time": at.Format(time.RFC3339Nano), "_msg": line, "app": app, "pod": pod})
		vl.Write(encoded)
		vl.WriteByte('\n')
		streams[pod] = append(streams[pod], []string{strconv.FormatInt(at.UnixNano(), 10), line})
	}
	post := func(target, contentType, body string) {
		t.Helper()
		resp, err := fleetHTTP.Post(target, contentType, strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", target, err)
		}
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			t.Fatalf("POST %s: status %d", target, resp.StatusCode)
		}
	}
	pods := make([]string, 0, len(streams))
	for pod := range streams {
		pods = append(pods, pod)
	}
	sort.Strings(pods)
	var lokiStreams []any
	for _, pod := range pods {
		lokiStreams = append(lokiStreams, map[string]any{"stream": map[string]string{"app": app, "pod": pod}, "values": streams[pod]})
	}
	waitLokiReady(t)
	post(fleetVLURL+"/insert/jsonline?_stream_fields=app,pod", "application/stream+json", vl.String())
	payload, _ := json.Marshal(map[string]any{"streams": lokiStreams})
	post(fleetLokiURL+"/loki/api/v1/push", "application/json", string(payload))
	post(fleetVLURL+"/internal/force_flush", "text/plain", "")
	post(fleetLokiURL+"/flush", "text/plain", "")
	params := url.Values{"query": {`app:=` + strconv.Quote(app) + ` | stats count() n`},
		"start": {strconv.FormatInt(s0.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(3*time.Hour).UnixNano(), 10)}}
	deadline := time.Now().Add(time.Minute)
	for {
		var row struct {
			N string `json:"n"`
		}
		body := fleetGet(t, fleetVLURL, "/select/logsql/query?"+params.Encode())
		if json.Unmarshal(body, &row) == nil && row.N == strconv.Itoa(2*3600) {
			// A partial range result can stay in Loki's cache after the flush.
			// Check input visibility independently before asking for any matrix.
			waitLokiSourceCount(t, fmt.Sprintf(`{app=%q}`, app), "2h", s0.Add(2*time.Hour), 2*3600)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds %s of the %d lines of %s", strings.TrimSpace(string(body)), 2*3600, app)
		}
		time.Sleep(500 * time.Millisecond)
	}
}
