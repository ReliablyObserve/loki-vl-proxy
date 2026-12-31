//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFleet_LogfmtDirtyIndexReachesPeers: the screen of a sum by over a bare logfmt range function keeps the time of the
// newest line it found that the exact routes read (a line that writes a grouping key twice and is not plain logfmt) in
// a dirty index (logfmt_flag_screen_cache.go), shared through the cache tiers like the clean verdicts. On a fleet of
// three:
//   - replica a screens a window that holds such lines: one read, the index stored;
//   - b and c answer a window that holds the indexed row with no screen read (a dirty hit), and as Loki does;
//   - b, after losing its memory and its disk, reads the index from its peers (two copies a key).
//
// The fixture is one stream of logfmt lines, a line in 600 writing zone_code twice with a quoted value, one a second
// over two hours 7 to 9 hours old (settled).
//
// conformance: semantics/logfmt-duplicate-key-first-wins, quality/logfmt-flag-screen-clean-verdicts, peer-cache-fleet-recovery
func TestFleet_LogfmtDirtyIndexReachesPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
		app := fmt.Sprintf("dirty-index-%d", time.Now().UnixNano())
		s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
		ingestDirtyIndexFixture(t, app, s0)
		query := fmt.Sprintf(`sum by (zone_code) (count_over_time({app="%s"} | logfmt [1m]))`, app)
		ask := func(idx int, from, to time.Time, step string) []byte {
			t.Helper()
			params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
				"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {step}}
			return fleetGet(t, proxyAddrs[idx], "/loki/api/v1/query_range?"+params.Encode())
		}
		screen := func(idx int, outcome string) float64 {
			return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
				map[string]string{"operation": "logfmt_flag_screen", "outcome": outcome})
		}

		bound := func(idx int, outcome string) float64 {
			return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
				map[string]string{"operation": "logfmt_line_bound_hours", "outcome": outcome})
		}

		requireFleetUp(t)
		settleFleet(t, fleetReplicas())
		// 1. Replica a screens the window and keeps the newest dirty row's time.
		from, to := s0.Add(30*time.Minute), s0.Add(90*time.Minute)
		storedBefore, boundStoredBefore := screen(0, "dirty_stored"), bound(0, "stored")
		first := ask(0, from, to, "60")
		if bound(0, "stored") <= boundStoredBefore {
			t.Fatalf("replica a: line bound hours stored +%v, want at least one settled hour's count kept", bound(0, "stored")-boundStoredBefore)
		}
		if screen(0, "dirty_stored") <= storedBefore {
			t.Fatalf("replica a: dirty index stored +%v, want at least one", screen(0, "dirty_stored")-storedBefore)
		}
		settleFleet(t, fleetReplicas())
		for i := range proxyAddrs {
			t.Logf("after a: replica %d dirty stored %v hit %v miss %v cold %v", i, screen(i, "dirty_stored"), screen(i, "dirty_hit"), screen(i, "dirty_miss"), screen(i, "cold"))
		}

		// 2. b and c answer a moved window that holds the row with no screen read, as Loki does.
		// The windows and steps are whole minutes and their divisors, so no step grid cuts a window: each is of a length
		// no replica asked, whose route verdict (logfmt_identity_without.go, kept by window length) nobody holds, so it is
		// answered by counting its lines, from a's hours.
		var counted float64
		for _, idx := range []int{1, 2} {
			f, e := s0.Add(time.Duration(28+4*idx)*time.Minute), s0.Add(91*time.Minute) // 59 and 55 minutes: hold the newest dirty row the index keeps
			step := strconv.Itoa(40 - 10*idx)
			callsBefore := foregroundVLCalls(t, idx)
			hitsBefore, coldBefore, narrowedBefore, boundHitsBefore := screen(idx, "dirty_hit"), screen(idx, "cold"), screen(idx, "narrowed"), bound(idx, "hours_hit")
			got := ask(idx, f, e, step)
			if bound(idx, "hours_hit") <= boundHitsBefore {
				t.Fatalf("replica %d: line bound hour hits +%v, want the settled hours' counts read from a's (peers)", idx, bound(idx, "hours_hit")-boundHitsBefore)
			}
			t.Logf("replica %d: dirty stored %v hit %v miss %v cold %v narrowed %v", idx, screen(idx, "dirty_stored"), screen(idx, "dirty_hit"), screen(idx, "dirty_miss"), screen(idx, "cold"), screen(idx, "narrowed"))
			if screen(idx, "dirty_hit") < hitsBefore+1 || screen(idx, "cold") != coldBefore || screen(idx, "narrowed") != narrowedBefore {
				t.Fatalf("replica %d: dirty hits +%v, cold +%v, narrowed +%v: want a hit and no screen read", idx,
					screen(idx, "dirty_hit")-hitsBefore, screen(idx, "cold")-coldBefore, screen(idx, "narrowed")-narrowedBefore)
			}
			if idx == 1 {
				settleFleet(t, fleetReplicas())
				counted = foregroundVLCalls(t, idx) - callsBefore
			}
			requireSameMatrix(t, fmt.Sprintf("replica %d against a", idx), got, ask(0, f, e, step))
			params := url.Values{"query": {query}, "start": {strconv.FormatInt(f.UnixNano(), 10)},
				"end": {strconv.FormatInt(e.UnixNano(), 10)}, "step": {step}}
			deadline := time.Now().Add(4 * time.Minute)
			for {
				loki := fleetGet(t, fleetLokiURL, "/loki/api/v1/query_range?"+params.Encode())
				if err := sameMatrix(got, loki); err == nil {
					break
				} else if time.Now().After(deadline) {
					t.Fatalf("replica %d against Loki: %v", idx, err)
				}
				time.Sleep(2 * time.Second)
			}
		}

		// c asks b's window length a minute earlier: b's verdict reaches it, so it counts no line and asks VictoriaLogs less.
		settleFleet(t, fleetReplicas())
		f, e := s0.Add(31*time.Minute), s0.Add(90*time.Minute)
		requireVerdictFromPeer(t, 2, counted, func() []byte { return ask(2, f, e, "15") }, func() []byte { return ask(0, f, e, "15") })

		// 3. b loses its memory and its disk: the index comes back from its peers.
		if rf >= 2 {
			recreateWithoutDisk(t, 1)
			settleFleet(t, fleetReplicas())
			f, e := s0.Add(33*time.Minute), s0.Add(91*time.Minute)
			before, hitsBefore := readCounters(t, proxyAddrs[1]), screen(1, "dirty_hit")
			got := ask(1, f, e, "45")
			if d := readCounters(t, proxyAddrs[1]).minus(before); screen(1, "dirty_hit") < hitsBefore+1 || d.tierL3Hits == 0 {
				t.Fatalf("replica b without a disk: dirty hits +%v, peer hits %v, want a hit read from a peer", screen(1, "dirty_hit")-hitsBefore, d.tierL3Hits)
			}
			requireSameMatrix(t, "replica b without a disk", got, ask(0, f, e, "45"))
		} else {
			t.Log("one copy a key: a wiped replica that owned the index has no peer to read it from")
		}

		// 4. a and c down: b answers a window it has the index of, from its own copy (two copies a key) or by counting.
		fleetCompose(t, "stop", fleetServices[0], fleetServices[2])
		f, e = s0.Add(36*time.Minute), s0.Add(91*time.Minute)
		coldBefore := screen(1, "cold") + screen(1, "narrowed")
		alone := ask(1, f, e, "40")
		aloneReads := screen(1, "cold") + screen(1, "narrowed") - coldBefore
		fleetCompose(t, "start", fleetServices[0], fleetServices[2])
		waitProxyReady(t, proxyAddrs[0])
		waitProxyReady(t, proxyAddrs[2])
		t.Logf("replica b alone answered with %v screen reads", aloneReads)
		if rf >= 2 && aloneReads != 0 {
			t.Fatalf("replica b alone: %v screen reads, want none (it holds the index)", aloneReads)
		}
		requireSameMatrix(t, "replica b alone", alone, ask(2, f, e, "40"))

		// 5. Every replica loses its caches: a counts the window from VictoriaLogs again, with its first answer, Loki's.
		recreateWithoutDisk(t, 0, 1, 2)
		settleFleet(t, fleetReplicas())
		rebuilt := ask(0, from, to, "60")
		requireSameMatrix(t, "rebuilt against the first answer", rebuilt, first)
		if screen(0, "dirty_stored") == 0 {
			t.Fatal("replica a after every cache was lost: the index was not rebuilt from a read")
		}
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
			"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {"60"}}
		deadline := time.Now().Add(4 * time.Minute)
		for {
			loki := fleetGet(t, fleetLokiURL, "/loki/api/v1/query_range?"+params.Encode())
			if err := sameMatrix(rebuilt, loki); err == nil {
				break
			} else if time.Now().After(deadline) {
				t.Fatalf("rebuilt answer against Loki's: %v", err)
			}
			time.Sleep(2 * time.Second)
		}
	})
}

// foregroundVLCalls is the VictoriaLogs reads replica idx made for its requests (its background reads are left out).
func foregroundVLCalls(t *testing.T, idx int) float64 {
	t.Helper()
	c := readCounters(t, proxyAddrs[idx])
	return c.vlSelect - c.vlBackground
}

// requireVerdictFromPeer asks replica idx a window of a length another replica counted: the route verdict is that
// replica's (logfmt_identity_without.go), so idx looks up no hour count, counts no line, and makes fewer VictoriaLogs
// calls than the counted answer (counted) did. The answer is a's.
func requireVerdictFromPeer(t *testing.T, idx int, counted float64, ask, askA func() []byte) {
	t.Helper()
	lookups := func() (n float64) {
		m := scrapeMetrics(t, proxyAddrs[idx])
		for _, outcome := range []string{"hours_hit", "hours_miss", "partial_hit", "partial_miss"} {
			n += m.sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": "logfmt_line_bound_hours", "outcome": outcome})
		}
		return n
	}
	lookupsBefore, callsBefore := lookups(), foregroundVLCalls(t, idx)
	got := ask()
	settleFleet(t, fleetReplicas())
	calls := foregroundVLCalls(t, idx) - callsBefore
	t.Logf("replica %d on a peer's verdict: %v VictoriaLogs calls, the counted answer %v", idx, calls, counted)
	if n := lookups() - lookupsBefore; n != 0 {
		t.Fatalf("replica %d: %v lookups of hour counts, want none: a peer counted a window of this length", idx, n)
	}
	if calls >= counted {
		t.Fatalf("replica %d: %v VictoriaLogs calls on a peer's verdict, want fewer than the counted answer's %v", idx, calls, counted)
	}
	requireSameMatrix(t, fmt.Sprintf("replica %d on a peer's verdict against a", idx), got, askA())
}

// ingestDirtyIndexFixture writes one stream of logfmt lines, one a second from s0 over two hours, a line in 600 writing
// zone_code twice (one with a quoted value), to VictoriaLogs and Loki.
func ingestDirtyIndexFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	var vl strings.Builder
	var values [][]string
	for i := 0; i < 2*3600; i++ {
		at := s0.Add(time.Duration(i)*time.Second + 300*time.Millisecond)
		line := fmt.Sprintf("zone_code=west n%d=1", i)
		if i%600 == 599 {
			line = fmt.Sprintf(`zone.code="east" zone_code=west n%d=1`, i)
		}
		values = append(values, []string{strconv.FormatInt(at.UnixNano(), 10), line})
		encoded, _ := json.Marshal(map[string]string{"_time": at.Format(time.RFC3339Nano), "_msg": line, "app": app})
		vl.Write(encoded)
		vl.WriteByte('\n')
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
	sort.Slice(values, func(i, j int) bool { return values[i][0] < values[j][0] })
	waitLokiReady(t)
	post(fleetVLURL+"/insert/jsonline?_stream_fields=app", "application/stream+json", vl.String())
	payload, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"app": app}, "values": values}}})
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
		if json.Unmarshal([]byte(strings.TrimSpace(string(body))), &row) == nil && row.N == strconv.Itoa(len(values)) {
			// A partial range result can stay in Loki's cache after the flush.
			// Check input visibility independently before asking for any matrix.
			waitLokiSourceCount(t, fmt.Sprintf(`{app=%q}`, app), "2h", s0.Add(2*time.Hour), len(values))
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds %s of %d lines after 1m", row.N, len(values))
		}
		time.Sleep(250 * time.Millisecond)
	}
}
