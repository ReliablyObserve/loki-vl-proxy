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

// TestFleet_AlikeKeysRootAnswerReachesPeers: the bucket merge's answer of a range function at the root over a value
// held under keys Loki names alike (zone.code and zone_code, and lines holding both, named by the first in line order)
// is cached under the dynamic identity fence (@unwrap-dynamic-identity-v6:) and reaches the other replicas through the
// peer tier. On a fleet of three:
//   - replica a answers first_over_time and last_over_time of a settled window from VictoriaLogs, equal to Loki's;
//   - b and c serve a's answers whole (the reply cache, read through the peer tier): no stage of the bucket merge runs
//     on them and they make no stats read;
//     the per-replica side reads a request may start (its stream label names refresh, a probe of its own) answer no
//     part of them and are only logged;
//   - b, after losing its memory and its disk, reads them from its peers again (two copies a key).
//
// The fixture is one stream of JSON lines, one every 10 seconds over an hour 8 to 9 hours old (settled): lines holding
// zone.code, lines holding zone_code, and lines holding both in either order with different values.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, peer-cache-fleet-recovery, loki_api_v1_query_range
func TestFleet_AlikeKeysRootAnswerReachesPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) { alikeKeysRootAnswerReachesPeers(t, rf) })
}

func alikeKeysRootAnswerReachesPeers(t *testing.T, rf int) {
	app := fmt.Sprintf("alike-root-%d", time.Now().UnixNano())
	s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
	ingestAlikeKeysFixture(t, app, s0)
	from, to := s0.Add(30*time.Second), s0.Add(time.Hour+30*time.Second)
	queries := []string{
		`first_over_time({app="` + app + `",kind="alike"} | json | unwrap lat [5m])`,
		`last_over_time({app="` + app + `",kind="alike"} | json | unwrap lat [5m])`,
	}
	path := func(query string) string {
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
			"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {"60"}}
		return "/loki/api/v1/query_range?" + params.Encode()
	}
	served := func(idx int) float64 {
		return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
			map[string]string{"operation": "bare_root_merge", "outcome": "served"})
	}
	// merged counts the bucket merge's stages on a replica (every outcome): a replica that serves a's answer from the
	// reply cache runs none of them; one that rebuilt the answer, even from stats entries its peers hold, runs them.
	merged := func(idx int) float64 {
		return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": "bare_root_*"})
	}

	requireFleetUp(t)
	settleFleet(t, fleetReplicas())
	// 1. Replica a asks VictoriaLogs: the merge serves both, and each answer is Loki's (one series per value of
	// zone_code, the first key in line order on a line holding both).
	onA := map[string][]byte{}
	for _, query := range queries {
		before, servedBefore := readCounters(t, proxyAddrs[0]), served(0)
		onA[query] = fleetGet(t, proxyAddrs[0], path(query))
		if d := readCounters(t, proxyAddrs[0]).minus(before); d.vlSelect == 0 {
			t.Fatalf("replica a answered %s without VictoriaLogs", query)
		}
		if served(0) <= servedBefore {
			t.Fatalf("replica a: the bucket merge did not serve %s", query)
		}
		deadline := time.Now().Add(4 * time.Minute)
		for {
			err := sameMatrix(onA[query], fleetGet(t, fleetLokiURL, path(query)))
			if err == nil {
				break
			} else if time.Now().After(deadline) {
				t.Fatalf("replica a's %s against Loki's: %v", query, err)
			}
			time.Sleep(2 * time.Second)
		}
	}
	settleFleet(t, fleetReplicas())

	// 2. b and c answer from a's entries: pushed to the key's replicas or read from one.
	for _, idx := range []int{1, 2} {
		before, mergedBefore := readCounters(t, proxyAddrs[idx]), merged(idx)
		for _, query := range queries {
			requireSameMatrix(t, fmt.Sprintf("replica %d %s", idx, query), fleetGet(t, proxyAddrs[idx], path(query)), onA[query])
		}
		d := readCounters(t, proxyAddrs[idx]).minus(before)
		if stages := merged(idx) - mergedBefore; stages != 0 || d.replyHits < float64(len(queries)) || d.vlStats != 0 {
			t.Fatalf("replica %d did not serve a's answers whole: merge stages %v, reply hits %v of %d, stats reads %v: routes %v; %v",
				idx, stages, d.replyHits, len(queries), d.vlStats, d.vlRoutes, d)
		}
		t.Logf("replica %d served a's answers whole: reply hits %v, memory %v, disk %v, peer %v; side reads that answer no part of them: %v",
			idx, d.replyHits, d.tierL1Hits, d.tierL2Hits, d.tierL3Hits, d.vlRoutes)
	}

	// 3. b loses its memory and its disk: the answers come back from its peers.
	if rf < 2 {
		t.Log("one copy a key: a wiped replica that owned the answer has no peer to read it from")
		return
	}
	recreateWithoutDisk(t, 1)
	settleFleet(t, fleetReplicas())
	before, mergedBefore := readCounters(t, proxyAddrs[1]), merged(1)
	for _, query := range queries {
		requireSameMatrix(t, "replica b without a disk "+query, fleetGet(t, proxyAddrs[1], path(query)), onA[query])
	}
	d := readCounters(t, proxyAddrs[1]).minus(before)
	if stages := merged(1) - mergedBefore; stages != 0 || d.replyHits < float64(len(queries)) || d.vlStats != 0 || d.tierL3Hits == 0 {
		t.Fatalf("replica b without a disk: merge stages %v, reply hits %v of %d, stats reads %v, peer hits %v (want no merge stage, every answer whole, no stats read, a peer hit): routes %v; %v",
			stages, d.replyHits, len(queries), d.vlStats, d.tierL3Hits, d.vlRoutes, d)
	}
	t.Logf("replica b without a disk served a's answers from its peers: reply hits %v, peer %v", d.replyHits, d.tierL3Hits)
}

// ingestAlikeKeysFixture writes one stream of JSON lines, one every 10 seconds over the hour from s0, to VictoriaLogs
// and Loki: lines holding zone.code, lines holding zone_code, and every seventh line holding both, in either order with
// different values.
func ingestAlikeKeysFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	var vl strings.Builder
	var values [][]string
	for i := 0; i < 360; i++ {
		at := s0.Add(time.Duration(i)*10*time.Second + 3*time.Second)
		var line string
		switch {
		case i%14 == 6:
			line = fmt.Sprintf(`{"zone.code":"north","zone_code":"south","lat":%d}`, 10+i%17)
		case i%14 == 13:
			line = fmt.Sprintf(`{"zone_code":"south","zone.code":"north","lat":%d}`, 10+i%17)
		case i%2 == 0:
			line = fmt.Sprintf(`{"zone.code":"east","lat":%d}`, 10+i%17)
		default:
			line = fmt.Sprintf(`{"zone_code":"east","lat":%d}`, 10+i%17)
		}
		values = append(values, []string{strconv.FormatInt(at.UnixNano(), 10), line})
		encoded, _ := json.Marshal(map[string]string{"_time": at.Format(time.RFC3339Nano), "_msg": line, "app": app, "kind": "alike"})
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
	post(fleetVLURL+"/insert/jsonline?_stream_fields=app,kind", "application/stream+json", vl.String())
	payload, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"app": app, "kind": "alike"}, "values": values}}})
	post(fleetLokiURL+"/loki/api/v1/push", "application/json", string(payload))
	post(fleetVLURL+"/internal/force_flush", "text/plain", "")
	post(fleetLokiURL+"/flush", "text/plain", "")
	params := url.Values{"query": {`app:=` + strconv.Quote(app) + ` | stats count() n`},
		"start": {strconv.FormatInt(s0.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(2*time.Hour).UnixNano(), 10)}}
	deadline := time.Now().Add(time.Minute)
	for {
		var row struct {
			N string `json:"n"`
		}
		body := fleetGet(t, fleetVLURL, "/select/logsql/query?"+params.Encode())
		if json.Unmarshal([]byte(strings.TrimSpace(string(body))), &row) == nil && row.N == strconv.Itoa(len(values)) {
			// A partial range result can stay in Loki's cache after the flush.
			// Check input visibility independently before asking for any matrix.
			waitLokiSourceCount(t, fmt.Sprintf(`{app=%q,kind="alike"}`, app), "2h", s0.Add(2*time.Hour), len(values))
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds %s of %d lines after 1m", row.N, len(values))
		}
		time.Sleep(250 * time.Millisecond)
	}
}
