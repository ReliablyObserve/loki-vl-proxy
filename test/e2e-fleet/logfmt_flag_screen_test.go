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

// TestFleet_LogfmtFlagScreenVerdictsReachPeers: the flag screen of a wrapped flagged logfmt query past the series
// limit (logfmt_flag_screen_cache.go) keeps each settled hour a clean read covered in the shared cache tiers (memory,
// disk, the peer owner). On a fleet of three:
//   - replica a screens a window (one read of the whole window); b and c answer a window inside a's hours from a's
//     verdicts, with no screen read (pushed to the key's replicas, or read from one);
//   - b, after losing its memory and its disk, reads the verdicts from its peers again (two copies a key);
//   - with a and c down, b answers a window it has the verdicts of (with two copies a key, from its own copy: no read);
//   - with every replica's caches lost, a screens the window from VictoriaLogs again, with the answer it gave first,
//     equal to Loki's.
//
// The fixture is one stream of logfmt lines with a key of their own each (more distinct lines than the series limit),
// none a flag reads otherwise, one a second over two hours 7 to 9 hours old (settled).
//
// conformance: quality/logfmt-flag-screen-clean-verdicts, peer-cache-fleet-recovery
func TestFleet_LogfmtFlagScreenVerdictsReachPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
		logfmtFlagScreenVerdictsReachPeers(t, rf, `sum by (method) (count_over_time({app="%s"} | logfmt --strict [1m]))`)
	})
}

// TestFleet_LogfmtUnterminatedVerdictsReachPeers: the same, for the screen of a sum by over a bare logfmt range
// function for the lines whose quoted value never closes (logfmt_unterminated.go): its clean verdicts of settled hours
// are the flag screen's entries under the filter's own text, kept in the shared tiers and read by the other replicas.
// The fixture holds no such line, so the answer is the handlers' and Loki's.
//
// conformance: semantics/logfmt-unterminated-quote-ends-line, peer-cache-fleet-recovery
func TestFleet_LogfmtUnterminatedVerdictsReachPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
		logfmtFlagScreenVerdictsReachPeers(t, rf, `sum by (method) (count_over_time({app="%s"} | logfmt [1m]))`)
	})
}

func logfmtFlagScreenVerdictsReachPeers(t *testing.T, rf int, queryFormat string) {
	app := fmt.Sprintf("flag-screen-%d", time.Now().UnixNano())
	s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
	ingestFlagScreenFixture(t, app, s0)
	query := fmt.Sprintf(queryFormat, app)
	// A window inside the hours a's read covered, moved by k minutes inside them on a grid of its own (step 60-5k s):
	// no replica answered it, and no step another window kept serves it.
	ask := func(idx int, from, to time.Time) []byte {
		t.Helper()
		step := "60"
		if k := int(from.Sub(s0)/time.Minute) - 31; k > 0 && k < 10 {
			step = strconv.Itoa(60 - 5*k)
		}
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
			"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {step}}
		return fleetGet(t, proxyAddrs[idx], "/loki/api/v1/query_range?"+params.Encode())
	}
	screen := func(idx int, outcome string) float64 {
		return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total",
			map[string]string{"operation": "logfmt_flag_screen", "outcome": outcome})
	}
	reads := func(idx int) float64 { return screen(idx, "cold") + screen(idx, "narrowed") }
	inside := func(k int) (time.Time, time.Time) {
		return s0.Add(time.Duration(31+k) * time.Minute), s0.Add(time.Duration(89-k) * time.Minute)
	}

	requireFleetUp(t)
	settleFleet(t, fleetReplicas())
	// 1. Replica a screens the window: one read, its hours stored.
	from, to := s0.Add(30*time.Minute), s0.Add(90*time.Minute)
	readsBefore, storedBefore := reads(0), screen(0, "stored")
	first := ask(0, from, to)
	if reads(0) != readsBefore+1 || screen(0, "stored") <= storedBefore {
		t.Fatalf("replica a: %v screen reads and %v hours stored, want one read and its hours", reads(0)-readsBefore, screen(0, "stored")-storedBefore)
	}
	settleFleet(t, fleetReplicas())

	// 2. b and c answer windows inside a's hours from its verdicts, with no screen read.
	peerReads := 0.0
	for _, idx := range []int{1, 2} {
		f, e := inside(idx)
		before, readsBefore, warmBefore := readCounters(t, proxyAddrs[idx]), reads(idx), screen(idx, "warm")
		got := ask(idx, f, e)
		if reads(idx) != readsBefore || screen(idx, "warm") != warmBefore+1 {
			t.Fatalf("replica %d: %v screen reads, warm +%v: want none and the window answered from a's verdicts", idx, reads(idx)-readsBefore, screen(idx, "warm")-warmBefore)
		}
		peerReads += readCounters(t, proxyAddrs[idx]).minus(before).tierL3Hits
		requireSameMatrix(t, fmt.Sprintf("replica %d inside window", idx), got, ask(0, f, e))
	}
	t.Logf("b and c answered from a's verdicts: peer hits %v", peerReads)

	// 3. b loses its memory and its disk: the verdicts come back from its peers.
	if rf >= 2 {
		recreateWithoutDisk(t, 1)
		settleFleet(t, fleetReplicas())
		f, e := inside(3)
		before, readsBefore := readCounters(t, proxyAddrs[1]), reads(1)
		got := ask(1, f, e)
		if d := readCounters(t, proxyAddrs[1]).minus(before); reads(1) != readsBefore || d.tierL3Hits == 0 {
			t.Fatalf("replica b without a disk: %v screen reads, peer hits %v, want none and at least one", reads(1)-readsBefore, d.tierL3Hits)
		}
		requireSameMatrix(t, "replica b without a disk", got, ask(0, f, e))
	} else {
		t.Log("one copy a key: a wiped replica that owned a verdict has no peer to read it from")
	}

	// 4. a and c down: b answers a window inside the hours, from the verdicts it holds or by screening it itself.
	fleetCompose(t, "stop", fleetServices[0], fleetServices[2])
	f, e := inside(4)
	readsBefore = reads(1)
	started := time.Now()
	alone := ask(1, f, e)
	took := time.Since(started)
	aloneReads := reads(1) - readsBefore
	fleetCompose(t, "start", fleetServices[0], fleetServices[2])
	waitProxyReady(t, proxyAddrs[0])
	waitProxyReady(t, proxyAddrs[2])
	t.Logf("replica b alone answered in %s with %v screen reads", took, aloneReads)
	if rf >= 2 && aloneReads != 0 {
		// b read the verdicts from its peers after losing its disk (step 3) and keeps them: the owners down, it answers
		// from them.
		t.Fatalf("replica b alone: %v screen reads, want none (it holds the verdicts)", aloneReads)
	}
	requireSameMatrix(t, "replica b alone", alone, ask(2, f, e))

	// 5. Every replica loses its caches: a screens the window from VictoriaLogs again, with its first answer, Loki's.
	recreateWithoutDisk(t, 0, 1, 2)
	settleFleet(t, fleetReplicas())
	readsBefore = reads(0)
	rebuilt := ask(0, from, to)
	if reads(0) != readsBefore+1 {
		t.Fatalf("replica a after every cache was lost: %v screen reads, want one", reads(0)-readsBefore)
	}
	requireSameMatrix(t, "rebuilt against the first answer", rebuilt, first)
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
}

// ingestFlagScreenFixture writes one stream of logfmt lines, a key of its own on each, one a second from s0 over two
// hours, to VictoriaLogs and Loki.
func ingestFlagScreenFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	var vl strings.Builder
	var values [][]string
	methods := []string{"GET", "POST", "PUT"}
	for i := 0; i < 2*3600; i++ {
		at := s0.Add(time.Duration(i)*time.Second + 300*time.Millisecond)
		line := fmt.Sprintf("method=%s k%d=1", methods[i%len(methods)], i)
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
