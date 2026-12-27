//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFleet_BareRootVerdictsReachPeers: the bucket merge of a bare unwrapped range function
// (bare_root_bucket_merge.go) keeps two verdicts of a settled window in the shared cache tiers (memory, disk, the peer
// owner): what its probes found (a stored field the series value cannot hold) and a selector's pass through the probes
// (the next window's stats read starts beside its probes). On a fleet of three:
//   - a refusal verdict replica a found reaches b and c (pushed to the key's replicas, or read from one): they answer
//     the window, moved inside the verdict's 5-minute grid, with no field listing;
//   - a's pass reaches b and c: their moved window of the selector starts its stats read ahead;
//   - b, after losing its memory and its disk, reads the refusal verdict from its peers again (two copies a key);
//   - with a and c down, b probes a new window itself and answers it;
//   - with every replica's caches lost, a rebuilds the answer from VictoriaLogs, equal to Loki's;
//   - a refusal on b forgets the pass: c, cold, does not read ahead for the next window of the selector.
//
// The fixture is one stream of JSON lines, one every 10 seconds over two hours 7 to 9 hours old (settled), and over
// the hour a day before them, where the VictoriaLogs rows also store a trace_id field, which the merge's probes refuse
// (a field listing reads block headers: the refused hour is a day partition of its own).
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-sum-series, peer-cache-fleet-recovery
func TestFleet_BareRootVerdictsReachPeers(t *testing.T) {
	// The replication factor names the subtest, so each PASS line says which fleet it proved.
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
		for _, function := range []string{"avg_over_time", "sum_over_time"} {
			t.Run(function, func(t *testing.T) { bareRootVerdictsReachPeers(t, rf, function) })
		}
	})
}

func bareRootVerdictsReachPeers(t *testing.T, rf int, function string) {
	app := fmt.Sprintf("root-verdict-%d", time.Now().UnixNano())
	s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
	ingestRootVerdictFixture(t, app, s0)
	query := function + `({app="` + app + `",kind="few"} | json | unwrap latency [5m])`
	// A window starts 30s past a 5-minute mark: moved by up to 4 minutes it keeps its verdict key (the window rounded to
	// 5 minutes); the pass key is the selector and the rounded span (1h).
	window := func(at time.Duration) (time.Time, time.Time) {
		from := s0.Add(at + 30*time.Second)
		return from, from.Add(time.Hour)
	}
	path := func(from, to time.Time) string {
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)},
			"end": {strconv.FormatInt(to.UnixNano(), 10)}, "step": {"60"}}
		return "/loki/api/v1/query_range?" + params.Encode()
	}
	ask := func(idx int, from, to time.Time) []byte {
		t.Helper()
		return fleetGet(t, proxyAddrs[idx], path(from, to))
	}
	op := func(idx int, operation, outcome string) float64 {
		return scrapeMetrics(t, proxyAddrs[idx]).sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": operation, "outcome": outcome})
	}
	// The probes list the stored fields of the selector (field_names, with stream_field_names beside it); the raw read
	// lists the stream fields alone, from a cache of its replica.
	listings := func(c fleetCounters) float64 { return c.vlRoutes["/select/logsql/field_names"] }
	served := func(idx int) float64 { return op(idx, "bare_root_merge", "served") }
	ahead := func(idx int) float64 { return op(idx, "bare_root_ahead", "started") }

	requireFleetUp(t)
	settleFleet(t, fleetReplicas())
	// 1. Replica a: the refusal region, then a window the merge serves (its pass is noted after the refusal, so the
	// refusal does not forget it).
	refFrom, refTo := window(-24 * time.Hour)
	before := readCounters(t, proxyAddrs[0])
	refusedA := ask(0, refFrom, refTo)
	if d := readCounters(t, proxyAddrs[0]).minus(before); listings(d) == 0 {
		t.Fatalf("replica a refused the window without a field listing: routes %v", d.vlRoutes)
	}
	refusalPushes := waitSettled(t, proxyAddrs[0]).minus(before).wtPushes
	passFrom, passTo := window(0)
	// Count the complete input independently, then keep Loki's first answer. A mismatch
	// with the sum's labels or values must fail rather than retrying the answer to parity.
	waitLokiSourceCount(t, fmt.Sprintf(`{app=%q,kind="few"}`, app), "26h1m", s0.Add(2*time.Hour+time.Minute), 1080)
	lokiPass := fleetGet(t, fleetLokiURL, path(passFrom, passTo))
	servedBefore := served(0)
	before = waitSettled(t, proxyAddrs[0])
	passA := ask(0, passFrom, passTo)
	if served(0) <= servedBefore {
		t.Fatal("replica a: the merge did not serve the window of the selector's pass")
	}
	requireSameMatrix(t, "replica a's first answer against Loki", passA, lokiPass)
	settleFleet(t, fleetReplicas())
	if function == "sum_over_time" {
		request := proofRequest{layer: "query_range_window", name: "root_sum_series", path: path(passFrom, passTo)}
		want := answers{request.path: canonicalJSON(t, "root sum first answer", passA)}
		if d := requireRepliesRead(t, []proofRequest{request}, want, "root sum exact peer answer", 1, 2); d.fleetVLSelect != 0 {
			t.Fatalf("root sum exact peer answer read VictoriaLogs: %.0f selects (%s)", d.fleetVLSelect, d)
		}
	}
	t.Logf("replica a's write-through pushes: %v for the refused window (its verdict and the raw read's entries), %v for the served window (its pass and the stats read's entries)",
		refusalPushes, readCounters(t, proxyAddrs[0]).minus(before).wtPushes)

	// 2. b and c: their moved windows of the selector (moved by 7 and 8 minutes: no replica answered them, so no kept
	// reply serves them) read ahead from a's pass; then the refusal window moved by 1 and 2 minutes is refused from a's
	// verdict, with no field listing. The moved windows come first: a refusal read ahead forgets the pass.
	for _, idx := range []int{1, 2} {
		movedFrom, movedTo := window(time.Duration(6+idx) * time.Minute)
		aheadBefore, servedBefore := ahead(idx), served(idx)
		stepsBefore := readCounters(t, proxyAddrs[idx])
		got := ask(idx, movedFrom, movedTo)
		steps := readCounters(t, proxyAddrs[idx]).minus(stepsBefore)
		// The avg reads its stats ahead from a's pass. The sum keeps its settled steps (query_range_steps.go): the moved
		// window is on a's step grid, so replica a's answer holds most of its steps and only the steps it lacks are read.
		// That tail is narrower than the pass's span, which no pass key names, so no read ahead starts; the property is
		// then that the step cache answered part of the window ("hit" or "partial") instead.
		fromSteps := function == "sum_over_time" && ahead(idx) == aheadBefore && steps.stepsHit+steps.stepsPartial > 0
		if served(idx) <= servedBefore || (ahead(idx) <= aheadBefore && !fromSteps) {
			t.Fatalf("replica %d: the moved window did not read ahead from the pass replica a noted (ahead +%v, served +%v, steps hit +%v, partial +%v)",
				idx, ahead(idx)-aheadBefore, served(idx)-servedBefore, steps.stepsHit, steps.stepsPartial)
		}
		requireSameMatrix(t, fmt.Sprintf("replica %d moved window", idx), got, ask(0, movedFrom, movedTo))
	}
	settleFleet(t, fleetReplicas())
	peerReads := 0.0
	for _, idx := range []int{1, 2} {
		shift := time.Duration(idx) * time.Minute
		before := readCounters(t, proxyAddrs[idx])
		got := ask(idx, refFrom.Add(shift), refTo.Add(shift))
		d := readCounters(t, proxyAddrs[idx]).minus(before)
		if listings(d) != 0 {
			t.Fatalf("replica %d listed the fields of a window replica a's verdict refused: routes %v", idx, d.vlRoutes)
		}
		peerReads += d.tierL3Hits
		requireSameMatrix(t, fmt.Sprintf("replica %d refused window", idx), got, ask(0, refFrom.Add(shift), refTo.Add(shift)))
	}
	// Neither listed a field: the verdict reached them from a, pushed to the key's replicas or read from one. With two
	// copies of a key on three replicas, b and c may both hold a's push and read no peer.
	t.Logf("b and c answered from a's verdict: peer hits %v", peerReads)
	requireSameMatrix(t, "replica a's refused window", refusedA, ask(2, refFrom, refTo))

	// 3. b loses its memory and its disk: the refusal verdict comes back from its peers.
	if rf >= 2 {
		recreateWithoutDisk(t, 1)
		settleFleet(t, fleetReplicas())
		before := readCounters(t, proxyAddrs[1])
		ask(1, refFrom.Add(3*time.Minute), refTo.Add(3*time.Minute))
		if d := readCounters(t, proxyAddrs[1]).minus(before); listings(d) != 0 || d.tierL3Hits == 0 {
			t.Fatalf("replica b without a disk: field listings %v, peer hits %v, want 0 and at least 1: routes %v", listings(d), d.tierL3Hits, d.vlRoutes)
		}
	} else {
		t.Log("one copy a key: a wiped replica that owned the verdict has no peer to read it from")
	}

	// 4. a and c down: b probes a window no replica has seen itself, within the peer timeout.
	fleetCompose(t, "stop", fleetServices[0], fleetServices[2])
	downFrom, downTo := window(-24*time.Hour + 6*time.Minute)
	before = readCounters(t, proxyAddrs[1])
	started := time.Now()
	alone := ask(1, downFrom, downTo)
	took := time.Since(started)
	d := readCounters(t, proxyAddrs[1]).minus(before)
	fleetCompose(t, "start", fleetServices[0], fleetServices[2])
	waitProxyReady(t, proxyAddrs[0])
	waitProxyReady(t, proxyAddrs[2])
	if listings(d) == 0 {
		t.Fatalf("replica b alone answered without probing: routes %v", d.vlRoutes)
	}
	t.Logf("replica b alone probed the window itself in %s", took)
	requireSameMatrix(t, "replica b alone", alone, ask(2, downFrom, downTo))

	// 5. Every replica loses its caches: a rebuilds the pass window from VictoriaLogs, equal to Loki's answer.
	recreateWithoutDisk(t, 0, 1, 2)
	settleFleet(t, fleetReplicas())
	before = readCounters(t, proxyAddrs[0])
	rebuilt := ask(0, passFrom, passTo)
	if d := readCounters(t, proxyAddrs[0]).minus(before); listings(d) == 0 {
		t.Fatalf("replica a answered after every cache was lost without probing: routes %v", d.vlRoutes)
	}
	requireSameMatrix(t, "rebuilt against the first answer", rebuilt, passA)
	requireSameMatrix(t, "rebuilt answer against the first Loki answer", rebuilt, lokiPass)

	// 6. A refusal on b forgets the pass: a notes the pass again, b reads the refusal window ahead and is refused,
	// and c, cold, does not read ahead for the next window of the selector.
	settleFleet(t, fleetReplicas())
	aheadBefore := ahead(1)
	ask(1, refFrom.Add(4*time.Minute), refTo.Add(4*time.Minute))
	if ahead(1) <= aheadBefore {
		t.Fatal("replica b did not read the refusal window ahead from a's pass")
	}
	settleFleet(t, fleetReplicas())
	nextFrom, nextTo := window(14 * time.Minute)
	aheadBefore, servedBefore = ahead(2), served(2)
	next := ask(2, nextFrom, nextTo)
	if ahead(2) != aheadBefore || served(2) <= servedBefore {
		t.Fatalf("replica c after b's refusal: read ahead +%v (want 0), served +%v (want 1)", ahead(2)-aheadBefore, served(2)-servedBefore)
	}
	requireSameMatrix(t, "replica c's next window", next, ask(0, nextFrom, nextTo))
}

// ingestRootVerdictFixture writes one stream of JSON lines, one every 10 seconds from s0 over two hours and from a day
// before s0 over one hour, to VictoriaLogs and Loki; the VictoriaLogs rows of the earlier hour also store a trace_id
// field.
func ingestRootVerdictFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	var vl strings.Builder
	var values [][]string
	routes := []string{"/a", "/b", "/c"}
	for i := 0; i < 3*360; i++ {
		at := s0.Add(time.Duration(i)*10*time.Second + 3*time.Second)
		if i >= 2*360 {
			at = at.Add(-26 * time.Hour) // the hour from s0 - 24h
		}
		line := fmt.Sprintf(`{"route":%q,"latency":%d}`, routes[i%len(routes)], 10+i%17)
		values = append(values, []string{strconv.FormatInt(at.UnixNano(), 10), line})
		row := map[string]string{"_time": at.Format(time.RFC3339Nano), "_msg": line, "app": app, "kind": "few"}
		if i >= 2*360 {
			row["trace_id"] = fmt.Sprintf("t%06d", i)
		}
		encoded, _ := json.Marshal(row)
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
	payload, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"app": app, "kind": "few"}, "values": values}}})
	post(fleetLokiURL+"/loki/api/v1/push", "application/json", string(payload))
	post(fleetVLURL+"/internal/force_flush", "text/plain", "")
	post(fleetLokiURL+"/flush", "text/plain", "")
	params := url.Values{"query": {`app:=` + strconv.Quote(app) + ` | stats count() n`},
		"start": {strconv.FormatInt(s0.Add(-25*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(4*time.Hour).UnixNano(), 10)}}
	deadline := time.Now().Add(time.Minute)
	for {
		var row struct {
			N string `json:"n"`
		}
		body := fleetGet(t, fleetVLURL, "/select/logsql/query?"+params.Encode())
		if json.Unmarshal([]byte(strings.TrimSpace(string(body))), &row) == nil && row.N == strconv.Itoa(len(values)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds %s of %d lines after 1m", row.N, len(values))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func requireSameMatrix(t *testing.T, label string, got, want []byte) {
	t.Helper()
	if err := sameMatrix(got, want); err != nil {
		t.Fatalf("%s: %v", label, err)
	}
}

// sameMatrix compares two query_range matrices series by series (keyed by their labels) and sample by sample, values
// within a relative 1e-9.
func sameMatrix(got, want []byte) error {
	decode := func(body []byte) (map[string][][]any, error) {
		var resp struct {
			Status string `json:"status"`
			Data   struct {
				ResultType string `json:"resultType"`
				Result     []struct {
					Metric map[string]string `json:"metric"`
					Values [][]any           `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" || resp.Data.ResultType != "matrix" {
			return nil, fmt.Errorf("not a successful matrix: %v: %.300s", err, body)
		}
		out := map[string][][]any{}
		for _, s := range resp.Data.Result {
			names := make([]string, 0, len(s.Metric))
			for k := range s.Metric {
				names = append(names, k)
			}
			sort.Strings(names)
			var key strings.Builder
			for _, k := range names {
				key.WriteString(k + "=" + s.Metric[k] + ",")
			}
			out[key.String()] = s.Values
		}
		return out, nil
	}
	g, err := decode(got)
	if err != nil {
		return err
	}
	w, err := decode(want)
	if err != nil {
		return err
	}
	if len(g) == 0 || len(g) != len(w) {
		return fmt.Errorf("%d series, want %d", len(g), len(w))
	}
	for key, gv := range g {
		wv, ok := w[key]
		if !ok || len(gv) != len(wv) {
			return fmt.Errorf("series {%s}: %d samples, want %d (present %v)", key, len(gv), len(wv), ok)
		}
		for i := range gv {
			gf, _ := strconv.ParseFloat(fmt.Sprint(gv[i][1]), 64)
			wf, _ := strconv.ParseFloat(fmt.Sprint(wv[i][1]), 64)
			if fmt.Sprint(gv[i][0]) != fmt.Sprint(wv[i][0]) || math.Abs(gf-wf) > 1e-9*math.Max(1, math.Abs(wf)) {
				return fmt.Errorf("series {%s} sample %d: %v, want %v", key, i, gv[i], wv[i])
			}
		}
	}
	return nil
}
