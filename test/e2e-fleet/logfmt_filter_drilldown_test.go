//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFleet_LogfmtFilterDrilldownAnswerReachesPeers: a request of the logfmt filter class's shape
// (`sum by (detected_level) (count_over_time({...} | logfmt | caller!="" [1m]))`) is answered by the class's route and
// kept under its own response key: a Logs Drilldown request under the Drilldown fence (@logfmt-filter-drilldown-v1),
// an Explore request under the guards fence (@logfmt-filter-guards-v1). For each client, on a fleet of three:
//   - replica a answers it as Loki answers the same request, a line whose quote never closes counted as Loki counts
//     it (not under the level after the quote);
//   - b and c answer the same request with no VictoriaLogs read and a's answer;
//   - with two copies a key, b without its memory and its disk reads it from a peer;
//   - every replica without its caches: a reads it again, the same answer.
//
// The fixture is one stream of the case's seven logfmt lines in turn, one a second over two hours 7 to 9 hours old
// (settled), each line opening with its level, so the level Loki stores at push is that one.
//
// conformance: semantics/logfmt-filter-native-guards, cache-response-key-versions, peer-cache-fleet-recovery
func TestFleet_LogfmtFilterDrilldownAnswerReachesPeers(t *testing.T) {
	rf := fleetReplicationFactor(t)
	for _, client := range []struct {
		name      string
		drilldown bool
	}{{"drilldown", true}, {"explore", false}} {
		t.Run(fmt.Sprintf("rf=%d/%s", rf, client.name), func(t *testing.T) {
			logfmtFilterAnswerReachesPeers(t, rf, client.name, client.drilldown)
		})
	}
}

// logfmtFilterAnswerReachesPeers runs TestFleet_LogfmtFilterDrilldownAnswerReachesPeers for one client: Logs
// Drilldown (drilldown) or Explore, each over its own stream.
func logfmtFilterAnswerReachesPeers(t *testing.T, rf int, name string, drilldown bool) {
	app := fmt.Sprintf("lf-%s-%d", name, time.Now().UnixNano())
	s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
	ingestLogfmtFilterFixture(t, app, s0)
	from, to := s0.Add(30*time.Minute), s0.Add(90*time.Minute)
	// The comparison below repeats one query_range until Loki matches, and Loki's results cache can keep an answer it
	// gave before it held the fixture. So wait for the lines first, without asking that query: on the instant path,
	// then on the range metric path.
	waitLokiSourceCount(t, fmt.Sprintf(`{app=%q}`, app), "2h", s0.Add(2*time.Hour), 2*3600)
	waitLokiRangeCount(t, app, from, to)
	query := fmt.Sprintf(`sum by (detected_level) (count_over_time({app="%s"} | logfmt | caller!="" [1m]))`, app)
	params := fleetRange(from, to)
	params.Set("query", query)
	params.Set("step", "60")
	path := "/loki/api/v1/query_range?" + params.Encode()
	// ask sends the request to base as Drilldown does (drilldown) or as Explore does.
	ask := func(base string, drilldown bool) []byte {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, base+path, nil)
		req.Header.Set("X-Scope-OrgID", "0")
		if drilldown {
			req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
		}
		resp, err := fleetHTTP.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", base, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d %.400s", base, resp.StatusCode, raw)
		}
		return raw
	}
	// askCounted is ask of replica idx's request of the client with what the fleet settled to around it: the
	// VictoriaLogs reads idx made for requests (its background reads left out) and its cache counters. A
	// replica's first request of a minute also refreshes its stream label names (/select/logsql/stream_field_names,
	// one listing a minute whatever the query): that read is not the answer's, so it is not counted.
	askCounted := func(idx int) ([]byte, float64, fleetCounters) {
		t.Helper()
		settleFleet(t, fleetReplicas())
		calls, before := foregroundVLCalls(t, idx), readCounters(t, proxyAddrs[idx])
		got := ask(proxyAddrs[idx], drilldown)
		settleFleet(t, fleetReplicas())
		d := readCounters(t, proxyAddrs[idx]).minus(before)
		return got, foregroundVLCalls(t, idx) - calls - d.vlRoutes["/select/logsql/stream_field_names"], d
	}

	requireFleetUp(t)
	// 1. Replica a answers the request as Loki answers it, and a Drilldown request as it answers Explore's.
	first, calls, _ := askCounted(0)
	if calls == 0 {
		t.Fatalf("replica a: the first %s request made no VictoriaLogs read", name)
	}
	t.Logf("replica a: %v VictoriaLogs reads", calls)
	deadline := time.Now().Add(4 * time.Minute)
	for {
		if err := sameMatrix(first, ask(fleetLokiURL, drilldown)); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("replica a against Loki: %v", err)
		}
		time.Sleep(2 * time.Second)
	}
	if drilldown {
		requireSameMatrix(t, "replica a, Drilldown against Explore", first, ask(proxyAddrs[0], false))
	}

	// 2. b and c answer it from the fleet's caches, with no VictoriaLogs read.
	for _, idx := range []int{1, 2} {
		got, calls, d := askCounted(idx)
		t.Logf("replica %d: %v VictoriaLogs reads, cache hits %v, peer hits %v", idx, calls, d.replyHits, d.tierL3Hits)
		if calls != 0 || d.replyHits == 0 {
			t.Fatalf("replica %d: %v VictoriaLogs reads and %v cache hits for a's answer, want none and a hit", idx, calls, d.replyHits)
		}
		requireSameMatrix(t, fmt.Sprintf("replica %d against a", idx), got, first)
	}

	// 3. b loses its memory and its disk: two copies a key bring the answer back from a peer.
	if rf >= 2 {
		recreateWithoutDisk(t, 1)
		got, calls, d := askCounted(1)
		if calls != 0 || d.tierL3Hits == 0 {
			t.Fatalf("replica b without a disk: %v VictoriaLogs reads, peer hits %v: want the answer from a peer", calls, d.tierL3Hits)
		}
		requireSameMatrix(t, "replica b without a disk", got, first)
	} else {
		t.Log("one copy a key: a wiped replica that owned the answer has no peer to read it from")
	}

	// 4. Every replica loses its caches: a reads the window again, with its first answer.
	recreateWithoutDisk(t, 0, 1, 2)
	rebuilt, calls, _ := askCounted(0)
	if calls == 0 {
		t.Fatal("replica a after every cache was lost: no VictoriaLogs read")
	}
	requireSameMatrix(t, "rebuilt against the first answer", rebuilt, first)
}

// waitLokiRangeCount waits until a range metric query to Loki counts every line of app from from to to, one a
// second: a young Loki can answer that path with nothing while its instant queries already see the lines. Every poll
// asks with a matcher of its own, so none reads what the results cache kept for an earlier one.
func waitLokiRangeCount(t *testing.T, app string, from, to time.Time) {
	t.Helper()
	params := fleetRange(from, to)
	params.Set("step", "60")
	points := int(to.Sub(from)/time.Minute) + 1
	started := time.Now()
	for polls := 1; ; polls++ {
		params.Set("query", fmt.Sprintf(`sum(count_over_time({app=%q, lvp_poll!="%d"}[1m]))`, app, polls))
		body := fleetGet(t, fleetLokiURL, "/loki/api/v1/query_range?"+params.Encode())
		var resp struct {
			Data struct {
				Result []struct {
					Values [][2]any `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			t.Fatalf("Loki range count: %v: %.200s", err, body)
		}
		full := len(resp.Data.Result) == 1 && len(resp.Data.Result[0].Values) == points
		for i := 0; full && i < points; i++ {
			full = resp.Data.Result[0].Values[i][1] == "60"
		}
		if full {
			t.Logf("Loki's range path holds the fixture of %s after %v (%d polls)", app, time.Since(started).Round(time.Millisecond), polls)
			return
		}
		if time.Since(started) > 4*time.Minute {
			t.Fatalf("Loki's range path does not count the fixture after 4m: %.300s", body)
		}
		time.Sleep(time.Second)
	}
}

// ingestLogfmtFilterFixture writes one stream of the case's seven logfmt lines in turn (test/casefixtures,
// logfmt-filter-guards), one a second from s0 over two hours, to VictoriaLogs and Loki.
func ingestLogfmtFilterFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	lines := []string{
		`level=info msg=ok caller=a.go:1`,
		`level=warn msg=ok caller=b.go:2`,
		`level=error msg=ok caller=c.go:3`,
		`level=info msg=dup caller=a.go:1 caller=z.go:9`,
		`level=info msg=empty caller=`,
		`level=info msg=open caller="a.go:1 level=error`,
		`level=info msg=nokey`,
	}
	var vl strings.Builder
	var values [][]string
	for i := 0; i < 2*3600; i++ {
		at := s0.Add(time.Duration(i)*time.Second + 300*time.Millisecond)
		line := lines[i%len(lines)]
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
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds %s of %d lines after 1m", row.N, len(values))
		}
		time.Sleep(250 * time.Millisecond)
	}
}
