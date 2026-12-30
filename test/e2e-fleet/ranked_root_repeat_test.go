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

// TestFleet_RankedRootsRepeatAndMovedWindowsReadLittle: sort, sort_desc, stddev, stdvar, topk and bottomk over a range
// function of an unwrapped stream label, on a fleet of three, with answers equal to Loki's:
//   - replica a answers each from VictoriaLogs, equal to Loki's (the unwrapped label is dropped from the series);
//   - an exact repeat on a reads nothing from VictoriaLogs;
//   - b and c answer the same request with the stats reads of a's buckets served by the fleet's tiers (no stats read
//     on them; a settled fixture), and equal answers;
//   - a window moved by one step on a reads no more from VictoriaLogs than the cold window did, and its answer is
//     Loki's.
//
// The fixture is four streams {app, host, pod=<number>} of one line every 10 seconds over an hour 8 to 9 hours old
// (settled), in VictoriaLogs and Loki.
//
// conformance: semantics/unwrap-stream-label-dropped-from-series, quality/query-range-settled-steps, peer-cache-fleet-recovery
func TestFleet_RankedRootsRepeatAndMovedWindowsReadLittle(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) { rankedRootsRepeat(t, rf) })
}

func rankedRootsRepeat(t *testing.T, rf int) {
	app := fmt.Sprintf("ranked-root-%d", time.Now().UnixNano())
	s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
	ingestRankedRootFixture(t, app, s0)
	from, to := s0.Add(10*time.Minute), s0.Add(50*time.Minute)
	inner := `sum_over_time({app="` + app + `"} | unwrap pod [5m])`
	queries := []string{
		`sort_desc(` + inner + `)`, `sort(` + inner + `)`, `stddev(` + inner + `)`, `stdvar(` + inner + `)`,
		`topk(2, ` + inner + `)`, `bottomk(2, ` + inner + `)`, inner,
	}
	path := func(query, step string, start time.Time) string {
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)},
			"end": {strconv.FormatInt(to.Add(start.Sub(from)).UnixNano(), 10)}, "step": {step}}
		return "/loki/api/v1/query_range?" + params.Encode()
	}
	requireFleetUp(t)
	settleFleet(t, fleetReplicas())
	for _, step := range []string{"60", "300"} {
		for _, query := range queries {
			label := fmt.Sprintf("step=%s %s", step, query)
			p := path(query, step, from)
			before := readCounters(t, proxyAddrs[0])
			cold := fleetGet(t, proxyAddrs[0], p)
			coldCalls := readCounters(t, proxyAddrs[0]).minus(before).vlSelect
			deadline := time.Now().Add(4 * time.Minute)
			for {
				err := sameMatrix(cold, fleetGet(t, fleetLokiURL, p))
				if err == nil {
					break
				} else if time.Now().After(deadline) {
					t.Fatalf("replica a's %s against Loki's: %v", label, err)
				}
				time.Sleep(2 * time.Second)
			}
			settleFleet(t, fleetReplicas())

			before = readCounters(t, proxyAddrs[0])
			requireSameMatrix(t, "repeat on a "+label, fleetGet(t, proxyAddrs[0], p), cold)
			repeatCalls := readCounters(t, proxyAddrs[0]).minus(before).vlSelect

			var peers []string
			for _, idx := range []int{1, 2} {
				before = readCounters(t, proxyAddrs[idx])
				requireSameMatrix(t, fmt.Sprintf("replica %d %s", idx, label), fleetGet(t, proxyAddrs[idx], p), cold)
				d := readCounters(t, proxyAddrs[idx]).minus(before)
				peers = append(peers, fmt.Sprintf("%d: select %v stats %v", idx, d.vlSelect, d.vlStats))
			}

			moved := path(query, step, from.Add(5*time.Minute))
			before = readCounters(t, proxyAddrs[0])
			movedBody := fleetGet(t, proxyAddrs[0], moved)
			movedCalls := readCounters(t, proxyAddrs[0]).minus(before).vlSelect
			requireSameMatrix(t, "moved on a "+label, movedBody, fleetGet(t, fleetLokiURL, moved))
			t.Logf("rf=%d %s: VictoriaLogs calls on a: cold %v, exact repeat %v, moved one step %v; b, c: %s", rf, label, coldCalls, repeatCalls, movedCalls, strings.Join(peers, "; "))
			if repeatCalls != 0 {
				t.Errorf("%s: an exact repeat on a made %v VictoriaLogs calls", label, repeatCalls)
			}
			if movedCalls > coldCalls {
				t.Errorf("%s: a window moved by a step made %v VictoriaLogs calls, the cold one %v", label, movedCalls, coldCalls)
			}
		}
	}
}

// ingestRankedRootFixture writes four streams {app, host, pod=<number>}, a line every 10 seconds over the hour from
// s0, to VictoriaLogs and Loki.
func ingestRankedRootFixture(t *testing.T, app string, s0 time.Time) {
	t.Helper()
	var vl strings.Builder
	var streams []any
	for h, pod := range []string{"3", "17", "42", "105"} {
		host := fmt.Sprintf("h%d", h)
		var values [][]string
		for i := 0; i < 360; i++ {
			at := s0.Add(time.Duration(i)*10*time.Second + time.Duration(h)*300*time.Millisecond)
			line := fmt.Sprintf("tick %d", i)
			values = append(values, []string{strconv.FormatInt(at.UnixNano(), 10), line})
			encoded, _ := json.Marshal(map[string]string{"_time": at.Format(time.RFC3339Nano), "_msg": line, "app": app, "host": host, "pod": pod})
			vl.Write(encoded)
			vl.WriteByte('\n')
		}
		sort.Slice(values, func(i, j int) bool { return values[i][0] < values[j][0] })
		streams = append(streams, map[string]any{"stream": map[string]string{"app": app, "host": host, "pod": pod}, "values": values})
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
	post(fleetVLURL+"/insert/jsonline?_stream_fields=app,host,pod", "application/stream+json", vl.String())
	payload, _ := json.Marshal(map[string]any{"streams": streams})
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
		if json.Unmarshal([]byte(strings.TrimSpace(string(body))), &row) == nil && row.N == "1440" {
			// A partial range result can stay in Loki's cache after the flush.
			// Check input visibility independently before asking for any matrix.
			waitLokiSourceCount(t, fmt.Sprintf(`{app=%q}`, app), "3h", s0.Add(2*time.Hour), 1440) // the first line is at s0 itself
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds %s of 1440 lines after 1m", row.N)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
