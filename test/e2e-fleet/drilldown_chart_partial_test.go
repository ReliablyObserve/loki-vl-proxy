//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFleet_DrilldownChartPartialFromPeers: a Logs Drilldown chart
// (quality/drilldown-answer-budget) whose window moved answers on the other
// replicas, while VictoriaLogs does not answer, with the exact answer of its
// window cut at the newest settled step of replica a's previous answer, plus
// a's points from the cut to a's end (its body kept in the record). It runs
// on the Drilldown ring (compose profile "ddlast": three replicas over a
// VictoriaLogs of their own, which the test pauses). Replica a reads the level
// chart of a new app for Drilldown's last 3h; with VictoriaLogs paused, b and
// c get the chart moved by at least one step (another response cache key)
// within about -drilldown-answer-budget: every point equal to a's, the newest
// a's newest (nothing later, nothing zero-filled), Loki's warning "still
// loading, refresh to see more", marked
// X-Proxy-Stale-Response. Both the chart's record (ddchart:v1:, with a's
// body) and the
// settled steps come from the fleet cache tiers: no replica counts a
// VictoriaLogs answer while it is paused. Once VictoriaLogs answers again the
// read each of them left running fills the caches and the chart is exact.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_query_range
func TestFleet_DrilldownChartPartialFromPeers(t *testing.T) {
	reps := []replica{
		{name: "proxy-ddlast-a", addr: envOr("FLEET_PROXY_DDLAST_A_URL", "http://localhost:3117")},
		{name: "proxy-ddlast-b", addr: envOr("FLEET_PROXY_DDLAST_B_URL", "http://localhost:3118")},
		{name: "proxy-ddlast-c", addr: envOr("FLEET_PROXY_DDLAST_C_URL", "http://localhost:3119")},
	}
	vlURL := envOr("FLEET_VL_DDLAST_URL", "http://localhost:9438")
	services := []string{"victorialogs-ddlast", reps[0].name, reps[1].name, reps[2].name}
	fleetCompose(t, append([]string{"--profile", "ddlast", "up", "-d", "--no-build", "--wait", "--wait-timeout", "120"}, services...)...)
	t.Cleanup(func() {
		fleetCompose(t, append([]string{"--profile", "ddlast", "rm", "--stop", "--force", "--volumes"}, services...)...)
	})
	app := fmt.Sprintf("dd-chart-%d", rand.IntN(1_000_000_000))
	levels := []string{"info", "warn", "error"}
	now := time.Now()
	var rows strings.Builder
	for ts := now.Add(-200 * time.Minute); ts.Before(now); ts = ts.Add(time.Minute) {
		for i, level := range levels {
			row, _ := json.Marshal(map[string]string{
				"_time": ts.Add(time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano),
				"_msg":  "drilldown chart", "app": app, "level": level,
			})
			rows.Write(row)
			rows.WriteByte('\n')
		}
	}
	resp, err := http.Post(vlURL+"/insert/jsonline?_stream_fields=app", "application/stream+json", strings.NewReader(rows.String()))
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.Fatalf("ingest: %d", resp.StatusCode)
	}
	if resp, err := http.Post(vlURL+"/internal/force_flush", "text/plain", nil); err == nil {
		resp.Body.Close()
	}
	// Wait on VictoriaLogs itself until every row is found, so no proxy caches
	// an incomplete chart.
	want := strconv.Itoa(200 * len(levels))
	deadline := time.Now().Add(60 * time.Second)
	for {
		q := url.Values{"query": {`app:="` + app + `" | stats count() as n`}, "time": {now.Add(time.Minute).UTC().Format(time.RFC3339)}}
		req, _ := http.NewRequest(http.MethodGet, vlURL+"/select/logsql/stats_query?"+q.Encode(), nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.Contains(string(raw), `"`+want+`"`) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs does not count the %s rows of %s", want, app)
		}
		time.Sleep(250 * time.Millisecond)
	}

	const step = time.Minute
	type chart struct {
		series   map[string]map[int64]string // detected_level -> timestamp (s) -> value
		warnings []string
		stale    bool
		took     time.Duration
	}
	// ask is Drilldown's level chart of the fixture's app for the 3h ending at end.
	ask := func(rep replica, end time.Time) chart {
		t.Helper()
		params := fleetRange(end.Add(-3*time.Hour), end)
		params.Set("query", `sum by (detected_level) (count_over_time({app="`+app+`"} [1m]))`)
		params.Set("step", "60")
		req, _ := http.NewRequest(http.MethodGet, rep.addr+"/loki/api/v1/query_range?"+params.Encode(), nil)
		req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
		started := time.Now()
		resp, err := fleetHTTP.Do(req)
		if err != nil {
			t.Fatalf("%s query_range: %v", rep.name, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s query_range: %d %.400s", rep.name, resp.StatusCode, raw)
		}
		var answer struct {
			Warnings []string `json:"warnings"`
			Data     struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Values [][2]any          `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &answer); err != nil {
			t.Fatalf("%s query_range: %v: %.400s", rep.name, err, raw)
		}
		got := chart{series: map[string]map[int64]string{}, warnings: answer.Warnings, stale: resp.Header.Get("X-Proxy-Stale-Response") != "", took: time.Since(started)}
		for _, s := range answer.Data.Result {
			points := map[int64]string{}
			for _, v := range s.Values {
				ts, _ := v[0].(float64)
				points[int64(ts)], _ = v[1].(string)
			}
			got.series[s.Metric["detected_level"]] = points
		}
		return got
	}
	newest := func(c chart) int64 {
		var last int64
		for _, points := range c.series {
			for ts := range points {
				last = max(last, ts)
			}
		}
		return last
	}

	a, readers := reps[0], reps[1:]
	start := settleFleet(t, reps)
	aEnd := time.Now()
	first := ask(a, aEnd)
	if first.stale || len(first.warnings) != 0 || len(first.series) != len(levels) {
		t.Fatalf("replica a: %+v, want the exact chart of %d levels", first, len(levels))
	}
	// The cut: a's window end (on the step grid, its read started after it)
	// minus -query-range-freshness, on the moved request's grid (same step).
	cut := aEnd.Truncate(step).Add(-10 * time.Minute).Unix()
	before := settleFleet(t, reps)
	// Move the window by at least one step: another response cache key.
	time.Sleep(time.Until(aEnd.Truncate(step).Add(step + time.Second)))

	fleetCompose(t, "--profile", "ddlast", "pause", "victorialogs-ddlast")
	paused := true
	unpause := func() {
		if paused {
			paused = false
			fleetCompose(t, "--profile", "ddlast", "unpause", "victorialogs-ddlast")
		}
	}
	t.Cleanup(unpause)

	partialBefore := map[string]float64{}
	for _, rep := range readers {
		partialBefore[rep.name] = scrapeMetrics(t, rep.addr).sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": "drilldown_chart", "outcome": "partial"})
	}
	moved := time.Now()
	for _, rep := range readers {
		got := ask(rep, moved)
		if !got.stale || len(got.warnings) != 1 || got.warnings[0] != "still loading, refresh to see more" {
			t.Fatalf("%s moved chart with VictoriaLogs paused: stale %v warnings %q, want the cut answer with Loki's warning", rep.name, got.stale, got.warnings)
		}
		if got.took > 5*time.Second {
			t.Errorf("%s answered the moved chart in %s, want about -drilldown-answer-budget (1s)", rep.name, got.took)
		}
		// Up to the cut the window's exact answer, after it a's points up
		// to a's end (-drilldown-chart-max-bytes keeps a's body): the
		// newest point is a's, nothing later.
		if last, want := newest(got), newest(first); last != want || want <= cut {
			t.Errorf("%s: newest point %d, want replica a's newest %d (after the cut %d)", rep.name, last, want, cut)
		}
		points := 0
		for level, series := range got.series {
			for ts, v := range series {
				points++
				if ref, ok := first.series[level][ts]; !ok || ref != v {
					t.Errorf("%s %s at %d: %q, replica a answered %q (present %v)", rep.name, level, ts, v, ref, ok)
				}
			}
		}
		if points == 0 {
			t.Fatalf("%s: empty cut answer", rep.name)
		}
		if d := scrapeMetrics(t, rep.addr).sum("loki_vl_proxy_internal_operation_total", map[string]string{"operation": "drilldown_chart", "outcome": "partial"}) - partialBefore[rep.name]; d != 1 {
			t.Errorf("%s counted %.0f partial chart answers, want 1", rep.name, d)
		}
	}
	after := scrapeAll(t, reps)
	for _, rep := range reps {
		if d := after[rep.name].minus(before[rep.name]); d.vlSelect != 0 {
			t.Errorf("%s counted %.0f VictoriaLogs answers while VictoriaLogs was paused", rep.name, d.vlSelect)
		}
	}
	pushed := after[a.name].wtPushes - start[a.name].wtPushes
	for _, rep := range readers {
		d := after[rep.name].minus(before[rep.name])
		fromPeer := d.peerHits + d.backupHits + d.tierL3Hits
		local := d.tierL1Hits + d.tierL2Hits
		t.Logf("%s: peer hits %.0f (l3 %.0f), local tier hits %.0f", rep.name, d.peerHits+d.backupHits, d.tierL3Hits, local)
		if fromPeer == 0 && (local == 0 || pushed == 0) {
			t.Errorf("%s: the chart's record and steps came neither through the peer tier (%.0f) nor from copies replica a pushed (%.0f local hits, %.0f pushes)", rep.name, fromPeer, local, pushed)
		}
	}

	unpause()
	for _, rep := range readers {
		deadline := time.Now().Add(90 * time.Second)
		for {
			got := ask(rep, moved)
			if !got.stale && len(got.warnings) == 0 && newest(got) > cut {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no exact chart of the moved window 90s after VictoriaLogs answered again: stale %v warnings %q newest %d", rep.name, got.stale, got.warnings, newest(got))
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
}
