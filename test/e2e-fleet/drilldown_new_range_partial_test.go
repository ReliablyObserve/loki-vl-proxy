//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestFleet_DrilldownShorterRangeServesANewRangeOnPeers: the last answer of a
// Logs Drilldown view at a shorter time range answers a longer range on the
// other replicas while VictoriaLogs does not answer
// (drilldown/new-range-partial-answer). On the ddlast ring, replica a lists a
// new app's labels for Drilldown's last 15m; with VictoriaLogs paused,
// replicas b and c get the same view over the last 3h (a length no replica
// answered) within the answer budget: a's 15m answer with Loki's warnings
// field "still loading, refresh to see more", marked X-Proxy-Stale-Response,
// read from the fleet cache tiers, with no VictoriaLogs answer counted
// anywhere. Once VictoriaLogs answers again, the read each of them left
// running stores the exact 3h answer: the next request has no warning.
//
// conformance: drilldown/new-range-partial-answer, quality/drilldown-answer-budget

func TestFleet_DrilldownShorterRangeServesANewRangeOnPeers(t *testing.T) {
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
	app := fmt.Sprintf("dd-new-range-%d", rand.IntN(1_000_000_000))
	now := time.Now()
	var rows strings.Builder
	for ts := now.Add(-200 * time.Minute); ts.Before(now); ts = ts.Add(time.Minute) {
		for i := range 3 {
			row, _ := json.Marshal(map[string]string{
				"_time": ts.Add(time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano),
				"_msg":  "drilldown last answer", "app": app, "env": "prod", "zone": fmt.Sprintf("z%d", i),
			})
			rows.Write(row)
			rows.WriteByte('\n')
		}
	}
	resp, err := http.Post(vlURL+"/insert/jsonline?_stream_fields=app,env,zone", "application/stream+json", strings.NewReader(rows.String()))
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
	// Wait on VictoriaLogs itself, so no proxy caches an incomplete listing.
	deadline := time.Now().Add(60 * time.Second)
	for {
		q := url.Values{"query": {`app:="` + app + `"`}, "start": {now.Add(-190 * time.Minute).UTC().Format(time.RFC3339)}, "end": {now.UTC().Format(time.RFC3339)}}
		req, _ := http.NewRequest(http.MethodGet, vlURL+"/select/logsql/stream_field_names?"+q.Encode(), nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.Contains(string(raw), `"zone"`) && strings.Contains(string(raw), `"app"`) && strings.Contains(string(raw), `"env"`) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs does not list the fixture of %s", app)
		}
		time.Sleep(250 * time.Millisecond)
	}

	type answer struct {
		body     string // the listed names
		warnings []string
		stale    bool
		took     time.Duration
	}
	// ask is a Logs Drilldown /labels request of the fixture's app for the
	// span ending at end.
	ask := func(rep replica, end time.Time, span time.Duration) answer {
		t.Helper()
		params := fleetRange(end.Add(-span), end)
		params.Set("query", `{app="`+app+`"}`)
		req, _ := http.NewRequest(http.MethodGet, rep.addr+"/loki/api/v1/labels?"+params.Encode(), nil)
		req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
		started := time.Now()
		resp, err := fleetHTTP.Do(req)
		if err != nil {
			t.Fatalf("%s labels: %v", rep.name, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s labels: %d %.400s", rep.name, resp.StatusCode, raw)
		}
		var parsed struct {
			Data     []string `json:"data"`
			Warnings []string `json:"warnings"`
		}
		_ = json.Unmarshal(raw, &parsed)
		return answer{body: strings.Join(parsed.Data, ","), warnings: parsed.Warnings, stale: resp.Header.Get("X-Proxy-Stale-Response") != "", took: time.Since(started)}
	}

	a, readers := reps[0], reps[1:]
	start := settleFleet(t, reps)
	first := ask(a, time.Now(), 15*time.Minute)
	if first.stale || len(first.warnings) != 0 || !strings.Contains(first.body, "zone") {
		t.Fatalf("replica a 15m: %+v, want the exact listing", first)
	}
	before := settleFleet(t, reps)

	fleetCompose(t, "--profile", "ddlast", "pause", "victorialogs-ddlast")
	paused := true
	unpause := func() {
		if paused {
			paused = false
			fleetCompose(t, "--profile", "ddlast", "unpause", "victorialogs-ddlast")
		}
	}
	t.Cleanup(unpause)

	moved := time.Now()
	for _, rep := range readers {
		got := ask(rep, moved, 3*time.Hour)
		if !got.stale || got.body != first.body || len(got.warnings) != 1 || got.warnings[0] != "still loading, refresh to see more" {
			t.Fatalf("%s 3h with VictoriaLogs paused: %+v, want replica a's 15m answer marked stale with the partial warning", rep.name, got)
		}
		if got.took > 5*time.Second {
			t.Errorf("%s answered the 3h range in %s, want about -drilldown-answer-budget (1s)", rep.name, got.took)
		}
	}
	// VictoriaLogs answered nothing while paused: the answers above are the
	// proof (marked stale, a's body, within the budget); no replica counts a
	// VictoriaLogs answer in that time either.
	after := scrapeAll(t, reps)
	for _, rep := range reps {
		d := after[rep.name].minus(before[rep.name])
		if d.vlSelect != 0 {
			t.Errorf("%s counted %.0f VictoriaLogs answers while VictoriaLogs was paused", rep.name, d.vlSelect)
		}
	}
	pushed := after[a.name].wtPushes - start[a.name].wtPushes // replica a's write-through pushes since its first answer
	for _, rep := range readers {
		d := after[rep.name].minus(before[rep.name])
		fromPeer := d.peerHits + d.backupHits + d.tierL3Hits
		local := d.tierL1Hits + d.tierL2Hits
		t.Logf("%s: peer hits %.0f (l3 %.0f), local tier hits %.0f", rep.name, d.peerHits+d.backupHits, d.tierL3Hits, local)
		if fromPeer == 0 && (local == 0 || pushed == 0) {
			t.Errorf("%s: the last answer came neither through the peer tier (%.0f) nor from a copy replica a pushed (%.0f local hits, %.0f pushes)", rep.name, fromPeer, local, pushed)
		}
	}

	unpause()
	for _, rep := range readers {
		deadline := time.Now().Add(90 * time.Second)
		for {
			got := ask(rep, moved, 3*time.Hour)
			if !got.stale && len(got.warnings) == 0 && strings.Contains(got.body, "zone") {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no exact 3h answer 90s after VictoriaLogs answered again: %+v", rep.name, got)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
}
