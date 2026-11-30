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

// TestFleet_DrilldownLastAnswerServesMovedWindowsOnPeers: the last answer of
// a Logs Drilldown view (quality/drilldown-answer-budget) answers the moved
// window on the other replicas while VictoriaLogs does not answer. It runs on
// a ring of its own (compose profile "ddlast") over a VictoriaLogs of its own,
// so pausing that VictoriaLogs touches no other test. Replica a
// lists a new app's labels for Drilldown's last 3h; with VictoriaLogs
// paused, replicas b and c get the same view moved to now (another response
// cache key) within the answer budget: a's answer, marked
// X-Proxy-Stale-Response, read from the fleet cache tiers (a peer read, or the
// copy a's write-through pushed to them), with no VictoriaLogs call answered
// anywhere in the fleet. Once VictoriaLogs answers again, the read each of
// them left running stores the exact answer: the next request gets it
// without the stale mark. No VictoriaLogs answer can be counted while it is
// paused, so the proof of "answered without VictoriaLogs" is the answer
// itself: marked stale, a's body, within the budget.
//
// conformance: quality/drilldown-answer-budget
func TestFleet_DrilldownLastAnswerServesMovedWindowsOnPeers(t *testing.T) {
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
	app := fmt.Sprintf("dd-last-answer-%d", rand.IntN(1_000_000_000))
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
		body  string
		stale bool
		took  time.Duration
	}
	// ask is a Logs Drilldown /labels request of the fixture's app for the 3h
	// ending at end.
	ask := func(rep replica, end time.Time) answer {
		t.Helper()
		params := fleetRange(end.Add(-3*time.Hour), end)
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
		return answer{body: string(raw), stale: resp.Header.Get("X-Proxy-Stale-Response") != "", took: time.Since(started)}
	}

	// a's window ends just before a 5-minute boundary and the moved one after
	// it, so the moved request has another response cache key; both end within
	// -drilldown-max-staleness (5m) of each other and of now.
	bucket := time.Now().Truncate(5 * time.Minute)
	if time.Since(bucket) > 3*time.Minute+30*time.Second {
		time.Sleep(time.Until(bucket.Add(5*time.Minute + time.Second)))
		bucket = bucket.Add(5 * time.Minute)
	}
	a, readers := reps[0], reps[1:]
	start := settleFleet(t, reps)
	first := ask(a, bucket.Add(-time.Second))
	if first.stale || !strings.Contains(first.body, `"zone"`) {
		t.Fatalf("replica a: %+v, want the exact listing", first)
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
		got := ask(rep, moved)
		if !got.stale || got.body != first.body {
			t.Fatalf("%s moved window with VictoriaLogs paused: %+v, want replica a's answer marked stale", rep.name, got)
		}
		if got.took > 5*time.Second {
			t.Errorf("%s answered the moved window in %s, want about -drilldown-answer-budget (1s)", rep.name, got.took)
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
			got := ask(rep, moved)
			if !got.stale && strings.Contains(got.body, `"zone"`) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no exact answer of the moved window 90s after VictoriaLogs answered again: %+v", rep.name, got)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
}
