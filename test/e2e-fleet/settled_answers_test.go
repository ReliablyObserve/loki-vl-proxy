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

// TestFleet_SettledAnswersReachPeersWithTheirTTL: an answer kept for a
// settled TTL (-cache-answer-settled-ttl-<class>, behaviour
// cache-answer-settled-ttl) reaches the other replica through the peer tier
// with that TTL. It runs on a ring of its own (compose profile "settled": two
// replicas, write-through on, settled TTLs of 1h for index stats and volume)
// over the shared VictoriaLogs. Replica a answers the index stats of a window
// that ended two hours ago (settled: past -max-stats-cache-freshness, 10m),
// asking VictoriaLogs. 15 seconds later, past the 10s near-now TTL of the
// class, replica b answers the same request with no VictoriaLogs call and the
// same bytes, from the index stats read cache entry replica a wrote, which
// reaches b through the peer tier (the Loki answer cache of index stats is
// local to each replica, so b counts the request as miss_settled). A
// near-now window asked the same way is a miss on replica b that asks
// VictoriaLogs: the near-now TTL ran out, so only the settled TTL can keep
// the first answer.
//
// conformance: cache-answer-settled-ttl
func TestFleet_SettledAnswersReachPeersWithTheirTTL(t *testing.T) {
	reps := []replica{
		{name: "proxy-settled-a", addr: envOr("FLEET_PROXY_SETTLED_A_URL", "http://localhost:3125")},
		{name: "proxy-settled-b", addr: envOr("FLEET_PROXY_SETTLED_B_URL", "http://localhost:3126")},
	}
	services := []string{reps[0].name, reps[1].name}
	fleetCompose(t, append([]string{"--profile", "settled", "up", "-d", "--no-build", "--wait", "--wait-timeout", "120"}, services...)...)
	t.Cleanup(func() {
		fleetCompose(t, append([]string{"--profile", "settled", "rm", "--stop", "--force", "--volumes"}, services...)...)
	})

	app := fmt.Sprintf("settled-answers-%d", rand.IntN(1_000_000_000))
	s0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	var rows strings.Builder
	for i := range 60 { // a line a minute for an hour
		row, _ := json.Marshal(map[string]string{
			"_time": s0.Add(time.Duration(i)*time.Minute + time.Second).UTC().Format(time.RFC3339Nano),
			"_msg":  "settled answer", "app": app,
		})
		rows.Write(row)
		rows.WriteByte('\n')
	}
	resp, err := http.Post(fleetVLURL+"/insert/jsonline?_stream_fields=app", "application/stream+json", strings.NewReader(rows.String()))
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.Fatalf("ingest: %d", resp.StatusCode)
	}
	if resp, err := http.Post(fleetVLURL+"/internal/force_flush", "text/plain", nil); err == nil {
		resp.Body.Close()
	}
	// Wait on VictoriaLogs itself, so no replica caches an incomplete answer.
	from, to := s0, s0.Add(time.Hour)
	deadline := time.Now().Add(60 * time.Second)
	for {
		q := url.Values{"query": {`app:="` + app + `" | count() n`}, "start": {from.UTC().Format(time.RFC3339)}, "end": {to.UTC().Format(time.RFC3339)}}
		if resp, err := http.Get(fleetVLURL + "/select/logsql/query?" + q.Encode()); err == nil {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.Contains(string(raw), `"n":"60"`) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs holds no complete fixture for %s", app)
		}
		time.Sleep(500 * time.Millisecond)
	}

	type answer struct {
		calls  int
		result string
		body   string
	}
	get := func(addr string, from, to time.Time) answer {
		t.Helper()
		params := url.Values{"query": {`{app="` + app + `"}`}, "start": {strconv.FormatInt(from.UnixNano(), 10)}, "end": {strconv.FormatInt(to.UnixNano(), 10)}}
		resp, err := http.Get(addr + "/loki/api/v1/index/stats?" + params.Encode())
		if err != nil {
			t.Fatalf("%s: %v", addr, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %d %s", addr, resp.StatusCode, body)
		}
		calls, err := strconv.Atoi(resp.Header.Get("X-Loki-VL-Backend-Calls"))
		if err != nil {
			t.Fatalf("%s: no X-Loki-VL-Backend-Calls header", addr)
		}
		return answer{calls: calls, result: resp.Header.Get("X-Loki-VL-Cache-Result"), body: string(body)}
	}
	settledMisses := func(addr string) float64 {
		return metricValueOrZero(t, addr, `loki_vl_proxy_cache_settled_answers_total{endpoint="index_stats",result="miss_settled"}`)
	}
	// waitPushes waits until replica a's write-through pushes stop changing
	// for half a second: the answer and the tenant's epoch reach their owners.
	waitPushes := func() {
		last, stable := metricValueOrZero(t, reps[0].addr, "loki_vl_proxy_peer_cache_write_through_pushes_total"), time.Now()
		for wait := time.Now().Add(10 * time.Second); time.Now().Before(wait) && time.Since(stable) < 500*time.Millisecond; time.Sleep(100 * time.Millisecond) {
			if now := metricValueOrZero(t, reps[0].addr, "loki_vl_proxy_peer_cache_write_through_pushes_total"); now != last {
				last, stable = now, time.Now()
			}
		}
	}

	first := get(reps[0].addr, from, to)
	if first.calls == 0 || first.result != "miss" || !strings.Contains(first.body, `"entries":60`) {
		t.Fatalf("replica a, settled window: %+v, want a miss that asks VictoriaLogs and counts 60 entries", first)
	}
	nearNowFrom, nearNowTo := time.Now().Add(-30*time.Minute), time.Now()
	if a := get(reps[0].addr, nearNowFrom, nearNowTo); a.calls == 0 {
		t.Fatalf("replica a, near-now window: %+v, want a VictoriaLogs call", a)
	}
	waitPushes()
	// Past the 10s near-now TTL of index stats: only a settled TTL keeps an
	// answer now.
	time.Sleep(15 * time.Second)

	settledBefore := settledMisses(reps[1].addr)
	got := get(reps[1].addr, from, to)
	if got.calls != 0 || got.body != first.body {
		t.Fatalf("replica b, settled window after the near-now TTL: %+v, want 0 VictoriaLogs calls and replica a's bytes %q", got, first.body)
	}
	if after := settledMisses(reps[1].addr); after <= settledBefore {
		t.Fatalf("replica b did not treat the request as settled (miss_settled %v -> %v)", settledBefore, after)
	}
	if b := get(reps[1].addr, nearNowFrom, nearNowTo); b.calls == 0 {
		t.Fatalf("replica b, near-now window after its TTL: %+v, want a miss that asks VictoriaLogs", b)
	}
}
