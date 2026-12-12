//go:build e2e

package e2e_fleet

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestFleet_SingleFlightAcrossReplicas: the HA copies of one alert rule evaluation reach the three replicas at the
// same instant, and VictoriaLogs answers one call for the fleet (the replicas' upstream counters on the data routes,
// summed, so the call an owner made for a peer is in it); every replica answers Loki's data. Then the edges, each on a fresh cold key: a repeat
// makes no call; a range ratio rule costs the fleet the calls of one replica alone; with the key's owner stopped,
// paused, or restarting during the burst, the other replicas answer from their own calls; with every replica's
// memory and disk lost, the answers are rebuilt from VictoriaLogs and equal Loki's.
//
// Every phase logs, per replica, the answer time, the VictoriaLogs calls of the request (X-Loki-VL-Backend-Calls, when
// the proxies run with -debug-vl-calls-header), the fleet flight roles and fallbacks, peer cache hits, and the CPU
// and resident memory change; the phases go to FLEET_SINGLE_FLIGHT_REPORT (JSON) when set. With
// FLEET_SINGLE_FLIGHT_BASE=1 (a build without the fleet flight) the phases are measured and not asserted, so the
// same run measures the base. The fleet's VictoriaLogs calls are the replicas' own upstream counters on the data routes,
// summed (sfFleetCalls).
//
// conformance: peer-cache-fleet-single-flight
func TestFleet_SingleFlightAcrossReplicas(t *testing.T) {
	base := os.Getenv("FLEET_SINGLE_FLIGHT_BASE") != ""
	fx := ingestFleetFixture(t)
	waitLokiFixture(t, fx)
	var report []sfPhase
	defer func() {
		if path := os.Getenv("FLEET_SINGLE_FLIGHT_REPORT"); path != "" {
			data, _ := json.MarshalIndent(report, "", "  ")
			_ = os.WriteFile(path, data, 0o644)
		}
	}()
	instant := func(at time.Time) string {
		return "/loki/api/v1/query?" + url.Values{
			"query": {fmt.Sprintf(`sum by (app) (count_over_time({fleet_probe=%q}[10m]))`, fx.probe)},
			"time":  {strconv.FormatInt(at.Unix(), 10)},
		}.Encode()
	}
	at := func(minutes int) time.Time { return fx.start.Add(time.Duration(minutes) * time.Minute) }
	all := []int{0, 1, 2}

	t.Run("burst", func(t *testing.T) {
		ph := sfBurst(t, "burst", instant(at(240)), all)
		report = append(report, ph)
		sfEqualAnswers(t, ph)
		sfEqualLoki(t, ph, instant(at(240)))
		if !base && ph.VLCalls != 1 {
			t.Fatalf("VictoriaLogs answered %v stats_query calls for the burst, want 1", ph.VLCalls)
		}
	})
	t.Run("repeat", func(t *testing.T) {
		ph := sfBurst(t, "repeat", instant(at(240)), all)
		report = append(report, ph)
		sfEqualAnswers(t, ph)
		if !base && ph.VLCalls != 0 {
			t.Fatalf("a repeat made %v VictoriaLogs calls, want 0", ph.VLCalls)
		}
		for _, r := range ph.Replicas {
			if r.RequestVLCalls != "" && r.RequestVLCalls != "0" {
				t.Fatalf("%s: X-Loki-VL-Backend-Calls %q on a repeat", r.Replica, r.RequestVLCalls)
			}
		}
	})
	t.Run("range_ratio_rule", func(t *testing.T) {
		ratio := func(from, to int) string {
			return "/loki/api/v1/query_range?" + url.Values{
				"query": {fmt.Sprintf(`sum(rate({fleet_probe=%q} |= "POST" [5m])) / sum(rate({fleet_probe=%q}[5m]))`, fx.probe, fx.probe)},
				"start": {strconv.FormatInt(at(from).Unix(), 10)}, "end": {strconv.FormatInt(at(to).Unix(), 10)}, "step": {"60"},
			}.Encode()
		}
		alone := sfBurst(t, "range_ratio_rule_one_replica", ratio(60, 180), []int{0})
		ph := sfBurst(t, "range_ratio_rule", ratio(200, 320), all)
		report = append(report, alone, ph)
		sfEqualAnswers(t, ph)
		if !base && ph.VLRangeCalls > alone.VLRangeCalls {
			t.Fatalf("the fleet made %v stats_query_range calls for a range ratio rule, one replica alone makes %v", ph.VLRangeCalls, alone.VLRangeCalls)
		}
	})
	t.Run("owner_down", func(t *testing.T) {
		target := instant(at(300))
		owner := sfOwner(t, base, target)
		fleetCompose(t, "stop", fleetServices[owner])
		defer func() {
			fleetCompose(t, "start", fleetServices[owner])
			waitProxyReady(t, proxyAddrs[owner])
		}()
		others := sfOthers(owner)
		ph := sfBurst(t, "owner_down", target, others)
		report = append(report, ph)
		sfEqualAnswers(t, ph)
		sfEqualLoki(t, ph, target)
		if !base && ph.VLCalls > float64(len(others)) {
			t.Fatalf("with the owner down the fleet made %v calls, want at most one per live replica", ph.VLCalls)
		}
		for _, r := range ph.Replicas {
			if r.Millis > 5000 {
				t.Fatalf("%s took %v ms with the owner down", r.Replica, r.Millis)
			}
		}
	})
	t.Run("owner_paused", func(t *testing.T) {
		target := instant(at(330))
		owner := sfOwner(t, base, target)
		container := envOr("FLEET_NAME_PREFIX", "fleet") + "-" + fleetServices[owner]
		sfDocker(t, "pause", container)
		defer sfDocker(t, "unpause", container)
		ph := sfBurst(t, "owner_paused", target, sfOthers(owner))
		report = append(report, ph)
		sfEqualAnswers(t, ph)
		sfEqualLoki(t, ph, target)
		for _, r := range ph.Replicas {
			// The owner timeout (200 ms by default) plus a cold local answer, with a generous margin for a shared CI host.
			if r.Millis > 5000 {
				t.Fatalf("%s took %v ms with the owner paused", r.Replica, r.Millis)
			}
		}
	})
	t.Run("owner_restarts_during_the_burst", func(t *testing.T) {
		target := instant(at(360))
		owner := sfOwner(t, base, target)
		restarted := make(chan struct{})
		go func() {
			defer close(restarted)
			_ = exec.Command("docker", "compose", "restart", fleetServices[owner]).Run()
		}()
		time.Sleep(200 * time.Millisecond) // the restart is under way
		ph := sfBurst(t, "owner_restarts_during_the_burst", target, sfOthers(owner))
		<-restarted
		waitProxyReady(t, proxyAddrs[owner])
		report = append(report, ph)
		sfEqualAnswers(t, ph)
		sfEqualLoki(t, ph, target)
	})
	t.Run("all_peers_lost", func(t *testing.T) {
		recreateWithoutDisk(t, 0, 1, 2)
		ph := sfBurst(t, "all_peers_lost", instant(at(240)), all)
		report = append(report, ph)
		sfEqualAnswers(t, ph)
		sfEqualLoki(t, ph, instant(at(240)))
		if !base && ph.VLCalls != 1 {
			t.Fatalf("after every replica lost its caches the burst made %v calls, want 1", ph.VLCalls)
		}
	})
	for _, ph := range report {
		t.Logf("%-34s fleet VictoriaLogs stats_query calls %v, stats_query_range %v, data route calls %v", ph.Name, ph.VLCalls, ph.VLRangeCalls, ph.VLAllCalls)
		for _, r := range ph.Replicas {
			t.Logf("  %-8s %3d %7.1f ms  calls=%-2s roles=%v fallbacks=%v peer_hits=%v cpu=%.3fs rss=%+.1f MiB",
				r.Replica, r.Status, r.Millis, r.RequestVLCalls, r.Roles, r.Fallbacks, r.PeerHits, r.CPUSeconds, r.RSSMiB)
		}
	}
}

// sfPhase is one phase's measurements.
type sfPhase struct {
	Name       string  `json:"name"`
	Target     string  `json:"-"`
	VLCalls    float64 `json:"vl_stats_query_calls"` // summed over the replicas' upstream counters
	VLAllCalls float64 `json:"vl_data_calls"`
	// VLRangeCalls is the stats_query_range calls: a range rule's own reads, apart from raw reads other work may make.
	VLRangeCalls float64     `json:"vl_stats_query_range_calls"`
	Replicas     []sfReplica `json:"replicas"`
}

// sfReplica is one replica's answer and the change of its counters over the phase.
type sfReplica struct {
	Replica        string             `json:"replica"`
	Status         int                `json:"status"`
	Millis         float64            `json:"ms"`
	RequestVLCalls string             `json:"request_vl_calls,omitempty"`
	Roles          map[string]float64 `json:"roles,omitempty"`
	Fallbacks      map[string]float64 `json:"fallbacks,omitempty"`
	PeerHits       float64            `json:"peer_hits"`
	CPUSeconds     float64            `json:"cpu_seconds"`
	RSSMiB         float64            `json:"rss_mib_change"`
	Body           string             `json:"-"`
}

// sfBurst sends target to the replicas at the same instant and measures the phase.
func sfBurst(t *testing.T, name, target string, replicas []int) sfPhase {
	t.Helper()
	fleetBefore := sfFleetCalls()
	before := make([]promScrape, len(replicas))
	for k, i := range replicas {
		before[k] = scrapeMetrics(t, proxyAddrs[i])
	}
	ph := sfPhase{Name: name, Target: target, Replicas: make([]sfReplica, len(replicas))}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for k, i := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			began := time.Now()
			resp, err := fleetHTTP.Get(proxyAddrs[i] + target)
			r := sfReplica{Replica: fleetServices[i]}
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				r.Status, r.Body, r.RequestVLCalls = resp.StatusCode, string(body), resp.Header.Get("X-Loki-VL-Backend-Calls")
			}
			r.Millis = float64(time.Since(began).Microseconds()) / 1000
			ph.Replicas[k] = r
		}()
	}
	close(start)
	wg.Wait()
	fleetAfter := sfFleetCalls()
	for i := range proxyAddrs {
		// A replica that was down or restarted in the phase counts from zero again: never a negative count.
		ph.VLCalls += max(fleetAfter[i].stats-fleetBefore[i].stats, 0)
		ph.VLRangeCalls += max(fleetAfter[i].statsRange-fleetBefore[i].statsRange, 0)
		ph.VLAllCalls += max(fleetAfter[i].data-fleetBefore[i].data, 0)
	}
	for k, i := range replicas {
		after := scrapeMetrics(t, proxyAddrs[i])
		r := &ph.Replicas[k]
		r.Roles, r.Fallbacks = map[string]float64{}, map[string]float64{}
		for _, role := range []string{"leader", "joiner_remote", "joiner_local"} {
			if d := sfDelta(before[k], after, "loki_vl_proxy_fleet_flight_requests_total", "role", role); d != 0 {
				r.Roles[role] = d
			}
		}
		for _, reason := range []string{"owner_down", "owner_timeout", "owner_busy", "owner_lost", "unshared", "key_mismatch", "too_large"} {
			if d := sfDelta(before[k], after, "loki_vl_proxy_fleet_flight_fallbacks_total", "reason", reason); d != 0 {
				r.Fallbacks[reason] = d
			}
		}
		r.PeerHits = after.sum("loki_vl_proxy_peer_cache_hits_total", nil) - before[k].sum("loki_vl_proxy_peer_cache_hits_total", nil)
		r.CPUSeconds = after.sum("loki_vl_proxy_process_cpu_seconds_total", nil) - before[k].sum("loki_vl_proxy_process_cpu_seconds_total", nil)
		r.RSSMiB = (after.sum("loki_vl_proxy_process_resident_memory_bytes", nil) - before[k].sum("loki_vl_proxy_process_resident_memory_bytes", nil)) / (1 << 20)
	}
	return ph
}

func sfDelta(before, after promScrape, name, label, value string) float64 {
	want := map[string]string{label: value}
	return after.sum(name, want) - before.sum(name, want)
}

// sfCalls is one replica's VictoriaLogs calls on the data routes a query makes.
type sfCalls struct{ stats, statsRange, data float64 }

// sfFleetCalls is every replica's count of the VictoriaLogs calls it made on the data routes (query, stats_query,
// stats_query_range), from its own upstream counter; the replicas' background reads (stream field and label inventory
// refreshes) use other routes. Summed over the replicas it counts the call an owner made for a peer's request, which
// no client request's X-Loki-VL-Backend-Calls counts. A replica that does not answer (stopped, paused) counts 0.
func sfFleetCalls() []sfCalls {
	out := make([]sfCalls, len(proxyAddrs))
	for i, addr := range proxyAddrs {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		m, err := scrapeMetricsCtx(ctx, addr)
		cancel()
		if err != nil {
			continue
		}
		routes := vlRouteCounts(m)
		out[i].stats = routes["/select/logsql/stats_query"]
		out[i].statsRange = routes["/select/logsql/stats_query_range"]
		out[i].data = routes["/select/logsql/query"] + routes["/select/logsql/stats_query"] + routes["/select/logsql/stats_query_range"]
	}
	return out
}

// sfEqualAnswers checks every replica answered 200 with the same series. The order of an instant vector's series is
// compared apart: it is logged when it differs (the base answers so too), not failed.
func sfEqualAnswers(t *testing.T, ph sfPhase) {
	t.Helper()
	var first, firstRaw string
	for k, r := range ph.Replicas {
		if r.Status != http.StatusOK {
			t.Fatalf("%s %s: %d %.400s", ph.Name, r.Replica, r.Status, r.Body)
		}
		raw, err := canonicalJSONErr(r.Replica, []byte(r.Body))
		if err != nil {
			t.Fatal(err)
		}
		data := sfResult(raw)
		if k == 0 {
			first, firstRaw = data, raw
			continue
		}
		if data != first {
			t.Fatalf("%s: %s answered\n %s\n%s answered\n %s", ph.Name, r.Replica, raw, ph.Replicas[0].Replica, firstRaw)
		}
		if raw != firstRaw {
			t.Logf("%s: %s and %s answered the same series in another order", ph.Name, r.Replica, ph.Replicas[0].Replica)
		}
	}
}

// sfEqualLoki checks the replicas' data equals Loki's answer to the same request.
func sfEqualLoki(t *testing.T, ph sfPhase, target string) {
	t.Helper()
	loki, err := canonicalJSONErr("loki", fleetGet(t, fleetLokiURL, target))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := canonicalJSONErr(ph.Replicas[0].Replica, []byte(ph.Replicas[0].Body))
	if sfResult(got) != sfResult(loki) {
		t.Fatalf("%s: the fleet answered\n %s\nLoki answered\n %s", ph.Name, got, loki)
	}
}

// sfResult is the result of a canonical answer, its series sorted.
func sfResult(canonical string) string {
	var v struct {
		Data struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	_ = json.Unmarshal([]byte(canonical), &v)
	out := make([]string, 0, len(v.Data.Result))
	for _, r := range v.Data.Result {
		out = append(out, string(r))
	}
	slices.Sort(out)
	return strings.Join(out, "\n")
}

// sfOwner finds the replica that owns target's key: the one whose leader count rises when another replica asks for
// it (proxy-a when proxy-b's request is answered without a peer). The fleet's caches are flushed afterwards, so the
// key is cold again. Without the fleet flight (base) it is proxy-a.
func sfOwner(t *testing.T, base bool, target string) int {
	t.Helper()
	if base {
		return 0
	}
	before := make([]float64, len(proxyAddrs))
	for i, addr := range proxyAddrs {
		before[i] = scrapeMetrics(t, addr).sum("loki_vl_proxy_fleet_flight_requests_total", map[string]string{"role": "leader"})
	}
	_ = fleetGet(t, proxyAddrs[1], target)
	owner := 1
	for i, addr := range proxyAddrs {
		if scrapeMetrics(t, addr).sum("loki_vl_proxy_fleet_flight_requests_total", map[string]string{"role": "leader"}) > before[i] {
			owner = i
		}
	}
	// The probe's answer is pushed to the key's peer replicas asynchronously (write-through): flush once the pushes
	// had time to land, so none of them refills a replica after the flush.
	sfFlushFleet(t)
	time.Sleep(2 * time.Second)
	sfFlushFleet(t)
	return owner
}

// sfFlushFleet purges every replica's caches (memory, disk and the peers', /admin/cache/flush?peers=1).
func sfFlushFleet(t *testing.T) {
	t.Helper()
	for _, addr := range proxyAddrs {
		req, _ := http.NewRequest(http.MethodPost, addr+"/admin/cache/flush", nil)
		req.Header.Set("Authorization", "Bearer e2e-test-token")
		req.Header.Set("X-Admin-Token", "e2e-test-token")
		resp, err := fleetHTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("cache flush on %s: %d", addr, resp.StatusCode)
		}
	}
}

func sfOthers(owner int) []int {
	var out []int
	for i := range proxyAddrs {
		if i != owner {
			out = append(out, i)
		}
	}
	return out
}

func sfDocker(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}
