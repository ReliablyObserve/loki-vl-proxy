package querycorpus_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The legacy and planner handlers can both return 200 on this grid, with different series.
// Warm one peer, then ask its replica. The planner must match Loki even when the legacy
// peer answered first. Peers using the same mode should still reuse the cached answer.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-alike-keys-route-open, loki_api_v1_query_range
func TestBareRootAlikeKeysPeerIsolation(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	answers := readMetricAnswersFrom(t, alikeKeysAnswersPath)
	q := fmt.Sprintf(alikeKeysShapes[0], "first_over_time")
	rec := answers[q]
	if rec == nil {
		t.Fatalf("no recording for %s", q)
	}
	plan, err := planOfText(q)
	if err != nil {
		t.Fatal(err)
	}
	for _, mr := range metricRequests(q, firstRangeOf(plan.Root)) {
		if mr.kind != "step>range" {
			continue
		}
		for _, tc := range []struct {
			name string
			off  [2]bool
		}{
			{"off-to-on", [2]bool{true, false}},
			{"on-to-off", [2]bool{false, true}},
			{"on-to-on", [2]bool{false, false}},
		} {
			for _, flight := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/flight=%t", tc.name, flight), func(t *testing.T) {
					checkAlikeKeysPeers(t, rec, mr, tc.off, flight)
				})
			}
		}
		return
	}
	t.Fatal("missing step>range grid")
}

func checkAlikeKeysPeers(t *testing.T, rec *metricRecord, mr metricRequest, off [2]bool, flight bool) {
	t.Helper()
	prof := diffProfiles()[0]
	front := &metricFront{version: prof.version, answers: rec.VL[prof.version]}
	backend := httptest.NewServer(front)
	t.Cleanup(backend.Close)
	var nodes [2]*httptest.Server
	var handlers [2]http.ServeMux
	var addrs [2]string
	var peers [2]*cache.PeerCache
	for i := range nodes {
		nodes[i] = httptest.NewUnstartedServer(&handlers[i])
		addrs[i] = nodes[i].Listener.Addr().String()
		t.Cleanup(nodes[i].Close)
	}
	for i, srv := range nodes {
		pc := cache.NewPeerCache(cache.PeerConfig{
			SelfAddr: addrs[i], DiscoveryType: "static", StaticPeers: strings.Join(addrs[:], ","),
			AuthToken: "test-peer", WriteThrough: true, ReplicationFactor: 2, Timeout: time.Second,
		})
		peers[i] = pc
		t.Cleanup(pc.Close)
		c := cache.New(time.Minute, 1000)
		t.Cleanup(c.Close)
		c.SetL3(pc)
		compat := cache.New(30*time.Second, 1000)
		t.Cleanup(compat.Close)
		p, err := proxy.New(proxy.Config{
			FleetFlight: proxy.FleetFlightConfig{Disabled: !flight}, DisableQueryPlanLowering: off[i],
			CompatCache: compat, QueryRangeHistoryCacheTTL: 24 * time.Hour,
			BackendURL: backend.URL, Cache: c, PeerCache: pc, PeerAuthToken: "test-peer",
			DisableLabelsCacheWarm: true, LogLevel: "error", LabelStyle: prof.style, MetadataFieldMode: prof.mode,
			EmitStructuredMetadata: true, MaxStatsQuerySeries: 500, BackendFeatureProbesDisabled: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
			t.Fatal(err)
		}
		p.RegisterRoutes(&handlers[i])
		srv.Start()
	}
	for i := range handlers {
		checkAlikeKeysPeerReply(t, &handlers[i], front, mr, rec.Loki[mr.kind], off[i], i == 1 && off[0] == off[1])
		waitAlikeKeysReplication(t, peers)
	}
}

func checkAlikeKeysPeerReply(t *testing.T, handler http.Handler, front *metricFront, mr metricRequest, loki metricLokiAnswer, off, wantReuse bool) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+mr.form.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	front.mu.Lock()
	sent, missing := answerRequests(front.sent), answerRequests(front.missing)
	front.sent = nil
	front.mu.Unlock()
	if len(missing) > 0 {
		t.Fatalf("missing VL recording %s", missing[0])
	}
	if w.Code != http.StatusOK {
		t.Fatalf("lowering off=%t: status %d: %.200s", off, w.Code, w.Body.String())
	}
	if !off {
		run := metricHandlerRun{status: w.Code, body: w.Body.String(), sent: sent}
		if diff := compareMetric(loki, run); len(diff.classes) > 0 {
			t.Errorf("planner peer differs from Loki: %v", diff.classes)
		}
	}
	if (len(sent) == 0) != wantReuse {
		t.Errorf("lowering off=%t sent %d VL requests, want reuse=%t", off, len(sent), wantReuse)
	}
}

func waitAlikeKeysReplication(t *testing.T, peers [2]*cache.PeerCache) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, pc := range peers {
		for pc.PushesPending() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("replication stalled")
			}
			time.Sleep(time.Millisecond)
		}
	}
}
