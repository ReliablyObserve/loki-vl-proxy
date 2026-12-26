package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A different range avoids the response cache. The receiving peer has a
// complete state after the first timeout. A healthy owner still goes first.
// conformance: performance/patterns-owner-wait, peer-cache-patterns, loki_api_v1_patterns
func TestPatternsOwnerWait(t *testing.T) {
	raw, err := os.ReadFile("testdata/loki_patterns_info_hour.json")
	if err != nil {
		t.Fatal(err)
	}
	var oracle struct{ Body patternsResponse }
	if err := json.Unmarshal(raw, &oracle); err != nil || len(oracle.Body.Data) != 1 {
		t.Fatalf("invalid reference: %v", err)
	}
	want, err := json.Marshal(oracle.Body.Data)
	if err != nil {
		t.Fatal(err)
	}
	for _, rf := range []int{1, 2} {
		t.Run(fmt.Sprintf("RF%d", rf), func(t *testing.T) {
			const query = `{level="info"}`
			const peerBudget = 200 * time.Millisecond
			const coldBudget = 600 * time.Millisecond
			vl := &fakeStateVL{}
			end := time.Unix(1797343008, 0).UTC()
			now := end.Add(time.Minute)
			vl.add(stateLines("api/a", "info", "order %d shipped to berlin", end.Add(-40*time.Minute), 200)...)
			sp := newStatePeersWith(t, vl, &now, 3, func(cfg *cache.PeerConfig) {
				cfg.ReplicationFactor = rf
				cfg.Timeout = peerBudget
			})
			scope, ok := sp.proxies[0].patternScope(sp.proxies[0].labelTranslator, query, "1", "2", "")
			if !ok {
				t.Fatal("unsupported selector")
			}
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("X-Scope-OrgID", "0")
			peers := sp.proxies[0].peerCache.Replicas(sp.proxies[0].patternStateKey(req, scope))
			if len(peers) != rf {
				t.Fatalf("replicas %v", peers)
			}
			owner := slices.Index(sp.addrs, peers[0])
			asker := slices.IndexFunc(sp.addrs, func(addr string) bool { return !slices.Contains(peers, addr) })
			ap := sp.proxies[asker]
			ap.patternsOwnerForwardTimeout = coldBudget
			var sent atomic.Int64
			tr := ap.client.Transport
			ap.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if b := r.Header.Get(patternsForwardBudgetHeader); b != "" {
					ms, err := strconv.ParseInt(b, 10, 64)
					if err != nil {
						t.Error(err)
					}
					sent.Store(ms)
				}
				return tr.RoundTrip(r)
			})
			sp.slowForward[owner].Store(true)
			cold := sp.patternsVia(t, asker, "0", query, end.Add(-59*time.Minute), end)
			if cold != string(want) || sent.Load() != coldBudget.Milliseconds() {
				t.Fatalf("cold budget=%d answer=%s", sent.Load(), cold)
			}
			before := vl.received.Load()
			warm := sp.patternsVia(t, asker, "0", query, end.Add(-time.Hour), end)
			if warm != cold || sent.Load() != peerBudget.Milliseconds() || vl.received.Load() != before {
				t.Fatalf("warm budget=%d calls=%d answer=%s want=%s", sent.Load(), vl.received.Load()-before, warm, cold)
			}
			if n := internalOperationCount(ap, "patterns_fallback", "timeout"); n != 2 {
				t.Fatalf("fallback timeouts %v", n)
			}
			sp.slowForward[owner].Store(false)
			recovered := sp.patternsVia(t, asker, "0", query, end.Add(-61*time.Minute), end)
			if recovered != cold || internalOperationCount(ap, "patterns_owner", "forwarded") != 1 || sp.forwarded[owner].Load() != 3 {
				t.Fatalf("owner recovery %s forwards=%d", recovered, sp.forwarded[owner].Load())
			}
			for i := range sp.forwarded {
				if i != owner && sp.forwarded[i].Load() != 0 {
					t.Fatal("unexpected second forward")
				}
			}
		})
	}
}

// conformance: performance/patterns-owner-wait, peer-cache-patterns
func TestPatternsLocalCoverageRequiresCompleteState(t *testing.T) {
	now := stateNow
	p := newStateProxy(t, &fakeStateVL{}, &now, 1<<30)
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil)
	req.Header.Set("X-Scope-OrgID", "0")
	scope, ok := p.patternScope(p.labelTranslator, `{level="info"}`, "1", "2", "")
	if !ok {
		t.Fatal("scope")
	}
	scope.startNs = now.Add(-time.Hour).UnixNano()
	scope.endNs = now.Add(-time.Second).UnixNano()
	st := p.patternState
	if p.localPatternCoverage(req, scope) || len(st.tenants) != 0 {
		t.Fatal("probe created a missing tenant")
	}
	selector := scope.filter.String()
	tenant := st.tenant(p.patternStateTenantKey(req) + "\x00" + selector)
	s := &patternSelectorState{selector: selector, fromNs: scope.startNs, toNs: scope.endNs}
	tenant.selectors[selector] = s
	if p.localPatternCoverage(req, scope) {
		t.Fatal("last sample is incomplete")
	}
	s.toNs = now.UnixNano()
	if !p.localPatternCoverage(req, scope) {
		t.Fatal("complete range missed")
	}
	s.building = true
	if p.localPatternCoverage(req, scope) {
		t.Fatal("build in progress")
	}
	s.building = false
	tenant.mu.Lock()
	busy := p.localPatternCoverage(req, scope)
	tenant.mu.Unlock()
	if busy {
		t.Fatal("busy range")
	}
	req.Header.Set("X-Scope-OrgID", "other")
	if p.localPatternCoverage(req, scope) {
		t.Fatal("cross-tenant range")
	}
	req.Header.Set("X-Scope-OrgID", "0")
	scope.startNs--
	if p.localPatternCoverage(req, scope) {
		t.Fatal("missing first sample")
	}

	now = now.Add(30 * time.Minute)
	scope.startNs = now.Add(-lokiPatternRetention - 10*time.Minute).UnixNano()
	s.fromNs = scope.startNs
	p.patternsFullRange = false
	if p.localPatternCoverage(req, scope) {
		t.Fatal("outside rolling retention")
	}
	p.patternsFullRange = true
	if !p.localPatternCoverage(req, scope) {
		t.Fatal("covered retained hour missed")
	}
}

// conformance: performance/patterns-owner-wait
func TestPatternsOwnerRejectsLegacyAnswer(t *testing.T) {
	p := &Proxy{client: http.DefaultClient, peerAuthToken: "secret"}
	for _, version := range []string{"", "patterns:v6:", "patterns:v5-selector:", "patterns:v7:", "patterns:v6-selector:", p.patternsKeyPrefix()} {
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if version != "" {
				w.Header().Set(patternsVersionHeader, version)
			}
			_, _ = fmt.Fprint(w, `{"status":"success","data":[]}`)
		}))
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil)
		answer, err := p.forwardPatterns(req, strings.TrimPrefix(peer.URL, "http://"), time.Second)
		peer.Close()
		want := version == p.patternsKeyPrefix()
		if answer.answered != want || (err == nil) != want {
			t.Fatalf("version %q answered %v err %v", version, answer.answered, err)
		}
	}
}
