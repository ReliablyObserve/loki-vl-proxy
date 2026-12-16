package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// conformance: performance/patterns-probe-timeout, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternProbeTimeout(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "backend timeout", http.StatusGatewayTimeout)
	}))
	defer server.Close()
	p := newPatternCountsProxy(t, server.URL, 0)
	p.patternsExactMaxLines = 100
	run := func(tenant, end, step string) (int, string) {
		q := url.Values{"query": {`{app="api"}`}, "start": {"1793988900"}, "end": {end}, "step": {step}}
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+q.Encode(), nil)
		r.Header.Set("X-Scope-OrgID", tenant)
		w := httptest.NewRecorder()
		p.handlePatterns(w, r)
		return w.Code, w.Body.String()
	}
	code, body := run("a", "1793990100", "60")

	if code != http.StatusGatewayTimeout || body != lokierr.Deadline(nil).Error() || calls.Load() != 1 {
		t.Fatalf("timeout returned %d after %d calls", code, calls.Load())
	}
	for _, step := range []string{"60", "120"} {
		if c, b := run("a", "1793990100", step); c != code || b != body || calls.Load() != 1 {
			t.Fatalf("repeat %d %q after %d calls", c, b, calls.Load())
		}
	}
	run("b", "1793990100", "60")
	run("a", "1793990200", "60")
	if calls.Load() != 3 {
		t.Fatalf("distinct scopes made %d calls", calls.Load())
	}
}

// conformance: performance/patterns-probe-timeout, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternProbeTimeoutRetention(t *testing.T) {
	p, fb := retryTestProxy(t, Config{})
	p.patternState = newPatternStateStoreFor(1<<30, DefaultPatternsStateStreamIdle, 200)
	p.patternState.now = func() time.Time { return stateNow }
	p.patternsExactMaxLines = 50
	start := strconv.FormatInt(stateNow.Add(-time.Hour).UnixNano(), 10)
	end := strconv.FormatInt(stateNow.UnixNano(), 10)
	started := make(chan struct{})
	fb.step = func(n int, r *http.Request) (*http.Response, error) {
		if n > 2 {
			t.Errorf("unexpected read %d", n)
			return statusAnswer(r, 500, ""), nil
		}
		if r.FormValue("start") == start {
			select {
			case <-started:
				return statusAnswer(r, 504, "timeout"), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		close(started)
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/loki/api/v1/patterns", nil)
	for range 2 {
		_, answered, _, reply := p.patternsFromLines(req, `{level="info"}`, start, end, "", 100)
		if ctx.Err() != nil || answered || !patternProbeDeadline(reply.timeout) || fb.count() != 2 {
			t.Fatalf("answered %v, timeout %v, reads %d, context %v", answered, reply.timeout, fb.count(), ctx.Err())
		}
	}
}

// conformance: performance/patterns-probe-timeout, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternProbeTimeoutHold(t *testing.T) {
	var h patternProbeHolds
	a, b := patternProbeKey{1, 2}, patternProbeKey{1, 3}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h.remember(ctx, a)
	if h.held(a, time.Now()) {
		t.Fatal("canceled caller suppressed another request")
	}
	h.remember(t.Context(), a)
	if !h.held(a, time.Now()) || h.held(b, time.Now()) || h.held(a, time.Now().Add(patternProbeBackoff)) {
		t.Fatal("incorrect isolation or expiry")
	}
	h.remember(t.Context(), b)
	if h.held(a, time.Now()) || !h.held(b, time.Now()) {
		t.Fatal("slot collision returned a different hold")
	}
}

// conformance: performance/patterns-probe-timeout, performance/patterns-owner-wait, peer-cache-patterns, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternProbeTimeoutOwner(t *testing.T) {
	vl := &fakeStateVL{countStatus: http.StatusGatewayTimeout}
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	const query = `{app="api"}`
	owner, replica, asker := sp.roles(t, query)
	q := url.Values{"query": {query}, "start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
	var initial int32
	for i, peer := range []int{asker, replica, owner} {
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		w := httptest.NewRecorder()
		sp.proxies[peer].handlePatterns(w, req)
		body, err := io.ReadAll(w.Body)
		if err != nil || w.Code != 504 || string(body) != lokierr.Deadline(nil).Error() || w.Header().Get(patternsNoStateHeader) != "" {
			t.Fatalf("peer %d: %d %q %v", peer, w.Code, body, err)
		}
		if i == 0 {
			initial = vl.received.Load()
			if initial < 1 || initial > 2 || sp.forwarded[owner].Load() != 1 {
				t.Fatalf("forwarded %d, reads %d", sp.forwarded[owner].Load(), initial)
			}
		}
		if vl.received.Load() != initial {
			t.Fatalf("peer %d repeated the read", peer)
		}
	}
}

// conformance: performance/patterns-probe-timeout, drilldown/patterns-full-range-counts, semantics/error-layer-silent-success, loki_api_v1_patterns
func TestPatternProbeTimeoutTransport(t *testing.T) {
	p, fb := retryTestProxy(t, Config{PatternsExactMaxLines: 100, PatternsCounts: true})
	fb.step = func(n int, r *http.Request) (*http.Response, error) {
		if n == 1 {
			return nil, context.DeadlineExceeded
		}
		return statusAnswer(r, http.StatusOK, `{"c":"0"}`), nil
	}
	run := func(selector string, status, calls int) {
		t.Helper()
		params := url.Values{"query": {selector}, "start": {"1793988900"}, "end": {"1793990100"}}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+params.Encode(), nil)
		w := httptest.NewRecorder()
		p.handlePatterns(w, req)
		if w.Code != status || fb.count() != calls {
			t.Fatalf("selector %s returned %d after %d calls, want %d after %d", selector, w.Code, fb.count(), status, calls)
		}
		if status == http.StatusGatewayTimeout && w.Body.String() != lokierr.Deadline(nil).Error() {
			t.Fatalf("unexpected timeout body %q", w.Body.String())
		}
	}
	run(`{level="info"}`, http.StatusGatewayTimeout, 1)
	run(`{level="info"}`, http.StatusGatewayTimeout, 1)
	run(`{level="error"}`, http.StatusOK, 2)
}
