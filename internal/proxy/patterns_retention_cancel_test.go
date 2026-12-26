package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

// The requested hour already has too many lines to train either kind of
// state. The owner must send its count to the peer even when the retention
// count stalls. The two reads start in either order.
//
// conformance: performance/patterns-owner-wait, peer-cache-patterns, loki_api_v1_patterns
func TestPatternsRangeOverBothCapsCancelsRetention(t *testing.T) {
	p, fb := retryTestProxy(t, Config{CBFailThreshold: 1})
	p.patternState = newPatternStateStoreFor(1<<30, DefaultPatternsStateStreamIdle, 200)
	p.patternState.now = func() time.Time { return stateNow }
	p.patternsExactMaxLines = 50
	p.patternsTrainHorizon = lokiPatternRetention
	p.peerAuthToken = "peer-secret"
	start := strconv.FormatInt(stateNow.Add(-time.Hour).UnixNano(), 10)
	end := strconv.FormatInt(stateNow.UnixNano(), 10)
	retention := strconv.FormatInt(stateNow.Add(-lokiPatternRetention).UnixNano(), 10)
	started := make(chan struct{})
	stopped := make(chan struct{})
	fb.step = func(n int, r *http.Request) (*http.Response, error) {
		if n > 2 {
			t.Errorf("unexpected read %d", n)
			return statusAnswer(r, 500, ""), nil
		}
		switch r.FormValue("start") {
		case retention:
			close(started)
			<-r.Context().Done()
			close(stopped)
			return nil, r.Context().Err()
		case start:
			select {
			case <-started:
				return statusAnswer(r, 200, `{"c":"201"}`), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		default:
			t.Errorf("unexpected range %v", r.Form)
			return statusAnswer(r, 500, ""), nil
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/loki/api/v1/patterns", nil)
	req.Header.Set("X-Peer-Token", p.peerAuthToken)
	req.Header.Set(patternsForwardedHeader, "1")
	req.Header.Set(patternsForwardBudgetHeader, "30000")
	_, answered, _, reply := p.patternsFromLines(req, `{level="info"}`, start, end, "", 100)
	if ctx.Err() != nil || answered || !reply.set || reply.lines != 201 || fb.count() != 2 {
		t.Fatalf("parent=%v answered=%v reply=%+v calls=%d", ctx.Err(), answered, reply, fb.count())
	}
	select {
	case <-stopped:
	default:
		t.Fatal("returned before the retention count stopped")
	}
	if got := internalOperationCount(p, "patterns_state", "over_cap"); got != 1 {
		t.Fatalf("over_cap = %v, want 1", got)
	}
	if got := internalOperationCount(p, "backend_call_abandoned", "select_logsql_query"); got != 1 {
		t.Fatalf("abandoned query count = %v, want 1", got)
	}
	if state := p.breaker.State(); state != "closed" {
		t.Fatalf("stopping an unneeded count changed the breaker to %s", state)
	}
}

// A range right at either cap can still train a state.
//
// conformance: performance/patterns-owner-wait, peer-cache-patterns, loki_api_v1_patterns
func TestPatternsRangeAtBuildCapStillTrains(t *testing.T) {
	for _, tc := range []struct {
		name              string
		exact, background int
	}{
		{"synchronous", 200, 0},
		{"background", 50, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vl := &fakeStateVL{}
			vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
			now := stateNow
			p := newStateProxy(t, vl, &now, 1<<30)
			p.patternState.maxBuildLines = tc.background
			p.patternsFullRange = true // a background build is that of a range charted whole
			defer p.patternState.close(context.Background())
			start := strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)
			end := strconv.FormatInt(now.UnixNano(), 10)
			scope, ok := p.patternScope(p.labelTranslator, `{app="api"}`, start, end, "")
			if !ok {
				t.Fatal("invalid pattern scope")
			}
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			entries, _, lines, answered, _ := p.patternsFromState(req, scope, tc.exact, 100)
			if lines != 200 || answered != (tc.exact == 200) {
				t.Fatalf("lines=%d answered=%v", lines, answered)
			}
			if answered && len(entries) == 0 {
				t.Fatal("the synchronous build produced no patterns")
			}
			if !answered && internalOperationCount(p, "patterns_state", "build_started") != 1 {
				t.Fatal("the background build did not start")
			}
		})
	}
}

// A second row invalidates the apparent over-cap count in the first one.
// Only the retention count can decide whether to build in this case.
//
// conformance: performance/patterns-owner-wait, peer-cache-patterns, loki_api_v1_patterns
func TestPatternsInvalidRangeCountCannotRuleOutState(t *testing.T) {
	p, fb := retryTestProxy(t, Config{})
	p.patternState = newPatternStateStoreFor(1<<30, DefaultPatternsStateStreamIdle, 200)
	p.patternState.now = func() time.Time { return stateNow }
	start := strconv.FormatInt(stateNow.Add(-time.Hour).UnixNano(), 10)
	end := strconv.FormatInt(stateNow.UnixNano(), 10)
	scope, ok := p.patternScope(p.labelTranslator, `{level="info"}`, start, end, "")
	if !ok {
		t.Fatal("invalid pattern scope")
	}
	fb.step = func(n int, r *http.Request) (*http.Response, error) {
		if r.FormValue("start") == start {
			return statusAnswer(r, 200, `{"c":"201"}
{"c":"0"}`), nil
		}
		if n == 3 {
			return statusAnswer(r, 200, ""), nil // no lines to train
		}
		return statusAnswer(r, 200, `{"c":"0"}`), nil
	}
	_, _, lines, answered, _ := p.patternsFromState(httptest.NewRequest(http.MethodGet, "/", nil), scope, 50, 100)
	if !answered || lines != -1 || fb.count() != 3 {
		t.Fatalf("answered=%v lines=%d calls=%d, want trained state and unknown range count", answered, lines, fb.count())
	}
}
