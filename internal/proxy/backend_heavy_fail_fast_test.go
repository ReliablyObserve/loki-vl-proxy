package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

func failFastProxy(t *testing.T, backendURL string, queueWait time.Duration, tenants ...map[string]map[string]any) *Proxy {
	t.Helper()
	cfg := Config{
		BackendURL:                       backendURL,
		Cache:                            cache.New(time.Millisecond, 10),
		LogLevel:                         "error",
		BackendMaxConcurrentHeavyQueries: 1,
		BackendHeavyQueryQueueWait:       queueWait,
	}
	if len(tenants) > 0 {
		cfg.TenantLimits = tenants[0]
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// clientDeadlineContext is a request context whose client gave it d.
func clientDeadlineContext(d time.Duration) (context.Context, context.CancelFunc) {
	rt := newRequestTelemetry()
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), requestTelemetryKey, rt), d)
	rt.noteClientDeadline(ctx)
	return ctx, cancel
}

func heavyStatsParams() url.Values {
	now := time.Now()
	return url.Values{"query": {"* | stats count()"}, "start": {strconv.FormatInt(now.Add(-24*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}, "step": {"60s"}}
}

// A heavy call whose client has less time left than -backend-heavy-query-queue-wait, with every slot busy, is
// answered at once with the answer it got when the wait ran into its deadline (Loki's timeout, 504): the log's
// upstream_error says the request did not wait and why, and the admission counts rejected_client_deadline. A free
// slot still admits such a request, and a request with more time left than the queue wait queues as before.
//
// conformance: limits/heavy-query-queue-fail-fast, backend-admission-and-heavy-query-queueing
func TestHeavyQueryAdmission_ShortDeadlineFailsFast(t *testing.T) {
	p := failFastProxy(t, "http://unused", time.Second)
	hold, _ := p.heavyQueryLimiter.acquire(context.Background(), "")

	ctx, cancel := clientDeadlineContext(300 * time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := p.admitBackendRequest(ctx, "/select/logsql/stats_query_range", heavyStatsParams())
	if took := time.Since(started); took > 100*time.Millisecond {
		t.Fatalf("a request with 300 ms left waited %s for a slot, want an answer at once", took)
	}
	typed, ok := lokierr.As(err)
	if !ok || typed.Status() != http.StatusGatewayTimeout || typed.Kind() != lokierr.KindDeadline || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fail fast answer = %v, want Loki's timeout (504), read as the deadline", err)
	}
	if isHeavyQueryQueueFull(err) {
		t.Fatal("a fail fast answer must not read as a full queue (the request is not marked rejected)")
	}
	cause, _ := asType[*heavyClientDeadlineError](err)
	if cause == nil || !strings.Contains(cause.Error(), "so it did not wait") || !strings.Contains(cause.Error(), "-backend-max-concurrent-heavy-queries=1") || !strings.Contains(cause.Error(), "-backend-heavy-query-queue-wait=1s") {
		t.Fatalf("upstream_error does not say why it did not wait: %v", cause)
	}
	if n := internalOperationCount(p, "backend_heavy_query_admission", "rejected_client_deadline"); n != 1 {
		t.Fatalf("rejected_client_deadline = %v, want 1", n)
	}
	if n := internalOperationCount(p, "backend_heavy_query_admission", "rejected"); n != 0 {
		t.Fatalf("rejected = %v, want 0", n)
	}

	// A deadline the proxy set for part of the work (here inside a client deadline of 5 s) keeps its wait, and so
	// does a call with no client deadline: neither fails fast, both are cancelled by their own context as before.
	outer, cancelOuter := clientDeadlineContext(5 * time.Second)
	defer cancelOuter()
	inner, cancelInner := context.WithTimeout(outer, 150*time.Millisecond)
	defer cancelInner()
	started = time.Now()
	_, err = p.admitBackendRequest(inner, "/select/logsql/stats_query_range", heavyStatsParams())
	if waited := time.Since(started); waited < 140*time.Millisecond || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a proxy-set deadline: waited %s, err %v; want its wait and its own deadline", waited, err)
	}
	if n := internalOperationCount(p, "backend_heavy_query_admission", "rejected_client_deadline"); n != 1 {
		t.Fatalf("rejected_client_deadline after a proxy-set deadline = %v, want still 1", n)
	}

	hold()
	free, cancelFree := clientDeadlineContext(300 * time.Millisecond)
	defer cancelFree()
	a, err := p.admitBackendRequest(free, "/select/logsql/stats_query_range", heavyStatsParams())
	if err != nil {
		t.Fatalf("a free slot must admit a request with little time left: %v", err)
	}
	a.Release()

	q := failFastProxy(t, "http://unused", 150*time.Millisecond)
	holdQ, _ := q.heavyQueryLimiter.acquire(context.Background(), "")
	defer holdQ()
	long, cancelLong := clientDeadlineContext(5 * time.Second)
	defer cancelLong()
	started = time.Now()
	_, err = q.admitBackendRequest(long, "/select/logsql/stats_query_range", heavyStatsParams())
	if waited := time.Since(started); waited < 140*time.Millisecond {
		t.Fatalf("a request with more time left than the queue wait waited only %s", waited)
	}
	if full, ok := asType[*heavyQueryQueueFullError](err); !ok || full.failedFast {
		t.Fatalf("a full wait answer = %v, want the queue-full answer after the wait", err)
	}
	if n := internalOperationCount(q, "backend_heavy_query_admission", "rejected"); n != 1 {
		t.Fatalf("rejected = %v, want 1", n)
	}
}

// The fail fast answer is, byte for byte, the answer the same request got when its wait ran into its deadline (main
// at eab761ba1 answered 504 with Loki's timeout text after the client's 150 ms): only its time differs. Over the real
// query_range handler, with the one heavy slot held by another query, for a client deadline and for the tenant's
// query_timeout. The reference is a request whose deadline ends inside its VictoriaLogs call; a request with no
// deadline still waits the whole queue wait and gets the queue-full 429.
//
// conformance: limits/heavy-query-queue-fail-fast, limits/heavy-query-queue-429
func TestHeavyQueryAdmission_FailFastAnswerMatchesTheDeadlineAnswer(t *testing.T) {
	t.Run("client deadline", func(t *testing.T) { failFastAnswerMatches(t, false) })
	t.Run("tenant query_timeout", func(t *testing.T) { failFastAnswerMatches(t, true) })
}

// mainDeadlineAnswer is what main (eab761ba1) answered the fail fast request after its 150 ms ran out in the queue.
const mainDeadlineAnswer = "request timed out, decrease the duration of the request or add more label matchers (prefer exact match over regex match) to reduce the amount of data processed"

// failFastAnswerMatches gives the fail fast request 150 ms, by its own context or by the tenant's query_timeout.
func failFastAnswerMatches(t *testing.T, tenantTimeout bool) {
	unblock := make(chan struct{})
	var statsCalls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/stats_query_range" {
			statsCalls.Add(1)
			select {
			case <-unblock:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	}))
	defer backend.Close()
	queueWait := 400 * time.Millisecond
	// The tenant "7" has Loki's query_timeout of 150 ms; the holder and the full wait use the default tenant.
	tenants := map[string]map[string]any{"7": {"query_timeout": "150ms"}}
	p := failFastProxy(t, backend.URL, queueWait, tenants)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	// ref has no other query: its deadline ends inside the VictoriaLogs call, as the queued request's did on main.
	ref := failFastProxy(t, backend.URL, queueWait, tenants)
	refMux := http.NewServeMux()
	ref.RegisterRoutes(refMux)
	end := time.Now().Truncate(time.Hour)
	target := func(app string) string {
		return "/loki/api/v1/query_range?" + url.Values{
			"query": {`sum by (level) (count_over_time({app="` + app + `"}[1h]))`},
			"start": {strconv.FormatInt(end.Add(-24*time.Hour).UnixNano(), 10)},
			"end":   {strconv.FormatInt(end.UnixNano(), 10)},
			"step":  {"3600"},
		}.Encode()
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, target("holder"), nil))
	}()
	defer func() { close(unblock); wg.Wait() }()
	for deadline := time.Now().Add(2 * time.Second); statsCalls.Load() == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the holder never reached VictoriaLogs")
		}
		time.Sleep(2 * time.Millisecond)
	}

	ask := func(h http.Handler, app string, short bool) (*httptest.ResponseRecorder, time.Duration) {
		r := httptest.NewRequest(http.MethodGet, target(app), nil)
		if short && tenantTimeout {
			r.Header.Set("X-Scope-OrgID", "7")
		} else if short {
			ctx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
			defer cancel()
			r = r.WithContext(ctx)
		}
		w := httptest.NewRecorder()
		started := time.Now()
		h.ServeHTTP(w, r)
		return w, time.Since(started)
	}
	fast, fastTook := ask(mux, "queued", true)
	want, _ := ask(refMux, "stalled", true)
	full, fullTook := ask(mux, "waiting", false)
	if fast.Code != http.StatusGatewayTimeout || fast.Body.String() != mainDeadlineAnswer || fast.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Fatalf("fail fast answer %d %q %q, want main's 504 with Loki's timeout text", fast.Code, fast.Header().Get("Content-Type"), fast.Body)
	}
	if fast.Code != want.Code || fast.Body.String() != want.Body.String() || fast.Header().Get("Content-Type") != want.Header().Get("Content-Type") {
		t.Fatalf("fail fast answer differs from a deadline answer:\n%d %s\n%d %s", fast.Code, fast.Body, want.Code, want.Body)
	}
	if fastTook > 100*time.Millisecond {
		t.Fatalf("fail fast took %s, want under 100 ms of the client's 150 ms", fastTook)
	}
	if full.Code != http.StatusTooManyRequests || lokiErrorText(t, full) != lokiTooManyOutstandingRequests || fullTook < queueWait {
		t.Fatalf("a request with no deadline: %d %q after %s, want the queue-full 429 after %s", full.Code, full.Body, fullTook, queueWait)
	}
	if n := internalOperationCount(p, "backend_heavy_query_admission", "rejected_client_deadline"); n != 1 {
		t.Fatalf("rejected_client_deadline = %v, want 1", n)
	}
}

// Every error writer answers the fail fast rejection as it answers a call that ran into its deadline (the recorded
// answers of TestErrorWriterAnswersAreUnchanged): the client cannot tell them apart, only the log can.
//
// conformance: limits/heavy-query-queue-fail-fast
func TestHeavyQueueFailFastAnswersAsTheDeadline(t *testing.T) {
	answers := errorWriterAnswers(t)
	compared := 0
	for key, fast := range answers {
		writer, ok := strings.CutSuffix(key, "/heavy queue fail fast")
		if !ok {
			continue
		}
		deadline, ok := answers[writer+"/wrapped deadline"]
		if !ok {
			t.Fatalf("%s has no deadline answer", writer)
		}
		if fast != deadline {
			t.Errorf("%s: fail fast %+v, deadline %+v", writer, fast, deadline)
		}
		compared++
	}
	if compared < 5 {
		t.Fatalf("compared %d writers, want every error writer", compared)
	}
}
