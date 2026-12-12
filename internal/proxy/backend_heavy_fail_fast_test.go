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

// A heavy call whose request has less time left than -backend-heavy-query-queue-wait, with every slot busy, is
// answered Loki's queue-full 429 at once instead of waiting to be cancelled: the client reads Loki's text, the log's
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
	if !ok || typed.Status() != http.StatusTooManyRequests || typed.Kind() != lokierr.KindQueueFull {
		t.Fatalf("fail fast answer = %v, want Loki's queue-full 429", err)
	}
	if flag, _, ok := typed.Limit(); !ok || flag != heavyQueryLimitFlag {
		t.Fatalf("limit flag = %q, want %s", flag, heavyQueryLimitFlag)
	}
	cause, _ := asType[*heavyQueryQueueFullError](err)
	if msg := cause.Error(); cause == nil || !strings.Contains(msg, "so it did not wait") || !strings.Contains(msg, "-backend-heavy-query-queue-wait=1s") {
		t.Fatalf("upstream_error does not say why it did not wait: %q", msg)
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

// The fail fast answer is the queue-full answer a client gets after the whole queue wait, byte for byte (status,
// headers, body; the body is held to Loki's by the error writer goldens): only its time differs. Over the real
// query_range handler, with the one heavy slot held by another query.
//
// conformance: limits/heavy-query-queue-fail-fast, limits/heavy-query-queue-429
func TestHeavyQueryAdmission_FailFastAnswerMatchesTheQueueFullAnswer(t *testing.T) {
	t.Run("client deadline", func(t *testing.T) { failFastAnswerMatches(t, false) })
	t.Run("tenant query_timeout", func(t *testing.T) { failFastAnswerMatches(t, true) })
}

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
	p := failFastProxy(t, backend.URL, queueWait, map[string]map[string]any{"7": {"query_timeout": "150ms"}})
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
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

	ask := func(timeout time.Duration) (*httptest.ResponseRecorder, time.Duration) {
		r := httptest.NewRequest(http.MethodGet, target("queued"), nil)
		if timeout > 0 && tenantTimeout {
			r.Header.Set("X-Scope-OrgID", "7")
		} else if timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		w := httptest.NewRecorder()
		started := time.Now()
		mux.ServeHTTP(w, r)
		return w, time.Since(started)
	}
	fast, fastTook := ask(150 * time.Millisecond)
	full, fullTook := ask(0)
	if fast.Code != http.StatusTooManyRequests || full.Code != http.StatusTooManyRequests {
		t.Fatalf("statuses %d and %d, want 429 both; bodies %s / %s", fast.Code, full.Code, fast.Body, full.Body)
	}
	if fast.Body.String() != full.Body.String() || fast.Header().Get("Content-Type") != full.Header().Get("Content-Type") {
		t.Fatalf("fail fast answer differs from the queue-full answer:\n%s %s\n%s %s", fast.Header().Get("Content-Type"), fast.Body, full.Header().Get("Content-Type"), full.Body)
	}
	if got := lokiErrorText(t, fast); got != lokiTooManyOutstandingRequests {
		t.Fatalf("429 text = %q, want Loki's %q", got, lokiTooManyOutstandingRequests)
	}
	if fastTook > queueWait/2 || fullTook < queueWait {
		t.Fatalf("fail fast took %s and the full wait %s; want under %s and at least %s", fastTook, fullTook, queueWait/2, queueWait)
	}
	if got := statsCalls.Load(); got != 1 {
		t.Fatalf("rejected queries reached VictoriaLogs: %d stats calls", got)
	}
	if n := internalOperationCount(p, "backend_heavy_query_admission", "rejected_client_deadline"); n != 1 {
		t.Fatalf("rejected_client_deadline = %v, want 1", n)
	}
}

// Every error writer answers the fail fast rejection as it answers the queue-full one after the full wait (the
// recorded answers of TestErrorWriterAnswersAreUnchanged): the client cannot tell them apart, only the log can.
//
// conformance: limits/heavy-query-queue-fail-fast
func TestHeavyQueueFailFastAnswersAsTheQueueFull(t *testing.T) {
	answers := errorWriterAnswers(t)
	compared := 0
	for key, fast := range answers {
		writer, ok := strings.CutSuffix(key, "/heavy queue fail fast")
		if !ok {
			continue
		}
		full, ok := answers[writer+"/heavy queue full"]
		if !ok {
			t.Fatalf("%s has no queue-full answer", writer)
		}
		if fast != full {
			t.Errorf("%s: fail fast %+v, queue full %+v", writer, fast, full)
		}
		compared++
	}
	if compared < 5 {
		t.Fatalf("compared %d writers, want every error writer", compared)
	}
}
