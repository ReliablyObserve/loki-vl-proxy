package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// outcomeCounts reads loki_vl_proxy_request_outcomes_total of p for one direction: endpoint and outcome to count.
func outcomeCounts(t *testing.T, p *Proxy, direction string) map[string]int {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := map[string]int{}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "loki_vl_proxy_request_outcomes_total{") || !strings.Contains(line, `direction="`+direction+`"`) {
			continue
		}
		_, endpoint, _ := strings.Cut(line, `endpoint="`)
		endpoint, _, _ = strings.Cut(endpoint, `"`)
		_, outcome, _ := strings.Cut(line, `outcome="`)
		outcome, _, _ = strings.Cut(outcome, `"`)
		n, _ := strconv.Atoi(line[strings.LastIndexByte(line, ' ')+1:])
		out[endpoint+" "+outcome] += n
	}
	return out
}

// RequestOutcome maps a status, and whose cancellation a 499 was, to the fixed outcome set.
//
// conformance: observability-metrics-histograms-and-labels
func TestRequestOutcomeClasses(t *testing.T) {
	for _, tc := range []struct {
		status int
		proxy  bool
		want   string
	}{
		{200, false, metrics.RequestOutcomeSuccess},
		{204, true, metrics.RequestOutcomeSuccess},
		{400, false, metrics.RequestOutcomeClientError},
		{429, true, metrics.RequestOutcomeClientError},
		{499, false, metrics.RequestOutcomeClientCanceled},
		{499, true, metrics.RequestOutcomeProxyCanceled},
		{500, false, metrics.RequestOutcomeServerError},
		{504, true, metrics.RequestOutcomeServerError},
	} {
		if got := metrics.RequestOutcome(tc.status, tc.proxy); got != tc.want {
			t.Errorf("RequestOutcome(%d, %v) = %s, want %s", tc.status, tc.proxy, got, tc.want)
		}
	}
}

// A cancellation of a request's work is the client's when the request's clients went away before it was answered
// (seen while the handler runs, or after it answered the 499); a cancellation while they wait, after an answer they
// got, or of work of no client request is the proxy's. A flight's leader is cancelled for its clients only when every
// request of the flight went away.
//
// conformance: observability-metrics-histograms-and-labels
func TestProxyCanceledTellsWhoseCancellation(t *testing.T) {
	requestCtx := func(root context.Context) (context.Context, *requestTelemetry) {
		rt := newRequestTelemetry()
		rt.cancelRoot = root
		return context.WithValue(root, requestTelemetryKey, rt), rt
	}
	if !proxyCanceled(context.Background()) {
		t.Fatal("work of no client request is the proxy's")
	}
	if !proxyCanceled(context.WithValue(context.Background(), requestTelemetryKey, newRequestTelemetry())) {
		t.Fatal("a request with no client context is the proxy's")
	}

	client, leave := context.WithCancel(context.Background())
	ctx, rt := requestCtx(client)
	call, stop := context.WithCancel(ctx)
	stop() // the proxy stops one call while the client waits
	if !proxyCanceled(call) {
		t.Fatal("a call the proxy cancelled while its client waits counts as the client's")
	}
	leave()
	if proxyCanceled(call) {
		t.Fatal("a call of a request whose client went away counts as the proxy's")
	}
	rt.handlerDone, rt.clientGone = true, true
	if proxyCanceled(call) {
		t.Fatal("a call cancelled because the client left, seen after the handler answered the 499, counts as the proxy's")
	}
	rt.clientGone = false
	if !proxyCanceled(call) {
		t.Fatal("work cancelled after the request was answered to its client counts as the client's")
	}

	deadline, cancelDeadline := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancelDeadline()
	<-deadline.Done()
	ctx, _ = requestCtx(deadline)
	if !proxyCanceled(ctx) {
		t.Fatal("a request out of time is no client's cancellation")
	}

	// A flight: the leader's client leaves while another request still waits on the flight's shared context.
	leaderClient, leaderLeaves := context.WithCancel(context.Background())
	leaderCtx, leader := requestCtx(leaderClient)
	shared := mw.NewSharedContext(leaderCtx, true)
	defer shared.Close()
	shared.Join() // a follower
	leader.cancelRoot = shared.Context()
	leaderLeaves()
	shared.Leave()
	call, stop = context.WithCancel(context.WithValue(shared.Context(), requestTelemetryKey, leader))
	stop()
	if !proxyCanceled(call) {
		t.Fatal("the leader's client left, yet a follower waits: a cancelled call is the proxy's")
	}
	shared.Leave() // the follower leaves too
	if proxyCanceled(context.WithValue(shared.Context(), requestTelemetryKey, leader)) {
		t.Fatal("every request of the flight went away: the cancellation is the clients'")
	}
}

// hangingVL is a VictoriaLogs that holds every query call until its caller goes away.
func hangingVL(t *testing.T, started chan<- struct{}) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read the body first: the server notices a caller that went away only once it is consumed.
		_, _ = io.Copy(io.Discard, r.Body)
		if !strings.HasPrefix(r.URL.Path, "/select/") {
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case started <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// The request outcomes through the shipped chain: a client that goes away while VictoriaLogs runs is one
// client_canceled client request and client_canceled calls; a call the proxy stops while its client waits is a
// proxy_canceled call, not an error, and no client request.
//
// conformance: observability-metrics-histograms-and-labels
func TestRequestOutcomesTellClientFromProxyCancellation(t *testing.T) {
	started := make(chan struct{}, 1)
	srv := hangingVL(t, started)
	c := cache.New(time.Minute, 100)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	p.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	h := shippedChain(mux)

	// The client goes away while VictoriaLogs runs.
	ctx, leave := context.WithCancel(context.Background())
	end := time.Now().Truncate(time.Minute)
	v := url.Values{"query": {`sum(count_over_time({app="api"}[5m]))`}, "time": {strconv.FormatInt(end.Unix(), 10)}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+v.Encode(), nil).WithContext(ctx)
	req.Header.Set("X-Scope-OrgID", "0")
	done := make(chan *httptest.ResponseRecorder)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		done <- rec
	}()
	<-started
	leave()
	if rec := <-done; rec.Code != 499 {
		t.Fatalf("client cancel: %d %s", rec.Code, rec.Body.String())
	}
	down, up := outcomeCounts(t, p, "downstream"), outcomeCounts(t, p, "upstream")
	if down["query client_canceled"] != 1 || len(down) != 1 {
		t.Fatalf("downstream outcomes %v, want one client_canceled query", down)
	}
	if up["select_logsql_stats_query client_canceled"] < 1 || up["select_logsql_stats_query proxy_canceled"] != 0 {
		t.Fatalf("upstream outcomes %v, want the call cancelled by its client", up)
	}

	// The proxy stops a call while its client waits (a sibling read of a request that already failed, the slower of
	// two raced reads): the call's own context ends, the client's does not.
	rt := newRequestTelemetry()
	rt.cancelRoot = context.Background()
	reqCtx := context.WithValue(context.Background(), requestTelemetryKey, rt)
	reqCtx = context.WithValue(reqCtx, requestRouteMetaKey, requestRouteMeta{endpoint: "query_range", route: "/loki/api/v1/query_range"})
	callCtx, stop := context.WithCancel(reqCtx)
	go func() {
		<-started
		stop()
	}()
	if resp, err := p.vlGet(callCtx, "/select/logsql/query", url.Values{"query": {"*"}}); err == nil {
		_ = resp.Body.Close()
		t.Fatal("a stopped call answered")
	}
	up = outcomeCounts(t, p, "upstream")
	if up["select_logsql_query proxy_canceled"] != 1 || up["select_logsql_query client_canceled"] != 0 {
		t.Fatalf("upstream outcomes %v, want one proxy_canceled raw read", up)
	}
	if down = outcomeCounts(t, p, "downstream"); len(down) != 1 {
		t.Fatalf("a call the proxy made is no client request: downstream %v", down)
	}
}
