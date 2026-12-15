package proxy

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"
)

// slowLogRequest serves one client request with the given status through the request logger of p, from a client
// with an address and a user agent (fields only the request line carries).
func slowLogRequest(p *Proxy, status int) {
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query="+url.QueryEscape(`count_over_time({app="api"}[1m])`), nil)
	req.RemoteAddr = "192.0.2.7:51000"
	req.Header.Set("User-Agent", "Grafana/12.0.0")
	h := slowLogHandler(p)
	p.requestLogger("query_range", "/loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		h(httptest.NewRecorder(), r)
		w.WriteHeader(status)
	}).ServeHTTP(httptest.NewRecorder(), req)
}

// compactProxy is slowLogProxy with -log-compact.
func compactProxy(t *testing.T, delay time.Duration) (*Proxy, *bytes.Buffer) {
	t.Helper()
	p, buf := slowLogProxy(t, delay)
	p.logCompact = true
	return p, buf
}

func logKeys(line map[string]any) []string {
	keys := make([]string, 0, len(line))
	for k := range line {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// A slow request that succeeds writes one line, its slow line, and that line holds every field its request line
// would have held: nothing is lost by not writing the INFO request line beside it. A request under the threshold
// keeps its request line.
//
// conformance: observability-slow-query-log
func TestCompactSlowRequestWritesOneLineWithEveryRequestField(t *testing.T) {
	// The request line the same request writes when it is not slow.
	fast, fastBuf := compactProxy(t, 0)
	fast.slowQueryThreshold, fast.slowUpstreamThreshold = time.Hour, time.Hour
	slowLogRequest(fast, http.StatusOK)
	reqLines := slowLogLines(t, fastBuf, "request")
	if len(reqLines) != 1 || len(slowLogLines(t, fastBuf, "slow_request")) != 0 {
		t.Fatalf("a request under the threshold: request %d, slow_request %d\n%s", len(reqLines), len(slowLogLines(t, fastBuf, "slow_request")), fastBuf)
	}

	p, buf := compactProxy(t, 40*time.Millisecond)
	slowLogRequest(p, http.StatusOK)
	if n := len(slowLogLines(t, buf, "request")); n != 0 {
		t.Fatalf("a slow request wrote %d request lines beside its slow line\n%s", n, buf)
	}
	slow := slowLogLines(t, buf, "slow_request")
	if len(slow) != 1 {
		t.Fatalf("slow_request lines: %d\n%s", len(slow), buf)
	}
	line := slow[0]
	for _, key := range logKeys(reqLines[0]) {
		if _, ok := line[key]; !ok {
			t.Errorf("the slow line lacks the request line's field %q", key)
		}
	}
	if line["level"] != "WARN" || line["url.path"] != "/loki/api/v1/query_range" || line["http.request.method"] != "GET" ||
		line["client.address"] == nil || line["user_agent.original"] != "Grafana/12.0.0" || line["flow.served"] != "vl" {
		t.Fatalf("slow line %v", line)
	}
	if line["slow.threshold_ms"] != float64(30) || line["proxy.steps"] == nil || line["flow.vl.rows"] == nil {
		t.Fatalf("slow line lacks its slow fields: %v", line)
	}
	// The LogQL is the slow line's (the request line cuts it at 200 bytes).
	if line["loki.query"] != `count_over_time({app="api"}[1m])` {
		t.Fatalf("loki.query %v", line["loki.query"])
	}
}

// A slow request that fails keeps its request line, at its own level (the error count of a log search is
// complete), and its slow line.
//
// conformance: observability-slow-query-log
func TestCompactSlowFailedRequestKeepsItsRequestLine(t *testing.T) {
	for status, level := range map[int]string{http.StatusBadRequest: "WARN", http.StatusInternalServerError: "ERROR"} {
		p, buf := compactProxy(t, 40*time.Millisecond)
		slowLogRequest(p, status)
		req, slow := slowLogLines(t, buf, "request"), slowLogLines(t, buf, "slow_request")
		if len(req) != 1 || len(slow) != 1 || req[0]["level"] != level || slow[0]["level"] != "WARN" {
			t.Fatalf("status %d: request %v, slow_request %v", status, req, slow)
		}
		if slow[0]["http.response.status_code"] != float64(status) || slow[0]["url.path"] == nil {
			t.Fatalf("status %d: slow line %v", status, slow[0])
		}
	}
}

// A slow request is logged whatever the request-log sampling and the logger's level (the slow line is WARN), and
// the sampler still counts it for the digest.
//
// conformance: observability-slow-query-log
func TestCompactSlowRequestIsLoggedWhateverTheSampling(t *testing.T) {
	p, buf := compactProxy(t, 40*time.Millisecond)
	p.requestSampler.QuietThreshold = -1 // busy: OK requests are left to the digest
	slowLogRequest(p, http.StatusOK)
	if n := len(slowLogLines(t, buf, "slow_request")); n != 1 {
		t.Fatalf("busy sampler: slow_request lines %d\n%s", n, buf)
	}
	if n := len(slowLogLines(t, buf, "request")); n != 0 {
		t.Fatalf("busy sampler: request lines %d", n)
	}

	p, buf = compactProxy(t, 40*time.Millisecond)
	p.log = slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	slowLogRequest(p, http.StatusOK)
	if n := len(slowLogLines(t, buf, "slow_request")); n != 1 {
		t.Fatalf("WARN logger: slow_request lines %d\n%s", n, buf)
	}
}

// With -slow-query-log-level debug and an INFO logger the slow line is not written, so the request line stays
// the one line of the request: a slow request loses no line it had.
//
// conformance: observability-slow-query-log
func TestCompactSlowRequestKeepsItsRequestLineWhenTheSlowLineIsFilteredOut(t *testing.T) {
	p, buf := compactProxy(t, 40*time.Millisecond)
	p.slowLogLevel = slog.LevelDebug
	slowLogRequest(p, http.StatusOK)
	req := slowLogLines(t, buf, "request")
	if len(req) != 1 || len(slowLogLines(t, buf, "slow_request")) != 0 || req[0]["slow.threshold_ms"] != nil {
		t.Fatalf("request %v\n%s", req, buf)
	}
}

// The slow metric and the sampler's digest count a slow request as before.
//
// conformance: observability-slow-query-log
func TestCompactSlowRequestCountersAreUnchanged(t *testing.T) {
	p, _ := compactProxy(t, 40*time.Millisecond)
	slowLogRequest(p, http.StatusOK)
	body := metricsBody(p)
	if !strings.Contains(body, `loki_vl_proxy_slow_requests_total{system="loki",route="/loki/api/v1/query_range"} 1`) {
		t.Fatalf("metrics lack the slow request count")
	}
	p.requestSampler.DigestInterval = time.Nanosecond
	time.Sleep(time.Millisecond)
	var total int64
	for _, a := range p.requestSampler.DigestAttrs() {
		if a.Key == "requests.total" {
			total = a.Value.Int64()
		}
	}
	if total != 1 {
		t.Fatalf("the digest counts %d requests, want 1", total)
	}
}

// backendCall sends one VictoriaLogs call from ctx to a backend that answers after wait (or when ctx ends), and
// returns the log.
func backendCall(t *testing.T, compact bool, ctx func() (context.Context, context.CancelFunc), status int, wait, slowThreshold time.Duration) (*Proxy, *bytes.Buffer) {
	t.Helper()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(wait):
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"_time":"2026-11-07T10:00:00Z","_msg":"x"}`+"\n")
	}))
	t.Cleanup(backend.Close)
	p := newTestProxy(t, backend.URL)
	p.logCompact = compact
	var buf bytes.Buffer
	p.log = slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p.slowQueryThreshold, p.slowUpstreamThreshold, p.slowQueryLogRawQueries = time.Hour, slowThreshold, true
	c, cancel := ctx()
	defer cancel()
	resp, err := p.vlGet(c, "/select/logsql/stream_field_names", url.Values{"query": {"*"}, "start": {"1"}, "end": {"2"}})
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	return p, &buf
}

// A background call that ends by cancel or by its deadline writes one WARN line: the upstream_request line, with
// the slow fields, and no slow_upstream_request line. The slow count stays.
//
// conformance: observability-slow-query-log
func TestCompactBackgroundCallEndedByCancelOrTimeoutIsOneWarnLine(t *testing.T) {
	for name, tc := range map[string]struct {
		ctx    func() (context.Context, context.CancelFunc)
		status float64
	}{
		"deadline": {func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(withBackgroundInventory(context.Background()), 60*time.Millisecond)
		}, 504},
		"cancel": {func() (context.Context, context.CancelFunc) {
			c, cancel := context.WithCancel(withBackgroundInventory(context.Background()))
			time.AfterFunc(60*time.Millisecond, cancel)
			return c, cancel
		}, 499},
		"no request context": {func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 60*time.Millisecond)
		}, 504},
	} {
		t.Run(name, func(t *testing.T) {
			p, buf := backendCall(t, true, tc.ctx, http.StatusOK, time.Hour, 15*time.Millisecond)
			up := slowLogLines(t, buf, "upstream_request")
			if len(up) != 1 {
				t.Fatalf("upstream_request lines %d\n%s", len(up), buf)
			}
			l := up[0]
			if l["level"] != "WARN" || l["http.response.status_code"] != tc.status || l["proxy.background"] != true || l["error.message"] == nil {
				t.Fatalf("upstream_request %v", l)
			}
			if l["slow.threshold_ms"] != float64(15) || l["vl.query"] != "*" || l["vl.window"] != "start=1 end=2" || l["vl.body_outcome"] != "error" {
				t.Fatalf("the slow fields are not on the upstream_request line: %v", l)
			}
			if n := len(slowLogLines(t, buf, "slow_upstream_request")); n != 0 {
				t.Fatalf("slow_upstream_request lines %d, want 0\n%s", n, buf)
			}
			if !strings.Contains(metricsBody(p), `loki_vl_proxy_slow_requests_total{system="vl",route="/select/logsql/stream_field_names"} 1`) {
				t.Fatalf("the slow call is not counted")
			}
		})
	}
}

// A background call that ends by its deadline before the slow threshold is one WARN line without slow fields.
//
// conformance: observability-slow-query-log
func TestCompactBackgroundTimeoutUnderTheSlowThresholdHasNoSlowFields(t *testing.T) {
	_, buf := backendCall(t, true, func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 5*time.Millisecond)
	}, http.StatusOK, time.Hour, time.Hour)
	up := slowLogLines(t, buf, "upstream_request")
	if len(up) != 1 || up[0]["level"] != "WARN" || up[0]["http.response.status_code"] != float64(504) || up[0]["slow.threshold_ms"] != nil || len(slowLogLines(t, buf, "slow_upstream_request")) != 0 {
		t.Fatalf("%v\n%s", up, buf)
	}
}

// A user-facing call that fails stays an ERROR and keeps its slow line; a background call that VictoriaLogs
// answers with an error status keeps that status and its level.
//
// conformance: observability-slow-query-log
func TestCompactUserFacingFailureAndBackendStatusKeepTheirLevel(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(backend.Close)
	p := newTestProxy(t, backend.URL)
	p.logCompact = true
	var buf bytes.Buffer
	p.log = slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	p.slowQueryThreshold, p.slowUpstreamThreshold = time.Hour, 15*time.Millisecond
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=x", nil)
	p.requestLogger("query_range", "/loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 40*time.Millisecond)
		defer cancel()
		_, _ = p.vlGet(ctx, "/select/logsql/query", url.Values{"query": {"*"}})
		w.WriteHeader(http.StatusGatewayTimeout)
	}).ServeHTTP(httptest.NewRecorder(), req)
	up := slowLogLines(t, &buf, "upstream_request")
	if len(up) != 1 || up[0]["level"] != "ERROR" || up[0]["proxy.background"] != nil || up[0]["slow.threshold_ms"] != nil {
		t.Fatalf("a user-facing failure: %v\n%s", up, &buf)
	}
	if n := len(slowLogLines(t, &buf, "slow_upstream_request")); n != 1 {
		t.Fatalf("a user-facing failure keeps its slow line: %d\n%s", n, &buf)
	}

	for status, level := range map[int]string{http.StatusInternalServerError: "ERROR", http.StatusBadRequest: "WARN"} {
		_, buf := backendCall(t, true, func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(withBackgroundInventory(context.Background()), 5*time.Second)
		}, status, 0, 15*time.Millisecond)
		up := slowLogLines(t, buf, "upstream_request")
		if len(up) != 1 || up[0]["level"] != level || up[0]["http.response.status_code"] != float64(status) || up[0]["proxy.background"] != true {
			t.Fatalf("status %d: %v\n%s", status, up, buf)
		}
	}
}

// A caller that logs one line for the whole operation (quietUpstreamFailuresKey) still lowers a failed call to
// DEBUG, background or not.
//
// conformance: observability-slow-query-log
func TestQuietUpstreamFailureStaysDebug(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.WithValue(withBackgroundInventory(context.Background()), quietUpstreamFailuresKey{}, true), time.Millisecond)
	defer cancel()
	<-ctx.Done()
	for _, compact := range []bool{false, true} {
		p := &Proxy{logCompact: compact}
		if got := p.upstreamLogLevel(ctx, 504, context.DeadlineExceeded); got != slog.LevelDebug {
			t.Fatalf("compact %v: level %v, want DEBUG", compact, got)
		}
	}
}

// A routine VictoriaLogs call (below 400, no failure) is logged at DEBUG: an INFO logger writes no upstream_request
// line for it, a DEBUG logger writes it. Failures stay visible at INFO.
//
// conformance: observability-slow-query-log
func TestCompactRoutineUpstreamCallsAreDebug(t *testing.T) {
	ctx := context.Background()
	p0 := &Proxy{logCompact: true}
	for _, tc := range []struct {
		status int
		err    error
		want   slog.Level
	}{
		{200, nil, slog.LevelDebug},
		{204, nil, slog.LevelDebug},
		{302, nil, slog.LevelDebug},
		{400, nil, slog.LevelWarn},
		{429, nil, slog.LevelWarn},
		{500, nil, slog.LevelError},
		{502, io.ErrUnexpectedEOF, slog.LevelError},
	} {
		if got := p0.upstreamLogLevel(ctx, tc.status, tc.err); got != tc.want {
			t.Errorf("status %d err %v: level %v, want %v", tc.status, tc.err, got, tc.want)
		}
	}
	for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
		p, buf := compactProxy(t, 0)
		p.slowQueryThreshold, p.slowUpstreamThreshold = time.Hour, time.Hour
		p.log = slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: level}))
		slowLogRequest(p, http.StatusOK)
		got := len(slowLogLines(t, buf, "upstream_request"))
		if (level == slog.LevelDebug) != (got == 1) {
			t.Fatalf("logger level %v: %d upstream_request lines", level, got)
		}
		// The request line holds the call count either way.
		if req := slowLogLines(t, buf, "request"); len(req) != 1 || req[0]["flow.vl.calls"] != float64(1) {
			t.Fatalf("logger level %v: request %v", level, req)
		}
	}
}

// Background timeouts are no breaker failure: a context that ended says nothing about VictoriaLogs' health, so
// repeated 10 s background timeouts do not open the circuit.
//
// conformance: observability-slow-query-log
func TestBackgroundTimeoutsDoNotOpenTheBreaker(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	t.Cleanup(backend.Close)
	p := newTestProxy(t, backend.URL)
	p.logCompact = true
	for range 12 {
		ctx, cancel := context.WithTimeout(withBackgroundInventory(context.Background()), 5*time.Millisecond)
		_, err := p.vlGet(ctx, "/select/logsql/stream_field_names", url.Values{"query": {"*"}})
		cancel()
		if err == nil {
			t.Fatal("a stalled call returned no error")
		}
	}
	if !p.breaker.Allow() {
		t.Fatal("background timeouts opened the circuit breaker")
	}
}

// Without -log-compact every line is as it was: a slow request writes its slow line and then its request line (the
// slow line without the request line's own fields), a routine call writes its INFO upstream_request line, and a
// background call that ends by timeout writes an ERROR upstream_request line and a slow_upstream_request line.
// The upstream_request line of a background call gains proxy.background=true only with -log-compact or a
// -log-field-schema other than legacy.
//
// conformance: observability-slow-query-log
func TestDefaultLogLinesAreUnchanged(t *testing.T) {
	p, buf := slowLogProxy(t, 40*time.Millisecond)
	slowLogRequest(p, http.StatusOK)
	slow, req, up := slowLogLines(t, buf, "slow_request"), slowLogLines(t, buf, "request"), slowLogLines(t, buf, "upstream_request")
	if len(slow) != 1 || len(req) != 1 || len(up) != 1 || up[0]["level"] != "INFO" || up[0]["proxy.background"] != nil {
		t.Fatalf("slow %d, request %d, upstream_request %v\n%s", len(slow), len(req), up, buf)
	}
	if slow[0]["level"] != "WARN" || req[0]["level"] != "INFO" || slow[0]["url.path"] != nil || slow[0]["flow.served"] != nil || slow[0]["slow.threshold_ms"] != float64(30) {
		t.Fatalf("slow line %v\nrequest line %v", slow[0], req[0])
	}
	if strings.Index(buf.String(), `"slow_request"`) > strings.Index(buf.String(), `"msg":"request"`) {
		t.Fatalf("the slow line comes before the request line\n%s", buf)
	}

	bg, bgBuf := backendCall(t, false, func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(withBackgroundInventory(context.Background()), 60*time.Millisecond)
	}, http.StatusOK, time.Hour, 15*time.Millisecond)
	upLines, slowUp := slowLogLines(t, bgBuf, "upstream_request"), slowLogLines(t, bgBuf, "slow_upstream_request")
	if len(upLines) != 1 || len(slowUp) != 1 || upLines[0]["level"] != "ERROR" || slowUp[0]["level"] != "WARN" ||
		upLines[0]["slow.threshold_ms"] != nil || upLines[0]["proxy.background"] != nil || slowUp[0]["proxy.background"] != true {
		t.Fatalf("upstream_request %v, slow_upstream_request %v", upLines, slowUp)
	}
	_ = bg

	// Only a log flag adds proxy.background to the upstream_request line of a background call.
	for _, tc := range []struct {
		compact bool
		schema  logSchema
		want    bool
	}{
		{false, logSchemaLegacy, false},
		{true, logSchemaLegacy, true},
		{false, logSchemaBoth, true},
		{false, logSchemaOTel, true},
	} {
		p := newTestProxy(t, "http://127.0.0.1:1")
		p.logCompact, p.logSchema = tc.compact, tc.schema
		var b bytes.Buffer
		p.log = slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{Level: slog.LevelDebug}))
		p.recordUpstreamObservation(withBackgroundInventory(context.Background()), "vl", http.MethodGet, "/select/logsql/query", "127.0.0.1", 1, http.StatusOK, time.Millisecond, nil)
		up := slowLogLines(t, &b, "upstream_request")
		if len(up) != 1 || (up[0]["proxy.background"] == true) != tc.want {
			t.Fatalf("compact %v schema %v: %v", tc.compact, tc.schema, up)
		}
	}
}
