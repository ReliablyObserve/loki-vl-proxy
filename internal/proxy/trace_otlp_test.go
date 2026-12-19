package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

const traceTestRoute = "/loki/api/v1/label/{name}/values"

// traceCollector keeps the raw wire data so assertions don't rely on the exporter's types.
type traceCollector struct {
	mu    sync.Mutex
	spans []map[string]any
}

func (c *traceCollector) serve(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.RequestURI() != "/v1/traces" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "" || r.Header.Get("Baggage") != "" || r.Header.Get("Traceparent") != "" {
			t.Error("unexpected OTLP request")
		}
		b, err := io.ReadAll(r.Body)
		if err != nil || bytes.Contains(b, []byte("secret")) || bytes.Contains(b, []byte("app=")) || !bytes.Contains(b, []byte("trace-test")) {
			t.Errorf("sensitive or incomplete payload: %v", err)
		}
		var req struct {
			ResourceSpans []struct {
				ScopeSpans []struct{ Spans []map[string]any }
			}
		}
		if err := json.Unmarshal(b, &req); err != nil || len(req.ResourceSpans) != 1 || len(req.ResourceSpans[0].ScopeSpans) != 1 {
			t.Errorf("invalid OTLP envelope: %v", err)
			return
		}
		c.mu.Lock()
		c.spans = append(c.spans, req.ResourceSpans[0].ScopeSpans[0].Spans...)
		c.mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/v1/traces"
}

func tracedTestProxy(t *testing.T, schema string, config TraceConfig, compact bool) (*Proxy, *bytes.Buffer) {
	t.Helper()
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "{}\n")
	}))
	t.Cleanup(vl.Close)
	buf := new(bytes.Buffer)
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	defer slog.SetDefault(prev)
	p, err := New(Config{BackendURL: vl.URL, Cache: cache.New(time.Minute, 10), LogFieldSchema: schema, Tracing: config, LogCompact: compact})
	if err != nil {
		t.Fatal(err)
	}
	return p, buf
}

// conformance: observability-query-flow
func TestOTLPTraceRequestLogs(t *testing.T) {
	for _, schema := range []string{"legacy", "both", "otel"} {
		for _, tc := range []struct {
			name, header string
			code         int
			compact      bool
		}{
			{"remote", testTraceparent, 200, false}, {"local", "", 502, false}, {"invalid", "00-invalid", 400, false}, {"compact", testTraceparent, 200, true},
		} {
			t.Run(schema+"/"+tc.name, func(t *testing.T) {
				c := new(traceCollector)
				p, buf := tracedTestProxy(t, schema, TraceConfig{Endpoint: c.serve(t), Rate: 10, ServiceName: "trace-test"}, tc.compact)
				p.requestSampler = nil
				p.logSampleN = 1000
				req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/secret/values?query=secret", nil)
				req.Header = http.Header{"Baggage": {"secret"}, "Authorization": {"Bearer secret"}, "X-Secret": {"secret"}}
				if tc.header != "" {
					req.Header.Set("Traceparent", tc.header)
				}
				p.requestLogger("label_values", traceTestRoute, func(w http.ResponseWriter, r *http.Request) {
					slowLogHandler(p)(httptest.NewRecorder(), r)
					w.WriteHeader(tc.code)
				}).ServeHTTP(httptest.NewRecorder(), req)
				if err := p.Shutdown(context.Background()); err != nil {
					t.Fatal(err)
				}
				c.mu.Lock()
				defer c.mu.Unlock()
				if len(c.spans) != 2 {
					t.Fatalf("got %d spans, logs: %s", len(c.spans), buf)
				}
				root, child := c.spans[0], c.spans[1]
				verifyTracePair(t, root, child, tc.header, tc.code)
				seen := map[string]bool{}
				for _, line := range allLines(t, buf) {
					msg, _ := line["msg"].(string)
					if msg != "request" && msg != "upstream_request" {
						continue
					}
					span := root
					if msg == "upstream_request" {
						span = child
					}
					seen[msg] = true
					if line["trace.id"] != span["traceId"] || line["span.id"] != span["spanId"] || line["trace.sampled"] != true {
						t.Errorf("%s: wrong active trace: %v", msg, line)
					}
					if schema != "legacy" && (line["trace_id"] != span["traceId"] || line["span_id"] != span["spanId"]) {
						t.Errorf("aliases: %v", line)
					}
				}
				if !seen["request"] || (!tc.compact && !seen["upstream_request"]) {
					t.Fatalf("missing logs: %s", buf)
				}
			})
		}
	}
}

func verifyTracePair(t *testing.T, root, child map[string]any, header string, code int) {
	t.Helper()
	if root["kind"] != float64(2) || child["kind"] != float64(3) || root["traceId"] != child["traceId"] || child["parentSpanId"] != root["spanId"] || root["spanId"] == child["spanId"] {
		t.Fatalf("parentage: %v / %v", root, child)
	}
	if header == testTraceparent {
		if root["parentSpanId"] != header[36:52] || root["traceId"] != header[3:35] || root["spanId"] == root["parentSpanId"] {
			t.Errorf("remote context: %v", root)
		}
	} else if root["parentSpanId"] != nil {
		t.Error("unexpected parent")
	}
	for _, s := range []map[string]any{root, child} {
		if _, _, ok := parseTraceparent("00-" + s["traceId"].(string) + "-" + s["spanId"].(string) + "-01"); !ok {
			t.Errorf("invalid ids: %v", s)
		}
		if s["startTimeUnixNano"].(string) >= s["endTimeUnixNano"].(string) {
			t.Error("invalid time interval")
		}
	}
	if (root["status"] != nil) != (code >= 500) {
		t.Errorf("incorrect server span status for %d", code)
	}
	attrs := map[string]any{}
	for _, v := range root["attributes"].([]any) {
		a := v.(map[string]any)
		attrs[a["key"].(string)] = a["value"]
	}
	if root["name"] != traceTestRoute || attrs["http.route"].(map[string]any)["stringValue"] != traceTestRoute {
		t.Fatalf("missing route template: %v", root)
	}
	for _, phase := range []string{"parse", "translate", "cache", "shared_wait", "vl", "residual"} {
		if attrs["proxy."+phase+".duration_ns"] == nil {
			t.Errorf("missing phase %s", phase)
		}
	}
}

// conformance: observability-query-flow
func TestOTLPTraceSampling(t *testing.T) {
	for _, rate := range []int{0, 1} {
		c := new(traceCollector)
		p, buf := tracedTestProxy(t, "both", TraceConfig{Endpoint: c.serve(t), Rate: rate, ServiceName: "trace-test"}, false)
		serveWithHeaders(p, 200, http.Header{"Traceparent": {strings.TrimSuffix(testTraceparent, "01") + "00"}})
		if err := p.Shutdown(context.Background()); err != nil {
			t.Fatal(err)
		}
		lines := slowLogLines(t, buf, "request")
		if len(lines) != 1 || lines[0]["trace.sampled"] != false || lines[0]["trace.id"] != testTraceparent[3:35] || lines[0]["span.id"] == testTraceparent[36:52] {
			t.Fatalf("unsampled: %s", buf)
		}
		c.mu.Lock()
		n := len(c.spans)
		c.mu.Unlock()
		if n != 0 {
			t.Fatal("remote opt-out exported")
		}
	}
}

// conformance: observability-query-flow
func TestOTLPTraceCorrelationOnly(t *testing.T) {
	c := new(traceCollector)
	p, buf := tracedTestProxy(t, "legacy", TraceConfig{Endpoint: c.serve(t), Rate: 0}, false)
	if p.traces.queue != nil || p.traces.done != nil {
		t.Fatal("correlation-only mode started the exporter")
	}
	serveWithHeaders(p, 200, http.Header{})
	serveWithHeaders(p, 200, http.Header{"Traceparent": {testTraceparent}})
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	lines := slowLogLines(t, buf, "request")
	if len(lines) != 2 {
		t.Fatalf("request logs: %s", buf)
	}
	for i, line := range lines {
		tid, _ := line["trace.id"].(string)
		sid, _ := line["span.id"].(string)
		if len(tid) != 32 || len(sid) != 16 || line["trace.sampled"] != false || sid == testTraceparent[36:52] || (i == 1) != (tid == testTraceparent[3:35]) {
			t.Fatalf("correlation-only request %d: %v", i, line)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.spans) != 0 {
		t.Fatal("rate zero exported spans")
	}
}

// conformance: observability-query-flow
func TestOTLPTraceBounds(t *testing.T) {
	e := &traceExporter{cfg: TraceConfig{Rate: 1}, queue: make(chan []traceSpan, 1)}
	now := time.Now()
	h := http.Header{"Traceparent": {testTraceparent}}
	ctx, tr := e.start(context.Background(), h, "/test", now)
	if tr == nil {
		t.Fatal("no trace")
	}
	if _, extra := e.start(context.Background(), h, "/test", now); extra != nil {
		t.Fatal("remote flag bypassed rate")
	}
	if !e.admit(now.Add(time.Second)) {
		t.Error("limit did not reset")
	}
	for range 64 {
		upstreamSpan(ctx, time.Millisecond, 500, true)
	}
	if len(tr.spans) != 33 || tr.omitted != 32 || tr.spans[1].Status["code"] != 2 {
		t.Error("child cap or status")
	}
	e.submit(tr.spans)
	e.submit(tr.spans)
	if len(e.queue) != 1 || e.lost.Load() != 1 {
		t.Error("queue did not drop")
	}
}

// conformance: observability-query-flow
func TestOTLPTraceShutdown(t *testing.T) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(arrived); <-release }))
	defer srv.Close()
	defer close(release)
	e := newTraceExporter(TraceConfig{Endpoint: srv.URL + "/v1/traces", Rate: 1}, slog.New(slog.DiscardHandler))
	for range traceBatchSize {
		e.submit([]traceSpan{{Name: "test"}})
	}
	select {
	case <-arrived:
	case <-time.After(4 * time.Second):
		t.Fatal("batch did not arrive")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	e.shutdown(ctx)
	select {
	case <-e.done:
	case <-time.After(time.Second):
		t.Fatal("exporter blocked after shutdown")
	}
	e.shutdown(ctx)
}

// conformance: observability-query-flow
func TestOTLPTraceDisabled(t *testing.T) {
	p, buf := tracedTestProxy(t, "legacy", TraceConfig{}, false)
	serveWithHeaders(p, 200, http.Header{"Traceparent": {testTraceparent}})
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p.traces != nil || strings.Contains(buf.String(), "trace.id") || strings.Contains(buf.String(), "span.id") {
		t.Error("disabled tracing changed legacy logs")
	}
}

// conformance: observability-query-flow
func TestOTLPTraceCollectorAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name, length, body string
		want               bool
	}{
		{"victoriatraces", "0", "", true},
		{"empty_chunked", "", "", true},
		{"empty_object", "", "{}", true},
		{"no_rejections", "", `{"partialSuccess":{"rejectedSpans":"0"}}`, true},
		{"partial", "", `{"partialSuccess":{"rejectedSpans":1}}`, false},
		{"missing_body", "2", "", false},
		{"short_transfer", "3", "{}", false},
		{"unfinished_json", "", "{", false},
		{"trailing_json", "", "{}{}", false},
		{"whitespace", "", " ", false},
		{"null", "", "null", false},
		{"oversized", "", "{}" + strings.Repeat(" ", 64<<10), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.length != "" {
					w.Header().Set("Content-Length", tc.length)
				}
				w.WriteHeader(http.StatusOK)
				if tc.length == "" {
					w.(http.Flusher).Flush()
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			e := traceExporter{cfg: TraceConfig{Endpoint: server.URL + "/v1/traces"}}
			if got := e.send(t.Context(), server.Client(), []traceSpan{{Name: "test"}}); got != tc.want {
				t.Errorf("accepted = %v, want %v", got, tc.want)
			}
		})
	}
}

// conformance: observability-query-flow
func TestOTLPTraceCollectorFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{{"redirect", 307, ""}, {"unavailable", 503, ""}, {"partial", 200, `{"partialSuccess":{"rejectedSpans":"1"}}`}} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/traces" {
					t.Error("followed collector redirect")
					return
				}
				w.Header().Set("Location", "/other")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			var buf bytes.Buffer
			e := newTraceExporter(TraceConfig{Endpoint: server.URL + "/v1/traces", Rate: 1}, slog.New(slog.NewJSONHandler(&buf, nil)))
			e.submit([]traceSpan{{Name: "test"}})
			e.shutdown(context.Background())
			if !strings.Contains(buf.String(), "trace_export_incomplete") {
				t.Fatal("missing export loss report")
			}
		})
	}
}

// BenchmarkOTLPTraceRequest measures foreground work and writing the JSON
// request log. The sampled case drains one batch slot in memory so neither
// rate limiting nor collector latency can turn it into a different case.
func BenchmarkOTLPTraceRequest(b *testing.B) {
	for _, mode := range []string{"off", "zero", "sampled", "remote_unsampled"} {
		b.Run(mode, func(b *testing.B) {
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/app/values", nil)
			config := TraceConfig{}
			if mode != "off" {
				config.Endpoint = "http://127.0.0.1:4318/v1/traces"
			}
			if mode == "remote_unsampled" {
				req.Header.Set("Traceparent", strings.TrimSuffix(testTraceparent, "01")+"00")
			}
			out := new(lineCounter)
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(out, nil)))
			p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 1000), Tracing: config})
			slog.SetDefault(prev)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			p.requestSampler = nil
			if mode == "sampled" || mode == "remote_unsampled" {
				// Only this synchronous benchmark replaces the exporter. Keep the
				// production HTTP client, queue overflow and shutdown in their own tests.
				p.traces = &traceExporter{cfg: TraceConfig{Rate: b.N + 1}, queue: make(chan []traceSpan, 1)}
				b.Cleanup(func() { p.traces = nil })
			}
			handler := p.requestLogger("label_values", traceTestRoute, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			w := httptest.NewRecorder()
			out.bytes, out.lines = 0, 0
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				handler.ServeHTTP(w, req)
				if mode == "sampled" {
					select {
					case <-p.traces.queue:
					default:
						b.Fatal("missing sampled request")
					}
				}
			}
			b.StopTimer()
			if out.lines != b.N {
				b.Fatalf("%d lines for %d requests", out.lines, b.N)
			}
			b.ReportMetric(float64(out.bytes)/float64(b.N), "line-bytes")
		})
	}
}
