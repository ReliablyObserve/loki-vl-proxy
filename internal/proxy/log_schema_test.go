package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

const testTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// schemaProxy is slowLogProxy with -log-field-schema mode: its logger carries the schema handler.
func schemaProxy(t *testing.T, mode logSchema, delay time.Duration) (*Proxy, *bytes.Buffer) {
	t.Helper()
	p, buf := slowLogProxy(t, delay)
	p.logSchema = mode
	p.log = slog.New(newSchemaHandler(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}), mode))
	return p, buf
}

func serveWithHeaders(p *Proxy, status int, h http.Header) {
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query="+url.QueryEscape(`count_over_time({app="api"}[1m])`), nil)
	req.RemoteAddr = "192.0.2.7:51000"
	for k, v := range h {
		req.Header[k] = v
	}
	inner := slowLogHandler(p)
	p.requestLogger("query_range", "/loki/api/v1/query_range", func(w http.ResponseWriter, r *http.Request) {
		inner(httptest.NewRecorder(), r)
		w.WriteHeader(status)
	}).ServeHTTP(httptest.NewRecorder(), req)
}

func allLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("not one JSON object per line: %q", line)
		}
		out = append(out, m)
	}
	return out
}

// With the default (legacy) schema no handler is installed and nothing is generated: a line carries none of the
// schema's keys, so the output is the output of earlier releases.
//
// conformance: observability-slow-query-log
func TestLogFieldSchemaLegacyAddsNothing(t *testing.T) {
	inner := slog.NewJSONHandler(io.Discard, nil)
	if newSchemaHandler(inner, logSchemaLegacy) != slog.Handler(inner) {
		t.Fatal("legacy wraps the handler")
	}
	p, buf := schemaProxy(t, logSchemaLegacy, 40*time.Millisecond)
	serveWithHeaders(p, http.StatusOK, http.Header{"Traceparent": {testTraceparent}})
	lines := allLines(t, buf)
	if len(lines) < 3 {
		t.Fatalf("lines %d", len(lines))
	}
	added := map[string]bool{}
	for _, k := range logSchemaKeys() {
		added[k] = true
	}
	for _, l := range lines {
		for k := range l {
			if added[k] {
				t.Fatalf("legacy line %v carries the schema key %q", l["msg"], k)
			}
		}
	}
	// The default configuration is legacy.
	if p2, err := New(Config{BackendURL: "http://unused"}); err != nil || p2.logSchema != logSchemaLegacy {
		t.Fatalf("default schema %v, %v", p2.logSchema, err)
	}
	if _, err := New(Config{BackendURL: "http://unused", LogFieldSchema: "loud"}); err == nil {
		t.Fatal("an invalid -log-field-schema was accepted")
	}
}

// conformance: observability-slow-query-log
func TestParseLogFieldSchema(t *testing.T) {
	for in, want := range map[string]logSchema{"": logSchemaLegacy, "legacy": logSchemaLegacy, "BOTH": logSchemaBoth, " otel ": logSchemaOTel} {
		if got, err := ParseLogFieldSchema(in); err != nil || got != want {
			t.Errorf("%q: %v, %v", in, got, err)
		}
	}
	if _, err := ParseLogFieldSchema("x"); err == nil {
		t.Error("x accepted")
	}
}

// In both mode every line keeps all its legacy keys and gains the schema's keys: the standard ones, the request id
// and trace context on every line of the request, and the loki_vl_proxy. companions.
//
// conformance: observability-slow-query-log
func TestLogFieldSchemaBothAddsKeysBesideTheOldOnes(t *testing.T) {
	legacy, legacyBuf := schemaProxy(t, logSchemaLegacy, 40*time.Millisecond)
	serveWithHeaders(legacy, http.StatusOK, nil)
	legacyKeys := map[string]map[string]bool{}
	for _, l := range allLines(t, legacyBuf) {
		m := l["msg"].(string)
		legacyKeys[m] = map[string]bool{}
		for k := range l {
			legacyKeys[m][k] = true
		}
	}

	p, buf := schemaProxy(t, logSchemaBoth, 40*time.Millisecond)
	serveWithHeaders(p, http.StatusOK, http.Header{"Traceparent": {testTraceparent}})
	lines := allLines(t, buf)
	byMsg := map[string]map[string]any{}
	var requestID string
	for _, l := range lines {
		m := l["msg"].(string)
		byMsg[m] = l
		for k := range legacyKeys[m] {
			if _, ok := l[k]; !ok {
				t.Errorf("%s lost its key %q in both mode", m, k)
			}
		}
		if l["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || l["span_id"] != "00f067aa0ba902b7" {
			t.Errorf("%s: trace context %v / %v", m, l["trace_id"], l["span_id"])
		}
		id, _ := l["loki_vl_proxy.request_id"].(string)
		if len(id) != 16 || !isLowerHex(id) || (requestID != "" && id != requestID) {
			t.Errorf("%s: request id %q (the request's is %q)", m, id, requestID)
		}
		requestID = id
		// There is one severity: the base logger's. The schema adds no flat severity key.
		for _, k := range []string{"severity_text", "severity_number", "severity"} {
			if _, ok := l[k]; ok {
				t.Errorf("%s: the schema wrote the key %q", m, k)
			}
		}
	}
	for _, m := range []string{"request", "slow_request", "slow_upstream_request", "upstream_request"} {
		if byMsg[m] == nil {
			t.Fatalf("no %s line\n%s", m, buf)
		}
		if byMsg[m]["event.name"] != m {
			t.Errorf("%s: event.name %v", m, byMsg[m]["event.name"])
		}
	}
	req, slow, up := byMsg["request"], byMsg["slow_request"], byMsg["slow_upstream_request"]
	if req["level"] != "INFO" || slow["level"] != "WARN" {
		t.Errorf("levels %v %v", req["level"], slow["level"])
	}
	// Companions: the same facts, durations in milliseconds as a float.
	if ms, _ := req["loki_vl_proxy.duration_ms"].(float64); ms < 40 || ms != req["event.duration"].(float64)/1e6 {
		t.Errorf("request duration_ms %v vs event.duration %v", req["loki_vl_proxy.duration_ms"], req["event.duration"])
	}
	for old, key := range map[string]string{"upstream.status_code": "loki_vl_proxy.upstream.status_code", "upstream.calls": "loki_vl_proxy.upstream.calls",
		"cache.result": "loki_vl_proxy.cache.result", "loki.request.type": "loki_vl_proxy.request.type", "flow.vl.calls": "loki_vl_proxy.flow.vl.calls",
		"flow.vl.bytes": "loki_vl_proxy.flow.vl.bytes", "flow.served": "loki_vl_proxy.flow.served"} {
		if req[key] == nil || req[key] != req[old] {
			t.Errorf("request: %s = %v, %s = %v", old, req[old], key, req[key])
		}
	}
	if req["loki_vl_proxy.flow.vl.duration_ms"] != req["flow.vl.ms"] || req["loki_vl_proxy.upstream.duration_ms"] != req["upstream.duration_ms"] {
		t.Errorf("flow duration companions %v %v", req["loki_vl_proxy.flow.vl.duration_ms"], req["loki_vl_proxy.upstream.duration_ms"])
	}
	if slow["loki_vl_proxy.slow.threshold_ms"] != float64(30) || slow["loki_vl_proxy.steps.count"] != float64(3) || slow["loki_vl_proxy.steps.slowest_kind"] != "upstream" ||
		slow["loki_vl_proxy.steps.slowest_ms"].(float64) < 40 || slow["proxy.steps"] == nil {
		t.Errorf("slow line summary %v", slow)
	}
	if up["loki_vl_proxy.backend.window"] != "start=1 end=2" || up["loki_vl_proxy.backend.body_bytes"] != up["vl.body_bytes"] || up["loki_vl_proxy.backend.body_outcome"] != "eof" {
		t.Errorf("slow_upstream_request companions %v", up)
	}
	// No new key is a map, a list or an empty string.
	for _, l := range lines {
		for k, v := range l {
			if strings.HasPrefix(k, "loki_vl_proxy.") {
				switch x := v.(type) {
				case map[string]any, []any:
					t.Errorf("%s: %s is not scalar", l["msg"], k)
				case string:
					if x == "" {
						t.Errorf("%s: %s is empty", l["msg"], k)
					}
				}
			}
		}
	}
}

// In otel mode (experimental) an old key with a companion that carries the same information is left out; every
// other key stays.
//
// conformance: observability-slow-query-log
func TestLogFieldSchemaOTelLeavesOutTheKeysItReplaces(t *testing.T) {
	p, buf := schemaProxy(t, logSchemaOTel, 40*time.Millisecond)
	serveWithHeaders(p, http.StatusOK, nil)
	var req map[string]any
	for _, l := range allLines(t, buf) {
		if l["msg"] == "request" {
			req = l
		}
	}
	for _, c := range logCompanions {
		if _, ok := req[c.old]; ok {
			t.Errorf("otel: %q is still on the request line", c.old)
		}
	}
	for _, k := range []string{"loki_vl_proxy.duration_ms", "loki_vl_proxy.upstream.calls", "http.route", "http.response.status_code", "loki.tenant.id", "flow.cache.lookups", "msg", "level"} {
		if _, ok := req[k]; !ok && k != "loki.tenant.id" {
			t.Errorf("otel: %q is missing", k)
		}
	}
	for _, l := range allLines(t, buf) {
		if l["msg"] == "slow_request" && l["proxy.steps"] == nil {
			t.Error("otel: the trace of a slow request, which no summary replaces, was dropped")
		}
	}
}

// A failed request names why: error.type is low cardinality, and a failed call carries exception.message (the
// redacted error text, at most 1024 bytes).
//
// conformance: observability-slow-query-log
func TestLogFieldSchemaNamesTheFailure(t *testing.T) {
	for status, want := range map[int]string{http.StatusInternalServerError: "500", http.StatusGatewayTimeout: "timeout", 499: "canceled", http.StatusBadRequest: "400"} {
		p, buf := schemaProxy(t, logSchemaBoth, 0)
		p.slowQueryThreshold, p.slowUpstreamThreshold = time.Hour, time.Hour
		serveWithHeaders(p, status, nil)
		for _, l := range allLines(t, buf) {
			if l["msg"] == "request" && l["error.type"] != want {
				t.Errorf("status %d: error.type %v, want %s", status, l["error.type"], want)
			}
		}
	}
	p, buf := schemaProxy(t, logSchemaBoth, 0)
	p.slowQueryThreshold, p.slowUpstreamThreshold = time.Hour, time.Hour
	serveWithHeaders(p, http.StatusOK, nil)
	for _, l := range allLines(t, buf) {
		if _, ok := l["error.type"]; ok {
			t.Errorf("%v: error.type on a success", l["msg"])
		}
	}

	// A failed VictoriaLogs call: exception.message holds the error text, cut to 1024 bytes on a rune boundary.
	var out bytes.Buffer
	h := newSchemaHandler(slog.NewJSONHandler(&out, nil), logSchemaBoth)
	r := slog.NewRecord(time.Now(), slog.LevelError, "upstream_request", 0)
	r.AddAttrs(slog.String("error.message", strings.Repeat("é", 800)), slog.String("error.type", "transport"))
	if err := h.Handle(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	var l map[string]any
	if err := json.Unmarshal(out.Bytes(), &l); err != nil {
		t.Fatal(err)
	}
	msg, _ := l["exception.message"].(string)
	if len(msg) > 1024 || len(msg) < 1020 || !strings.HasSuffix(msg, logCutMarker) || !utf8.ValidString(msg) || l["error.type"] != "transport" {
		t.Fatalf("exception.message %d bytes, error.type %v", len(msg), l["error.type"])
	}
	// error.message is the call's own text, whole, in the mode that copies it.
	if em, _ := l["error.message"].(string); len(em) != 1600 {
		t.Fatalf("error.message was changed: %d bytes", len(em))
	}
}

// The request id is new for every client request, the trace context comes only from a valid traceparent, and
// neither reaches VictoriaLogs or a metric.
//
// conformance: observability-slow-query-log
func TestLogFieldSchemaRequestIDAndTraceContext(t *testing.T) {
	var seen []http.Header
	var queries []string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Clone())
		queries = append(queries, r.URL.RawQuery)
		_, _ = io.WriteString(w, `{"_time":"2026-11-07T10:00:00Z","_msg":"x"}`+"\n")
	}))
	t.Cleanup(backend.Close)
	p := newTestProxy(t, backend.URL)
	var buf bytes.Buffer
	p.logSchema = logSchemaBoth
	p.log = slog.New(newSchemaHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), logSchemaBoth))
	ids := map[string]bool{}
	for _, tp := range []string{"", "garbage", testTraceparent, "00-00000000000000000000000000000000-00f067aa0ba902b7-01"} {
		buf.Reset()
		h := http.Header{}
		if tp != "" {
			h.Set("Traceparent", tp)
		}
		serveWithHeaders(p, http.StatusOK, h)
		var id string
		for _, l := range allLines(t, &buf) {
			got, _ := l["loki_vl_proxy.request_id"].(string)
			if got == "" || (id != "" && got != id) {
				t.Fatalf("traceparent %q: %v has request id %q, the request's is %q", tp, l["msg"], got, id)
			}
			id = got
			_, hasTrace := l["trace_id"]
			if hasTrace != (tp == testTraceparent) {
				t.Fatalf("traceparent %q: trace_id present %v", tp, hasTrace)
			}
		}
		if ids[id] {
			t.Fatalf("request id %q repeated", id)
		}
		ids[id] = true
	}
	for id := range ids {
		for _, h := range seen {
			for k, v := range h {
				if strings.Contains(strings.Join(v, ","), id) || strings.Contains(strings.ToLower(k), "traceparent") {
					t.Fatalf("the request id or trace context reached VictoriaLogs in header %s", k)
				}
			}
		}
		for _, q := range queries {
			if strings.Contains(q, id) {
				t.Fatal("the request id reached VictoriaLogs in a query")
			}
		}
		if strings.Contains(metricsBody(p), id) {
			t.Fatal("the request id is in a metric")
		}
	}
}

// conformance: observability-slow-query-log
func TestParseTraceparent(t *testing.T) {
	for _, tc := range []struct {
		in    string
		trace string
		ok    bool
	}{
		{testTraceparent, "4bf92f3577b34da6a3ce929d0e0e4736", true},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00", "4bf92f3577b34da6a3ce929d0e0e4736", true},
		{"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra", "4bf92f3577b34da6a3ce929d0e0e4736", true},
		{"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01extra", "", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra", "", false},
		{"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "", false},
		{"00-00000000000000000000000000000000-00f067aa0ba902b7-01", "", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01", "", false},
		{"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01", "", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01", "", false},
		{"00_4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7_01", "", false},
		{"", "", false},
	} {
		trace, span, ok := parseTraceparent(tc.in)
		if ok != tc.ok || trace != tc.trace || (ok && len(span) != 16) {
			t.Errorf("%q: %q %q %v", tc.in, trace, span, ok)
		}
	}
}

// conformance: observability-slow-query-log
func FuzzParseTraceparent(f *testing.F) {
	f.Add(testTraceparent)
	f.Add("ff-00-00-00")
	f.Add(strings.Repeat("-", 60))
	f.Fuzz(func(t *testing.T, s string) {
		trace, span, ok := parseTraceparent(s)
		if ok && (len(trace) != 32 || len(span) != 16 || !isLowerHex(trace) || !isLowerHex(span) || allZero(trace) || allZero(span)) {
			t.Fatalf("%q accepted as %q %q", s, trace, span)
		}
		if !ok && (trace != "" || span != "") {
			t.Fatalf("%q refused but returned ids", s)
		}
	})
}

// conformance: observability-slow-query-log
func TestSchemaHelpers(t *testing.T) {
	// The bound includes the marker, and the cut is on a rune boundary: never inside a 2, 3 or 4 byte rune.
	if capUTF8("abc", 5) != "abc" || capUTF8("abcdefgh", 6) != "abc..." || capUTF8("abcdefgh", 2) != "..." {
		t.Fatal("capUTF8 on ASCII")
	}
	for _, r := range []string{"é", "€", "😀"} {
		for n := 4; n < 40; n++ {
			in := strings.Repeat(r, 20)
			out := capUTF8(in, n)
			if len(in) > n && (len(out) > n || !strings.HasSuffix(out, logCutMarker) || !utf8.ValidString(out)) {
				t.Fatalf("capUTF8(%d x %q, %d) = %q (%d bytes)", 20, r, n, out, len(out))
			}
		}
	}
	if !isEventName("slow_request") || isEventName("VL request") || isEventName("") || isEventName("1x") {
		t.Fatal("isEventName")
	}
	if n, ms, kind, ok := stepsSummary([]map[string]any{{"kind": "operation", "duration_ms": int64(3)}, {"kind": "upstream", "duration_ms": int64(9)}}); !ok || n != 2 || ms != 9 || kind != "upstream" {
		t.Fatal("stepsSummary")
	}
	if _, _, _, ok := stepsSummary("x"); ok {
		t.Fatal("stepsSummary accepted a string")
	}
	if v := companionValue(slog.StringValue("x"), logConvMillis); v.String() != "x" {
		t.Fatal("a non-number is kept")
	}
	h := newSchemaHandler(slog.NewJSONHandler(io.Discard, nil), logSchemaBoth)
	if !h.Enabled(context.Background(), slog.LevelInfo) || h.WithAttrs([]slog.Attr{slog.String("a", "b")}) == nil || h.WithGroup("g") == nil {
		t.Fatal("handler methods")
	}
}

// Every key the schema adds is a row of the key index in docs/logging.md and a flat lower-case name.
//
// conformance: observability-slow-query-log
func TestLogSchemaKeysAreInTheDocsAndFlat(t *testing.T) {
	doc := logDocCells(t)
	for _, k := range logSchemaKeys() {
		if strings.HasPrefix(k, "severity") {
			t.Errorf("schema key %q is a second severity", k)
		}
		if !logKeyStyle.MatchString(k) {
			t.Errorf("schema key %q is not a lower-case dotted or snake_case name", k)
		}
		if !doc[k] {
			t.Errorf("schema key %q is not in docs/logging.md", k)
		}
	}
}

// A `request error` line of a client request carries the request id of the request's other lines, whichever
// helper wrote it: writeError and writeTenantRefusal (they hold only the response writer), writeErr (it holds
// the context) and a writer that a handler wrapped again. A line written outside a request has no id.
//
// conformance: observability-slow-query-log
func TestRequestErrorLineCarriesTheRequestID(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(backend.Close)
	p := newTestProxy(t, backend.URL)
	var buf bytes.Buffer
	p.logSchema = logSchemaBoth
	p.log = slog.New(newSchemaHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), logSchemaBoth))

	writers := map[string]func(w http.ResponseWriter, r *http.Request){
		"writeError": func(w http.ResponseWriter, _ *http.Request) { p.writeError(w, http.StatusBadRequest, "bad") },
		"writeErrorCause": func(w http.ResponseWriter, _ *http.Request) {
			p.writeErrorCause(w, http.StatusInternalServerError, "failed", errors.New("cause"))
		},
		"writeErr": func(w http.ResponseWriter, r *http.Request) {
			p.writeErr(w, r.Context(), lokierr.InstantLogQuery())
		},
		"writeTenantRefusal": func(w http.ResponseWriter, _ *http.Request) {
			p.writeTenantRefusal(w, http.StatusBadRequest, "bad tenant", writeLokiHTTPError)
		},
		"wrapped writer": func(w http.ResponseWriter, _ *http.Request) {
			p.writeError(&statusCapture{ResponseWriter: w, code: http.StatusOK}, http.StatusBadRequest, "bad")
		},
	}
	for name, write := range writers {
		buf.Reset()
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=x", nil)
		req.RemoteAddr = "192.0.2.7:51000"
		p.requestLogger("query_range", "/loki/api/v1/query_range", write).ServeHTTP(httptest.NewRecorder(), req)
		var errID, reqID string
		for _, l := range allLines(t, &buf) {
			id, _ := l["loki_vl_proxy.request_id"].(string)
			switch l["msg"] {
			case "request error":
				errID = id
			case "request":
				reqID = id
			}
		}
		if reqID == "" || errID != reqID {
			t.Errorf("%s: request error line has request id %q, the request line has %q", name, errID, reqID)
		}
	}

	// Through the real routes: the step layer and the answer cache run the handler against a recorder, so the
	// writer of the handler holds no request. A refused query on query_range still logs the request's id.
	mux := http.NewServeMux()
	p.RegisterProxyRoutes(mux)
	for name, rawQuery := range map[string]string{
		"parse error": "{app=\"bad\"} |= `x` |",
		"empty query": "",
	} {
		buf.Reset()
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1796367600000000000&end=1796371200000000000&limit=10&query="+url.QueryEscape(rawQuery), nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status %d, want 400", name, rec.Code)
		}
		var errID, reqID string
		for _, l := range allLines(t, &buf) {
			id, _ := l["loki_vl_proxy.request_id"].(string)
			switch l["msg"] {
			case "request error":
				errID = id
			case "request":
				reqID = id
			}
		}
		if reqID == "" || errID != reqID {
			t.Errorf("%s: request error line has request id %q, the request line has %q", name, errID, reqID)
		}
	}

	buf.Reset()
	p.writeError(httptest.NewRecorder(), http.StatusBadRequest, "bad")
	for _, l := range allLines(t, &buf) {
		if _, has := l["loki_vl_proxy.request_id"]; has {
			t.Errorf("a line written outside a request has a request id: %v", l)
		}
	}

	if got := requestLogContext(nil); got != context.Background() {
		t.Errorf("requestLogContext(nil) = %v, want the background context", got)
	}
}
