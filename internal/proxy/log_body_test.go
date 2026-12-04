package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// decodeLogfmt reads logfmt as a strict decoder does: a key is bytes above a space other than '=' and '"', a
// value is bare (no quote, no '=') or a quoted string with Go escapes, pairs are separated by spaces. The repo has
// no logfmt module in its go.mod, so the decoder is written here from that grammar.
func decodeLogfmt(s string) (map[string]string, error) {
	out := map[string]string{}
	for i := 0; i < len(s); {
		if s[i] == ' ' {
			i++
			continue
		}
		j := i
		for j < len(s) && s[j] > ' ' && s[j] != '=' && s[j] != '"' {
			j++
		}
		if j == i || j >= len(s) || s[j] != '=' {
			return nil, fmt.Errorf("no key=value at byte %d of %q", i, s)
		}
		key := s[i:j]
		j++
		var val string
		if j < len(s) && s[j] == '"' {
			k := j + 1
			for k < len(s) && s[k] != '"' {
				if s[k] == '\\' {
					k++
				}
				k++
			}
			if k >= len(s) {
				return nil, fmt.Errorf("unterminated quote in %q", s)
			}
			q, err := strconv.Unquote(s[j : k+1])
			if err != nil {
				return nil, err
			}
			val, j = q, k+1
		} else {
			k := j
			for k < len(s) && s[k] > ' ' {
				if s[k] == '"' || s[k] == '=' {
					return nil, fmt.Errorf("bare value holds %q in %q", s[k], s)
				}
				k++
			}
			val, j = s[j:k], k
		}
		if j < len(s) && s[j] != ' ' {
			return nil, fmt.Errorf("no space after a value at byte %d of %q", j, s)
		}
		out[key] = val
		i = j
	}
	return out, nil
}

func bodyProxy(t *testing.T, mode logBody, schema logSchema, delay time.Duration) (*Proxy, *bytes.Buffer) {
	t.Helper()
	p, buf := slowLogProxy(t, delay)
	p.logSchema, p.logBody = schema, mode
	var h slog.Handler = slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo})
	p.log = slog.New(newBodyHandler(newSchemaHandler(h, schema), mode))
	return p, buf
}

// With -log-body-format=event (the default) the handler is not installed: the body is the event name.
//
// conformance: observability-slow-query-log
func TestLogBodyEventIsUnchanged(t *testing.T) {
	inner := slog.NewJSONHandler(io.Discard, nil)
	if newBodyHandler(inner, logBodyEvent) != slog.Handler(inner) {
		t.Fatal("event mode wraps the handler")
	}
	for in, want := range map[string]logBody{"": logBodyEvent, "event": logBodyEvent, "LOGFMT": logBodyLogfmt} {
		if got, err := ParseLogBodyFormat(in); err != nil || got != want {
			t.Errorf("%q: %v %v", in, got, err)
		}
	}
	for _, bad := range []string{"xml", "json"} {
		if _, err := ParseLogBodyFormat(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if p, err := New(Config{BackendURL: "http://unused"}); err != nil || p.logBody != logBodyEvent {
		t.Fatalf("default body format %v %v", p.logBody, err)
	}
	if _, err := New(Config{BackendURL: "http://unused", LogBodyFormat: "xml"}); err == nil {
		t.Fatal("an invalid -log-body-format was accepted")
	}
	p, buf := bodyProxy(t, logBodyEvent, logSchemaLegacy, 40*time.Millisecond)
	serveWithHeaders(p, http.StatusOK, nil)
	for _, l := range allLines(t, buf) {
		if m := l["msg"].(string); strings.Contains(m, "=") || strings.Contains(m, "{") {
			t.Fatalf("event mode changed the body: %q", m)
		}
	}
}

// The logfmt body is the event name and the operational pairs; a strict decoder reads it back; it carries no
// query text, address, user agent, user or tenant; and the line's JSON keys are the same as in event mode.
//
// conformance: observability-slow-query-log
func TestLogBodyLogfmtCarriesTheOperationalFacts(t *testing.T) {
	ev, evBuf := bodyProxy(t, logBodyEvent, logSchemaLegacy, 40*time.Millisecond)
	serveWithHeaders(ev, http.StatusInternalServerError, http.Header{"X-Scope-Orgid": {"team-a"}, "X-Grafana-User": {"alice@example.com"}})
	evKeys := map[string]map[string]bool{}
	for _, l := range allLines(t, evBuf) {
		evKeys[l["msg"].(string)] = map[string]bool{}
		for k := range l {
			evKeys[l["msg"].(string)][k] = true
		}
	}

	p, buf := bodyProxy(t, logBodyLogfmt, logSchemaLegacy, 40*time.Millisecond)
	p.metricsTrustProxyHeaders = true
	serveWithHeaders(p, http.StatusInternalServerError, http.Header{"X-Scope-Orgid": {"team-a"}, "X-Grafana-User": {"alice@example.com"}, "Traceparent": {testTraceparent}})
	var sawRequest, sawUpstream bool
	for _, l := range allLines(t, buf) {
		body := l["msg"].(string)
		event, rest, _ := strings.Cut(body, " ")
		if !logBodyEvents[event] {
			t.Fatalf("line %q is not a body event", body)
		}
		pairs, err := decodeLogfmt(rest)
		if err != nil {
			t.Fatalf("%v", err)
		}
		if len(body) > logBodyMax {
			t.Fatalf("body of %d bytes", len(body))
		}
		for _, secret := range []string{"count_over_time", "192.0.2.7", "Grafana/12", "team-a", "alice"} {
			if strings.Contains(body, secret) {
				t.Fatalf("%q in the body %q", secret, body)
			}
		}
		if id := pairs["loki_vl_proxy.request_id"]; len(id) != 16 || !isLowerHex(id) {
			t.Fatalf("request id in %q", body)
		}
		for k := range evKeys[event] {
			if _, ok := l[k]; !ok {
				t.Errorf("%s: JSON key %q lost in logfmt mode", event, k)
			}
		}
		for k := range l {
			if strings.HasPrefix(k, "loki_vl_proxy.") || k == "event.name" || k == "trace_id" {
				t.Errorf("%s: schema key %q in legacy schema mode", event, k)
			}
		}
		switch event {
		case "request":
			sawRequest = true
			ms, _ := strconv.ParseFloat(pairs["loki_vl_proxy.duration_ms"], 64)
			if pairs["http.route"] != "/loki/api/v1/query_range" || pairs["http.response.status_code"] != "500" || pairs["error.type"] != "500" ||
				ms < 40 || pairs["loki_vl_proxy.upstream.calls"] != "1" || pairs["loki_vl_proxy.cache.result"] == "" || pairs["loki_vl_proxy.flow.served"] == "" {
				t.Fatalf("request body %q", body)
			}
		case "upstream_request":
			sawUpstream = true
			if pairs["http.route"] != "/select/logsql/query" || pairs["http.response.status_code"] != "200" || pairs["http.request.method"] != "GET" && pairs["http.request.method"] != "POST" {
				t.Fatalf("upstream_request body %q", body)
			}
		}
	}
	if !sawRequest || !sawUpstream {
		t.Fatalf("lines\n%s", buf)
	}
}

// A value is quoted and escaped so a decoder reads back what was written: spaces, quotes, '=', a backslash, a
// newline and other control characters (removed), multi-byte runes and an empty value; a long value is cut on a
// rune boundary with "..." and the pair stays valid.
//
// conformance: observability-slow-query-log
func TestLogfmtValueRoundTrip(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"plain", "plain"},
		{"", ""},
		{"two words", "two words"},
		{`say "hi"`, `say "hi"`},
		{"a=b", "a=b"},
		{`back\slash`, `back\slash`},
		{"line1\nline2\ttab\x00nul\x1b[0m", "line1line2tabnul[0m"},
		{"héllo wörld €😀", "héllo wörld €😀"},
		{"bad\xffbytes", "badbytes"},
	} {
		got, err := decodeLogfmt("k=" + logfmtValue(tc.in, 160))
		if err != nil || got["k"] != tc.want {
			t.Errorf("%q: decoded %q (%v), want %q", tc.in, got["k"], err, tc.want)
		}
	}
	long := strings.Repeat("😀", 100)
	v := logfmtValue(long, 50)
	got, err := decodeLogfmt("k=" + v)
	if err != nil || !utf8.ValidString(got["k"]) || len(got["k"]) > 50 || !strings.HasSuffix(got["k"], "...") {
		t.Fatalf("long value %q (%v)", v, err)
	}
}

// The whole logfmt body is bounded (1 KiB); a body that does not fit drops pairs and ends with
// loki_vl_proxy.truncated=true.
//
// conformance: observability-slow-query-log
func TestLogBodyLogfmtIsBounded(t *testing.T) {
	var out bytes.Buffer
	h := newBodyHandler(slog.NewJSONHandler(&out, nil), logBodyLogfmt)
	r := slog.NewRecord(time.Now(), slog.LevelError, "upstream_request", 0)
	r.AddAttrs(slog.String("http.route", strings.Repeat("/x", 400)), slog.String("error.message", strings.Repeat("€ failed ", 600)),
		slog.String("outcome", strings.Repeat("o", 900)), slog.String("cache.result", strings.Repeat("c", 900)), slog.String("flow.served", strings.Repeat("s", 900)),
		slog.String("upstream.calls", strings.Repeat("u", 900)), slog.String("flow.vl.calls", strings.Repeat("f", 900)), slog.String("http.request.method", strings.Repeat("m", 900)))
	if err := h.Handle(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	var l map[string]any
	if err := json.Unmarshal(out.Bytes(), &l); err != nil {
		t.Fatal(err)
	}
	body := l["msg"].(string)
	_, rest, _ := strings.Cut(body, " ")
	pairs, err := decodeLogfmt(rest)
	if err != nil || len(body) > logBodyMax || pairs[logBodyTruncKey] != "true" || !utf8.ValidString(body) {
		t.Fatalf("%d bytes, %v, truncated=%q\n%s", len(body), err, pairs[logBodyTruncKey], body)
	}
}

// The body handler runs before the schema handler: the schema's keys and event.name are the same with any body
// format, and the two flags are independent.
//
// conformance: observability-slow-query-log
func TestLogBodyAndSchemaAreIndependent(t *testing.T) {
	for _, mode := range []logBody{logBodyEvent, logBodyLogfmt} {
		p, buf := bodyProxy(t, mode, logSchemaBoth, 0)
		p.slowQueryThreshold, p.slowUpstreamThreshold = time.Hour, time.Hour
		serveWithHeaders(p, http.StatusOK, nil)
		var n int
		for _, l := range allLines(t, buf) {
			if l["event.name"] != nil {
				n++
			}
			if l["event.name"] == "request" && (l["loki_vl_proxy.duration_ms"] == nil || l["loki_vl_proxy.request_id"] == nil) {
				t.Errorf("mode %d: schema keys missing %v", mode, l)
			}
		}
		if n == 0 {
			t.Errorf("mode %d: no event.name", mode)
		}
	}
}

// Every key a body can carry is a row of the key index in docs/logging.md.
//
// conformance: observability-slow-query-log
func TestLogBodyKeysAreInTheDocs(t *testing.T) {
	doc := logDocCells(t)
	for _, k := range logBodyKeys() {
		if !doc[k] || !logKeyStyle.MatchString(k) {
			t.Errorf("body key %q is not a row of docs/logging.md or is not a flat lower-case name", k)
		}
	}
}

// A backend_body_read line turns elapsed_seconds into milliseconds in its body. A value of another type leaves the
// pair out of the body instead of panicking.
//
// conformance: observability-slow-query-log
func TestLogBodyElapsedSecondsOfBodyRead(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(newBodyHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}), logBodyLogfmt))
	log.Info("backend_body_read", "backend.route", "/select/logsql/query", "outcome", "eof", "elapsed_seconds", 0.25)
	log.Info("backend_body_read", "backend.route", "/select/logsql/query", "outcome", "eof", "elapsed_seconds", "not a number")
	lines := allLines(t, &buf)
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2", len(lines))
	}
	first, _ := lines[0]["msg"].(string)
	if !strings.Contains(first, "loki_vl_proxy.duration_ms=250.000") {
		t.Errorf("a float elapsed_seconds is not in the body in milliseconds: %q", first)
	}
	second, _ := lines[1]["msg"].(string)
	if strings.Contains(second, "not a number") || !strings.HasPrefix(second, "backend_body_read ") {
		t.Errorf("a value of another type must leave its pair out of the body: %q", second)
	}
}
