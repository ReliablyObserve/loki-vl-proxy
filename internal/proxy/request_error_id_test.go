package proxy

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// A `request error` line carries the request id of its request from every handler that writes the error with the
// request's context (writeErrorCtx, writeErrorCauseCtx, writeErrorShapedCtx): the request is sent through the real
// routes, so the handler chain (step layer, answer cache, validation layers) stands between the request logger and
// the writer. The id of the `request error` line is the id of the `request` line.
//
// conformance: observability-slow-query-log
func TestRequestErrorLineCarriesTheRequestIDFromEveryHandler(t *testing.T) {
	const rangeQ = "/loki/api/v1/query_range?start=1796367600000000000&end=1796371200000000000&limit=10&query="
	for _, tc := range []struct {
		name   string
		target string
		header map[string]string
		status int
	}{
		{"query_range: bad step", rangeQ + url.QueryEscape(`{app="a"}`) + "&step=abc", nil, 400},
		{"query_range: end before start", "/loki/api/v1/query_range?start=1796371200000000000&end=1796367600000000000&query=" + url.QueryEscape(`{app="a"}`), nil, 400},
		{"query_range: step below a millisecond", rangeQ + url.QueryEscape(`{app="a"}`) + "&step=0.0001", nil, 400},
		{"query_range: unparseable", rangeQ + url.QueryEscape(`{app="a"} |= `), nil, 400},
		{"query_range: binary of unparseable", rangeQ + url.QueryEscape(`sum(rate({app="a"}[1m])) / `), nil, 400},
		{"query: log query on the instant route", "/loki/api/v1/query?query=" + url.QueryEscape(`{app="a"}`) + "&time=1796371200", nil, 400},
		{"volume: bad request", "/loki/api/v1/index/volume?query=", nil, 400},
		{"query_range: line_format fails at run time", rangeQ + url.QueryEscape(`{app="a"} | line_format "{{ regexReplaceAll \"(\" .app \"x\" }}"`), nil, 400},
		{"tail: origin not allowed", "/loki/api/v1/tail?query=" + url.QueryEscape(`{app="a"}`), map[string]string{"Origin": "https://not-allowed.example.com"}, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"_time":"2026-12-04T10:00:00Z","_msg":"hello","_stream":"{app=\"a\"}","app":"a"}` + "\n"))
			}))
			t.Cleanup(backend.Close)
			p := newTestProxy(t, backend.URL)
			var buf bytes.Buffer
			p.logSchema = logSchemaBoth
			p.log = slog.New(newSchemaHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), logSchemaBoth))
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			var errID, reqID string
			errLines := 0
			for _, l := range allLines(t, &buf) {
				id, _ := l["loki_vl_proxy.request_id"].(string)
				switch l["msg"] {
				case "request error":
					errID, errLines = id, errLines+1
				case "request":
					reqID = id
				}
			}
			if rec.Code != tc.status {
				t.Fatalf("status %d, want %d (body %q)", rec.Code, tc.status, strings.TrimSpace(rec.Body.String()))
			}
			if errLines != 1 || reqID == "" || errID != reqID {
				t.Errorf("%d request error line(s) with request id %q, the request line has %q", errLines, errID, reqID)
			}
		})
	}
}

// The ruler routes write their errors in the ruler's shapes (writeErrorShapedCtx): the request error line of each
// carries the request id too.
//
// conformance: observability-slow-query-log
func TestRequestErrorLineCarriesTheRequestIDOnRulerRoutes(t *testing.T) {
	ruler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Query().Get("rule_group[]"), "g-empty") {
			_, _ = w.Write([]byte(`{"status":"success","data":{"groups":[]}}`))
			return
		}
		http.Error(w, "backend text", http.StatusBadGateway)
	}))
	t.Cleanup(ruler.Close)
	p, mux := newAlertProxyMux(t, Config{BackendURL: "http://unused", RulerBackendURL: ruler.URL, AlertsBackendURL: ruler.URL})
	var buf bytes.Buffer
	p.logSchema = logSchemaBoth
	p.log = slog.New(newSchemaHandler(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), logSchemaBoth))
	for name, tc := range map[string]struct {
		target string
		status int
	}{
		"unsupported rule type":     {"/prometheus/api/v1/rules?type=xyz", 400},
		"group does not exist":      {"/loki/api/v1/rules/ns/g-empty", 404},
		"namespace cannot be read":  {"/loki/api/v1/rules/%25zz", 500},
		"backend failure on a view": {"/api/prom/rules", 500},
	} {
		buf.Reset()
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.target, nil))
		if rec.Code != tc.status {
			t.Fatalf("%s: status %d, want %d", name, rec.Code, tc.status)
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
}
