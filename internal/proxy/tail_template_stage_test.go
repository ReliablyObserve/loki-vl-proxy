package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A live tail whose query has a stage after a template that calls a function keeps main's answer until the tail runs
// the evaluator (a follow-up change; Loki streams the formatted lines): not refused (no new 500). For names main's
// tail check knew, it upgrades and asks VictoriaLogs main's query, byte for byte; for a name it did not know, the
// tail answers main's 400 and text before the upgrade (tailMainTemplateError). The rows were recorded from main at
// 5bea62733 with the same stub VictoriaLogs.
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailKeepsMainForAStageAfterAFunctionTemplate(t *testing.T) {
	for _, c := range []struct{ query, vl string }{
		{`{app="web"} | label_format x="{{ .app | upper }}" | x="WEB"`, `app:="web" | format "{{ .app | upper }}" as x | filter x:="WEB"`},
		{`{app="web"} | line_format "{{ .app | ToUpper }}" |= "W"`, `app:="web" | copy _msg as _lvp_line | format "{{ .app | ToUpper }}" | filter ~"W"`},
	} {
		if got := tailVictoriaLogsQuery(t, c.query); got != c.vl {
			t.Errorf("%s: VictoriaLogs was asked %q, want %q", c.query, got, c.vl)
		}
	}
	for _, c := range []struct{ query, text string }{
		{`{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`, `parse error : stage '| line_format "{{ __line__ | upper }}"' : invalid line template: template: line:1: function "__line__" not defined`},
		{`{app="web"} | line_format "{{ .app | upper }}" |= "W"`, `parse error : stage '| line_format "{{ .app | upper }}"' : invalid line template: template: line:1: function "upper" not defined`},
	} {
		code, body := tailRefusal(t, c.query)
		if code != http.StatusBadRequest || strings.TrimSpace(body) != c.text {
			t.Errorf("%s: %d %q, want main's 400 %q", c.query, code, body, c.text)
		}
	}
}

// tailRefusal opens a live tail of query that the proxy answers before the upgrade: its status and body.
func tailRefusal(t *testing.T, query string) (int, string) {
	t.Helper()
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(vl.Close)
	p := lineFormatProxy(t, &lineFormatBackend{Server: vl}, true)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	front := httptest.NewServer(mux)
	t.Cleanup(front.Close)
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(front.URL, "http")+"/loki/api/v1/tail?query="+url.QueryEscape(query), http.Header{"X-Scope-OrgID": {"0"}})
	if err == nil {
		_ = conn.Close()
		t.Fatalf("%s: the tail upgraded", query)
	}
	if resp == nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// tailVictoriaLogsQuery opens a live tail of query through the proxy and returns the query its VictoriaLogs tail read.
func tailVictoriaLogsQuery(t *testing.T, query string) string {
	t.Helper()
	asked := make(chan string, 8)
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/tail" {
			_ = r.ParseForm()
			select {
			case asked <- r.Form.Get("query"):
			default:
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(vl.Close)
	p := lineFormatProxy(t, &lineFormatBackend{Server: vl}, true)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	front := httptest.NewServer(mux)
	t.Cleanup(front.Close)
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(front.URL, "http")+"/loki/api/v1/tail?query="+url.QueryEscape(query), http.Header{"X-Scope-OrgID": {"0"}})
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("%s: the tail was refused: %d %v", query, status, err)
	}
	defer func() { _ = conn.Close() }()
	select {
	case got := <-asked:
		return got
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: the tail never asked VictoriaLogs", query)
	}
	return ""
}
