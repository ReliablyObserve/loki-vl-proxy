package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A live tail whose query has a stage after a template that calls a function is not refused (no 500): it upgrades and
// asks VictoriaLogs the query as main's translation writes it. For a function main knew (upper of a label) the
// VictoriaLogs query is main's, byte for byte (recorded from main at 5bea62733). For a name main did not know
// (__line__, trunc, ...) main answered 400 before the upgrade (its parse check of the template); here the tail
// upgrades with the same translation, where VictoriaLogs prints the template as text: a change from main, open in
// semantics/template-function-stages-the-proxy-does-not-run until the tail runs the evaluator.
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailKeepsMainForAStageAfterAFunctionTemplate(t *testing.T) {
	for _, c := range []struct{ query, vl string }{
		{`{app="web"} | label_format x="{{ .app | upper }}" | x="WEB"`, `app:="web" | format "{{ .app | upper }}" as x | filter x:="WEB"`},
		{`{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`, `app:="web" | copy _msg as _lvp_line | format "{{ __line__ | upper }}" | filter ~"X"`},
	} {
		if got := tailVictoriaLogsQuery(t, c.query); got != c.vl {
			t.Errorf("%s: VictoriaLogs was asked %q, want %q", c.query, got, c.vl)
		}
	}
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
