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

// A live tail whose query has a stage after a template that calls a function keeps main's answer: the tail upgrades
// and reads VictoriaLogs (the query and query_range refusal does not reach it). Its evaluation through the template
// pipeline is the open case semantics/template-function-stages-the-proxy-does-not-run.
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailKeepsMainForAStageAfterAFunctionTemplate(t *testing.T) {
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
	q := `{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(front.URL, "http")+"/loki/api/v1/tail?query="+url.QueryEscape(q), http.Header{"X-Scope-OrgID": {"0"}})
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("the tail was refused: %d %v", status, err)
	}
	defer func() { _ = conn.Close() }()
	select {
	case got := <-asked:
		if got == "" {
			t.Error("VictoriaLogs was asked an empty tail query")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the tail never asked VictoriaLogs")
	}
}
