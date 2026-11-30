package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// A streamed answer streams only on a connection whose write deadline it can set and whose flush reports a failed
// write (internal/proxy answer_stream.go): every writer the binary puts between the server and the routes keeps both
// reachable, with and without compression.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestServedHandlerKeepsTheStreamedAnswerDeadline(t *testing.T) {
	for _, mode := range []string{"none", "gzip", "auto"} {
		t.Run(mode, func(t *testing.T) {
			var deadlineErr, flushErr error
			reached := false
			done := make(chan struct{})
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				target := mw.ResponseControllerTarget(w)
				rc := http.NewResponseController(target)
				deadlineErr = rc.SetWriteDeadline(time.Now().Add(time.Minute))
				_, _ = w.Write([]byte(`{"status":"success"}`))
				flushErr = rc.Flush()
				for cur := target; cur != nil; {
					if _, ok := cur.(interface{ FlushError() error }); ok {
						reached = true
						break
					}
					u, ok := cur.(interface{ Unwrap() http.ResponseWriter })
					if !ok {
						break
					}
					cur = u.Unwrap()
				}
			})
			srv := httptest.NewServer(wrapHandler(next, 1024, mode, 0, nil))
			defer srv.Close()
			req, _ := http.NewRequest(http.MethodGet, srv.URL+"/loki/api/v1/query_range", nil)
			req.Header.Set("Accept-Encoding", "gzip")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			// The handler records its results on the server's goroutine; read them once it has returned.
			<-done
			if deadlineErr != nil || flushErr != nil || !reached {
				t.Fatalf("write deadline %v, flush %v, connection flush reached %v", deadlineErr, flushErr, reached)
			}
		})
	}
}
