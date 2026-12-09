package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

// A read whose context already ended (its deadline passed, or its caller went
// away) while the request was still deciding what to read is not sent, and is
// not recorded as an upstream 504 or 499: no VictoriaLogs call happened. A
// listing that ran past its deadline used to send each of its remaining pieces
// at once and record every one as a VictoriaLogs 504 of a few microseconds.
//
// conformance: semantics/ended-read-not-sent
func TestBackend_DeadContextIsNeitherSentNorRecorded(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	expired, cancel := context.WithDeadline(scopedRequest(p, "/").Context(), time.Now().Add(-time.Second))
	defer cancel()
	canceled, cancel2 := context.WithCancel(scopedRequest(p, "/").Context())
	cancel2()
	params := url.Values{"query": {"*"}}
	for name, tc := range map[string]struct {
		ctx  context.Context
		want error
	}{"deadline": {expired, context.DeadlineExceeded}, "canceled": {canceled, context.Canceled}} {
		t.Run(name, func(t *testing.T) {
			if _, err := p.vlGetInner(tc.ctx, "/select/logsql/stream_field_names", params); !errors.Is(err, tc.want) {
				t.Errorf("GET err = %v, want %v", err, tc.want)
			}
			if _, err := p.vlPost(tc.ctx, "/select/logsql/query", params); !errors.Is(err, tc.want) {
				t.Errorf("POST err = %v, want %v", err, tc.want)
			}
		})
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("%d calls sent on an ended context", n)
	}
	for _, path := range []string{"/select/logsql/stream_field_names", "/select/logsql/query"} {
		for _, status := range []int{499, 504} {
			if n := upstreamStatusCount(p, path, status); n != 0 {
				t.Errorf("upstream %s %d recorded %v times for calls never sent", path, status, n)
			}
		}
	}
}
