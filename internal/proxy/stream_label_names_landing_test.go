package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// landingBackend is a VictoriaLogs stand-in whose listing of the tenant's stream label names (the refresh's
// stream_field_names over query=*) answers once release is closed, or at once when release is nil. Every other
// call is recorded and answered with one row.
type landingBackend struct {
	names   []string
	release chan struct{}
	mu      sync.Mutex
	calls   []string
}

func (b *landingBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/stream_field_names") && r.FormValue("query") == "*" {
		if b.release != nil {
			select {
			case <-b.release:
			case <-r.Context().Done():
				return
			}
		}
		items := make([]string, 0, len(b.names))
		for _, n := range b.names {
			items = append(items, `{"value":"`+n+`","hits":1}`)
		}
		_, _ = w.Write([]byte(`{"values":[` + strings.Join(items, ",") + `]}`))
		return
	}
	b.mu.Lock()
	b.calls = append(b.calls, r.URL.Path+" "+r.FormValue("query")+" "+r.FormValue("start")+" "+r.FormValue("end"))
	b.mu.Unlock()
	w.Header().Set("Content-Type", "application/x-ndjson")
	_, _ = w.Write([]byte(extractedJSONRow + "\n"))
}

func (b *landingBackend) sortedCalls() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := append([]string(nil), b.calls...)
	sort.Strings(out)
	return out
}

// A cold replica's request asks VictoriaLogs the same reads whether the listing of the tenant's stream label names
// that its first read starts lands after the request or right after that first read, while the request runs. The
// request reads the names once (streamLabelNamesView); read apart, its later keys and translations (an identity
// leaf's, a missing range's) read the names that landed meanwhile and asked VictoriaLogs other reads.
// (A filter after a parser inside a metric, `sum(count_over_time({app="col"} | json | level="debug" [1m]))`, and a
// grouping by a stream label after a parser, `sum by (level) (count_over_time({app="col"} | logfmt [1m]))`, are left
// out: each races two reads and drops the loser, so against this backend the reads they send vary between two runs
// of the same landing.)
//
// conformance: semantics/stream-label-names-one-read-per-request
func TestStreamLabelNames_ListingLandingMidRequest(t *testing.T) {
	for _, path := range []string{"buffered", "windowed"} {
		for _, query := range []string{
			`{app="col"} | json | level="debug"`,
			`sum without (env) (count_over_time({app="col"} | logfmt [1m]))`,
			`max(sum without (env) (count_over_time({app="col"} | logfmt [1m])))`,
		} {
			t.Run(path+" "+query, func(t *testing.T) {
				run := func(landMidRequest bool) []string {
					b := &landingBackend{names: []string{"app", "env", "level"}}
					srv := httptest.NewServer(b)
					defer srv.Close()
					p := streamLabelsProxy(t, srv.URL, path)
					landed := false
					if landMidRequest {
						p.streamLabelNames.afterFirstRead = func() {
							deadline := time.Now().Add(10 * time.Second)
							for time.Now().Before(deadline) {
								if _, fresh := knownStreamLabelNames(p); fresh {
									landed = true
									return
								}
								time.Sleep(time.Millisecond)
							}
						}
					} else {
						b.release = make(chan struct{})
					}
					q := url.Values{"query": {query}, "start": {"1790871720000000000"}, "end": {"1790875320000000000"}, "step": {"60"}, "limit": {"10"}}
					w := httptest.NewRecorder()
					p.handleQueryRange(w, scopedRequest(p, "/loki/api/v1/query_range?"+q.Encode()))
					if !landMidRequest {
						if _, fresh := knownStreamLabelNames(p); fresh {
							t.Fatal("the held listing landed during the request")
						}
						close(b.release)
					} else if !landed {
						t.Fatal("the request read no stream label names, or the listing never landed")
					}
					waitRefreshDone(t, p)
					return b.sortedCalls()
				}
				held, mid := run(false), run(true)
				if strings.Join(held, "\n") != strings.Join(mid, "\n") {
					t.Errorf("the request's reads depend on when the listing landed:\nlanded after:\n%s\nlanded during:\n%s",
						strings.Join(held, "\n"), strings.Join(mid, "\n"))
				}
			})
		}
	}
}
