package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// namesRequest is one request of the stream label names set.
type namesRequest struct {
	name, path string
	params     url.Values
	header     http.Header
}

func namesRequests(first string, end time.Time) []namesRequest {
	sel := `{app="shop"}`
	win := func() url.Values {
		return url.Values{"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	}
	with := func(p url.Values) url.Values {
		v := win()
		for k, x := range p {
			v[k] = x
		}
		return v
	}
	return []namesRequest{
		{"logs", "/loki/api/v1/query_range", with(url.Values{"query": {sel}, "limit": {"100"}}), nil},
		{"grouped metric", "/loki/api/v1/query_range", with(url.Values{"query": {fmt.Sprintf("sum by (%s) (count_over_time(%s[1m]))", first, sel)}, "step": {"60"}}), nil},
		{"series", "/loki/api/v1/series", with(url.Values{"match[]": {sel}}), nil},
		{"labels", "/loki/api/v1/labels", with(url.Values{"query": {sel}}), nil},
		{"label values", "/loki/api/v1/label/" + first + "/values", with(url.Values{"query": {sel}}), nil},
		{"detected labels", "/loki/api/v1/detected_labels", with(url.Values{"query": {sel}}), http.Header{"X-Query-Tags": {"Source=grafana-lokiexplore-app"}}},
		{"volume", "/loki/api/v1/index/volume", with(url.Values{"query": {sel}}), nil},
	}
}

// firstDiff names where two answers first differ, for a failure message.
func firstDiff(a, b string) string {
	i := 0
	for i < len(a) && i < len(b) && a[i] == b[i] {
		i++
	}
	lo := max(0, i-40)
	return fmt.Sprintf("at byte %d: %q vs %q", i, a[lo:min(len(a), i+60)], b[lo:min(len(b), i+60)])
}

// comparable is the answer in the form two answers are compared in. The labels, label values and detected labels
// answers are compared as their raw bytes, except that one trailing newline is ignored: an answer read from the cache
// lacks the newline the fresh one ends with, on main and for a control stream alike (not a name effect: the open case
// profiles/json-answers-trailing-newline). The other answers (log streams, metric results, series, volume) are
// compared as the same JSON value: the proxy writes the members of a label object in no fixed order (neither does
// Loki), and a Loki-style answer carries a query stats block whose timings differ per run, so the stats are dropped
// and the keys sorted before the comparison.
func comparable(path, body string) string {
	if strings.HasSuffix(path, "/labels") || strings.Contains(path, "/values") || strings.HasSuffix(path, "/detected_labels") {
		return strings.TrimSuffix(body, "\n")
	}
	var v map[string]any
	if json.Unmarshal([]byte(body), &v) != nil {
		return body
	}
	if d, ok := v["data"].(map[string]any); ok {
		delete(d, "stats")
	}
	out, _ := json.Marshal(v)
	return string(out)
}

func (r namesRequest) do(h http.Handler) (int, string, string) {
	req := httptest.NewRequest(http.MethodGet, r.path+"?"+r.params.Encode(), nil)
	for k, v := range r.header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	b, _ := io.ReadAll(rec.Result().Body)
	return rec.Code, comparable(r.path, string(b)), rec.Header().Get("X-Loki-VL-Backend-Calls")
}

// slowNamesBackend is streamNamesBackendFor behind a fixed delay, so requests made at once overlap in the proxy.
func slowNamesBackend(t *testing.T, w costWorkload, calls *atomic.Int64, delay time.Duration) *httptest.Server {
	t.Helper()
	inner := streamNamesBackendFor(t, w.stream, w.names, calls)
	t.Cleanup(inner.Close)
	target, _ := url.Parse(inner.URL)
	rp := httputil.NewSingleHostReverseProxy(target)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		rp.ServeHTTP(rw, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// Eight clients that send the same request at once make no more VictoriaLogs calls than one client does, and every
// one of them is answered the same answer (see comparable for what the same means): the stream label name rule adds no read per client, on a stream whose names
// Loki keeps as written. The control is the single client on the same stream, so a read made once per client (a
// redundant read on the rule's path) raises the concurrent total above the single total and fails this test.
//
// conformance: semantics/stream-label-names-renamed, quality/query-range-settled-steps
func TestStreamLabelNamesConcurrentClientsCoalesce(t *testing.T) {
	w := costWorkloadOf("named", []string{"a__b", "a_", "__x", "_x", "Ab__C"})
	// Keep the one-hour request and its inclusive end edge. If the last
	// minute seals between the single client and the burst, the inventory
	// splits that same request into a different number of reads.
	end := time.Now().Truncate(time.Minute).Add(-metadataInventorySealLag - time.Minute)
	build := func(t *testing.T) (http.Handler, *atomic.Int64) {
		var calls atomic.Int64
		backend := slowNamesBackend(t, w, &calls, 40*time.Millisecond)
		p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, DebugVLCallsHeader: true})
		if err != nil {
			t.Fatalf("new proxy: %v", err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		return mux, &calls
	}
	const clients = 8
	for _, rq := range namesRequests(w.first, end) {
		t.Run(rq.name, func(t *testing.T) {
			single, singleCalls := build(t)
			code, body, _ := rq.do(single)
			if code != http.StatusOK {
				t.Fatalf("single client status %d: %.200s", code, body)
			}
			base := singleCalls.Load()

			h, calls := build(t)
			var wg sync.WaitGroup
			start := make(chan struct{})
			codes, bodies := make([]int, clients), make([]string, clients)
			for i := 0; i < clients; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					codes[i], bodies[i], _ = rq.do(h)
				}()
			}
			close(start)
			wg.Wait()
			for i := 0; i < clients; i++ {
				if codes[i] != code || bodies[i] != body {
					t.Errorf("client %d answered status %d (%d bytes), the single client %d (%d bytes), %s", i, codes[i], len(bodies[i]), code, len(body), firstDiff(bodies[i], body))
				}
			}
			if got := calls.Load(); got > base {
				t.Errorf("%d clients made %d VictoriaLogs calls, one client %d", clients, got, base)
			}
			t.Logf("%-16s VictoriaLogs calls: %d clients %d, one client %d", rq.name, clients, calls.Load(), base)
		})
	}
}

// A restarted proxy answers from the disk tier the bytes the first one answered: the same requests are made to a first
// proxy (cold, so it reads VictoriaLogs), which is shut down and reopened on the same disk file, and the second proxy
// answers each from the disk-loaded cache, the same answer (see comparable). The labels, label values, detected labels and volume answers
// are held by the disk tier and make 0 VictoriaLogs calls after the restart. A log query, a grouped metric query and
// a series request are not held by it in this configuration: they read VictoriaLogs once after a restart, the same
// as on a control stream no rule touches, which is what the test pins (the rule adds nothing to the restart cost).
// The names are the stream label names Loki keeps as written; the learned-name store is memory only and starts empty
// after a restart, so a name restored in another spelling changes the answer and fails this test.
//
// conformance: semantics/stream-label-names-renamed, cache-restart-handover
func TestStreamLabelNamesRestartAnswersFromDiskWithNoCalls(t *testing.T) {
	named := restartAnswersFromDisk(t, costWorkloadOf("named", []string{"a__b", "a_", "__x", "_x", "Ab__C"}))
	control := restartAnswersFromDisk(t, costWorkloadOf("control", []string{"pa", "pb", "pc", "pd", "pe"}))
	for name, n := range named {
		if control[name] != n {
			t.Errorf("%s after restart: %d VictoriaLogs calls on the named stream, %d on the control", name, n, control[name])
		}
		switch name {
		case "labels", "label values", "detected labels", "volume":
			if n != 0 {
				t.Errorf("%s after restart made %d VictoriaLogs calls, want 0 (answered from the disk tier)", name, n)
			}
		}
		t.Logf("%-16s calls after restart: %d (control %d)", name, n, control[name])
	}
}

// restartAnswersFromDisk runs the set against a first proxy, restarts it on the same disk file and returns, per
// request, the VictoriaLogs calls the second proxy made; it fails when an answer differs from the first proxy's.
func restartAnswersFromDisk(t *testing.T, w costWorkload) map[string]int {
	t.Helper()
	end := time.Now().Truncate(time.Minute).Add(-72 * time.Hour) // settled: no recent-tail handling
	var calls atomic.Int64
	backend := streamNamesBackendFor(t, w.stream, w.names, &calls)
	defer backend.Close()
	path := filepath.Join(t.TempDir(), "cache.db")
	cfg := Config{CacheShutdownFlushTimeout: 5 * time.Second, CacheStartupWarmBytes: 1 << 20,
		CacheHandoverScope: func() string { return "names" }, DebugVLCallsHeader: true,
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	serve := func(f *handoverProxyFixture) http.Handler {
		mux := http.NewServeMux()
		f.p.RegisterRoutes(mux)
		return mux
	}

	first := openHandoverProxy(t, path, backend.URL, cfg)
	first.p.Init()
	waitWarmDone(t, first.p)
	h1 := serve(first)
	want := map[string]string{}
	for _, rq := range namesRequests(w.first, end) {
		code, body, n := rq.do(h1)
		if code != http.StatusOK {
			t.Fatalf("%s: first proxy %s: status %d: %.200s", w.name, rq.name, code, body)
		}
		if n == "" || n == "0" {
			t.Fatalf("%s: first proxy %s: %q VictoriaLogs calls, the cold read must make some", w.name, rq.name, n)
		}
		want[rq.name] = body
	}
	first.shutdown(t)

	second := openHandoverProxy(t, path, backend.URL, cfg)
	second.p.Init()
	waitWarmDone(t, second.p)
	h2 := serve(second)
	got := map[string]int{}
	for _, rq := range namesRequests(w.first, end) {
		code, body, n := rq.do(h2)
		if code != http.StatusOK || body != want[rq.name] {
			t.Errorf("%s: %s after restart: status %d, %d bytes, want the first proxy's %d bytes, %s", w.name, rq.name, code, len(body), len(want[rq.name]), firstDiff(body, want[rq.name]))
		}
		c, err := strconv.Atoi(n)
		if err != nil {
			t.Fatalf("%s: %s after restart: X-Loki-VL-Backend-Calls %q is not a number", w.name, rq.name, n)
		}
		got[rq.name] = c
	}
	second.shutdown(t)
	return got
}
