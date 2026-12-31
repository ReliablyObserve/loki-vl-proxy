package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A sum without over a bare logfmt count past the line ceiling, in a window whose lines name labels, is the identity
// route's: its leaf's lines are folded into the sum's groups as they are named, every parsed key a label, and the
// request's series limit is held on those groups (Loki's error past it), never the handlers' answer of the stream's
// labels alone.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutPastTheCeilingWitnessed(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	distinct := int64(identityWithoutLineCeiling + 5)
	for _, tc := range []struct {
		name  string
		limit int
		code  int
	}{
		{"within the limit", 100, http.StatusOK},
		{"past the limit", 50, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }, distinct, time.Minute, 0)
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: tc.limit})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			for _, round := range []string{"first", "memo"} {
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				if rec.Code != tc.code {
					t.Fatalf("%s: %d %.300s, want %d", round, rec.Code, rec.Body.String(), tc.code)
				}
				body := rec.Body.String()
				switch tc.code {
				case http.StatusOK:
					if n := strings.Count(body, `"id":"`); n < 60 || n > 62 {
						t.Fatalf("%s: %.400s, want a series per id", round, body)
					}
				default:
					if !strings.Contains(body, fmt.Sprintf("maximum number of series (%d) reached for a single query", tc.limit)) {
						t.Fatalf("%s: %.400s, want Loki's series limit", round, body)
					}
				}
			}
		})
	}
}

// Through the server's own route, the witnessed window's leaf read past the buffered bound is named as it arrives and
// its answer streams to the client: the answer a bound that holds both writes, byte for byte; past the request's series limit the client gets Loki's 400
// whole, before any byte of the answer (the limit is held on the sum's groups before the answer starts).
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutPastTheCeilingStreams(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	distinct := int64(identityWithoutLineCeiling + 5)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	get := func(limit, bound int) (int, string, *Proxy) {
		t.Helper()
		backend, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }, distinct, time.Minute, 0)
		defer backend.Close()
		cfg := Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", LabelStyle: LabelStyleUnderscores,
			MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: limit, StreamedAnswerWriteTimeout: 30 * time.Second}
		cfg.ExecutionLimits.BackendMaxBufferedResponseBytes = bound
		p, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		srv := httptest.NewUnstartedServer(mux)
		srv.Config.WriteTimeout = 30 * time.Second
		srv.Start()
		defer srv.Close()
		resp, err := http.Get(srv.URL + "/loki/api/v1/query_range?" + params.Encode())
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body), p
	}
	code, held, p := get(100, 64<<20)
	if code != http.StatusOK || internalOperationCount(p, logfmtIdentityLineOp, "wrapped_without_streamed") != 0 {
		t.Fatalf("held: %d %.300s", code, held)
	}
	// The window's answer is small: every answer of the request streams from its first byte (the test threshold).
	answerStreamThreshold.Store(1)
	t.Cleanup(func() { answerStreamThreshold.Store(0) })
	code, streamed, p := get(100, 64<<10)
	if code != http.StatusOK || internalOperationCount(p, logfmtIdentityLineOp, "wrapped_without_streamed") != 1 {
		t.Fatalf("streamed: %d %.300s", code, streamed)
	}
	if a, b := withoutResultOf(t, streamed), withoutResultOf(t, held); a != b {
		t.Fatalf("the streamed answer's result is not the held one's:\n%.300s\n%.300s", a, b)
	}
	code, refused, _ := get(50, 64<<10)
	if code != http.StatusBadRequest || !strings.Contains(refused, "maximum number of series (50) reached for a single query") {
		t.Fatalf("past the limit: %d %.300s", code, refused)
	}
}

// A settled window past the ceiling whose lines hold no `=` is witnessed once: its clean verdict is kept per settled
// hour with the flag screens' verdicts, so the same window again (another replica's request through the peers too)
// reads no witness for a window inside those hours, and the handlers' answer is the query's both times.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutWitnessKeepsCleanHours(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	distinct := int64(identityWithoutLineCeiling + 5)
	srv, calls := flaggedWindowBackend(t, withoutTestLine(distinct), distinct, time.Minute, 0)
	defer srv.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
		QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	witnesses := func() int { return strings.Count(strings.Join(calls(), "\n"), "witness") }
	for round, start := range []time.Time{end.Add(-time.Hour), end.Add(-time.Hour + 5*time.Minute)} {
		// The second request asks a window inside the hour the first covered: no answer of the first is its answer.
		params.Set("start", fmt.Sprint(start.UnixNano()))
		before := len(calls())
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"id"`) {
			t.Fatalf("round %d: %d %.300s, want the stream labels alone", round, rec.Code, rec.Body.String())
		}
		if n := witnesses(); n != 1 || len(calls()) == before {
			t.Fatalf("round %d: %d witness reads in all, want 1, and a read of the round: %v", round, n, calls())
		}
	}
}

// A moved window of a witnessed query whose earlier answer the settled steps keep is the answer of the moved window
// asked alone: the steps it does not hold are read as the whole window is (every parsed key a label), never as a
// missing range the handlers answer with the stream labels alone.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutMovedWindowWitnessed(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	distinct := int64(identityWithoutLineCeiling + 5)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	ask := func(p *Proxy, at time.Time) string {
		t.Helper()
		params := url.Values{"query": {q}, "start": {fmt.Sprint(at.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(at.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%v: %d %.300s", at, rec.Code, rec.Body.String())
		}
		return withoutResultOf(t, rec.Body.String())
	}
	// reads notes the span of each line read (the leaf's distinct lines) the proxy sends.
	var mu sync.Mutex
	var reads []string
	proxy := func() *Proxy {
		srv, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }, distinct, time.Minute, 0)
		t.Cleanup(srv.Close)
		target, _ := url.Parse(srv.URL)
		forward := httputil.NewSingleHostReverseProxy(target)
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			form, _ := url.ParseQuery(string(body))
			if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(form.Get("query"), "_msg) count() as c") {
				mu.Lock()
				reads = append(reads, form.Get("start")+" "+form.Get("end"))
				mu.Unlock()
			}
			forward.ServeHTTP(w, r)
		}))
		t.Cleanup(front.Close)
		p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
			QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		return p
	}
	kept := proxy()
	ask(kept, end)
	mu.Lock()
	reads = nil
	mu.Unlock()
	moved := ask(kept, end.Add(time.Minute))
	mu.Lock()
	movedReads := reads
	reads = nil
	mu.Unlock()
	alone := ask(proxy(), end.Add(time.Minute))
	if moved != alone || !strings.Contains(alone, `"id":"`) {
		t.Fatalf("the moved window:\n%.400s\nasked alone:\n%.400s", moved, alone)
	}
	// The moved window's leaf is read over its whole fetch range, as the window asked alone reads it: nothing of the
	// earlier answer was kept as settled steps.
	if len(movedReads) != 1 || fmt.Sprint(movedReads) != fmt.Sprint(reads) {
		t.Fatalf("line reads of the moved window %v, of the window asked alone %v", movedReads, reads)
	}
}

// withoutResultOf is an answer's status, result type and result bytes (its statistics hold timings).
func withoutResultOf(t *testing.T, body string) string {
	t.Helper()
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil || len(answer.Data.Result) < 2 {
		t.Fatalf("answer %.300s: %v", body, err)
	}
	return answer.Status + " " + answer.Data.ResultType + " " + string(answer.Data.Result)
}

// withoutTestLine is the k-th line of a window of distinct lines: one that names labels (id, path) within the line
// ceiling, and past it a line no key is parsed from (no "="), whose window the handlers' answer is the query's for.
func withoutTestLine(distinct int64) func(k int64) string {
	if distinct > identityWithoutLineCeiling {
		return func(k int64) string { return fmt.Sprintf("id%d path", k%distinct) }
	}
	return func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }
}

// The handlers' answer of a nested without asked beside the line count of a moved window's missing step, which the count
// drops for a window past the ceiling whose lines name labels (the handlers group by the stream alone), keeps no settled
// steps under the query's key: a window of that one step asked next is answered with the labels its lines name, as on a
// proxy that never saw the moved window. The count is slow here, so the handlers' answer is complete before it is dropped.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestNestedWithoutBesideAnswerKeepsNoSteps(t *testing.T) {
	const q = `max by (path) (sum without (app) (count_over_time({app="a"} | logfmt [1m])))`
	distinct := int64(identityWithoutLineCeiling + 5)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	ask := func(mux http.Handler, from, to time.Time) string {
		t.Helper()
		params := url.Values{"query": {q}, "start": {fmt.Sprint(from.UnixNano())}, "end": {fmt.Sprint(to.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s..%s: %d %.300s", from, to, rec.Code, rec.Body.String())
		}
		return withoutResultOf(t, rec.Body.String())
	}
	proxy := func() (*Proxy, http.Handler) {
		srv, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/p%d", k%distinct, k%3) },
			distinct, time.Minute, 300*time.Millisecond)
		t.Cleanup(srv.Close)
		p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
			QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		return p, mux
	}
	kept, mux := proxy()
	// The first answer lists the tenant's stream label names (part of the steps' key); each window after it is moved
	// back a minute, so its missing step is one minute at the old edge.
	for i := 0; i < 4; i++ {
		at := end.Add(-time.Duration(i) * time.Minute)
		ask(mux, at.Add(-time.Hour), at)
		kept.WaitOffRequestPathStores()
	}
	for i := 1; i < 4; i++ {
		edge := end.Add(-time.Hour - time.Duration(i)*time.Minute)
		_, fresh := proxy()
		if got, want := ask(mux, edge, edge), ask(fresh, edge, edge); got != want || !strings.Contains(want, `"path":"/p`) {
			t.Errorf("the step at the old edge of window %d:\n%.400s\nasked of a fresh proxy:\n%.400s", i, got, want)
		}
	}
}

// A moved window of a nested without whose kept steps the identity route evaluated reads only its missing steps' lines,
// folded, beside their bound: no witness of them and no handlers' answer beside them, within the line ceiling or past
// it, whether its lines name keys or not; its answer is a fresh proxy's. A window past the ceiling whose lines name no
// key is the handlers' answer: its steps are kept under their route (queryStepsRun.armOn), and its moved window,
// whose missing steps that route does not evaluate, is decided as before, a fresh proxy's answer too.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestNestedWithoutMissingStepsReadKeptRoute(t *testing.T) {
	const q = `max by (path) (sum without (app) (count_over_time({app="a"} | logfmt [1m])))`
	keyed := func(distinct int64) func(int64) string {
		return func(k int64) string { return fmt.Sprintf("id=%d path=/p%d", k%distinct, k%3) }
	}
	keyless := func(distinct int64) func(int64) string {
		return func(k int64) string { return fmt.Sprintf("line %d of path /p%d", k%distinct, k%3) }
	}
	busy := int64(identityWithoutLineCeiling + 5)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	// A row a bucket, a step a bucket: a moved window's missing steps are its old edge, of move's length and the
	// range's, past the ceiling when they hold more distinct lines than it (the backend counts every window's distinct
	// lines as distinct). keyed: the lines name a path; kept: the identity route's steps are kept.
	for name, c := range map[string]struct {
		bucket, move, window time.Duration
		line                 func(int64) string
		distinct             int64
		keyed, kept          bool
	}{
		"within the ceiling":               {time.Minute, time.Minute, time.Hour, keyed(busy), busy, true, true},
		"past the ceiling":                 {time.Second, 35 * time.Minute, time.Hour, keyed(busy), busy, true, true},
		"within the ceiling, no key named": {time.Minute, time.Minute, time.Hour, keyless(50), 50, false, true},
		"past the ceiling, no key named":   {time.Second, time.Minute, 8 * time.Minute, keyless(busy), busy, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			ask := func(mux http.Handler, from, to time.Time) string {
				t.Helper()
				params := url.Values{"query": {q}, "start": {fmt.Sprint(from.UnixNano())}, "end": {fmt.Sprint(to.UnixNano())},
					"step": {fmt.Sprint(c.bucket.Seconds())}}
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				if rec.Code != http.StatusOK {
					t.Fatalf("%s..%s: %d %.300s", from, to, rec.Code, rec.Body.String())
				}
				return withoutResultOf(t, rec.Body.String())
			}
			proxy := func() (*Proxy, http.Handler, func() []string) {
				srv, calls := flaggedWindowBackend(t, c.line, c.distinct, c.bucket, 0)
				t.Cleanup(srv.Close)
				p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
					QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { closeTestProxy(p) })
				mux := http.NewServeMux()
				p.RegisterRoutes(mux)
				return p, mux, calls
			}
			kept, mux, calls := proxy()
			for i := 0; i < 2; i++ { // the second answer is the first with the tenant's stream label names known
				ask(mux, end.Add(-c.window), end)
				kept.WaitOffRequestPathStores()
				// The first answer's steps are kept, whichever route wrote it: past the ceiling, in a window too short
				// for its newest slice to be counted first, the handlers' answer asked beside the count (armOn); the
				// next, from the route's verdict, is the handlers' alone.
				if i == 0 && queryStepsStored(t, kept) == 0 {
					t.Fatal("the window's steps were not kept")
				}
			}
			for i := 1; i < 4; i++ {
				at := end.Add(-time.Duration(i) * c.move)
				before := len(calls())
				got := ask(mux, at.Add(-c.window), at)
				kept.WaitOffRequestPathStores()
				sent := calls()[before:]
				_, fresh, _ := proxy()
				if want := ask(fresh, at.Add(-c.window), at); got != want || strings.Contains(want, `"path":"/p1"`) != c.keyed {
					t.Fatalf("window moved back %d times:\n%.400s\nasked of a fresh proxy:\n%.400s", i, got, want)
				}
				kinds := map[string]int{}
				for _, c := range sent {
					kinds[strings.Fields(c)[0]]++
				}
				if c.kept && (len(sent) != 2 || kinds["line"] != 1 || kinds["bound"] != 1) {
					t.Errorf("window moved back %d times sent %v, want its missing steps' line read beside their bound", i, sent)
				}
			}
		})
	}
}

// queryStepsStored is the count of the settled steps p kept (query_steps_cache, outcome stored), read from its metrics.
func queryStepsStored(t *testing.T, p *Proxy) int {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	const name = `loki_vl_proxy_internal_operation_total{operation="query_steps_cache",outcome="stored"} `
	for _, l := range strings.Split(rec.Body.String(), "\n") {
		if v, ok := strings.CutPrefix(l, name); ok {
			n, _ := strconv.Atoi(v)
			return n
		}
	}
	return 0
}
