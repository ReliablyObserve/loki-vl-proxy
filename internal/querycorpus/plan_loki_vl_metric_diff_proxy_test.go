package querycorpus_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// The proxy side of the Loki metric differential: the real query and query_range handlers of a proxy built with
// proxy.New, in front of VictoriaLogs. Every request the handler sends reaches a front server that either forwards it
// to VictoriaLogs' own query handlers (the serve command of test/oracle/vl, holding the query's data under a tenant of
// its own) and records the answer (record mode), or answers it from the recorded answers (the fast path); a request
// that was not recorded is stale. The handler's whole metric path runs either way: the request it builds from the
// query and the plan's route, and every step after VictoriaLogs' answer (bucket relabelling, zero fill, series
// identity, binary operations, label_replace, offsets, the error layer and the response encoding).

// metricVLAnswer is VictoriaLogs' answer to one request.
type metricVLAnswer struct {
	Status int    `json:"s"`
	Body   string `json:"b"`
}

// metricFront is the VictoriaLogs the handler talks to.
type metricFront struct {
	version string
	// upstream and tenant are the query server and the data set's tenant (record mode); answers the recorded
	// answers by the hash of the request key (the keys hold the whole LogsQL text: the file keeps their hashes).
	upstream string
	tenant   uint32
	answers  map[string]metricVLAnswer
	// streamNames, when set, are the tenant's stream label names the front lists to the proxy's background listing
	// (stream_field_names over the recent window, which holds no data of the fixture): runMetricHandler then
	// answers the request as a proxy that knows them (warmStreamLabelNames).
	streamNames []string
	// fast (record mode) answers a request already recorded from the record, as a replay does, and forwards only a
	// new one: the handler's races then run at the speed of a replay.
	fast bool
	// racingProbes sends the request unmarked: its probes race as in production, the first risky verdict cancelling
	// the others. Every other run is marked (proxy.WithDeterministicProbes), so which calls reach VictoriaLogs does
	// not depend on which probe answers first and a recording equals every replay of it.
	racingProbes bool
	// beforeReply is an optional in-memory latency/cancellation control.
	beforeReply   func(*http.Request, string)
	forwardNative func(*http.Request, []byte) metricVLAnswer

	mu       sync.Mutex
	recorded map[string]metricVLAnswer
	// texts are the request keys of recorded by their hashes (record mode), for a live check to name a request the
	// record lacks; the file keeps the hashes only.
	texts   map[string]string
	missing []string
	sent    []string
}

// metricRequestKey is a request as the front server keys it: the path and every form parameter, sorted (the query
// string and a form body merged).
func metricRequestKey(r *http.Request, body []byte) string {
	form := url.Values{}
	for k, v := range r.URL.Query() {
		form[k] = append(form[k], v...)
	}
	if pf, err := url.ParseQuery(string(body)); err == nil && len(body) > 0 {
		for k, v := range pf {
			form[k] = append(form[k], v...)
		}
	}
	for k := range form {
		sort.Strings(form[k])
	}
	return r.URL.Path + "?" + form.Encode()
}

func (s *metricFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/health":
		_, _ = io.WriteString(w, "OK")
		return
	case "/metrics":
		_, _ = io.WriteString(w, `vm_app_version{version="victoria-logs-20260101-000000-tags-`+s.version+`-0-g0000000", short_version="`+s.version+`"} 1`+"\n")
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		// A handler may cancel a parallel probe while its POST body is still arriving. A partial body is no
		// VictoriaLogs request to record or replay: its truncated form would otherwise create a varying stale key.
		http.Error(w, "read request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	key := metricRequestKey(r, body)
	if len(s.streamNames) > 0 && answerRequests([]string{key}) == nil {
		// A background listing of every stream (query=*, answerRequests): the names as the tenant's data holds them.
		values := make([]map[string]any, len(s.streamNames))
		for i, n := range s.streamNames {
			values[i] = map[string]any{"value": n, "hits": 1}
		}
		out, _ := json.Marshal(map[string]any{"values": values})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
		return
	}
	s.mu.Lock()
	s.sent = append(s.sent, key)
	s.mu.Unlock()
	if s.beforeReply != nil {
		s.beforeReply(r, key)
	}
	var a metricVLAnswer
	if s.upstream != "" {
		known := false
		if s.fast {
			s.mu.Lock()
			a, known = s.recorded[shortHash(key)]
			s.mu.Unlock()
		}
		if !known {
			if s.forwardNative != nil {
				a = s.forwardNative(r, body)
			} else {
				a = s.forward(r, body)
			}
			s.mu.Lock()
			s.recorded[shortHash(key)] = a
			if s.texts != nil {
				s.texts[shortHash(key)] = key
			}
			s.mu.Unlock()
		}
	} else {
		var ok bool
		if a, ok = s.answers[shortHash(key)]; !ok {
			s.mu.Lock()
			s.missing = append(s.missing, key)
			s.mu.Unlock()
			a = metricVLAnswer{Status: http.StatusServiceUnavailable, Body: "not recorded"}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.Status)
	_, _ = io.WriteString(w, a.Body)
}

// conformance: architecture-syntax-package-layering
func TestMetricFrontIncompleteRequestBodyIsNotRecorded(t *testing.T) {
	for _, tc := range []struct {
		name   string
		body   io.Reader
		status int
		keys   int
	}{
		{
			name:   "canceled partial body",
			body:   io.MultiReader(strings.NewReader("query=app%3Aapi"), iotest.ErrReader(io.ErrUnexpectedEOF)),
			status: http.StatusBadRequest,
		},
		{
			name:   "complete unknown request remains stale",
			body:   strings.NewReader("query=app%3Aapi"),
			status: http.StatusServiceUnavailable,
			keys:   1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			front := &metricFront{answers: map[string]metricVLAnswer{}}
			req := httptest.NewRequest(http.MethodPost, "/select/logsql/query", tc.body)
			rec := httptest.NewRecorder()
			front.ServeHTTP(rec, req)
			if rec.Code != tc.status || len(front.sent) != tc.keys || len(front.missing) != tc.keys {
				t.Fatalf("status=%d sent=%d missing=%d; want status=%d keys=%d", rec.Code, len(front.sent), len(front.missing), tc.status, tc.keys)
			}
		})
	}
}

// conformance: architecture-syntax-package-layering
func TestMetricFrontTimeoutKeysRemainExact(t *testing.T) {
	for _, pair := range []struct{ recorded, missing string }{{"149ms", "150ms"}, {"9999ms", "10000ms"}} {
		t.Run(pair.recorded+"_"+pair.missing, func(t *testing.T) {
			request := func(timeout string) (*http.Request, string) {
				body := "query=app%3Aapi&timeout=" + timeout
				req := httptest.NewRequest(http.MethodPost, "/select/logsql/query", strings.NewReader(body))
				return req, metricRequestKey(req, []byte(body))
			}
			first, firstKey := request(pair.recorded)
			second, secondKey := request(pair.missing)
			if firstKey == secondKey || shortHash(firstKey) == shortHash(secondKey) {
				t.Fatal("distinct deadlines share a key")
			}
			front := &metricFront{answers: map[string]metricVLAnswer{shortHash(firstKey): {Status: http.StatusOK, Body: "native"}}}
			out := httptest.NewRecorder()
			front.ServeHTTP(out, first)
			if out.Code != http.StatusOK || out.Body.String() != "native" {
				t.Fatalf("recorded request: %d %q", out.Code, out.Body.String())
			}
			out = httptest.NewRecorder()
			front.ServeHTTP(out, second)
			if out.Code != http.StatusServiceUnavailable || len(front.missing) != 1 || front.missing[0] != secondKey {
				t.Fatalf("unrecorded deadline: status=%d missing=%v", out.Code, front.missing)
			}
		})
	}
}

// conformance: architecture-syntax-package-layering
func TestMetricHandlerProbeDeadlineCancelsDelayedMemoryReply(t *testing.T) {
	const query = `sum by (detected_level) (count_over_time({app="ordered-logfmt-escape"} | logfmt | caller="handler1.go:1" [1m]))`
	var mr metricRequest
	for _, request := range metricRequests(query, time.Minute) {
		if request.kind == "step>range" {
			mr = request
		}
	}
	if mr.kind == "" {
		t.Fatal("missing step>range request")
	}
	var mu sync.Mutex
	var canceled []time.Duration
	front := &metricFront{answers: map[string]metricVLAnswer{}, racingProbes: true}
	front.beforeReply = func(r *http.Request, key string) {
		start := time.Now()
		select {
		case <-time.After(200 * time.Millisecond):
		case <-r.Context().Done():
			u, err := url.Parse(key)
			if err == nil && u.Query().Get("timeout") == "150ms" {
				mu.Lock()
				canceled = append(canceled, time.Since(start))
				mu.Unlock()
			}
		}
	}
	before := realFrontDials.Load()
	runMetricHandler(t, diffProfiles()[0], mr, front)
	if got := realFrontDials.Load() - before; got != 0 {
		t.Fatalf("memory fixture made %d real dials", got)
	}
	if len(canceled) == 0 {
		t.Fatal("no bounded probe was canceled")
	}
	for _, elapsed := range canceled {
		if elapsed != 150*time.Millisecond {
			t.Errorf("canceled after %s, want 150ms", elapsed)
		}
	}
}

// recordClient forwards to VictoriaLogs' query server over kept-alive connections. The default client keeps two idle
// connections per host, so the handlers' parallel requests closed the others after each answer, and the thousands of
// requests a recording sends left the ephemeral ports in TIME_WAIT until dials failed ("connect: can't assign
// requested address", macOS), which the recording stored as VictoriaLogs answers: the replay then took the handlers'
// failure paths, sent requests the recording never saw and changed answers pinned at the base.
var recordClient = &http.Client{Transport: &http.Transport{MaxIdleConns: 256, MaxIdleConnsPerHost: 256, IdleConnTimeout: time.Minute}}

// forward sends the request to VictoriaLogs under the data set's tenant, on a context of its own: a request the
// handler cancels (a probe whose sibling answered first) is still answered and recorded, so a later run that sends
// it finds its answer. A request that does not reach VictoriaLogs is sent again (up to 10 times, 0.5 s apart): a
// transport failure is no VictoriaLogs answer to record.
func (s *metricFront) forward(r *http.Request, body []byte) metricVLAnswer {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		if attempt > 0 {
			time.Sleep(500 * time.Millisecond)
		}
		req, err := http.NewRequestWithContext(ctx, r.Method, s.upstream+r.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			return metricVLAnswer{Status: http.StatusBadGateway, Body: err.Error()}
		}
		req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
		req.Header.Set("AccountID", strconv.FormatUint(uint64(s.tenant), 10))
		req.Header.Set("ProjectID", "0")
		resp, err := recordClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		b, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil {
			lastErr = rerr
			continue
		}
		return metricVLAnswer{Status: resp.StatusCode, Body: canonicalVLBody(r.URL.Path, body, b)}
	}
	return metricVLAnswer{Status: http.StatusBadGateway, Body: lastErr.Error()}
}

// canonicalVLBody is an answer in an order of its own: VictoriaLogs collects a stats answer's series and an unsorted
// query's rows from parallel workers, in any order (the HTTP API promises none), so a recording would differ from
// run to run. The series of a stats answer are sorted by their labels, the rows of a query without a sort pipe by
// their text; a query with a sort pipe keeps VictoriaLogs' order.
func canonicalVLBody(path string, form, body []byte) string {
	switch {
	case strings.HasPrefix(path, "/select/logsql/stats_query"):
		var resp map[string]json.RawMessage
		if json.Unmarshal(body, &resp) != nil {
			return string(body)
		}
		var data struct {
			ResultType string            `json:"resultType"`
			Result     []json.RawMessage `json:"result"`
		}
		if json.Unmarshal(resp["data"], &data) != nil {
			return string(body)
		}
		keys := make([]string, len(data.Result))
		for i, r := range data.Result {
			var s struct {
				Metric json.RawMessage `json:"metric"`
			}
			_ = json.Unmarshal(r, &s)
			keys[i] = string(s.Metric)
		}
		sort.Sort(byKey{keys, data.Result})
		resp["data"], _ = json.Marshal(data)
		out, _ := json.Marshal(resp)
		return string(out)
	case path == "/select/logsql/query":
		q := ""
		if f, err := url.ParseQuery(string(form)); err == nil {
			q = f.Get("query")
		}
		if strings.Contains(q, "| sort") {
			return string(body)
		}
		lines := strings.Split(strings.TrimRight(string(body), "\n"), "\n")
		sort.Strings(lines)
		if len(lines) == 1 && lines[0] == "" {
			return string(body)
		}
		return strings.Join(lines, "\n") + "\n"
	}
	return string(body)
}

// byKey sorts results by their keys.
type byKey struct {
	keys    []string
	results []json.RawMessage
}

func (b byKey) Len() int           { return len(b.keys) }
func (b byKey) Less(i, j int) bool { return b.keys[i] < b.keys[j] }
func (b byKey) Swap(i, j int) {
	b.keys[i], b.keys[j] = b.keys[j], b.keys[i]
	b.results[i], b.results[j] = b.results[j], b.results[i]
}

// metricHandlerRun is one request through a fresh proxy.
type metricHandlerRun struct {
	status int
	body   string
	header http.Header
	// sent are the request keys the handler sent; missing those the recorded answers lack (the prior request's
	// included).
	sent, missing []string
	// conversionFirst: a 400 the bare root bucket merge decided from the first window's conversion lookup, before any
	// read of its own (the route's conversion_first stage with outcome error), read from the proxy's metrics.
	conversionFirst bool
	// priorStatus is the status of the request's prior (metricRequest.prior), 0 without one; reuse is the proxy's
	// count of cache reads the request answered from what the prior left (query_steps_cache and the stats extent
	// cache's hits), read from its metrics.
	priorStatus, reuse int
	// stepsReused is the count of the request's answers the settled steps gave (query_steps_cache hit or partial),
	// read from the proxy's metrics after the prior.
	stepsReused int
}

// metricDrilldownTags is the X-Query-Tags of a request sent as Grafana Logs Drilldown sends it (metricRequest.drilldown).
const metricDrilldownTags = "Source=grafana-lokiexplore-app"

// runMetricHandler serves a request from a fresh proxy of the profile (every cache cold) in front of front.
func runMetricHandler(t *testing.T, prof diffProfile, mr metricRequest, front *metricFront) metricHandlerRun {
	if front.upstream != "" {
		// Native sockets and their pooled transport goroutines must live outside
		// the fake clock. One worker bounds recorder I/O and keeps each job paired
		// with its reply; every channel is created before entering the bubble.
		type job struct {
			request *http.Request
			body    []byte
		}
		jobs := make(chan job)
		replies := make(chan metricVLAnswer)
		serial := make(chan struct{}, 1)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			for call := range jobs {
				replies <- front.forward(call.request, call.body)
			}
		}()
		front.forwardNative = func(r *http.Request, body []byte) metricVLAnswer {
			serial <- struct{}{}
			defer func() { <-serial }()
			jobs <- job{r, body}
			return <-replies
		}
		defer func() {
			// runMetricHandlerAtClock drains memory-front handlers before return.
			front.forwardNative = nil
			close(jobs)
			<-stopped
		}()
	}
	var result metricHandlerRun
	synctest.Test(t, func(t *testing.T) {
		// Every fixture window is historical. Keep the clock after its last input,
		// while elapsed time and bounded probe deadlines stay deterministic.
		after := 24 * time.Hour
		if mr.clockAfter > 0 {
			after = mr.clockAfter
		}
		time.Sleep(time.Until(metricEnd.Add(after)))
		result = runMetricHandlerAtClock(t, prof, mr, front)
	})
	return result
}

func runMetricHandlerAtClock(t *testing.T, prof diffProfile, mr metricRequest, front *metricFront) metricHandlerRun {
	t.Helper()
	srv := newMemoryFront(front)
	ownedCache := cache.New(time.Minute, 1000)
	var p *proxy.Proxy
	var closeOnce sync.Once
	closeRun := func() {
		closeOnce.Do(func() {
			if p != nil {
				_ = p.Shutdown(context.Background())
			}
			// Close waits for in-flight handlers, including canceled sibling probes.
			srv.Close()
			ownedCache.Close()
		})
	}
	defer closeRun()
	var err error
	p, err = proxy.New(proxy.Config{
		BackendURL:             srv.URL,
		Cache:                  ownedCache,
		LogLevel:               "error",
		LabelStyle:             prof.style,
		MetadataFieldMode:      prof.mode,
		EmitStructuredMetadata: true,
		AlignQueriesWithStep:   mr.align,
		RangeMetricRowLimit:    mr.rowLimit,
		// The recorded VictoriaLogs requests were made at 500 series, the limit
		// some of them name (a top-values `| limit 501`); they stay valid only
		// at that limit, whatever the proxy's built-in default is.
		MaxStatsQuerySeries: cmp.Or(mr.seriesLimit, 500),
		// The recordings hold the queries' requests only: the gates come from the recorded release, not from
		// feature probes, which would add requests the oracles were never asked.
		BackendFeatureProbesDisabled: true,
		// The flag screen's unflagged answer is asked after its count: a read started beside it and canceled would
		// reach the front or not by scheduling alone.
		FlagScreenAskAfter:       true,
		StoresOnRequestPath:      mr.storesOnRequestPath,
		StoresHeldUntilWait:      mr.storesHeld,
		ExecutionLimits:          proxy.ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: mr.bufLimit},
		RangeMetricStepMode:      mr.stepMode,
		DisableQueryPlanLowering: mr.loweringOff,
		// A moved window reads what its prior left in the extent cache and the settled steps, on as deployed
		// (-query-range-extent-cache, 1h).
		QueryRangeExtentCache:    mr.prior != nil || mr.extentCache,
		QueryRangeExtentCacheTTL: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = p.ValidateBackendVersionCompatibility(context.Background())
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	path := "/loki/api/v1/query_range"
	if mr.instant {
		path = "/loki/api/v1/query"
	}
	newRequestOf := func(form url.Values) *http.Request {
		req := httptest.NewRequest(http.MethodGet, path+"?"+form.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		if mr.drilldown {
			req.Header.Set("X-Query-Tags", metricDrilldownTags)
		}
		if !front.racingProbes {
			req = req.WithContext(proxy.WithDeterministicProbes(req.Context()))
		}
		return req
	}
	newRequest := func() *http.Request { return newRequestOf(mr.form) }
	req := newRequest()
	if len(front.streamNames) > 0 {
		warmStreamLabelNames(t, mux, newRequest())
	} else if mr.prior != nil && mr.clockAfter > 0 && len(mr.earlier) == 0 {
		// A dashboard near the present asks a proxy that has listed the tenant's stream label names already (they
		// are part of the steps' key, queryStepsBaseKey): the prior's window is asked once before, as the earlier
		// refresh of the same panel was.
		warmStreamLabelNames(t, mux, newRequestOf(mr.prior))
		p.WaitOffRequestPathStores()
	}
	front.mu.Lock()
	front.sent, front.missing = nil, nil
	front.mu.Unlock()
	priorStatus, reusedBefore, stepsBefore := 0, 0, 0
	for _, e := range mr.earlier {
		mux.ServeHTTP(httptest.NewRecorder(), newRequestOf(e))
		p.WaitOffRequestPathStores()
		// The first request of a fresh proxy starts the listing of the tenant's stream label names in the background;
		// the panel's next refresh, seconds later on the stack, reads the names it stored. A request reads the names
		// once, at its first read, so without this wait the next request's keys would depend on whether the listing
		// had landed when it started. synctest.Wait returns once every goroutine of the bubble is blocked, without
		// moving the clock.
		synctest.Wait()
	}
	if mr.prior != nil {
		prior := httptest.NewRecorder()
		mux.ServeHTTP(prior, newRequestOf(mr.prior))
		priorStatus = prior.Code
		p.WaitOffRequestPathStores()
		synctest.Wait() // as after an earlier request
		reusedBefore = cacheReuseCount(mux)
		stepsBefore = queryStepsReuseCount(mux)
		front.mu.Lock()
		front.sent = nil // the prior's missing answers stay: a replay without them is not the recorded run
		front.mu.Unlock()
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	conversionFirst := false
	if rec.Code == http.StatusBadRequest {
		m := httptest.NewRecorder()
		mux.ServeHTTP(m, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		conversionFirst = strings.Contains(m.Body.String(), `loki_vl_proxy_internal_operation_total{operation="bare_root_conversion_first",outcome="error"} 1`)
	}
	reuse, stepsReused := 0, 0
	if mr.prior != nil {
		reuse = cacheReuseCount(mux) - reusedBefore
		stepsReused = queryStepsReuseCount(mux) - stepsBefore
	}
	closeRun()
	front.mu.Lock()
	defer front.mu.Unlock()
	return metricHandlerRun{status: rec.Code, body: rec.Body.String(), header: rec.Header(), sent: uniqueSorted(front.sent), missing: uniqueSorted(front.missing),
		conversionFirst: conversionFirst, priorStatus: priorStatus, reuse: reuse, stepsReused: stepsReused}
}

// cacheReuseCount is the proxy's count, so far, of reads answered from its caches across requests: the settled steps'
// hits (query_steps_cache) and the stats extent cache's.
func cacheReuseCount(mux http.Handler) int {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	n := 0
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "loki_vl_proxy_internal_operation_total{") {
			continue
		}
		if !strings.Contains(line, `operation="query_steps_cache"`) && !strings.Contains(line, `operation="stats_extent`) &&
			!strings.Contains(line, `operation="identity_fold_hours"`) {
			continue
		}
		if !strings.Contains(line, `outcome="hit`) && !strings.Contains(line, `outcome="partial`) {
			continue
		}
		if v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64); err == nil {
			n += int(v)
		}
	}
	return n
}

// queryStepsReuseCount is the proxy's count, so far, of answers the settled steps gave whole or in part
// (query_steps_cache hit or partial).
func queryStepsReuseCount(mux http.Handler) int {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	n := 0
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "loki_vl_proxy_internal_operation_total{") || !strings.Contains(line, `operation="query_steps_cache"`) {
			continue
		}
		if !strings.Contains(line, `outcome="hit"`) && !strings.Contains(line, `outcome="partial"`) {
			continue
		}
		if v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64); err == nil {
			n += int(v)
		}
	}
	return n
}

// warmStreamLabelNames sends req once, which starts the proxy's background listing of the tenant's stream label names,
// and waits until the listing stored them (its refresh outcome in loki_vl_proxy_internal_operation_total): the next
// request is translated with the names, as on a proxy that has run for a while.
//
// It runs in the replay's synctest bubble and waits with synctest.Wait: the listing blocks on no timer, so it has
// ended once every goroutine of the bubble is blocked. A poll that slept between its checks moved the bubble's clock
// whenever the listing had not landed at the first check (a busy machine), and the next requests' windows with it.
func warmStreamLabelNames(t *testing.T, mux http.Handler, req *http.Request) {
	t.Helper()
	mux.ServeHTTP(httptest.NewRecorder(), req)
	synctest.Wait()
	const refreshed = `loki_vl_proxy_internal_operation_total{operation="stream_label_names",outcome="refresh"}`
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), refreshed) {
		t.Fatal("the proxy did not list the tenant's stream label names")
	}
}

// uniqueSorted is the set of lines, sorted.
func uniqueSorted(lines []string) []string {
	out := append([]string(nil), lines...)
	sort.Strings(out)
	n := 0
	for i, l := range out {
		if i == 0 || l != out[n-1] {
			out[n] = l
			n++
		}
	}
	return out[:n]
}

// sentQueries are the LogsQL texts of the stats requests among the sent request keys.
func sentStatsQueries(sent []string) []string {
	var out []string
	for _, k := range sent {
		path, raw, _ := strings.Cut(k, "?")
		if !strings.HasPrefix(path, "/select/logsql/stats_query") && path != "/select/logsql/query" {
			continue
		}
		form, err := url.ParseQuery(raw)
		if err == nil {
			out = append(out, form.Get("query"))
		}
	}
	return out
}
