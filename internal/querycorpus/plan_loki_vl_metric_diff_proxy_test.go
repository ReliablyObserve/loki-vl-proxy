package querycorpus_test

import (
	"bytes"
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
	// clockFree keys a request without its timeout (the time left of its deadline) and, off the data paths (the
	// field and stream metadata a handler reads over a window ending at the wall clock), without its start and end,
	// so a replay later in time finds its answer.
	clockFree bool
	// reuse answers a request already recorded from the recording (record mode), as a replay does, and counts the
	// requests forwarded: a handler whose reads depend on how fast they are answered sends a replay's reads then.
	reuse     bool
	forwarded int

	mu       sync.Mutex
	recorded map[string]metricVLAnswer
	missing  []string
	sent     []string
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
	body, _ := io.ReadAll(r.Body)
	key := metricRequestKey(r, body)
	if s.clockFree {
		key = clockFreeKey(key, !strings.HasPrefix(r.URL.Path, "/select/logsql/stats_query") && r.URL.Path != "/select/logsql/query")
	}
	s.mu.Lock()
	s.sent = append(s.sent, key)
	s.mu.Unlock()
	var a metricVLAnswer
	s.mu.Lock()
	prior, seen := s.recorded[shortHash(key)]
	s.mu.Unlock()
	if s.upstream != "" && s.reuse && seen {
		a = prior
	} else if s.upstream != "" {
		a = s.forward(r, body)
		s.mu.Lock()
		s.forwarded++
		s.recorded[shortHash(key)] = a
		s.mu.Unlock()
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

// clockFreeKey is a request key without its timeout (the time left of the request's deadline) and, for a request
// off the data paths, its start and end.
func clockFreeKey(key string, bounds bool) string {
	path, raw, _ := strings.Cut(key, "?")
	form, err := url.ParseQuery(raw)
	if err != nil {
		return key
	}
	if bounds {
		form.Del("start")
		form.Del("end")
	}
	form.Del("timeout")
	return path + "?" + form.Encode()
}

// forward sends the request to VictoriaLogs under the data set's tenant, on a context of its own: a request the
// handler cancels (a probe whose sibling answered first) is still answered and recorded, so a later run that sends
// it finds its answer.
func (s *metricFront) forward(r *http.Request, body []byte) metricVLAnswer {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, r.Method, s.upstream+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return metricVLAnswer{Status: http.StatusBadGateway, Body: err.Error()}
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	req.Header.Set("AccountID", strconv.FormatUint(uint64(s.tenant), 10))
	req.Header.Set("ProjectID", "0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return metricVLAnswer{Status: http.StatusBadGateway, Body: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return metricVLAnswer{Status: resp.StatusCode, Body: canonicalVLBody(r.URL.Path, body, b)}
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
	// sent are the request keys the handler sent; missing those the recorded answers lack.
	sent, missing []string
}

// runMetricHandler serves a request from a fresh proxy of the profile (every cache cold) in front of front.
func runMetricHandler(t *testing.T, prof diffProfile, mr metricRequest, front *metricFront) metricHandlerRun {
	t.Helper()
	srv := newMemoryFront(front)
	defer srv.Close()
	cfg := proxy.Config{
		BackendURL:             srv.URL,
		Cache:                  cache.New(time.Minute, 1000),
		LogLevel:               "error",
		LabelStyle:             prof.style,
		MetadataFieldMode:      prof.mode,
		EmitStructuredMetadata: true,
		AlignQueriesWithStep:   mr.align,
		RangeMetricRowLimit:    mr.rowLimit,
		// The recorded VictoriaLogs requests were made at 500 series, the limit
		// some of them name (a top-values `| limit 501`); they stay valid only
		// at that limit, whatever the proxy's built-in default is.
		MaxStatsQuerySeries: 500,
		// The recordings hold the queries' requests only: the gates come from the recorded release, not from
		// feature probes, which would add requests the oracles were never asked.
		BackendFeatureProbesDisabled: true,
		ExecutionLimits:              proxy.ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: mr.bufLimit},
		RangeMetricStepMode:          mr.stepMode,
	}
	if mr.limits != nil {
		mr.limits(&cfg)
	}
	p, err := proxy.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	_ = p.ValidateBackendVersionCompatibility(context.Background())
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	path := "/loki/api/v1/query_range"
	if mr.instant {
		path = "/loki/api/v1/query"
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+mr.form.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	if mr.drilldown {
		req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
	}
	rec := httptest.NewRecorder()
	front.mu.Lock()
	front.sent, front.missing = nil, nil
	front.mu.Unlock()
	mux.ServeHTTP(rec, req)
	front.mu.Lock()
	defer front.mu.Unlock()
	return metricHandlerRun{status: rec.Code, body: rec.Body.String(), sent: uniqueSorted(front.sent), missing: uniqueSorted(front.missing)}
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
