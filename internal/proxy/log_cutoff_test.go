package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// conformance: semantics/log-cutoff-stream-order
func TestLogCutoffStreamOrder(t *testing.T) {
	stamp := time.Unix(1750000000, 123456789).UTC()
	set := oraclerun.EngineDataSet{}
	for i := range 36 {
		labels := map[string]string{"app": "api-gateway", "service_name": "api-gateway", "pod": fmt.Sprintf("p%02d", i)}
		set.Streams = append(set.Streams, oraclerun.EngineStream{Labels: labels, Entries: []oraclerun.EngineEntry{{TS: stamp.UnixNano(), Line: fmt.Sprintf("msg=event id=%d", i), Metadata: map[string]string{"detected_level": "unknown"}}}})
	}
	for _, dir := range []string{"forward", "backward"} {
		for _, n := range []int{1, 2, 11, 35, 36, 37} {
			form := url.Values{"query": {`{app="api-gateway"}`}, "start": {strconv.FormatInt(stamp.Add(-time.Minute).UnixNano(), 10)}, "end": {strconv.FormatInt(stamp.Add(time.Minute).UnixNano(), 10)}, "limit": {strconv.Itoa(n)}, "direction": {dir}}
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: dir + strconv.Itoa(n), Form: form.Encode(), Unaligned: true})
		}
	}
	answers := lokiEngineAnswers(t, "log-cutoff-stream-order", []oraclerun.EngineDataSet{set})
	// Two Loki 3.7.10 HTTP ingesters agreed on these ordered pod lists.
	// The engine fixture uses a different stream ordering at a tie (p23
	// versus p01 for forward limit 1). Read complete tuples from the
	// uncapped engine answer and select them in the recorded HTTP order.
	raw, err := os.ReadFile("testdata/log_cutoff_http.json")
	if err != nil {
		t.Fatal(err)
	}
	var selected map[string][]string
	if err = json.Unmarshal(raw, &selected); err != nil {
		t.Fatal(err)
	}
	var full struct {
		Data struct{ Result []map[string]any }
	}
	if err = json.Unmarshal(answers["forward37"].Body, &full); err != nil {
		t.Fatal(err)
	}
	byPod := map[string]any{}
	for _, g := range full.Data.Result {
		labels, _ := g["stream"].(map[string]any)
		pod, _ := labels["pod"].(string)
		byPod[pod] = g
	}
	if len(byPod) != len(set.Streams) {
		t.Fatal("incomplete engine control")
	}
	var calls, compact atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			http.Error(w, "unexpected path", 500)
			return
		}
		calls.Add(1)
		if strings.Contains(r.FormValue("query"), "rank as _msg") {
			compact.Add(1)
		}
		lo, lok := parseLokiTimeToUnixNano(r.FormValue("start"))
		hi, hok := parseLokiTimeToUnixNano(r.FormValue("end"))
		if !lok || !hok {
			t.Errorf("unexpected bounds %s %s", r.FormValue("start"), r.FormValue("end"))
			return
		}
		if lo > stamp.UnixNano() || hi <= stamp.UnixNano() {
			return
		}
		limit, _ := strconv.Atoi(r.FormValue("limit"))
		for _, stream := range set.Streams[:min(limit, len(set.Streams))] {
			raw := fmt.Sprintf(`{app="api-gateway",pod="%s",service_name="api-gateway"}`, stream.Labels["pod"])
			_ = json.NewEncoder(w).Encode(map[string]string{"_stream": raw, "_msg": stream.Entries[0].Line, "_time": stamp.Format(time.RFC3339Nano)})
		}
	}))
	defer backend.Close()
	for _, tc := range []struct {
		off, aligned bool
		defaults     map[string]any
	}{
		{}, {off: true}, {defaults: map[string]any{limitMaxEntriesLimitPerQuery: float64(0)}},
		{off: true, defaults: map[string]any{limitMaxEntriesLimitPerQuery: float64(0)}},
		{aligned: true}, {aligned: true, off: true},
	} {
		off, defaults := tc.off, tc.defaults
		c := cache.New(time.Minute, 1000)
		t.Cleanup(c.Close)
		p, err := New(Config{
			BackendURL: backend.URL, Cache: c, TenantDefaultLimits: defaults, DisableQueryPlanLowering: off,
			QueryRangeWindowingEnabled: tc.aligned, QueryRangeAlignWindows: tc.aligned, QueryRangeSplitInterval: time.Hour,
			EmitStructuredMetadata: true, MetadataFieldMode: MetadataFieldModeTranslated, LabelStyle: LabelStyleUnderscores,
			LogLevel: "error", BackendMaxConcurrentHeavyQueries: 1, BackendHeavyQueryQueueWait: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		for _, req := range set.Requests {
			ans := answers[req.ID]
			form := req.Form
			if tc.aligned {
				// Add an empty minute on the other side of a split.
				// Keep the entire engine tuple and HTTP ordering as the oracle.
				args, err := url.ParseQuery(form)
				if err != nil {
					t.Fatal(err)
				}
				args.Set("start", strconv.FormatInt(stamp.Truncate(time.Hour).Add(-time.Minute).UnixNano(), 10))
				form = args.Encode()
			}
			r := httptest.NewRequest("GET", "/loki/api/v1/query_range?"+form, nil)
			w := httptest.NewRecorder()
			calls.Store(0)
			compact.Store(0)
			mux.ServeHTTP(w, r)
			n, _ := strconv.Atoi(r.FormValue("limit"))
			wantCalls, wantCompact := int32(1), int32(0)
			if n+logCutoffLookahead <= len(set.Streams) {
				wantCalls++
			}
			if tc.aligned && n <= logCutoffLookahead {
				wantCompact = 1
			}
			if calls.Load() != wantCalls || compact.Load() != wantCompact {
				t.Fatalf("%s aligned=%t: calls %d, compact %d, want %d/%d", req.ID, tc.aligned, calls.Load(), compact.Load(), wantCalls, wantCompact)
			}
			if w.Code != 200 || ans.Status != 200 {
				t.Fatalf("%s status %d/%d %s %s", req.ID, w.Code, ans.Status, w.Body.String(), ans.Error)
			}
			get := func(b []byte) string {
				var response struct{ Data struct{ Result []any } }
				if e := json.Unmarshal(b, &response); e != nil || len(response.Data.Result) == 0 {
					t.Fatalf("invalid result %s", b)
				}
				out, _ := json.Marshal(response.Data.Result)
				return string(out)
			}
			var entries []any
			for _, pod := range selected[req.ID] {
				entries = append(entries, byPod[pod])
			}
			expected, e := json.Marshal(entries)
			if e != nil {
				t.Fatal(e)
			}
			if len(entries) == len(set.Streams) && get(ans.Body) != string(expected) {
				t.Fatal("full engine and HTTP controls disagree")
			}
			if got, want := get(w.Body.Bytes()), string(expected); got != want {
				t.Fatalf("%s off=%v defaults=%v got %.350s want %.350s", req.ID, off, defaults, got, want)
			}
		}
	}
}

func TestLogCutoffGuard(t *testing.T) {
	for _, tc := range []struct{ limit, ceiling, want int }{{0, 50, 0}, {1, 0, 1}, {5, 5, 5}, {4, 5, 5}, {1, 50, 9}} {
		if got := logReadLimit(tc.limit, tc.ceiling); got != tc.want {
			t.Fatalf("%+v got %d", tc, got)
		}
	}
	row := func(pod string) []byte {
		return []byte(fmt.Sprintf(`{"_time":"t","_stream":"{pod=\"%s\",service_name=\"app\"}"}`, pod))
	}
	a, b := row("a"), row("b")
	for _, tc := range []struct {
		name           string
		rows, observed [][]byte
		ok             bool
	}{
		{"complete", [][]byte{b, a}, [][]byte{a}, true},
		{"duplicate", [][]byte{a, a}, nil, false},
		{"missing", [][]byte{b}, [][]byte{a}, false},
		{"repeated observation", [][]byte{a, b}, [][]byte{a, a}, false},
		{"absent identity", [][]byte{[]byte(`{"_time":"t","_stream":"{}"}`)}, nil, false},
		{"missing stream", [][]byte{[]byte(`{"_time":"t"}`)}, nil, false},
		{"wrong timestamp", [][]byte{[]byte(`{"_time":"x"}`)}, nil, false},
	} {
		if _, ok := rankCutoff(tc.rows, tc.observed, "t"); ok != tc.ok {
			t.Errorf("%s got %t", tc.name, ok)
		}
	}
}

func BenchmarkLogCutoff(b *testing.B) {
	p := &Proxy{}
	for _, tie := range []bool{false, true} {
		var data []byte
		for i := range 108 {
			stamp := i
			if tie && i >= 95 && i < 105 {
				stamp = 95
			}
			data = fmt.Appendf(data, "{\"_time\":\"%d\",\"_stream\":\"{pod=\\\"p%d\\\",service_name=\\\"app\\\"}\",\"_msg\":\"log\"}\n", stamp, i)
		}
		b.Run(fmt.Sprintf("tie=%v", tie), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				resp, e := p.readLogCutoff(b.Context(), &http.Response{Body: newMemoryBody(data)}, nil, 100, 108, 5000)
				if e != nil {
					b.Fatal(e)
				}
				resp.Body.Close()
			}
		})
	}
}

func TestLogCutoffFallback(t *testing.T) {
	const row = `{"_time":"2026-01-02T03:04:05Z","_stream":"{service_name=\"a\"}"}`
	const later = `{"_time":"2026-01-02T03:04:06Z","_stream":"{service_name=\"a\"}"}`
	const original = "original"
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.FormValue("limit") {
		case "1":
			if r.FormValue("start") != "1" || r.FormValue("end") != "2" {
				t.Error("original bounds lost")
			}
			_, _ = w.Write([]byte(original))
		case "3":
			if r.FormValue("start") == "1" {
				t.Error("missing boundary")
			}
			switch r.FormValue("query") {
			case "fail":
				w.WriteHeader(http.StatusBadRequest)
			case "cap":
				_, _ = w.Write([]byte(row + "\n" + row + "\n" + row))
			default:
				_, _ = w.Write([]byte(row))
			}
		default:
			t.Error("unexpected limit")
		}
	}))
	defer backend.Close()
	c := cache.New(time.Minute, 1000)
	t.Cleanup(c.Close)
	p, err := New(Config{
		BackendURL: backend.URL, Cache: c, LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		EmitStructuredMetadata: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
	for _, tc := range []struct {
		name, body, want string
		status           int
	}{
		{"distinct", row + "\n" + later, row, 200},
		{"no time", "{}\n" + row, original, 200},
		{"missing next", row + "\n{}", original, 200},
		{"invalid time", "{\"_time\":\"x\"}\n{\"_time\":\"x\"}", original, 200},
		{"too many", row + "\n" + row + "\n" + row, original, 200},
		{"changed group", row + "\n" + row, original, 200},
		{"cap", row + "\n" + row, original, 200},
		{"fail", row + "\n" + row, "", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := url.Values{"query": {tc.name}, "start": {"1"}, "end": {"2"}, "limit": {"2"}}
			resp, err := p.readLogCutoff(t.Context(), &http.Response{StatusCode: 200, Body: newMemoryBody([]byte(tc.body))}, params, 1, 2, 3)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			got, err := p.readBufferedBackendBody(resp.Body)
			if err != nil || resp.StatusCode != tc.status || string(bytes.TrimSpace(got)) != tc.want {
				t.Fatalf("status %d body %q err %v", resp.StatusCode, got, err)
			}
			if params.Get("start") != "1" || params.Get("limit") != "2" {
				t.Fatal("mutated caller parameters")
			}
		})
	}
}

func TestLogCutoffServiceIdentity(t *testing.T) {
	const raw = `{app="api-gateway",pod="p00"}`
	got, ok := storedLogRank(raw)
	want, explicit := storedLogRank(`{app="api-gateway",pod="p00",service_name="api-gateway"}`)
	if !ok || !explicit || got != want {
		t.Fatal("inferred service name changed the stream rank")
	}
	if _, changed := parseStreamLabels(raw)["service_name"]; changed {
		t.Fatal("mutated shared stream labels")
	}
}

func TestLogCutoffMergedStreams(t *testing.T) {
	vals := []any{[]any{"3", "before"}, []any{"2", "msg=z id=0"}, []any{"2", "msg=z id=1"}, []any{"2", "msg=z id=2"}, []any{"2", "msg=z id=3"}, []any{"1", "after"}}
	sources := []string{""}
	for _, pod := range []string{"a", "b", "k", "z"} {
		sources = append(sources, fmt.Sprintf(`{cohort="cutoff",pod="%s",service_name="app"}`, pod))
	}
	sources = append(sources, "")
	orderLogTies(vals, sources)
	// Ordered response from two Loki 3.7.10 ingesters for {cohort="cutoff",pod!="same"} | drop pod.
	for i, want := range []string{"before", "msg=z id=2", "msg=z id=0", "msg=z id=3", "msg=z id=1", "after"} {
		if got := vals[i].([]any)[1]; got != want {
			t.Fatalf("position %d got %v want %s", i, got, want)
		}
	}
}

func TestTerminalLabelRenameSource(t *testing.T) {
	for _, tc := range []struct{ query, drop string }{
		{`{app="api"} | label_format node=pod`, "pod"},
		{`{app="api"} | label_format node="{{.pod}}"`, ""},
		{`{app="api"} | label_format node=pod | label_format pod="new"`, ""},
	} {
		_, drop, _ := extractDropKeepFromAST(tc.query)
		if tc.drop == "" && len(drop) != 0 || tc.drop != "" && (len(drop) != 1 || drop[0] != tc.drop) {
			t.Fatalf("%s drops %v", tc.query, drop)
		}
	}
}

// Two Loki 3.7.10 servers returned these ordered results for four simultaneous
// streams. Compare the full entries and error bodies, excluding execution stats.
// conformance: semantics/log-cutoff-stream-order
func TestLogCutoffPipelineHTTP(t *testing.T) {
	const ns int64 = 1798055177000000000
	raw, err := os.ReadFile("testdata/log_cutoff_pipeline_http.json")
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Query, Direction, Error string
		Limit, Status           int
		Result                  []any
	}
	if err = json.Unmarshal(raw, &rows); err != nil || len(rows) != 48 {
		t.Fatalf("invalid oracle: %d rows, %v", len(rows), err)
	}
	backend := cutoffPipelineBackend(t, ns)
	defer backend.Close()
	for _, off := range []bool{false, true} {
		c := cache.New(time.Minute, 1000)
		t.Cleanup(c.Close)
		p, err := New(Config{BackendURL: backend.URL, Cache: c, DisableQueryPlanLowering: off, EmitStructuredMetadata: true, MetadataFieldMode: MetadataFieldModeTranslated, LabelStyle: LabelStyleUnderscores, LogLevel: "error", AlignQueriesWithStep: true, StreamFields: []string{"cohort", "env", "zone", "Pod", "pod", "region", "service_name"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		seen := map[string]bool{}
		for _, row := range rows {
			form := url.Values{"query": {row.Query}, "direction": {row.Direction}, "limit": {strconv.Itoa(row.Limit)}, "start": {strconv.FormatInt(ns-100e9, 10)}, "end": {strconv.FormatInt(ns+100e9, 10)}}
			path := "/loki/api/v1/query_range?" + form.Encode()
			if seen[path] {
				t.Fatalf("duplicate oracle: %s", path)
			}
			seen[path] = true
			for run := range 2 {
				w := httptest.NewRecorder()
				req := httptest.NewRequest("GET", path, nil)
				req.Header.Set("X-Scope-OrgID", "0")
				mux.ServeHTTP(w, req)
				if w.Code != row.Status {
					t.Fatalf("%s status %d, want %d: %s", path, w.Code, row.Status, w.Body)
				}
				if row.Status != http.StatusOK {
					if w.Body.String() != row.Error || row.Error == "" {
						t.Fatalf("%s error %q want %q", path, w.Body.String(), row.Error)
					}
					continue
				}
				var got struct {
					Status string
					Data   struct {
						ResultType string
						Result     []any
					}
				}
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Status != "success" || got.Data.ResultType != "streams" || len(row.Result) == 0 {
					t.Fatalf("%s invalid body %s", path, w.Body)
				}
				answer, _ := json.Marshal(got.Data.Result)
				want, _ := json.Marshal(row.Result)
				if !bytes.Equal(answer, want) {
					t.Fatalf("%s off=%v run=%d got %s want %s", path, off, run, answer, want)
				}
			}
		}
	}
}

// VL 1.56 returned all four rows for every requested limit on each query.
// Keep the original row order, including the fields added or deleted by VL.
func cutoffPipelineBackend(t *testing.T, ns int64) *httptest.Server {
	t.Helper()
	raw, err := os.ReadFile("testdata/log_cutoff_pipeline_vl.json")
	if err != nil {
		t.Fatal(err)
	}
	var replies map[string][]json.RawMessage
	if err = json.Unmarshal(raw, &replies); err != nil || len(replies) != 8 {
		t.Fatalf("invalid VL recording: %v", err)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/stream_field_names" && r.FormValue("query") == "*" {
			_, _ = w.Write([]byte(`{"values":[{"value":"cohort","hits":2445},{"value":"pod","hits":2445},{"value":"service_name","hits":2445},{"value":"env","hits":1897},{"value":"zone","hits":1579},{"value":"region","hits":1251},{"value":"Pod","hits":406}]}`))
			return
		}
		rows := replies[r.FormValue("query")]
		limit, err := strconv.Atoi(r.FormValue("limit"))
		recorded := limit == 9 || limit == 10 || limit == 11 || limit == 18
		if r.URL.Path != "/select/logsql/query" || len(rows) != 4 || err != nil || !recorded || r.FormValue("start") != strconv.FormatInt(ns-100e9, 10) || r.FormValue("end") != strconv.FormatInt(ns+100e9, 10) {
			t.Errorf("unrecorded VL request %s", r.Form.Encode())
			http.Error(w, "unrecorded", 500)
			return
		}
		for _, row := range rows {
			if err := json.NewEncoder(w).Encode(row); err != nil {
				t.Error(err)
			}
		}
	}))
}

// conformance: semantics/log-cutoff-stream-order, cache-response-key-versions
func TestLogCutoffOldCacheEntry(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
	}))
	defer backend.Close()
	p := newCompatTestProxy(t, backend.URL)
	query := `{app="api"}`
	target := "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700003600"}, "limit": {"2"}, "step": {"15"}}.Encode()
	r := httptest.NewRequest(http.MethodGet, target, nil)
	r.Header.Set("X-Scope-OrgID", "team-a")
	key, ok := p.compatCacheKey("query_range", r)
	if !ok {
		t.Fatal("expected a cacheable request")
	}
	const fence = "@log-cutoff-v1:"
	old := strings.Replace(key, fence, "", 1)
	p.compatCache.Set(old, []byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"app":"stale"},"values":[["1700000000000000000","old"]]}]}}`))
	for range 2 {
		rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "team-a"})
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "stale") {
			t.Fatalf("answer from stale peer: %d %s", rec.Code, rec.Body)
		}
	}
	if key == old {
		t.Fatal("a peer can still supply an old answer at a tied limit")
	}
	if _, ok := p.compatCache.Get(key); !ok {
		t.Fatal("the new response was not cached under the fenced key")
	}
	for _, q := range []string{query, query + " | drop pod", query + ` | label_format alias=pod`} {
		if !strings.Contains(responseKeyFences(nil, q, responseKeyLogWindowShape), fence) {
			t.Errorf("a window can reuse stale %q", q)
		}
		if !strings.Contains(p.queryRangeCacheKey(r, q), fence) {
			t.Errorf("inner response can reuse stale %q", q)
		}
	}
	if strings.Contains(p.queryRangeCacheKey(r, `count_over_time({app="api"}[1m])`), fence) {
		t.Error("a metric cache entry was invalidated")
	}
}

// conformance: semantics/log-cutoff-stream-order, cache-restart-handover
func TestLogCutoffAlignedKeys(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.NewDisabled(), LogLevel: "error",
		QueryRangeWindowingEnabled: true, QueryRangeAlignWindows: true, QueryRangeSplitInterval: time.Hour,
		MetadataFieldMode: MetadataFieldModeTranslated, LabelStyle: LabelStyleUnderscores})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
	const fence = "@partial-log-cutoff-v1:"
	hour := time.Unix(1750000000, 0).Truncate(time.Hour)
	for _, tc := range []struct {
		q          string
		start, end time.Duration
		want       bool
	}{
		{`{app="api"}`, -time.Minute, time.Minute, true},
		{`{app="api"}`, 0, time.Minute, false},
		{`{app="api"}`, -time.Hour, time.Minute, false},
		{`count_over_time({app="api"}[1m])`, -time.Minute, time.Minute, false},
	} {
		form := url.Values{"query": {tc.q}, "start": {hour.Add(tc.start).Format(time.RFC3339Nano)}, "end": {hour.Add(tc.end).Format(time.RFC3339Nano)}}
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
		for _, key := range []string{p.responseKey("query_range", r, form.Encode()), p.queryRangeCacheKey(r, tc.q)} {
			if strings.Contains(key, fence) != tc.want {
				t.Fatalf("fence for %+v in %s", tc, key)
			}
		}
	}
}

// conformance: semantics/log-cutoff-stream-order, cache-restart-handover
func TestLogCutoffRestoredKeys(t *testing.T) {
	a, b := newPeerRestorePair(t)
	peers := []string{a.addr(), b.addr()}
	// The backend address is part of the routing scope of both keys.
	cfg := Config{
		BackendURL: healthyBackend(t).URL, LabelStyle: LabelStyleUnderscores,
		MetadataFieldMode: MetadataFieldModeTranslated, EmitStructuredMetadata: true,
	}
	a.open(t, peers, "peer-secret", cfg)
	cfg.CacheStartupWarmBytes = 1 << 20
	cfg.CacheStartupWarmTimeout = 10 * time.Second
	cfg.CacheStartupPeerRestore = true
	b.open(t, peers, "peer-secret", cfg)
	key := func(p *Proxy, query string) string {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+url.Values{
			"query": {query}, "start": {"1700000000"}, "end": {"1700003600"}, "limit": {"2"},
		}.Encode(), nil)
		r.Header.Set("X-Scope-OrgID", "team-a")
		return p.queryRangeCacheKey(r, query)
	}
	const query = `{app="api"} | drop pod`
	current := key(b.p, query)
	old := strings.Replace(key(a.p, query), "@log-cutoff-v1:", "", 1)
	if current == old || current != key(a.p, query) {
		t.Fatal("only replicas with cutoff selection may share log response keys")
	}
	// The old key is still a valid disk record. Even if a peer restores it,
	// it must stay unreachable to a reader that selects across streams.
	a.c.SetLocalAndDiskWithTTL(old, []byte("before-cutoff"), time.Minute)
	a.dc.Flush()
	if _, ok := a.dc.Get(old); !ok {
		t.Fatal("old entry was not persisted")
	}
	b.p.Init()
	waitWarmDone(t, b.p)
	if v, ok := b.c.Peek(old); !ok || string(v) != "before-cutoff" {
		t.Fatalf("old entry did not reach the cold replica: %+v", b.c.HandoverStats().PeerRestore)
	}
	if _, ok := b.c.Get(current); ok {
		t.Fatal("current lookup accepted a restored old selection")
	}
}

// conformance: semantics/log-cutoff-stream-order
func TestCompactLogProbe(t *testing.T) {
	p := &Proxy{}
	for _, tc := range []struct{ limit, ceiling, want int }{
		{0, 10, 0}, {1, 1, 0}, {1, 2, 2}, {2, 5000, 10}, {8, 5000, 16}, {9, 5000, 0},
	} {
		probe := logReadLimit(tc.limit, tc.ceiling)
		q := p.compactLogProbe("*", "forward", tc.limit, probe)
		if tc.want == 0 {
			if q != "" {
				t.Errorf("%+v unexpected compact probe %q", tc, q)
			}
			continue
		}
		if !strings.Contains(q, fmt.Sprintf("sort by (_time) limit %d rank", tc.want)) ||
			!strings.Contains(q, fmt.Sprintf("min(_msg) as _msg | filter _msg:<=%d ", tc.limit)) {
			t.Errorf("%+v unexpected cutoff %q", tc, q)
		}
	}
	q := p.compactLogProbe("*", "backward", 1, 9)
	if !strings.Contains(q, "sort by (_time desc) limit 9 rank") {
		t.Fatalf("missing descending sort %q", q)
	}
	fits := strings.Repeat("x", vlDefaultMaxQueryLen-len(q)+1)
	if len(p.compactLogProbe(fits, "backward", 1, 9)) != vlDefaultMaxQueryLen || p.compactLogProbe(fits+"x", "backward", 1, 9) != "" {
		t.Error("compact probe must fit the backend query budget")
	}
}

// conformance: semantics/log-cutoff-stream-order, vl-query-too-long
func TestCompactLogProbeLearnedLimit(t *testing.T) {
	stub := newFlightStub(t, answerLogs)
	p, _ := refusalProxy(t, stub.srv.URL, "v1.53.0", nil)
	q := p.compactLogProbe("*", "forward", 1, 9)
	if q == "" {
		t.Fatal("expected a compact probe before the backend reported a smaller limit")
	}
	p.noteVLRefusalMessage(fmt.Sprintf("query length cannot exceed -search.maxQueryLen=%d bytes", len(q)))
	if p.compactLogProbe("*", "forward", 1, 9) != q || p.compactLogProbe("**", "forward", 1, 9) != "" {
		t.Fatal("expected the learned limit to accept exactly the boundary and decline one extra byte")
	}
	if stub.calls.Load() != 0 {
		t.Fatal("checking the learned limit contacted VictoriaLogs")
	}
}

// TestLogCutoffProbeOnVictoriaLogs checks the actual wire projection over
// adjacent nanoseconds, including a stored field called rank. In either
// direction the third timestamp spans positions 7..10. Its first position
// must compare numerically. A tenant cap can interrupt an earlier group,
// in which case a full page must still signal the need for an exact read.
//
// conformance: semantics/log-cutoff-stream-order
func TestLogCutoffProbeOnVictoriaLogs(t *testing.T) {
	p := &Proxy{}
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs against VictoriaLogs with LVP_RUN_ORACLES=1")
	}
	base := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	var store oraclerun.ServeDataSet
	for i := range 6 {
		streams := 3
		if i == 2 || i == 3 {
			streams++
		}
		for j := range streams {
			store.Rows = append(store.Rows, oraclerun.ServeRow{TS: base.UnixNano() + int64(i), Stream: [][2]string{{"app", "svc"}, {"pod", strconv.Itoa(j)}}, Fields: [][2]string{{"rank", "stored"}, {"_msg", fmt.Sprintf("msg %d/%d", i, j)}}})
		}
	}
	for _, mod := range []string{"go.v1.49.0.mod", ""} {
		t.Run("serve"+mod, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), mod, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			for _, dir := range []string{"forward", "backward"} {
				for _, tc := range []struct {
					query              string
					limit, probe, want int
				}{
					{"*", 1, 9, 3}, {"*", 3, 11, 3}, {"*", 4, 12, 6}, {"*", 4, 5, 5},
					{"*", 8, 16, 10}, {"* | delete _msg", 8, 16, 10},
				} {
					q := p.compactLogProbe(tc.query, dir, tc.limit, tc.probe)
					params := url.Values{"query": {q}, "limit": {strconv.Itoa(tc.probe)}, "start": {strconv.FormatInt(base.UnixNano(), 10)}, "end": {strconv.FormatInt(base.UnixNano()+6, 10)}}
					resp, err := http.PostForm(backend.URL+"/select/logsql/query", params)
					if err != nil {
						t.Fatal(err)
					}
					data, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					rows := bytes.Split(bytes.TrimSpace(data), []byte{'\n'})
					if err != nil || resp.StatusCode != 200 || len(rows) != tc.want {
						t.Fatalf("%s %+v status %d err %v rows %d: %.300s", dir, tc, resp.StatusCode, err, len(rows), data)
					}
					seen := map[string]bool{}
					for i, row := range rows {
						offset := min(i/3, 2)
						if dir == "backward" {
							offset = 5 - offset
						}
						var fields map[string]string
						if err := json.Unmarshal(row, &fields); err != nil {
							t.Fatal(err)
						}
						wantMsg := fmt.Sprintf("msg %d/%s", offset, fields["pod"])
						if tc.query != "*" {
							wantMsg = ""
						}
						key := fields["_time"] + fields["_stream"]
						if fields["_time"] != base.Add(time.Duration(offset)).Format(time.RFC3339Nano) || fields["rank"] != "stored" ||
							fields["_stream"] == "" || fields["_msg"] != wantMsg || seen[key] {
							t.Fatalf("%s %+v row %d: %s", dir, tc, i, row)
						}
						seen[key] = true
					}
				}
			}
		})
	}
}
