package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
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
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			http.Error(w, "unexpected path", 500)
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
		off      bool
		defaults map[string]any
	}{{false, nil}, {true, nil}, {false, map[string]any{limitMaxEntriesLimitPerQuery: float64(0)}}, {true, map[string]any{limitMaxEntriesLimitPerQuery: float64(0)}}} {
		off, defaults := tc.off, tc.defaults
		c := cache.New(time.Minute, 1000)
		t.Cleanup(c.Close)
		p, err := New(Config{BackendURL: backend.URL, Cache: c, TenantDefaultLimits: defaults, DisableQueryPlanLowering: off, EmitStructuredMetadata: true, MetadataFieldMode: MetadataFieldModeTranslated, LabelStyle: LabelStyleUnderscores, LogLevel: "error", BackendMaxConcurrentHeavyQueries: 1, BackendHeavyQueryQueueWait: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		for _, req := range set.Requests {
			ans := answers[req.ID]
			r := httptest.NewRequest("GET", "/loki/api/v1/query_range?"+req.Form, nil)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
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
	p, err := New(Config{BackendURL: backend.URL, Cache: c, LogLevel: "error"})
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
