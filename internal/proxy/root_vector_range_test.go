package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// conformance: semantics/root-vector-range, loki_api_v1_query_range
func TestRootVectorRange(t *testing.T) {
	var calls atomic.Int32
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(http.StatusBadGateway) }))
	defer vl.Close()
	for _, cached := range []bool{false, true} {
		p := newAlignTestProxy(t, vl.URL, true, cached, nil)
		mux := alignRouteMux(p)
		for _, tc := range []struct{ q, step, want string }{
			{"vector(2.5)", "", "2.5"}, {"(vector(1))", "1", "1"}, {"vector(0)", "1s", "0"},
		} {
			params := url.Values{"query": {tc.q}, "start": {"1700000000"}, "end": {"1700000003"}}
			if tc.step != "" {
				params.Set("step", tc.step)
			}
			for range 2 {
				rr := httptest.NewRecorder()
				mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				if rr.Code != 200 {
					t.Fatalf("%s: %d %s", tc.q, rr.Code, rr.Body)
				}
				if got := rr.Header().Get("Content-Type"); got != lokiJSONUTF8 {
					t.Fatalf("%s Content-Type %q", tc.q, got)
				}
				var resultStats struct {
					Data struct {
						Stats map[string]any `json:"stats"`
					} `json:"data"`
				}
				if err := json.Unmarshal(rr.Body.Bytes(), &resultStats); err != nil || len(resultStats.Data.Stats) == 0 {
					t.Fatalf("missing query stats: %s", rr.Body)
				}
				result := alignSamples(t, rr.Body.Bytes())
				if len(result) != 1 || len(result[""]) != 4 {
					t.Fatalf("%s: %v", tc.q, result)
				}
				for i := range int64(4) {
					if result[""][1700000000+i] != tc.want {
						t.Fatalf("%s: %v", tc.q, result)
					}
				}
			}
		}
		start := time.Unix(1700000000, 0)
		code, body := alignRouteQueryRange(t, mux, p, "vector(-1)", start, start.Add(time.Minute), time.Second)
		if code != 400 || strings.TrimSpace(string(body)) != "parse error at line 1, col 8: syntax error: unexpected -, expecting NUMBER" {
			t.Errorf("%d: %s", code, body)
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("%d backend reads", n)
	}
}

func TestRootVectorRangeLimit(t *testing.T) {
	p := newAlignTestProxy(t, "http://127.0.0.1:1", true, false, map[string]any{"metric_eval_max_points": 2})
	start := time.Unix(1700000000, 0)
	code, body := alignRouteQueryRange(t, alignRouteMux(p), p, "vector(2)", start, start.Add(2*time.Second), time.Second)
	if code != 400 || strings.TrimSpace(string(body)) != "limit reached while evaluating the query" {
		t.Fatalf("%d: %s", code, body)
	}
}

func TestRootVectorRangeCacheKeys(t *testing.T) {
	for _, q := range []string{"vector(1)", "(vector ( 0 ))", "vector(1) + 2", "{app=\"vector\"}", "vector(-1)"} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query="+url.QueryEscape(q), nil)
		for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			got := strings.Contains(responseKeyFences(r, q, site), "rootVectorMatrix1")
			if want := site == responseKeyCompatQueryRange && (q == "vector(1)" || q == "(vector ( 0 ))"); got != want {
				t.Errorf("%s site %d versioned=%v", q, site, got)
			}
		}
	}
}

func TestRootVectorRangeDerivedStep(t *testing.T) {
	p := newAlignTestProxy(t, "http://127.0.0.1:1", true, true, nil)
	mux := alignRouteMux(p)
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=vector(3)&start=1700000001", nil)
	if _, cacheable := p.compatCacheKey("query_range", r); cacheable {
		t.Fatal("implicit end was cacheable")
	}
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, r.URL.String()+"&end=1700000501", nil))
	samples := alignSamples(t, rr.Body.Bytes())[""]
	if len(samples) != 251 || samples[1700000000] != "3" || samples[1700000500] != "3" {
		t.Fatalf("derived 2s grid: %v", samples)
	}
}
