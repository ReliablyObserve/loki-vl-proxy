package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const memoryPipeRefusal = "cannot calculate [stats by (app) count(*)], since it requires more than 128MB of memory"

func memoryStatsParams() url.Values {
	return url.Values{"start": {"1700000003"}, "end": {"1700000043"}, "step": {"10s"}, "offset": {"7s"}, "query": {`app:="api" | stats by (app) count(*) as c`}}
}

// conformance: semantics/stats-fixed-memory-split
func TestStatsMemorySplit(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		parts, maxBuckets, calls, want int
	}{
		{"disabled", 0, 2, 1, 502}, {"two", 2, 2, 3, 200}, {"recursive", 4, 1, 7, 200}, {"exhausted", 2, 1, 2, 502}, {"single bucket refusal", 8, 0, 3, 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, fb := retryTestProxy(t, Config{StatsMemoryMaxParts: tc.parts})
			p.backendBudget = newBackendBudget(1)
			p.heavyQueryLimiter = newHeavyQueryLimiter(1, time.Second)
			p.backendHeavyQueryMinRange = 30 * time.Second
			params := memoryStatsParams()
			fb.step = func(_ int, r *http.Request) (*http.Response, error) {
				if n := heavySlotsInUse(p); n != 1 {
					t.Fatalf("in use: %d heavy slots", n)
				}
				if err := r.ParseForm(); err != nil {
					t.Fatal(err)
				}
				grid, ok := p.statsExtentRequestFor(r.Context(), r.PostForm)
				if !ok || grid.step != int64(10*time.Second) || grid.offset != int64(7*time.Second) || r.PostForm.Get("query") != params.Get("query") {
					t.Fatalf("bad grid %v", r.PostForm)
				}
				if grid.last-grid.first+1 > int64(tc.maxBuckets) {
					return statusAnswer(r, 502, memoryPipeRefusal), nil
				}
				var pts []string
				for k := grid.first; k <= grid.last; k++ {
					sec := grid.edge(k) / 1e9
					pts = append(pts, fmt.Sprintf(`[%d,"%d"]`, sec, sec%100))
				}
				body := statsExtentBodyHead + `{"metric":{"__name__":"c","app":"api"},"values":[` + strings.Join(pts, ",") + `]}` + statsExtentBodyTail
				return statusAnswer(r, 200, body), nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			resp, err := p.vlPost(ctx, statsQueryRangePath, params)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			want := memoryPipeRefusal
			if tc.want == 200 {
				want = statsExtentBodyHead + `{"metric":{"__name__":"c","app":"api"},"values":[[1700000003,"3"],[1700000013,"13"],[1700000023,"23"],[1700000033,"33"]]}` + statsExtentBodyTail
			}
			if err != nil || fb.count() != tc.calls || resp.StatusCode != tc.want || string(body) != want || len(p.backendBudget) != 0 || heavySlotsInUse(p) != 0 {
				t.Fatalf("calls=%d status=%d body=%s err=%v", fb.count(), resp.StatusCode, body, err)
			}
		})
	}
}

// conformance: semantics/stats-fixed-memory-split
func TestStatsMemoryDoesNotSplitOtherFailures(t *testing.T) {
	for _, tc := range []struct {
		code int
		msg  string
	}{
		{502, vlSharedMemoryRefusal(20000)}, {502, "Bad Gateway"}, {500, memoryPipeRefusal}, {502, `{"error":"unavailable","detail":"` + memoryPipeRefusal + `"}`},
	} {
		t.Run(strconv.Itoa(tc.code), func(t *testing.T) {
			p, fb := retryTestProxy(t, Config{StatsMemoryMaxParts: 4})
			fb.step = func(_ int, r *http.Request) (*http.Response, error) { return statusAnswer(r, tc.code, tc.msg), nil }
			resp, err := p.vlPost(context.Background(), statsQueryRangePath, memoryStatsParams())
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || fb.count() != 1 || resp.StatusCode != tc.code || string(b) != tc.msg {
				t.Fatalf("calls=%d status=%d body=%q err=%v", fb.count(), resp.StatusCode, b, err)
			}
		})
	}
}

// conformance: semantics/stats-fixed-memory-split
func TestStatsMemoryLokiReplay(t *testing.T) {
	// Mirror the two streams seeded into Loki 3.7.10, one line per second
	// for the last five minutes of the hour. The first half is empty.
	end := time.Unix(1797330190, 0).UTC()
	var lines []slidingFixtureLine
	for i := range 300 {
		for _, app := range []string{"api", "web"} {
			lines = append(lines, slidingFixtureLine{ts: end.Add(time.Duration(i-300) * time.Second).UnixNano(), app: app, msg: "line"})
		}
	}
	srv, _ := newSlidingFakeVL(t, lines)
	// This fixture calls the grouping field app. Use the same values for
	// service_name, the field in the recorded request.
	shim := &extentShim{t: t, inner: srv.Config.Handler}
	var calls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != statsQueryRangePath {
			shim.ServeHTTP(w, r)
			return
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if calls.Add(1) == 1 {
			http.Error(w, memoryPipeRefusal, http.StatusBadGateway)
			return
		}
		q := strings.NewReplacer("service.name", "app", "service_name", "app").Replace(r.Form.Get("query"))
		r.Form.Set("query", q)
		rec := httptest.NewRecorder()
		shim.ServeHTTP(rec, r)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(rec.Code)
		_, _ = w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("app"), []byte("service_name")))
	}))
	defer backend.Close()
	p := newExtentTestProxy(t, backend.URL, true, 256<<20)
	p.tenantMap = map[string]TenantMapping{"control": {AccountID: "0", ProjectID: "0"}}
	p.statsMemoryMaxParts = 2
	params := url.Values{
		"query": {`sum by (service_name) (count_over_time({service_name!=""}[5s]))`},
		"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
		"step":  {"5"}, "limit": {"2"},
	}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "control")
	rec := httptest.NewRecorder()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	mux.ServeHTTP(rec, req)
	code, body := rec.Code, rec.Body.Bytes()
	raw, err := os.ReadFile("testdata/loki_stats_memory_matrix.json")
	if err != nil {
		t.Fatal(err)
	}
	var oracle struct {
		Status int
		Data   struct {
			ResultType string
			Result     []any
		}
	}
	var got struct {
		Data struct {
			ResultType string
			Result     []any
		}
	}
	if err := json.Unmarshal(raw, &oracle); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &got); err != nil || code != oracle.Status || len(got.Data.Result) != 2 || !reflect.DeepEqual(got.Data, oracle.Data) || calls.Load() != 3 {
		t.Fatalf("calls=%d code=%d err=%v got %.240s want %.240s", calls.Load(), code, err, body, raw)
	}
}

// conformance: semantics/stats-fixed-memory-split
func TestStatsMemorySlidingRange(t *testing.T) {
	start := time.Unix(1700001000, 0).UTC()
	var lines []slidingFixtureLine
	for i := range 3800 {
		lines = append(lines, slidingFixtureLine{ts: start.Add(time.Duration(i-100) * time.Second).UnixNano(), app: []string{"a", "b", "c"}[i%3], msg: "line"})
	}
	srv, _ := newSlidingFakeVL(t, lines)
	off, _ := newExtentShim(t, srv.Config.Handler)
	normal := newExtentTestProxy(t, off.URL, false, 256<<20)
	for _, window := range []string{"5s", "15s"} {
		t.Run(window, func(t *testing.T) {
			shim := &extentShim{t: t, inner: srv.Config.Handler}
			var calls atomic.Int32
			on := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == statsQueryRangePath && calls.Add(1) == 1 {
					http.Error(w, memoryPipeRefusal, http.StatusBadGateway)
					return
				}
				shim.ServeHTTP(w, r)
			}))
			defer on.Close()
			p := newExtentTestProxy(t, on.URL, false, 256<<20)
			p.statsMemoryMaxParts = 2
			q := `sum by (app) (count_over_time({app=~".+"}[` + window + `]))`
			wantCode, want := extentQueryRange(t, normal, q, start, start.Add(time.Hour), 5*time.Second, nil)
			code, got := extentQueryRange(t, p, q, start, start.Add(time.Hour), 5*time.Second, nil)
			t.Logf("window=%s status=%d calls=%d bytes=%d", window, code, calls.Load(), len(got))
			if code != 200 || code != wantCode || !bytes.Equal(got, want) || !bytes.Contains(got, []byte(`"values":[[`)) || calls.Load() != 3 {
				t.Fatalf("calls=%d got %d %.150s want %d %.150s", calls.Load(), code, got, wantCode, want)
			}
			checkMemoryCounter(t, p, "recovered")
		})
	}
}

func checkMemoryCounter(t *testing.T, p *Proxy, outcome string) {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	want := `loki_vl_proxy_stats_memory_split_total{parts="2",outcome="` + outcome + `"} 1`
	if !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("missing %s", want)
	}
}

// conformance: semantics/stats-fixed-memory-split
func TestStatsMemorySecondPartFails(t *testing.T) {
	p, fb := retryTestProxy(t, Config{StatsMemoryMaxParts: 2})
	fb.step = func(n int, r *http.Request) (*http.Response, error) {
		switch n {
		case 1:
			return statusAnswer(r, 502, memoryPipeRefusal), nil
		case 2:
			return statusAnswer(r, 200, statsExtentBodyHead+`{"metric":{"__name__":"c","app":"api"},"values":[[1700000003,"3"]]}`+statsExtentBodyTail), nil
		default:
			return statusAnswer(r, 504, "timed out"), nil
		}
	}
	resp, err := p.vlPost(context.Background(), statsQueryRangePath, memoryStatsParams())
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || fb.count() != 3 || resp.StatusCode != 504 || string(b) != "timed out" {
		t.Fatalf("calls=%d response=%d %q err=%v", fb.count(), resp.StatusCode, b, err)
	}
	checkMemoryCounter(t, p, "failed")
}

func TestStatsMemoryUnsafeGrid(t *testing.T) {
	for _, query := range []string{"* | running_stats count(*)", "_time:1h | stats count(*)", "* | stats count(*) | total_stats sum(c)"} {
		p, fb := retryTestProxy(t, Config{StatsMemoryMaxParts: 2})
		params := memoryStatsParams()
		params.Set("query", query)
		fb.step = func(_ int, r *http.Request) (*http.Response, error) {
			return statusAnswer(r, 502, memoryPipeRefusal), nil
		}
		resp, err := p.vlPost(context.Background(), statsQueryRangePath, params)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 502 || fb.count() != 1 {
			t.Fatalf("%s: status=%d calls=%d", query, resp.StatusCode, fb.count())
		}
	}
}

func TestStatsMemoryConfig(t *testing.T) {
	for _, n := range []int{-1, 1, 17} {
		if _, err := New(Config{StatsMemoryMaxParts: n}); err == nil || !strings.Contains(err.Error(), "stats-memory-max-parts") {
			t.Fatalf("%d: %v", n, err)
		}
	}
}

// conformance: semantics/stats-fixed-memory-split
func TestStatsMemoryRejectsIncompleteMatrix(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		limit      int
	}{
		{"invalid", "invalid", 1024},
		{"wrong bucket", statsExtentBodyHead + `{"metric":{"__name__":"c"},"values":[[1700000033,"1"]]}` + statsExtentBodyTail, 1024},
		{"combined budget", statsExtentBodyHead + statsExtentBodyTail, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, fb := retryTestProxy(t, Config{StatsMemoryMaxParts: 2, ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: tc.limit}})
			fb.step = func(n int, r *http.Request) (*http.Response, error) {
				if n == 1 {
					return statusAnswer(r, 502, memoryPipeRefusal), nil
				}
				return statusAnswer(r, 200, tc.body), nil
			}
			resp, err := p.vlPost(context.Background(), statsQueryRangePath, memoryStatsParams())
			if resp != nil || err == nil {
				t.Fatalf("returned response %v error %v", resp, err)
			}
			code, kind, text := lokiClientError(context.Background(), err)
			if code != 500 || kind != "internal" {
				t.Fatalf("%d %s %q", code, kind, text)
			}
			if tc.limit == 100 {
				if fb.count() != 3 || !strings.Contains(text, "ResourceExhausted") {
					t.Fatalf("calls=%d %s", fb.count(), text)
				}
			} else if fb.count() != 2 || text != "Internal Server Error" {
				t.Fatalf("calls=%d %s", fb.count(), text)
			}
			checkMemoryCounter(t, p, "failed")
		})
	}
}

// conformance: semantics/stats-fixed-memory-split, semantics/backend-fixed-memory-answer
func TestStatsMemoryExhaustedGateway(t *testing.T) {
	data, err := os.ReadFile("testdata/loki_fixed_memory_gateway.json")
	if err != nil {
		t.Fatal(err)
	}
	var loki struct {
		Request, Body, ContentType string
		Status                     int
	}
	if err := json.Unmarshal(data, &loki); err != nil {
		t.Fatal(err)
	}
	for _, own := range []int{0, http.StatusInternalServerError} {
		for _, retry := range []bool{false, true} {
			cfg := Config{}
			if retry {
				cfg = retryConfig()
			}
			cfg.StatsMemoryMaxParts = 2
			cfg.ExecutionLimits.OwnLimitStatus = own
			p, fb := retryTestProxy(t, cfg)
			fb.path = statsQueryRangePath
			fb.step = func(_ int, r *http.Request) (*http.Response, error) {
				return statusAnswer(r, loki.Status, loki.Body), nil
			}
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, loki.Request, nil))
			if w.Code != http.StatusBadGateway || fb.count() != 2 || w.Body.String() != "Backend query exceeded its memory limit" ||
				w.Header().Get("Content-Type") != loki.ContentType || len(w.Header().Values(OwnLimitHeader)) != 0 {
				t.Fatalf("own=%d retry=%t status=%d calls=%d headers=%v body=%q", own, retry, w.Code, fb.count(), w.Header(), w.Body.String())
			}
			checkMemoryCounter(t, p, "failed")
		}
	}
}
