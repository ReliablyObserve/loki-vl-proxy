package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseStatsCompatSpec(t *testing.T) {
	spec, ok := parseStatsCompatSpec(`app:="nginx" | unpack_json | stats by (namespace, app) first(duration)`)
	if !ok {
		t.Fatalf("expected parse success")
	}
	if spec.BaseQuery != `app:="nginx" | unpack_json` {
		t.Fatalf("unexpected base query: %q", spec.BaseQuery)
	}
	if spec.Func != "first" || spec.Field != "duration" {
		t.Fatalf("unexpected function spec: %+v", spec)
	}
	if len(spec.GroupBy) != 2 || spec.GroupBy[0] != "namespace" || spec.GroupBy[1] != "app" {
		t.Fatalf("unexpected by labels: %v", spec.GroupBy)
	}
}

func TestParseStatsCompatSpecByEmpty(t *testing.T) {
	spec, ok := parseStatsCompatSpec(`app:="nginx" | unpack_json | stats by () avg(confidence)`)
	if !ok {
		t.Fatalf("expected parse success")
	}
	if !spec.ByExplicit {
		t.Fatalf("expected ByExplicit=true for by () clause")
	}
	if len(spec.GroupBy) != 0 {
		t.Fatalf("expected empty GroupBy, got %v", spec.GroupBy)
	}
	if spec.Func != "avg" || spec.Field != "confidence" {
		t.Fatalf("unexpected function spec: %+v", spec)
	}
}

func TestQueryRange_AvgOverTimeByEmptyReturnsSingleSeries(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/stats_query_range" {
			t.Fatalf("unexpected backend path %s", r.URL.Path)
		}
		// avg_over_time with by() over a range longer than the step reads VL
		// stats_query_range buckets of the sum and the sample count, one series
		// each (no labels).
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"__lvp_sum"},"values":[[%d,"0.7"]]},{"metric":{"__name__":"__sample_count"},"values":[[%d,"1"]]}]}}`,
			base.Add(60*time.Second).Unix(), base.Add(60*time.Second).Unix())
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	params.Set("query", `avg_over_time({env="prod"} | json | unwrap confidence [5m]) by ()`)
	params.Set("start", strconv.FormatInt(base.Add(60*time.Second).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(120*time.Second).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][]interface{}   `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	// by () must produce exactly ONE series with empty metric labels.
	if len(resp.Data.Result) != 1 {
		t.Fatalf("expected 1 series from by (), got %d: %s", len(resp.Data.Result), rec.Body.String())
	}
	if len(resp.Data.Result[0].Metric) != 0 {
		t.Fatalf("expected empty metric labels, got %v", resp.Data.Result[0].Metric)
	}
}

func TestParseOriginalRangeMetricSpecRate(t *testing.T) {
	spec, ok := parseOriginalRangeMetricSpec(`rate({app="nginx"}[5m])`)
	if !ok {
		t.Fatalf("expected parse success")
	}
	if spec.Func != "rate" {
		t.Fatalf("unexpected func: %q", spec.Func)
	}
	if spec.Window != 5*time.Minute {
		t.Fatalf("unexpected window: %v", spec.Window)
	}
}

func TestShouldUseManualRangeMetricCompat_ParserStageRate(t *testing.T) {
	// shouldUseManualRangeMetricCompat receives the VL-translated base query (| unpack_json
	// etc.), not the original LogQL. After removing the parser-stage guard, tumbling-window
	// parser-stage queries (range==step) use the VL native stats_query_range fast path.
	// Sliding-window parser-stage queries (range>step) remain on the manual path.
	// Error-exclusion semantics are checked upstream at the call site before this function.
	// Base query uses VL-translated syntax (| unpack_json, not | json).
	parserBaseQuery := `{app="api-gateway"} | unpack_json | status >= 400`
	plainBaseQuery := `{app="api-gateway"}`

	tests := []struct {
		name            string
		baseQuery       string
		manualFunc      string
		rangeEqualsStep bool
		wantManual      bool // true = slow path, false = fast path
	}{
		// Parser stages + tumbling window: FAST PATH (guard removed).
		{
			name:            "rate_parser_tumbling_slow",
			baseQuery:       parserBaseQuery,
			manualFunc:      "rate",
			rangeEqualsStep: true,
			wantManual:      false,
		},
		{
			name:            "count_over_time_parser_tumbling_slow",
			baseQuery:       parserBaseQuery,
			manualFunc:      "count_over_time",
			rangeEqualsStep: true,
			wantManual:      false,
		},
		{
			name:            "bytes_rate_parser_tumbling_slow",
			baseQuery:       parserBaseQuery,
			manualFunc:      "bytes_rate",
			rangeEqualsStep: true,
			wantManual:      false,
		},
		{
			name:            "bytes_over_time_parser_tumbling_slow",
			baseQuery:       parserBaseQuery,
			manualFunc:      "bytes_over_time",
			rangeEqualsStep: true,
			wantManual:      false,
		},
		// Parser stages + sliding window: SLOW PATH preserved.
		{
			name:            "rate_parser_sliding_slow",
			baseQuery:       parserBaseQuery,
			manualFunc:      "rate",
			rangeEqualsStep: false,
			wantManual:      true, // slow path
		},
		{
			name:            "count_over_time_parser_sliding_slow",
			baseQuery:       parserBaseQuery,
			manualFunc:      "count_over_time",
			rangeEqualsStep: false,
			wantManual:      true,
		},
		// No parser stages + tumbling: fast path (unchanged behaviour).
		{
			name:            "rate_no_parser_tumbling_fast",
			baseQuery:       plainBaseQuery,
			manualFunc:      "rate",
			rangeEqualsStep: true,
			wantManual:      false,
		},
		// No parser stages + sliding: slow path (unchanged behaviour).
		{
			name:            "rate_no_parser_sliding_slow",
			baseQuery:       plainBaseQuery,
			manualFunc:      "rate",
			rangeEqualsStep: false,
			wantManual:      true,
		},
		// rate_counter always slow regardless.
		{
			name:            "rate_counter_always_slow",
			baseQuery:       plainBaseQuery,
			manualFunc:      "rate_counter",
			rangeEqualsStep: true,
			wantManual:      true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := shouldUseManualRangeMetricCompat(tc.baseQuery, tc.manualFunc, tc.rangeEqualsStep)
			if got != tc.wantManual {
				t.Errorf("shouldUseManualRangeMetricCompat(%q, %q, rangeEqualsStep=%v) = %v, want %v",
					tc.baseQuery, tc.manualFunc, tc.rangeEqualsStep, got, tc.wantManual)
			}
		})
	}
}

func TestQueryRange_RateParserStageTumblingUsesSlowPath(t *testing.T) {
	// sum by (app) (rate({app="api-gateway"} | json | status >= 400 [5m])) with step=5m
	// (range == step, tumbling window) — after removing the parser-stage guard this now
	// routes to VL stats_query_range (fast path). The test name is kept for history but
	// the expectation is updated: fast path is now correct for tumbling-window parser queries.
	base := time.Unix(1699999200, 0).UTC() // epoch-aligned: no known VL version, so no offset arg
	var statsCalled bool

	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		switch r.URL.Path {
		case "/select/logsql/query":
			// slow path must NOT be called for tumbling-window parser-stage rate after guard removal.
			if r.Form.Get("limit") == "1000000" || r.Form.Get("limit") == "1000001" || strings.HasSuffix(r.FormValue("query"), " | limit 1000001") {
				t.Error("unexpected slow-path /select/logsql/query call for parser-stage tumbling rate (guard removed)")
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
		case "/select/logsql/stats_query_range":
			statsCalled = true
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"api-gateway"},"values":[[1700000300,"0.5"]]}]}}`))
		default:
			if r.URL.Path != "/metrics" {
				t.Logf("unhandled path: %s", r.URL.Path)
			}
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	// step=300 == range=[5m]=300 → tumbling window, parser-stage guard removed → fast path.
	params.Set("query", `sum by (app) (rate({app="api-gateway"} | json | status >= 400 [5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(30*time.Minute).Unix(), 10))
	params.Set("step", "300")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !statsCalled {
		t.Error("expected fast-path /select/logsql/stats_query_range to be called for parser-stage tumbling rate (guard removed)")
	}
}

func TestQueryRange_RateParserStageDropErrTumblingUsesStatsQueryRange(t *testing.T) {
	// sum by (app) (rate({app="api-gateway"} | json | drop __error__ [5m])) with step=5m
	// (range == step, tumbling window) WITH "| drop __error__" opts in to VL count-all
	// semantics and MUST route to VL stats_query_range fast path.
	base := time.Unix(1699999200, 0).UTC() // epoch-aligned: no known VL version, so no offset arg
	var statsCalled bool

	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			statsCalled = true
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"resultType":"matrix","result":[{"metric":{"app":"api-gateway"},"values":[[1700000300,"0.5"]]}]}}`))
		case "/select/logsql/query":
			t.Error("unexpected slow-path /select/logsql/query call for drop-error tumbling-window parser-stage rate")
			w.Header().Set("Content-Type", "application/x-ndjson")
		default:
			if r.URL.Path != "/metrics" {
				t.Logf("unhandled path: %s", r.URL.Path)
			}
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	// step=300 == range=[5m]=300, "| drop __error__" opt-in → fast path.
	params.Set("query", `sum by (app) (rate({app="api-gateway"} | json | drop __error__ [5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(30*time.Minute).Unix(), 10))
	params.Set("step", "300")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !statsCalled {
		t.Error("expected stats_query_range to be called for drop-error tumbling-window parser-stage rate query")
	}
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][]interface{}   `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Status != "success" {
		t.Errorf("expected success, got %q", resp.Status)
	}
	if len(resp.Data.Result) == 0 {
		t.Error("expected at least one series in result")
	}
}

func TestQueryRange_RateParserStageSlidingProducesResult(t *testing.T) {
	// sum by (app) (rate({app="api-gateway"} | json | status >= 400 [5m])) with step=60
	// (range=5m > step=60, sliding window) must not take the tumbling-window fast path via
	// shouldUseManualRangeMetricCompat (verified by unit test). The proxy routes through
	// proxyManualRangeMetricRange which may still use stats_query_range internally via
	// collectRangeMetricHits (added in PR #350). We verify a valid 200 response is produced.
	base := time.Unix(1700000000, 0).UTC()

	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintf(w,
				`{"_time":%q,"_msg":"ok","_stream":"{app=\"api-gateway\"}","app":"api-gateway","status":"404"}`+"\n",
				base.Format(time.RFC3339Nano),
			)
		case "/select/logsql/stats_query_range":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"resultType":"matrix","result":[{"metric":{"app":"api-gateway"},"values":[[1700000060,"0.016"]]}]}}`))
		default:
			if r.URL.Path != "/metrics" {
				t.Logf("unhandled path: %s", r.URL.Path)
			}
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	// step=60 != range=[5m]=300 → rangeEqualsStep=false → shouldUseManualRangeMetricCompat returns true.
	params.Set("query", `sum by (app) (rate({app="api-gateway"} | json | status >= 400 [5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(30*time.Minute).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestQueryRange_JSONRatePreservesParsedSeriesAndSlidingBounds(t *testing.T) {
	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	var rawCalled, statsCalled bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			rawCalled = true
			for i, kind := range []string{"first", "second"} {
				_ = json.NewEncoder(w).Encode(map[string]string{"_time": base.Add(time.Duration(i+1) * time.Minute).Format(time.RFC3339Nano), "_msg": `{"kind":"` + kind + `"}`, "_stream": `{app="nginx",level="info"}`})
			}
		case "/select/logsql/stats_query_range":
			statsCalled = true
			http.Error(w, "parser-dependent query must retain rows", 500)
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	p := newGapTestProxy(t, backend.URL)
	params := url.Values{"query": {`rate({app="nginx"}|json[2m])`}, "start": {base.Add(2 * time.Minute).Format(time.RFC3339Nano)}, "end": {base.Add(3 * time.Minute).Format(time.RFC3339Nano)}, "step": {"60"}}
	rec := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+params.Encode(), nil)
	if rec.Code != 200 || !rawCalled || statsCalled {
		t.Fatalf("status=%d raw=%v stats=%v body=%s", rec.Code, rawCalled, statsCalled, rec.Body)
	}
	var response struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Values [][]json.RawMessage
			}
		}
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Result) != 2 {
		t.Fatalf("parsed series collapsed: %s", rec.Body)
	}
	seen := make(map[string]bool)
	for _, series := range response.Data.Result {
		kind := series.Metric["kind"]
		wantPoints := 2
		if kind == "first" {
			wantPoints = 1
		} else if kind != "second" {
			t.Fatalf("unexpected parsed label: %v", series.Metric)
		}
		if seen[kind] || series.Metric["app"] != "nginx" || len(series.Values) != wantPoints {
			t.Fatalf("unexpected series: %s", rec.Body)
		}
		seen[kind] = true
		for i, point := range series.Values {
			var stamp int64
			var value string
			if len(point) != 2 || json.Unmarshal(point[0], &stamp) != nil || json.Unmarshal(point[1], &value) != nil || stamp != base.Add(time.Duration(2+i)*time.Minute).Unix() || value != strconv.FormatFloat(1.0/120, 'f', -1, 64) {
				t.Fatalf("wrong trailing-window sample: %s", point)
			}
		}
	}
}

func TestQueryRange_CountOverTimeParserUsesDirectStatsRange(t *testing.T) {
	base := time.Unix(1699999200, 0).UTC() // epoch-aligned: no known VL version, so no offset arg
	var (
		manualCalled bool
		statsCalled  bool
		foreignGuard bool
	)
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		query := r.FormValue("query")
		switch r.URL.Path {
		case "/select/logsql/query":
			if strings.Contains(query, "severity:*") && strings.HasSuffix(query, " | limit 1") {
				foreignGuard = true
				w.Header().Set("Content-Type", "application/x-ndjson")
				return // selected rows have only a stored level
			}
			if r.Form.Get("limit") == "1000000" || r.Form.Get("limit") == "1000001" || strings.HasSuffix(r.FormValue("query"), " | limit 1000001") {
				manualCalled = true
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintf(
				w,
				`{"_time":%q,"_msg":"{\"method\":\"GET\",\"status\":200}","_stream":"{service_name=\"api-gateway\"}","service_name":"api-gateway","level":"info"}`+"\n",
				base.Format(time.RFC3339Nano),
			)
		case "/select/logsql/stats_query_range":
			statsCalled = true
			if !strings.Contains(query, "copy detected_level as __dl_d, level as __dl_l") ||
				!strings.Contains(query, "stats by (__dl_d, __dl_l)") || strings.Contains(query, "unpack_") {
				t.Errorf("unexpected stored-level aggregation: %s", query)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__dl_l":"info"},"values":[[%d,"2"]]},{"metric":{"__dl_l":"error"},"values":[[%d,"1"]]}]}}`, base.Unix(), base.Unix())
		default:
			t.Fatalf("unexpected backend path %s", r.URL.Path)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	params.Set("query", `sum by (detected_level) (count_over_time({service_name="api-gateway"} | json | logfmt | drop __error__, __error_details__ [1m]))`)
	params.Set("start", strconv.FormatInt(base.Add(-time.Minute).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(time.Minute).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if manualCalled {
		t.Fatalf("unexpected manual fallback for parser count_over_time (stats=%v guard=%v compatible=%v lineKeys=%v bodyScan=%v)", statsCalled, foreignGuard, p.lokiCompatibleProfile(), p.jsonLineKeysActive(), p.detectedLevelBodyScan)
	}
	if !statsCalled || !foreignGuard {
		t.Fatalf("expected stats_query_range and a foreign-field guard, got stats=%v guard=%v", statsCalled, foreignGuard)
	}
	got := dlvBaselineReadMatrix(t, rec)
	want := dlvBaselineMatrix{"info": {base.Add(time.Minute).Unix(): "2"}, "error": {base.Add(time.Minute).Unix(): "1"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("detected_level series: got %v, want %v", got, want)
	}
}

func TestQueryRange_SummedBytesWithUnusedJSONScalesFromSumLen(t *testing.T) {
	// sum(bytes_rate({app="nginx"} | json [5m])) discards parser labels. With step=60s
	// (range=5m > step=60s). The proxy routes to stats_query_range (fast path)
	// instead of the 1M-limit raw log fetch. Stats returns per-step byte buckets;
	// the proxy sums them in the 5m window and divides by 300s.
	//
	// 3 entries × 100 bytes each = 300 bytes total in the [T-120s, T+180s] window
	// → bytes_rate = 300 / 300s = 1 bytes/sec.
	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	statsCalled := false
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			if !strings.Contains(r.FormValue("query"), "| stats ") {
				t.Errorf("unexpected raw-row query: %q", r.FormValue("query"))
			}
			w.WriteHeader(http.StatusOK)
		case "/select/logsql/stats_query_range":
			statsCalled = true
			if got := r.FormValue("query"); !strings.Contains(got, `app:="nginx"`) {
				t.Errorf("expected translated query, got %q", got)
			}
			// Return left-edge byte buckets: 100 bytes at T, T+60s, T+120s.
			// VL's bucket at T covers [T, T+step).
			// Sliding window [T+180s-300s, T+180s] sums all three = 300 bytes.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"_stream":"{app=\"nginx\"}"},` +
				`"values":[` +
				fmt.Sprintf("[%d,\"100\"],", base.Unix()) +
				fmt.Sprintf("[%d,\"100\"],", base.Add(60*time.Second).Unix()) +
				fmt.Sprintf("[%d,\"100\"]", base.Add(120*time.Second).Unix()) +
				`]}]}}`))
		default:
			t.Errorf("unexpected backend path %s — should use stats_query_range for sliding-window bytes_rate", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	p.storeBackendVersion("v1.50.0", "v1.50.0") // anchored stats buckets need offset support (v1.45+)
	params := url.Values{}
	params.Set("query", `sum(bytes_rate({app="nginx"} | json [5m]))`)
	params.Set("start", strconv.FormatInt(base.Add(180*time.Second).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(180*time.Second).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !statsCalled {
		t.Error("expected stats_query_range to be called for sliding-window bytes_rate (not raw log fetch)")
	}

	var resp struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Values [][]interface{} `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != "success" || len(resp.Data.Result) != 1 || len(resp.Data.Result[0].Values) != 1 {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	got := resp.Data.Result[0].Values[0][1]
	if got != "1" {
		t.Fatalf("expected bytes_rate value 1 (300 bytes / 300s), got %v", got)
	}
}

func TestQueryRange_StdvarCompatSquaresStddev(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" && strings.Contains(r.FormValue("query"), "| stats ") {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path != "/select/logsql/stats_query_range" {
			t.Fatalf("unexpected backend path %s", r.URL.Path)
		}
		// The range (5m) is longer than the step: the window merges the mean, count and deviation of its buckets
		// (deviationBucketStats). One bucket inside the window: two samples, mean 5, deviation 1.
		if !strings.HasSuffix(r.FormValue("query"), deviationBucketStats) {
			t.Fatalf("bucket stats %q, want the mean, count and deviation", r.FormValue("query"))
		}
		at := base.Add(60 * time.Second).Unix()
		_, _ = fmt.Fprintf(
			w,
			`{"status":"success","data":{"resultType":"matrix","result":[`+
				`{"metric":{"__name__":"__lvp_avg","app":"nginx"},"values":[[%d,"5"]]},`+
				`{"metric":{"__name__":"__sample_count","app":"nginx"},"values":[[%d,"2"]]},`+
				`{"metric":{"__name__":"__lvp_sd","app":"nginx"},"values":[[%d,"1"]]}]}}`,
			at, at, at,
		)
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	params.Set("query", `stdvar_over_time({app="nginx"} | unwrap latency [5m])`)
	params.Set("start", strconv.FormatInt(base.Add(120*time.Second).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(120*time.Second).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Data struct {
			Result []struct {
				Values [][]interface{} `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Data.Result) != 1 || len(resp.Data.Result[0].Values) != 1 {
		t.Fatalf("want one point: %s", rec.Body.String())
	}
	got := resp.Data.Result[0].Values[0][1]
	if got != "1" {
		t.Fatalf("expected stdvar value 1, got %v", got)
	}
}

// TestQueryRange_FirstOverTimeStatsPath verifies that first_over_time with an
// unwrap field uses the stats_query_range fast path (not raw log fetch) and
// produces the correct first-value result from per-step bucket aggregates.
// TestQueryRange_FirstOverTimeUsesRawEvaluator: VictoriaLogs has no first()
// stats function, so first_over_time over unwrap is evaluated from raw rows and
// never sent to stats_query_range.
func TestQueryRange_FirstOverTimeUsesRawEvaluator(t *testing.T) {
	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			t.Errorf("unexpected backend path %s (expected the raw query path)", r.URL.Path)
			http.Error(w, "unexpected", http.StatusNotFound)
			return
		}
		// Samples inside the windows: 10 at T+1s, 20 at T+61s, 30 at T+119s.
		w.Header().Set("Content-Type", "application/stream+json")
		for i, v := range []string{"10", "20", "30"} {
			ts := base.Add(time.Duration([]int{1, 61, 119}[i]) * time.Second).Format(time.RFC3339Nano)
			_, _ = fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"nginx\"}","_msg":"{\"latency\":%s}","app":"nginx","latency":%q}`+"\n", ts, v, v)
		}
	}))
	defer vlBackend.Close()

	p := newSlidingTestProxy(t, vlBackend.URL) // offset support anchors the unaligned bucket grid
	p.queryPlanLowering = false                // the raw evaluator, which the root bucket merge (bare_root_bucket_merge.go) leaves what it cannot hold to
	params := url.Values{}
	params.Set("query", `first_over_time({app="nginx"} | json | unwrap latency [2m])`)
	params.Set("start", strconv.FormatInt(base.Add(60*time.Second).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(120*time.Second).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Data struct {
			Result []struct {
				Values [][]interface{} `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Data.Result) != 1 || len(resp.Data.Result[0].Values) != 2 {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	// At both eval points (T+60, T+120) the 2m sliding window includes the
	// T+0 bucket (value=10) which is the chronological first — so result=10.
	for _, pair := range resp.Data.Result[0].Values {
		if pair[1] != "10" {
			t.Fatalf("expected first_over_time value 10 (earliest bucket in window), got %v", pair[1])
		}
	}
}

// TestQueryRange_SumOverTimeUsesStatsPath verifies that sum_over_time with an
// unwrap field routes to stats_query_range (not raw log fetch) and correctly
// sums per-step bucket values across the sliding window.
func TestQueryRange_SumOverTimeUsesStatsPath(t *testing.T) {
	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	statsCalled := false
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			statsCalled = true
			w.Header().Set("Content-Type", "application/json")
			// Three 1-minute buckets with sum(duration) values: 100, 200, 300
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"_stream":"{app=\"api\"}"},` +
				`"values":[[1699999980,"100"],[1700000040,"200"],[1700000100,"300"]]}]}}`))
		case "/select/logsql/query":
			// The presence probe of the detected_level chain the stream without a level label is read with
			// (withLevelLessStreams): not a raw log fetch. Without an answer the chain stays whole.
			_ = r.ParseForm()
			if !strings.Contains(r.FormValue("query"), "as __p_h") {
				t.Errorf("unexpected raw log fetch %q", r.FormValue("query"))
			}
			http.Error(w, "no probe", http.StatusInternalServerError)
		default:
			t.Errorf("unexpected backend path %s — should use stats_query_range not raw log fetch", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newSlidingTestProxy(t, vlBackend.URL) // offset support anchors the unaligned bucket grid
	params := url.Values{}
	// window=2m > step=60s → sliding window
	params.Set("query", `sum_over_time({app="api"} | json | unwrap duration [2m])`)
	params.Set("start", strconv.FormatInt(base.Add(60*time.Second).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(120*time.Second).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !statsCalled {
		t.Error("expected stats_query_range to be called for sum_over_time unwrap (fast path)")
	}

	var resp struct {
		Data struct {
			Result []struct {
				Values [][]interface{} `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Data.Result) == 0 {
		t.Fatalf("expected at least one series, got empty result: %s", rec.Body.String())
	}
	// The bucket labelled L covers (L, L+60s]: the 2m window ending T+60s holds
	// the buckets labelled T-60s and T, and the one ending T+120s those labelled
	// T and T+60s.
	if got := fmt.Sprint(resp.Data.Result[0].Values); got != "[[1.7000001e+09 300] [1.70000016e+09 500]]" {
		t.Fatalf("unexpected sliding sums %s: %s", got, rec.Body.String())
	}
}

func TestQueryInstant_RateCounterRequiresUnwrap(t *testing.T) {
	p := newGapTestProxy(t, "http://unused")
	params := url.Values{}
	params.Set("query", `rate_counter({app="nginx"}[5m])`)
	params.Set("time", "1700000180")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQuery(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "unwrap") {
		t.Fatalf("expected unwrap error, got %s", rec.Body.String())
	}
}

func TestQueryInstant_RateCounterManualFallback(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			t.Fatalf("unexpected backend path %s", r.URL.Path)
		}
		lines := []string{
			fmt.Sprintf(`{"_time":%q,"_msg":"a","_stream":"{app=\"nginx\"}","counter":100}`, base.Format(time.RFC3339Nano)),
			fmt.Sprintf(`{"_time":%q,"_msg":"b","_stream":"{app=\"nginx\"}","counter":130}`, base.Add(60*time.Second).Format(time.RFC3339Nano)),
			fmt.Sprintf(`{"_time":%q,"_msg":"c","_stream":"{app=\"nginx\"}","counter":10}`, base.Add(120*time.Second).Format(time.RFC3339Nano)),
			fmt.Sprintf(`{"_time":%q,"_msg":"d","_stream":"{app=\"nginx\"}","counter":30}`, base.Add(180*time.Second).Format(time.RFC3339Nano)),
		}
		_, _ = w.Write([]byte(strings.Join(lines, "\n") + "\n"))
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	params.Set("query", `rate_counter({app="nginx"} | unwrap counter [5m])`)
	params.Set("time", strconv.FormatInt(base.Add(180*time.Second).Unix(), 10))
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQuery(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Data struct {
			Result []struct {
				Value []interface{} `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Data.Result) != 1 || len(resp.Data.Result[0].Value) != 2 {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	if got := resp.Data.Result[0].Value[1]; got != "0.2" {
		t.Fatalf("expected rate_counter value 0.2, got %v", got)
	}
}

func TestQueryRange_SumOverTimeRequiresUnwrap(t *testing.T) {
	p := newGapTestProxy(t, "http://unused")
	params := url.Values{}
	params.Set("query", `sum_over_time({app="nginx"}[5m])`)
	params.Set("start", "1700000000")
	params.Set("end", "1700000300")
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "unwrap") {
		t.Fatalf("expected unwrap error, got %s", rec.Body.String())
	}
}

func TestQueryRange_QuantileManualFallback(t *testing.T) {
	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			t.Fatalf("unexpected backend path %s", r.URL.Path)
		}
		lines := []string{
			fmt.Sprintf(`{"_time":%q,"_msg":"a","_stream":"{app=\"nginx\",level=\"info\"}","latency":10}`, base.Format(time.RFC3339Nano)),
			fmt.Sprintf(`{"_time":%q,"_msg":"b","_stream":"{app=\"nginx\",level=\"info\"}","latency":20}`, base.Add(60*time.Second).Format(time.RFC3339Nano)),
			fmt.Sprintf(`{"_time":%q,"_msg":"c","_stream":"{app=\"nginx\",level=\"info\"}","latency":30}`, base.Add(120*time.Second).Format(time.RFC3339Nano)),
		}
		_, _ = w.Write([]byte(strings.Join(lines, "\n") + "\n"))
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	params.Set("query", `quantile_over_time(0.5, {app="nginx"} | json | unwrap latency [5m])`)
	params.Set("start", strconv.FormatInt(base.Add(180*time.Second).Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(180*time.Second).Unix(), 10))
	params.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Data struct {
			Result []struct {
				Values [][]interface{} `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Data.Result) != 1 || len(resp.Data.Result[0].Values) != 1 {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	if got := resp.Data.Result[0].Values[0][1]; got != "20" {
		t.Fatalf("expected median quantile value 20, got %v", got)
	}
}

func TestHasPostParserPipeStage(t *testing.T) {
	cases := []struct {
		query string
		want  bool
	}{
		{`{app="a"} | json`, false},
		{`{app="a"} | logfmt`, false},
		{`{app="a"} | regexp "(?P<f>.+)"`, false},
		{`{app="a"} | json | status >= 400`, true},
		{`{app="a"} | logfmt | level="error"`, true},
		{`{app="a"} | json | method="GET" | path="/api"`, true},
		{`{app="a"}`, false},
		{`{app="a"} |= "error"`, false},
	}
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			if got := hasPostParserPipeStage(tc.query); got != tc.want {
				t.Fatalf("hasPostParserPipeStage(%q) = %v, want %v", tc.query, got, tc.want)
			}
		})
	}
}

// TestQueryDropsOnlyErrorAfterParser: the explicit opt-in to VictoriaLogs' count-all stats is a parser followed only
// by `| drop __error__` (with or without __error_details__), read from the query's plan in every spelling.
func TestQueryDropsOnlyErrorAfterParser(t *testing.T) {
	cases := []struct {
		query string
		want  bool
	}{
		{`{app="a"} | json | drop __error__`, true},
		{`{app="a"} | logfmt | drop __error__, __error_details__`, true},
		{`{app="a"} | json | drop __error_details__, __error__`, true},
		{`sum by (app) (rate({app="a"} | json | drop __error__ [5m]))`, true},
		// the pipeline after the range, a parenthesised log query, an offset: the same pipeline
		{`sum by (app) (rate({app="a"}[5m] | json | drop __error__))`, true},
		{`sum by (level) (count_over_time(({app="a"} | json | drop __error__)[1m]))`, true},
		{`sum by (level) (count_over_time(({app="a"} | json | drop __error__)[1m] offset 5m))`, true},
		{`label_replace(sum(rate({app="a"} | json | drop __error__ [5m])), "b", "$1", "app", "(.*)")`, true},
		{`topk(3, sum by (app) (rate({app="a"} | json | drop __error__ [5m])))`, true},
		// No post-parser stage: not a drop-error opt-in.
		{`{app="a"} | json`, false},
		// Filtering stage: not a drop-error opt-in.
		{`{app="a"} | json | status >= 400`, false},
		// __error__ filter (not drop): not a drop-error opt-in.
		{`{app="a"} | json | __error__ = ""`, false},
		// No parser at all.
		{`{app="a"}`, false},
		{`{app="a"} | drop __error__`, false},
		// drop __error__ but also another stage after or before it: not a drop-error-only stage.
		{`{app="a"} | json | drop __error__ | status >= 400`, false},
		{`{app="a"} | json | status >= 400 | drop __error__`, false},
		// a drop of other labels too, or a conditional drop, or __error_details__ alone
		{`{app="a"} | json | drop __error__, b`, false},
		{`{app="a"} | json | drop __error__="JSONParserErr"`, false},
		{`{app="a"} | json | drop __error_details__`, false},
		// a binary expression: each side is answered on its own
		{`sum(rate({app="a"} | json | drop __error__ [5m])) / sum(rate({app="b"}[5m]))`, false},
		// not a query
		{`sum(`, false},
	}
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			if got := queryDropsOnlyErrorAfterParser(tc.query); got != tc.want {
				t.Fatalf("queryDropsOnlyErrorAfterParser(%q) = %v, want %v", tc.query, got, tc.want)
			}
		})
	}
}

func TestStripParserStages(t *testing.T) {
	cases := []struct {
		query string
		want  string
	}{
		{`{app="a"} | json`, `{app="a"}`},
		{`{app="a"} | logfmt`, `{app="a"}`},
		{`{app="a"}`, `{app="a"}`},
		{`{app="a"} | json | logfmt`, `{app="a"}`},
		{`{app="a"} |= "error" | json`, `{app="a"} |= "error"`},
	}
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			if got := stripParserStages(tc.query); got != tc.want {
				t.Fatalf("stripParserStages(%q) = %q, want %q", tc.query, got, tc.want)
			}
		})
	}
}

func TestBuildManualMetricLabels_StreamExpansion(t *testing.T) {
	// streamLabels is already expanded from the _stream field (e.g. {app="api",env="prod"})
	// plus level enrichment. "_stream" itself is not a key in this map.
	streamLabels := map[string]string{
		"app":            "api",
		"env":            "prod",
		"level":          "info",
		"detected_level": "info",
	}

	// groupBy=["_stream","level"] is produced by addStatsByStreamClause.
	// "_stream" must expand to all stream labels so applyWithoutGrouping can
	// remove individual keys rather than collapsing all series to {}.
	got := buildManualMetricLabels(streamLabels, []string{"_stream", "level"}, false)

	for _, want := range []string{"app", "env", "level", "detected_level"} {
		if _, ok := got[want]; !ok {
			t.Errorf("label %q missing from result %v", want, got)
		}
	}
	if _, bad := got["_stream"]; bad {
		t.Errorf("_stream sentinel must not appear in result labels, got %v", got)
	}
}

func TestBuildManualMetricLabels_NoStreamExpansion(t *testing.T) {
	streamLabels := map[string]string{"app": "api", "level": "info"}
	// Explicit by(app) — _stream not in groupBy, only "app" should survive.
	got := buildManualMetricLabels(streamLabels, []string{"app"}, false)
	if len(got) != 1 || got["app"] != "api" {
		t.Errorf("expected {app:api}, got %v", got)
	}
}

func TestShouldUseManualRangeMetricCompat_WithoutSlidingWindowNowUsesManualPath(t *testing.T) {
	// Sliding window (range > step) + without() must use the manual path now that
	// buildManualMetricLabels correctly expands _stream into all stream labels.
	// Previously this fell back to native VL tumbling stats, producing wrong results.
	want := true
	got := shouldUseManualRangeMetricCompat(`app:="api"`, "rate", false /* sliding */)
	if got != want {
		t.Errorf("sliding-window without() should use manual path, got %v", got)
	}
}

func TestQueryRange_SlidingWindowWithout_UsesManualPath(t *testing.T) {
	// Verify that sum without(level)(rate[10m]) with step=1m (sliding window) goes
	// through the manual window evaluator: anchored per-stream buckets, not native
	// VL tumbling stats and not a raw log fetch.
	manualPathHit, statsBuckets := false, ""

	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" {
			if strings.Contains(r.FormValue("query"), "| stats ") {
				w.WriteHeader(http.StatusOK)
				return
			}
			// Manual path: log-fetch endpoint
			manualPathHit = true
			w.Header().Set("Content-Type", "application/stream+json")
			// Two log entries with different app labels — rate over 10m window
			fmt.Fprintf(w, "{\"_msg\":\"hit\",\"_time\":\"%s\",\"_stream\":\"{app=\\\"api\\\"}\"}\n",
				base.Format(time.RFC3339Nano))
			fmt.Fprintf(w, "{\"_msg\":\"hit\",\"_time\":\"%s\",\"_stream\":\"{app=\\\"web\\\"}\"}\n",
				base.Add(time.Second).Format(time.RFC3339Nano))
			return
		}
		if r.URL.Path == "/select/logsql/stats_query_range" {
			_ = r.ParseForm()
			statsBuckets = r.Form.Get("step")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer vlBackend.Close()

	p, err := New(Config{BackendURL: vlBackend.URL, LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}

	startNs := strconv.FormatInt(base.UnixNano(), 10)
	endNs := strconv.FormatInt(base.Add(2*time.Minute).UnixNano(), 10)
	// step=60s, range=10m → sliding window (range > step)
	r := httptest.NewRequest("GET", fmt.Sprintf(
		`/loki/api/v1/query_range?query=sum+without(level)(rate({app%%3D"api"}[10m]))&start=%s&end=%s&step=60`,
		startNs, endNs), nil)
	w := httptest.NewRecorder()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	mux.ServeHTTP(w, r)

	if manualPathHit || statsBuckets != "60s" {
		t.Errorf("expected gcd(step, range) = 60s window buckets without a raw log fetch, got buckets %q raw=%v", statsBuckets, manualPathHit)
	}
}

func TestShouldUseManualRangeMetricCompat_ParserStageGuardRemoved(t *testing.T) {
	parserBase := `{app="api-gateway"} | unpack_json | status >= 400`
	plainBase := `{app="api-gateway"}`

	tests := []struct {
		name            string
		baseQuery       string
		manualFunc      string
		rangeEqualsStep bool
		wantManual      bool
	}{
		// Parser stages + tumbling (range==step): FAST PATH expected after Change 1.
		{"rate_parser_tumbling", parserBase, "rate", true, false},
		{"count_over_time_parser_tumbling", parserBase, "count_over_time", true, false},
		{"bytes_rate_parser_tumbling", parserBase, "bytes_rate", true, false},
		{"bytes_over_time_parser_tumbling", parserBase, "bytes_over_time", true, false},
		// Parser stages + sliding (range>step): SLOW PATH preserved.
		{"rate_parser_sliding", parserBase, "rate", false, true},
		{"count_over_time_parser_sliding", parserBase, "count_over_time", false, true},
		// No parser stages + tumbling: fast path (unchanged).
		{"rate_no_parser_tumbling", plainBase, "rate", true, false},
		// No parser stages + sliding: slow path (unchanged).
		{"rate_no_parser_sliding", plainBase, "rate", false, true},
		// rate_counter always slow regardless.
		{"rate_counter_always_slow", plainBase, "rate_counter", true, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := shouldUseManualRangeMetricCompat(tc.baseQuery, tc.manualFunc, tc.rangeEqualsStep)
			if got != tc.wantManual {
				t.Errorf("shouldUseManualRangeMetricCompat(%q, %q, rangeEqualsStep=%v) = %v, want %v",
					tc.baseQuery, tc.manualFunc, tc.rangeEqualsStep, got, tc.wantManual)
			}
		})
	}
}

func FuzzParseOriginalRangeMetricSpec(f *testing.F) {
	seeds := []string{
		`rate({app="api"}[5m])`,
		`bytes_rate({app="api"}[1m])`,
		`sum_over_time({app="api"} | unwrap duration_ms [5m])`,
		`quantile_over_time(0.95, {app="api"} | unwrap latency [5m])`,
		`not a metric`,
		``,
	}
	for _, seed := range seeds {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, query string) {
		spec, ok := parseOriginalRangeMetricSpec(query)
		if !ok {
			return
		}
		if strings.TrimSpace(spec.Func) == "" {
			t.Fatalf("parsed spec must include function: %+v", spec)
		}
		if spec.Window < 0 {
			t.Fatalf("window must be non-negative: %+v", spec)
		}
	})
}

// Bare JSON parser errors must remain visible even when the range equals step.
func TestBareParserCountOverTime_TumblingWindowRejectsJSONErrors(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	var rawCalled, statsCalled bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			rawCalled = true
			_ = json.NewEncoder(w).Encode(map[string]string{"_time": base.Format(time.RFC3339Nano), "_msg": "malformed JSON", "_stream": `{app="api"}`})
		case "/select/logsql/stats_query_range":
			statsCalled = true
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	p := newGapTestProxy(t, backend.URL)
	params := url.Values{"query": {`count_over_time({app="api"}|json[60s])`}, "start": {base.Format(time.RFC3339Nano)}, "end": {base.Add(time.Minute).Format(time.RFC3339Nano)}, "step": {"60"}}
	rec := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+params.Encode(), nil)
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "JSONParserErr") || !rawCalled || statsCalled {
		t.Fatalf("parser error hidden: status=%d raw=%v stats=%v body=%s", rec.Code, rawCalled, statsCalled, rec.Body)
	}
}

func TestBareParserCountOverTime_DropErrorsRetainsParsedDimensions(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	var rawCalled, statsCalled bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			rawCalled = true
			for _, line := range []string{`{"kind":"first"}`, `{"kind":"second"}`, "malformed JSON"} {
				_ = json.NewEncoder(w).Encode(map[string]string{"_time": base.Format(time.RFC3339Nano), "_msg": line, "_stream": `{app="api"}`})
			}
		case "/select/logsql/stats_query_range":
			statsCalled = true
			http.Error(w, "parsed labels would be lost", 500)
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	p := newGapTestProxy(t, backend.URL)
	params := url.Values{"query": {`count_over_time({app="api"}|json|drop __error__,__error_details__[60s])`}, "start": {base.Add(30 * time.Second).Format(time.RFC3339Nano)}, "end": {base.Add(30 * time.Second).Format(time.RFC3339Nano)}, "step": {"60"}}
	rec := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+params.Encode(), nil)
	if rec.Code != 200 || !rawCalled || statsCalled {
		t.Fatalf("status=%d raw=%v stats=%v body=%s", rec.Code, rawCalled, statsCalled, rec.Body)
	}
	var response struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Values [][]json.RawMessage
			}
		}
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Result) != 3 {
		t.Fatalf("parsed dimensions or cleared-error line lost: %s", rec.Body)
	}
	want := map[string]bool{"first": true, "second": true, "": true}
	for _, series := range response.Data.Result {
		kind := series.Metric["kind"]
		if !want[kind] || series.Metric["app"] != "api" || len(series.Values) != 1 || len(series.Values[0]) != 2 || string(series.Values[0][1]) != `"1"` {
			t.Fatalf("incorrect series: %s", rec.Body)
		}
		delete(want, kind)
		if _, ok := series.Metric["__error__"]; ok {
			t.Fatal("dropped error label retained")
		}
		if _, ok := series.Metric["__error_details__"]; ok {
			t.Fatal("dropped error details retained")
		}
	}
}

func TestSumByCountOverTime_NoParser_UsesStatsQueryRange(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	step := 60

	var statsCalled, queryCalled bool
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			statsCalled = true
			// Verify the stats query appends the count() as c clause.
			q := r.Form.Get("query")
			if !strings.Contains(q, "| stats by (app) count() as c") {
				t.Errorf("unexpected stats query: %q", q)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w,
				`{"status":"success","data":{"resultType":"matrix","result":[`+
					`{"metric":{"__name__":"c","app":"api-gateway"},"values":[[%d,"10"],[%d,"20"]]},`+
					`{"metric":{"__name__":"c","app":"auth"},"values":[[%d,"5"],[%d,"8"]]}]}}`,
				base.Unix(), base.Add(time.Duration(step)*time.Second).Unix(),
				base.Unix(), base.Add(time.Duration(step)*time.Second).Unix(),
			)
		case "/select/logsql/query":
			if r.Form.Get("limit") == "1000000" || r.Form.Get("limit") == "1000001" || strings.HasSuffix(r.FormValue("query"), " | limit 1000001") {
				queryCalled = true
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
		default:
			t.Errorf("unexpected backend path: %s", r.URL.Path)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	p.storeBackendVersion("v1.50.0", "v1.50.0") // anchored stats buckets need offset support (v1.45+)
	params := url.Values{}
	params.Set("query", `sum by (app) (count_over_time({env="prod"}[5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(2*time.Duration(step)*time.Second).Unix(), 10))
	params.Set("step", strconv.Itoa(step))
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !statsCalled {
		t.Fatalf("stats_query_range was NOT called — fast path inactive for sum by (app) (count_over_time)")
	}
	if queryCalled {
		t.Fatalf("raw log scan was triggered — fast path did not prevent slow path")
	}

	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][]interface{}   `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Data.Result) != 2 {
		t.Fatalf("expected 2 series (api-gateway, auth), got %d: %s", len(resp.Data.Result), rec.Body.String())
	}
	apps := map[string]bool{}
	for _, s := range resp.Data.Result {
		apps[s.Metric["app"]] = true
		if len(s.Values) == 0 {
			t.Errorf("series %v has no values", s.Metric)
		}
	}
	if !apps["api-gateway"] || !apps["auth"] {
		t.Fatalf("unexpected series labels: %v", apps)
	}
}

// TestSumByBytesRate_NoParser_UsesSumLen verifies the bytes_rate fast path
// uses sum_len(_msg) in the stats query instead of count(), and that the
// proxy returns the expected rate values (bytes/sec).
func TestSumByBytesRate_NoParser_UsesSumLen(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	step := 60

	var statsCalled, queryCalled bool
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			statsCalled = true
			q := r.Form.Get("query")
			if !strings.Contains(q, "sum_len(_msg) as c") {
				t.Errorf("expected sum_len(_msg) in stats query, got: %q", q)
			}
			w.Header().Set("Content-Type", "application/json")
			// 600 bytes in a 60s bucket → bytes_rate = 600/300 = 2 bytes/s (5m window)
			_, _ = fmt.Fprintf(w,
				`{"status":"success","data":{"resultType":"matrix","result":[`+
					`{"metric":{"__name__":"c","app":"svc"},"values":[[%d,"600"]]}]}}`,
				base.Unix(),
			)
		case "/select/logsql/query":
			if r.Form.Get("limit") == "1000000" || r.Form.Get("limit") == "1000001" || strings.HasSuffix(r.FormValue("query"), " | limit 1000001") {
				queryCalled = true
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
		default:
			t.Errorf("unexpected backend path: %s", r.URL.Path)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	p.storeBackendVersion("v1.50.0", "v1.50.0") // anchored stats buckets need offset support (v1.45+)
	params := url.Values{}
	params.Set("query", `sum by (app) (bytes_rate({namespace="prod"}[5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(2*time.Duration(step)*time.Second).Unix(), 10))
	params.Set("step", strconv.Itoa(step))
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !statsCalled {
		t.Fatalf("stats_query_range was NOT called — bytes_rate fast path inactive")
	}
	if queryCalled {
		t.Fatalf("raw log scan triggered — fast path did not prevent slow path for bytes_rate")
	}

	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][]interface{}   `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Data.Result) != 1 {
		t.Fatalf("expected 1 series, got %d: %s", len(resp.Data.Result), rec.Body.String())
	}
}

// TestQueryInstant_SumCountOverTimeParserStageCollapsesToOneSeries is a regression guard
// for the Drilldown "Logs" tab counter displaying a label value ("api-gateway") instead
// of the log count. sum(count_over_time({...} | json | filter [range])) without a by()
// clause must return exactly one series with empty metric labels regardless of how many
// distinct streams are returned by the backend.
func TestQueryInstant_SumCountOverTimeParserStageCollapsesToOneSeries(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		if r.URL.Path == "/select/logsql/stats_query" {
			// The instant sum over the number filter reads VictoriaLogs' stats (lower.SummedNumericFilter): one series.
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[%d,"4"]}]}}`, base.Unix())
			return
		}
		if r.URL.Path != "/select/logsql/query" {
			t.Fatalf("unexpected backend path %s", r.URL.Path)
		}
		// Return entries from multiple distinct streams to verify collapse to single series.
		w.Header().Set("Content-Type", "application/x-ndjson")
		for _, entry := range []struct{ stream, level string }{
			{`{service_name="api-gateway",version="v1"}`, "error"},
			{`{service_name="api-gateway",version="v2"}`, "error"},
			{`{service_name="api-gateway",version="v1"}`, "warn"},
			{`{service_name="auth-service",version="v1"}`, "error"},
		} {
			_, _ = fmt.Fprintf(w,
				`{"_time":%q,"_msg":"log","_stream":%q,"level":%q,"status":"503"}`+"\n",
				base.Add(-5*time.Minute).Format(time.RFC3339Nano), entry.stream, entry.level,
			)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	q := url.Values{}
	q.Set("query", `sum(count_over_time({namespace="prod"} | json | status >= 500 [3h]))`)
	q.Set("time", strconv.FormatInt(base.Unix(), 10))
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+q.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQuery(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Data.ResultType != "vector" {
		t.Fatalf("expected resultType=vector, got %q", resp.Data.ResultType)
	}
	// Regression: before the fix, 4 per-stream series were returned (one per unique
	// stream+level combination). Drilldown rendered the service_name label instead of the count.
	if len(resp.Data.Result) != 1 {
		t.Errorf("expected exactly 1 series for sum() without by(), got %d (regression: per-stream explosion)", len(resp.Data.Result))
	}
	if len(resp.Data.Result) > 0 && len(resp.Data.Result[0].Metric) != 0 {
		t.Errorf("expected empty metric labels {} for bare sum(), got %v", resp.Data.Result[0].Metric)
	}
}

func TestQueryRange_RateParserStageTumblingUsesVLNative(t *testing.T) {
	// sum by (app) (rate({app} | json | status >= 400 [5m])) step=5m → tumbling window.
	// After removing the parser-stage guard, this must route to VL stats_query_range
	// (fast path), NOT to the slow /select/logsql/query raw-log-fetch path.
	base := time.Unix(1699999200, 0).UTC() // epoch-aligned: no known VL version, so no offset arg
	var statsCalled, slowCalled bool
	var probes atomic.Int64

	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			statsCalled = true
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"api-gateway"},"values":[[1700000300,"0.5"]]}]}}`)
		case "/select/logsql/query":
			if isNumericSliceProbe(r) { // the number filter's first-slice probe of conversion errors, not a raw-log fetch
				probes.Add(1)
				w.Header().Set("Content-Type", "application/x-ndjson")
				return
			}
			slowCalled = true
			t.Error("slow raw-log-fetch path must NOT be called for tumbling-window parser-stage rate")
			w.Header().Set("Content-Type", "application/x-ndjson")
		default:
			if r.URL.Path != "/metrics" {
				t.Logf("unhandled path: %s", r.URL.Path)
			}
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	// step=300 == range=[5m]=300 → tumbling window.
	params.Set("query", `sum by (app) (rate({app="api-gateway"} | json | status >= 400 [5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(30*time.Minute).Unix(), 10))
	params.Set("step", "300")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if slowCalled {
		t.Error("slow /select/logsql/query was called — parser-stage guard was not removed")
	}
	if !statsCalled {
		t.Error("expected /select/logsql/stats_query_range to be called for tumbling parser-stage rate")
	}
	if n := probes.Load(); n > 1 {
		t.Errorf("the first-slice probe ran %d times, want at most once", n)
	}
}

func TestQueryRange_RateParserStageSlidingStaysManual(t *testing.T) {
	// step=60 ≠ range=[5m]=300 → sliding window: anchored stats buckets keep the
	// parser stage and the post-parser filter, with no raw log fetch.
	base := time.Unix(1700000040, 0).UTC() // step-aligned, as Loki aligns metric ranges
	var slowCalled, statsCalled bool
	var probes atomic.Int64

	vlBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			if isNumericSliceProbe(r) { // the number filter's first-slice probe of conversion errors, not a raw-log fetch
				probes.Add(1)
				w.Header().Set("Content-Type", "application/x-ndjson")
				return
			}
			slowCalled = true
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintf(w,
				`{"_time":%q,"_msg":"ok","_stream":"{app=\"api-gateway\"}","app":"api-gateway","status":"404"}`+"\n",
				base.Format(time.RFC3339Nano),
			)
		case "/select/logsql/stats_query_range":
			statsCalled = true
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		default:
			if r.URL.Path != "/metrics" {
				t.Logf("unhandled: %s", r.URL.Path)
			}
			http.NotFound(w, r)
		}
	}))
	defer vlBackend.Close()

	p := newGapTestProxy(t, vlBackend.URL)
	params := url.Values{}
	params.Set("query", `sum by (app) (rate({app="api-gateway"} | json | status >= 400 [5m]))`)
	params.Set("start", strconv.FormatInt(base.Unix(), 10))
	params.Set("end", strconv.FormatInt(base.Add(30*time.Minute).Unix(), 10))
	params.Set("step", "60") // sliding: step=60 < range=300
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if slowCalled || !statsCalled {
		t.Errorf("expected window buckets without a raw log fetch, got raw=%v stats=%v", slowCalled, statsCalled)
	}
	if n := probes.Load(); n > 1 {
		t.Errorf("the first-slice probe ran %d times, want at most once", n)
	}
}
