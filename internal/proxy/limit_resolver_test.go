package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// boundIs reports whether err is the resolver's answer to a request over id's bound: Loki's limit text, with the
// bound behind it.
func boundIs(err error, id limitspec.ID) bool {
	e, ok := lokierr.As(err)
	if !ok || e.Msg() != lokierr.MsgLimitReached {
		return false
	}
	got, ok := boundOf(err)
	return ok && got == id
}

// TestLimitResolver_CheckAtUnderAndOverEveryBound: every bound admits a request that measures its value and answers
// one that measures one more: Loki's 400 limit text with the flag and value for the log line, or Loki's own text for
// Loki's 11,000-point bound. The defaults are the values the proxy held before the bounds were flags.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, operator-configurable-limits
func TestLimitResolver_CheckAtUnderAndOverEveryBound(t *testing.T) {
	b := boundsOf(defaultExecutionLimits())
	// -max-delete-tasks-per-tenant has no bound by default, as Loki accepts any number of delete requests; its
	// answer under an operator's bound is held by TestDeleteCreateHeldToTasksPerTenant.
	if got := b.Value(limitspec.DeleteTasksPerTenant); got != 0 {
		t.Fatalf("-max-delete-tasks-per-tenant default %d, want 0 (no bound)", got)
	}
	if err := b.Check(limitspec.DeleteTasksPerTenant, 1<<20); err != nil {
		t.Fatalf("no bound refused %v", err)
	}
	for id, want := range map[limitspec.ID]int64{
		limitspec.BinaryEvaluations:    1024,
		limitspec.BinaryDepth:          64,
		limitspec.BinaryOperandSamples: 1_000_000,
		limitspec.BinaryOutputSamples:  5_500_000,
		limitspec.MetricEvalPoints:     1_000_000,
		limitspec.LokiPointsPerSeries:  11_000,
	} {
		t.Run(id.Name(), func(t *testing.T) {
			if got := b.Value(id); got != want {
				t.Fatalf("default %d, want %d", got, want)
			}
			for _, measured := range []int64{0, want - 1, want} {
				if err := b.Check(id, measured); err != nil {
					t.Fatalf("%d of %d refused: %v", measured, want, err)
				}
			}
			err := b.Check(id, want+1)
			e, ok := lokierr.As(err)
			if !ok {
				t.Fatalf("over the bound: %v, want a typed answer", err)
			}
			if id == limitspec.LokiPointsPerSeries {
				if e.Msg() != lokierr.MsgTooManyPoints {
					t.Fatalf("Loki's bound answered %s", e.Msg().ID())
				}
				return
			}
			if !boundIs(err, id) || e.Status() != http.StatusBadRequest || e.Text() != "limit reached while evaluating the query" {
				t.Fatalf("answer %d %q (%v)", e.Status(), e.Text(), err)
			}
			flag, value, ok := e.Limit()
			if !ok || flag != boundFlags[id] || value != want {
				t.Fatalf("limit %s=%d, want %s=%d", flag, value, boundFlags[id], want)
			}
			if strings.Contains(e.Text(), flag) || !strings.Contains(e.Cause().Error(), flag) {
				t.Fatalf("the flag belongs in the log line only: text %q, cause %q", e.Text(), e.Cause())
			}
		})
	}
}

// TestLimitResolver_TenantBounds: the sample and point bounds resolve per tenant (the tenant's override, then
// -tenant-default-limits, then the flag; a multi-tenant request takes the smallest of its tenants), the depth and the
// evaluations stay instance-wide, and an override that is not a positive integer is refused at startup.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, operator-configurable-limits
func TestLimitResolver_TenantBounds(t *testing.T) {
	p, err := New(Config{
		BackendURL: "http://127.0.0.1:1", Cache: cache.New(time.Minute, 10), LogLevel: "error",
		ExecutionLimits:     ExecutionLimitsConfig{BinaryMetricMaxOutputSamples: 500},
		TenantDefaultLimits: map[string]any{"binary_metric_max_operand_samples": 300},
		TenantLimits: map[string]map[string]any{
			"a": {"binary_metric_max_output_samples": 100, "metric_eval_max_points": 40},
			"b": {"binary_metric_max_operand_samples": 200, "binary_metric_max_output_samples": 900},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(t.Context()) }()
	for _, tc := range []struct {
		org                     string
		operand, output, points int
	}{
		{"a", 300, 100, 40},
		{"b", 200, 900, 1_000_000},
		{"c", 300, 500, 1_000_000},
		{"a|b", 200, 100, 40},
		{"b|c", 200, 500, 1_000_000},
	} {
		l := p.requestExecutionLimits(tc.org)
		got := [5]int{l.BinaryOperandSamples, l.BinaryOutputSamples, l.MetricEvalPoints, l.BinaryEvaluations, l.BinaryDepth}
		if want := [5]int{tc.operand, tc.output, tc.points, 1024, 64}; got != want {
			t.Errorf("%s: %v, want %v", tc.org, got, want)
		}
	}
	for _, bad := range []any{0, -1, "x", 1.5} {
		for _, key := range []string{"binary_metric_max_operand_samples", "binary_metric_max_output_samples", "metric_eval_max_points"} {
			if err := validateTenantLimitOverrides(map[string]any{key: bad}, nil, 0); err == nil {
				t.Errorf("%s=%v accepted", key, bad)
			}
		}
	}
}

// TestLimitResolver_TenantBoundsAreNeverPublished: the per-tenant bound keys are the proxy's own, so the limits the
// proxy publishes for Logs Drilldown (/loki/api/v1/drilldown-limits) never carry them, whichever layer sets them.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, limits/published-equals-enforced
func TestLimitResolver_TenantBoundsAreNeverPublished(t *testing.T) {
	keys := []string{"binary_metric_max_operand_samples", "binary_metric_max_output_samples", "metric_eval_max_points"}
	defaults, tenant := map[string]any{}, map[string]any{}
	for i, key := range keys {
		defaults[key], tenant[key] = 100+i, 200+i
	}
	_, mux := newTenantLimitsProxy(t, "http://127.0.0.1:1", Config{TenantDefaultLimits: defaults, TenantLimits: map[string]map[string]any{"a": tenant}})
	for _, org := range []string{"a", "b", "a|b"} {
		published := publishedLimits(t, mux, org)
		for _, key := range keys {
			if v, ok := published[key]; ok {
				t.Errorf("%s: %s published as %v", org, key, v)
			}
		}
	}
}

// boundStubVL answers every stats call with two pod series (pod a: 2 samples, pod b: 1) for selectors on app="api",
// and one (pod a: 1 sample) for app="web", so a join of the two keeps only pod a.
func boundStubVL(t *testing.T, ts int64) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = r.ParseForm()
		w.Header().Set("Content-Type", "application/json")
		web := strings.Contains(r.Form.Get("query"), "web")
		switch {
		case strings.HasSuffix(r.URL.Path, "/stats_query_range") && web:
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"a"},"values":[[%d,"4"]]}]}}`, ts)
		case strings.HasSuffix(r.URL.Path, "/stats_query_range"):
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"a"},"values":[[%d,"1"],[%d,"2"]]},{"metric":{"pod":"b"},"values":[[%d,"2"]]}]}}`, ts, ts+60, ts)
		case strings.HasSuffix(r.URL.Path, "/stats_query"):
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"pod":"a"},"value":[%d,"1"]},{"metric":{"pod":"b"},"value":[%d,"2"]}]}}`, ts, ts)
		default:
			_, _ = w.Write([]byte(`{"values":[]}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, calls
}

const (
	limitAggAPI = `sum by (pod) (count_over_time({app="api"}[1m]))`
	limitAggWeb = `sum by (pod) (count_over_time({app="web"}[1m]))`
)

// groupDCases are the queries that reach each bound of a binary metric expression when the bound is tight, with the
// tight value and one the same query fits in.
var groupDCases = []struct {
	name        string
	query       string
	set         func(l *ExecutionLimitsConfig, n int)
	tight, fits int
	id          limitspec.ID
}{
	{"evaluations", `(` + limitAggAPI + ` / ` + limitAggAPI + `) / ` + limitAggAPI,
		func(l *ExecutionLimitsConfig, n int) { l.BinaryMetricMaxEvaluations = n }, 1, 8, limitspec.BinaryEvaluations},
	{"depth", `(` + limitAggAPI + ` / ` + limitAggAPI + `) / ` + limitAggAPI,
		func(l *ExecutionLimitsConfig, n int) { l.BinaryMetricMaxDepth = n }, 1, 2, limitspec.BinaryDepth},
	{"operand_samples", limitAggAPI + ` / ` + limitAggAPI,
		func(l *ExecutionLimitsConfig, n int) { l.BinaryMetricMaxOperandSamples = n }, 2, 3, limitspec.BinaryOperandSamples},
	{"output_samples", limitAggAPI + ` / ` + limitAggAPI,
		func(l *ExecutionLimitsConfig, n int) { l.BinaryMetricMaxOutputSamples = n }, 2, 3, limitspec.BinaryOutputSamples},
	{"eval_points", `vector(1) + 1`,
		func(l *ExecutionLimitsConfig, n int) { l.MetricEvalMaxPoints = n }, 60, 61, limitspec.MetricEvalPoints},
}

func limitProxy(t *testing.T, backend string, set func(*ExecutionLimitsConfig)) (*Proxy, http.Handler) {
	t.Helper()
	c := cache.New(time.Minute, 100)
	cfg := Config{BackendURL: backend, Cache: c, LogLevel: "error"}
	if set != nil {
		set(&cfg.ExecutionLimits)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(); _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return p, shippedChain(mux)
}

func limitRangeRequest(query string, now time.Time) *http.Request {
	v := url.Values{"query": {query}, "start": {fmt.Sprint(now.Add(-time.Hour).Unix())}, "end": {fmt.Sprint(now.Unix())}, "step": {"60"}}
	return httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
}

// limitAnswerResult is the data.result of a Loki answer (its statistics carry timings).
func limitAnswerResult(t *testing.T, body []byte) string {
	t.Helper()
	var answer struct {
		Data struct {
			Result json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	return string(answer.Data.Result)
}

func limitHits(t *testing.T, p *Proxy, flag, outcome string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	want := fmt.Sprintf(`loki_vl_proxy_limit_hits_total{limit=%q,outcome=%q} `, strings.TrimPrefix(flag, "-"), outcome)
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, want) {
			return strings.TrimPrefix(line, want)
		}
	}
	return "0"
}

// TestLimitResolver_GroupDBoundsAnswerLokiLimitText drives a query_range request over each bound of a binary metric
// expression and of a proxy-evaluated window, set tight, through the shipped handler chain: the answer is Loki's 400
// `limit reached while evaluating the query` (it was a 500 or a 400 with the proxy's own text), counted in
// loki_vl_proxy_limit_hits_total; with the bound one step looser the same request answers 200. Loki has none of these
// bounds and answers these queries 200 (TestGroupDBoundsLokiAnswers): a known difference while a bound is hit.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, semantics/error-layer-proxy-limit-status, operator-configurable-limits, status-400
func TestLimitResolver_GroupDBoundsAnswerLokiLimitText(t *testing.T) {
	now := time.Now().Truncate(time.Minute)
	srv, _ := boundStubVL(t, now.Add(-30*time.Minute).Unix())
	for _, tc := range groupDCases {
		t.Run(tc.name, func(t *testing.T) {
			p, h := limitProxy(t, srv.URL, func(l *ExecutionLimitsConfig) { tc.set(l, tc.tight) })
			w := httptest.NewRecorder()
			h.ServeHTTP(w, limitRangeRequest(tc.query, now))
			if w.Code != http.StatusBadRequest || w.Body.String() != "limit reached while evaluating the query" {
				t.Fatalf("tight: %d %q, want 400 Loki's limit text", w.Code, w.Body.String())
			}
			if got := limitHits(t, p, boundFlags[tc.id], "answered"); got != "1" {
				t.Fatalf("one request over the bound counted %s times", got)
			}
			_, h = limitProxy(t, srv.URL, func(l *ExecutionLimitsConfig) { tc.set(l, tc.fits) })
			w = httptest.NewRecorder()
			h.ServeHTTP(w, limitRangeRequest(tc.query, now))
			if w.Code != http.StatusOK {
				t.Fatalf("fits: %d %s", w.Code, w.Body.String())
			}
		})
	}
}

// TestLimitResolver_OperandSamplesReadAgainThroughTheJoinKeys: a binary operand over -binary-metric-max-operand-samples
// is read again keeping only the series the join matches, as an operand over the bytes it may buffer is; the request
// is served when that read fits (counted as a fallback) and gets the limit answer only when it does not.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, operator-configurable-limits
func TestLimitResolver_OperandSamplesReadAgainThroughTheJoinKeys(t *testing.T) {
	now := time.Now().Truncate(time.Minute)
	srv, _ := boundStubVL(t, now.Add(-30*time.Minute).Unix())
	p, h := limitProxy(t, srv.URL, func(l *ExecutionLimitsConfig) { l.BinaryMetricMaxOperandSamples = 2 })
	w := httptest.NewRecorder()
	h.ServeHTTP(w, limitRangeRequest(limitAggAPI+` / `+limitAggWeb, now))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"pod":"a"`) || strings.Contains(w.Body.String(), `"pod":"b"`) {
		t.Fatalf("matched-only read: %d %s", w.Code, w.Body.String())
	}
	if got := limitHits(t, p, flagBinaryMetricMaxOperandSamples, "fallback"); got != "1" {
		t.Fatalf("fallback counted %s times", got)
	}
	_, unbounded := limitProxy(t, srv.URL, nil)
	want := httptest.NewRecorder()
	unbounded.ServeHTTP(want, limitRangeRequest(limitAggAPI+` / `+limitAggWeb, now))
	if limitAnswerResult(t, want.Body.Bytes()) != limitAnswerResult(t, w.Body.Bytes()) {
		t.Fatalf("matched-only read changed the answer:\n%s\nwant\n%s", w.Body.String(), want.Body.String())
	}
	// Both sides over and every series matched: the read keeps them all, so the limit answers.
	w = httptest.NewRecorder()
	h.ServeHTTP(w, limitRangeRequest(limitAggAPI+` / `+limitAggAPI, now))
	if w.Code != http.StatusBadRequest || w.Body.String() != "limit reached while evaluating the query" {
		t.Fatalf("both over: %d %q", w.Code, w.Body.String())
	}
}

// TestLimitResolver_EvalPointsUnreachableAtDefaults: with -metric-eval-max-points at its default no client request
// reaches it: the request validation answers Loki's 11,000-point text first, and a window of 11,000 steps is served.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver
func TestLimitResolver_EvalPointsUnreachableAtDefaults(t *testing.T) {
	srv, calls := boundStubVL(t, time.Now().Unix())
	_, h := limitProxy(t, srv.URL, nil)
	end := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		query string
		steps int64
		code  int
	}{
		{`vector(1) + 1`, 11_000, http.StatusOK},
		{`vector(1) + 1`, 11_001, http.StatusBadRequest},
		{`quantile_over_time(0.5, {app="api"} | unwrap n [1m])`, 11_001, http.StatusBadRequest},
		{limitAggAPI + ` / ` + limitAggAPI, 11_001, http.StatusBadRequest},
	} {
		before := calls.Load()
		v := url.Values{"query": {tc.query}, "start": {fmt.Sprint(end.Unix() - tc.steps)}, "end": {fmt.Sprint(end.Unix())}, "step": {"1"}}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
		if w.Code != tc.code {
			t.Fatalf("%s over %d steps: %d %s", tc.query, tc.steps, w.Code, w.Body.String())
		}
		if tc.code == http.StatusBadRequest {
			if !strings.Contains(w.Body.String(), "maximum resolution of 11,000 points") || calls.Load() != before {
				t.Fatalf("%s: %q after %d VictoriaLogs calls, want Loki's resolution text before any", tc.query, w.Body.String(), calls.Load()-before)
			}
		}
	}
}

// TestLimitResolver_EvalPointsBoundEveryWindow: each proxy-evaluated window (a range metric over raw rows, a bare
// parser metric, a scalar operand) admits as many points as -metric-eval-max-points and answers one more with the
// limit text.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver
func TestLimitResolver_EvalPointsBoundEveryWindow(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	for _, points := range []int{10, 11} {
		limits := defaultExecutionLimits()
		limits.MetricEvalPoints = 10
		ctx := withExecutionLimits(context.Background(), limits)
		end := start.Add(time.Duration(points-1) * time.Second)
		over := points > 10
		check := func(name string, err error) {
			t.Helper()
			if over != boundIs(err, limitspec.MetricEvalPoints) || (!over && err != nil) {
				t.Fatalf("%s at %d points: %v", name, points, err)
			}
		}
		_, err := encodeWindowMatrix(ctx, nil, nil, nil, start, end, time.Second, time.Second)
		check("window matrix", err)
		_, err = buildBoundedBareParserMetric(ctx, nil, start.UnixNano(), end.UnixNano(), int64(time.Second), bareParserMetricCompatSpec{}, true)
		check("bare parser metric", err)
		v := url.Values{"start": {fmt.Sprint(start.Unix())}, "end": {fmt.Sprint(end.Unix())}, "step": {"1"}}
		r := httptest.NewRequest(http.MethodGet, "/?"+v.Encode(), nil).WithContext(ctx)
		_, err = binaryConstantResponse(r, 1, "matrix")
		check("scalar operand", err)
	}
}

// operandSampleCount is what the join counts (binarySamplesByTime): every point of a series' values and its value.
func operandSampleCount(body []byte) (int64, bool) {
	var response struct {
		Data struct {
			Result []struct {
				Value  []json.RawMessage   `json:"value"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return 0, false
	}
	n := int64(0)
	for _, s := range response.Data.Result {
		n += int64(len(s.Values))
		if s.Value != nil {
			n++
		}
	}
	return n, true
}

// TestOperandSamplesOver: the byte scan that decides whether a captured operand is read again counts the samples the
// join reads, through label values holding brackets, braces, quotes and escapes, and never reads an answer too short
// to pass the bound.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver
func TestOperandSamplesOver(t *testing.T) {
	matrix := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"pod":"a[1]","x":"{\"values\":[[1,\"2\"]]}"},"values":[[1,"1"],[2,"2"],[3,"3"]]},` +
		`{"metric":{"value":"[[","values":"]"},"values":[[1,"1"]]}],"stats":{"summary":{"splits":2}}}}`
	vector := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"a":"b"},"value":[1,"1"]},{"metric":{},"value":[2,"2"]}]}}`
	for _, tc := range []struct {
		body  string
		limit int64
		over  bool
	}{
		{matrix, 3, true},
		{matrix, 4, false},
		{vector, 1, true},
		{vector, 2, false},
		{`{"data":{"result":[{"values":[[1,""],[2,""]]}]}}`, 100, false}, // shorter than 101 samples could be
	} {
		want, _ := operandSampleCount([]byte(tc.body))
		samples, over := operandSamplesOver([]byte(tc.body), tc.limit)
		if over != tc.over || (over && samples != tc.limit+1) || (over != (want > tc.limit)) {
			t.Errorf("limit %d: %d %v (join counts %d) in %s", tc.limit, samples, over, want, tc.body)
		}
	}
}

// FuzzOperandSamplesOver: for any metric answer the join can read, written as a Loki answer is written, the scan is
// over the bound exactly when the join counts more samples than it. Any other input only has to end.
func FuzzOperandSamplesOver(f *testing.F) {
	f.Add(`{"data":{"result":[{"metric":{"a":"["},"values":[[1,"1"],[2,"2"]]}]}}`, uint8(1))
	f.Add(`{"data":{"result":[{"metric":{"value":"]"},"value":[1,"1"]}]}}`, uint8(0))
	f.Add(`{"data":{"result":[{"metric":{"x":"\"values\":[["},"values":[[1,"\"]"]]}]}}`, uint8(1))
	f.Fuzz(func(t *testing.T, body string, limit uint8) {
		_, _ = operandSamplesOver([]byte(body), int64(limit))
		var answer struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Value  []any             `json:"value,omitempty"`
					Values [][]any           `json:"values,omitempty"`
				} `json:"result"`
			} `json:"data"`
		}
		if json.Unmarshal([]byte(body), &answer) != nil {
			return
		}
		canonical, err := json.Marshal(answer)
		if err != nil {
			return
		}
		want, _ := operandSampleCount(canonical)
		if limit == 0 || int64(len(canonical)) < minSampleBytes*(int64(limit)+1) {
			return
		}
		if _, over := operandSamplesOver(canonical, int64(limit)); over != (want > int64(limit)) {
			t.Fatalf("limit %d: over=%v, join counts %d in %s", limit, over, want, canonical)
		}
	})
}

// BenchmarkLimitResolverCheck is one check of a bound on the request context: allocation-free when the request is
// within the bound.
func BenchmarkLimitResolverCheck(b *testing.B) {
	ctx := withExecutionLimits(context.Background(), defaultExecutionLimits())
	b.ReportAllocs()
	for b.Loop() {
		if err := requestBoundsFrom(ctx).Check(limitspec.MetricEvalPoints, 11_000); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkOperandSamplesOver scans an operand of 8 MB (300,000 samples) against a bound it passes.
func BenchmarkOperandSamplesOver(b *testing.B) {
	body := limitBenchOperand(300, 1000)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		if _, over := operandSamplesOver(body, 299_999); !over {
			b.Fatal("not over")
		}
	}
}

// conformance: semantics/metric-answer-samples-loki-maximum
func TestLimitResolver_RootStreamBounds(t *testing.T) {
	p := answerStreamProxy(t, true, 64<<10, Config{MaxStatsQuerySeries: 1000, TenantLimits: map[string]map[string]any{"limited": {"max_query_series": 600}}})
	ctx := context.WithValue(t.Context(), orgIDKey, "limited")
	ctx = withExecutionLimits(ctx, p.requestExecutionLimits("limited"))
	sampleErr := p.requestBounds(ctx).Check(limitspec.BinaryOutputSamples, 5500001)
	if sampleErr == nil {
		t.Fatal("missing sample error")
	}
	if err := p.rootStreamBounds(ctx, 600, 11000, sampleErr); err != nil {
		t.Fatalf("at both bounds: %v", err)
	}
	if got := p.rootStreamBounds(ctx, 601, 11000, sampleErr); limitFlagOf(got) != flagMaxStatsQuerySeries {
		t.Fatalf("series cap: %v", got)
	}
	if got := p.rootStreamBounds(ctx, 600, 11001, sampleErr); got == nil || got.Error() != lokierr.TooManyPoints().Error() {
		t.Fatalf("point cap: %v", got)
	}
}
