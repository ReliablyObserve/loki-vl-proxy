package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// wrapperBackend is a VictoriaLogs that answers every stats query with two series (app a = 5, app b = 7) at the
// instant and over the window, and every raw query with one JSON line; calls counts the requests it served.
func wrapperBackend(t *testing.T, calls *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if calls != nil && strings.HasPrefix(r.URL.Path, "/select/") {
			calls.Add(1)
		}
		switch r.URL.Path {
		case "/select/logsql/stats_query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[` +
				`{"metric":{"app":"a"},"value":[1704067200,"5"]},{"metric":{"app":"b"},"value":[1704067200,"7"]}]}}`))
		case "/select/logsql/stats_query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
				`{"metric":{"app":"a"},"values":[[1704067200,"5"]]},{"metric":{"app":"b"},"values":[[1704067200,"7"]]}]}}`))
		case "/select/logsql/query":
			_, _ = w.Write([]byte(`{"_time":"2024-01-01T00:00:00Z","_msg":"{\"status\":\"200\"}","_stream":"{app=\"a\"}","app":"a"}` + "\n"))
		default:
			_, _ = w.Write([]byte(`{"values":[]}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// askWrapper sends q to the query (instant) or query_range handler of p.
func askWrapper(p *Proxy, q string, instant bool) *httptest.ResponseRecorder {
	params := url.Values{"query": {q}, "time": {"1704067200"}, "start": {"1704063600"}, "end": {"1704067200"}, "step": {"60"}}
	path := "/loki/api/v1/query_range?"
	if instant {
		path = "/loki/api/v1/query?"
	}
	req := httptest.NewRequest(http.MethodGet, path+params.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	if instant {
		p.handleQuery(rec, req)
	} else {
		p.handleQueryRange(rec, req)
	}
	return rec
}

// instantSamples reads an instant answer as label set -> value.
func instantSamples(t *testing.T, body []byte) map[string]string {
	t.Helper()
	var resp struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	if resp.Data.ResultType != "vector" {
		t.Fatalf("resultType %q, want vector: %s", resp.Data.ResultType, body)
	}
	out := map[string]string{}
	for _, s := range resp.Data.Result {
		out[canonicalLabelKey(s.Metric)] = s.Value[1].(string)
	}
	return out
}

// resultOf is the data.result of an answer, without its statistics.
func resultOf(t *testing.T, body []byte) string {
	t.Helper()
	var resp struct {
		Data struct {
			Result json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	return string(resp.Data.Result)
}

// canonicalLabelKey is a label set written in name order.
func canonicalLabelKey(m map[string]string) string {
	b, _ := json.Marshal(m) // encoding/json sorts map keys
	return string(b)
}

// A sum, avg, min, max or count over a label_replace call folds the call's series per step, from the parsed tree,
// under every wrapper Loki evaluates: alone, nested, under a ranking, a stddev, a label_replace and a binary operation
// (semantics/label-replace-aggregation-over-transform). The stats answer holds app a = 5 and app b = 7.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestLabelReplaceAggregationFoldsTheCallsAnswer(t *testing.T) {
	p := newTestProxy(t, wrapperBackend(t, nil).URL)
	const leaf = `count_over_time({app="a"}[1m])`
	lr := func(q, dst, rep, src, re string) string {
		return `label_replace(` + q + `, "` + dst + `", "` + rep + `", "` + src + `", "` + re + `")`
	}
	for _, tc := range []struct {
		name, query string
		want        map[string]string
	}{
		{"sum by the new label", `sum by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `)`, map[string]string{`{"n":"a"}`: "5", `{"n":"b"}`: "7"}},
		{"count by a constant label", `count by (n) (` + lr(leaf, "n", "x", "", "") + `)`, map[string]string{`{"n":"x"}`: "2"}},
		{"max", `max(` + lr(leaf, "n", "$1", "app", "(.*)") + `)`, map[string]string{`{}`: "7"}},
		{"min by an old label", `min by (app) (` + lr(leaf, "n", "x", "", "") + `)`, map[string]string{`{"app":"a"}`: "5", `{"app":"b"}`: "7"}},
		{"avg without the new label", `avg without (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `)`, map[string]string{`{"app":"a"}`: "5", `{"app":"b"}`: "7"}},
		{"avg", `avg(` + lr(leaf, "n", "x", "", "") + `)`, map[string]string{`{}`: "6"}},
		{"two aggregations", `sum(count by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `))`, map[string]string{`{}`: "2"}},
		{"nested calls", `sum by (n) (` + lr(lr(leaf, "m", "$1", "app", "(.*)"), "n", "z$1", "m", "(.*)") + `)`, map[string]string{`{"n":"za"}`: "5", `{"n":"zb"}`: "7"}},
		{"under sort", `sort(sum by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `))`, map[string]string{`{"n":"a"}`: "5", `{"n":"b"}`: "7"}},
		{"under topk", `topk(1, sum by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `))`, map[string]string{`{"n":"b"}`: "7"}},
		{"under stddev", `stddev(sum by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `))`, map[string]string{`{}`: "1"}},
		{"under a label_replace", lr(`sum by (n) (`+lr(leaf, "n", "$1", "app", "(.*)")+`)`, "m", "y$1", "n", "(.*)"), map[string]string{`{"m":"ya","n":"a"}`: "5", `{"m":"yb","n":"b"}`: "7"}},
		{"under a binary operation", `sum(` + lr(leaf, "n", "x", "", "") + `) * 2`, map[string]string{`{}`: "24"}},
		{"both operands", `sum by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `) / on (n) count by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `)`, map[string]string{`{"n":"a"}`: "5", `{"n":"b"}`: "7"}},
		{"under a comparison", `sum by (n) (` + lr(leaf, "n", "$1", "app", "(.*)") + `) > 6`, map[string]string{`{"n":"b"}`: "7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := askWrapper(p, tc.query, true)
			if rec.Code != http.StatusOK {
				t.Fatalf("HTTP %d: %s", rec.Code, rec.Body)
			}
			got := instantSamples(t, rec.Body.Bytes())
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Errorf("%s = %q, want %q (answer %v)", k, got[k], v, got)
				}
			}
			if rng := askWrapper(p, tc.query, false); rng.Code != http.StatusOK || !strings.Contains(rng.Body.String(), `"matrix"`) {
				t.Errorf("query_range: HTTP %d, want a matrix: %.300s", rng.Code, rng.Body)
			}
		})
	}
}

// The call's failure is the query's answer: a regexp Loki refuses is Loki's 400 and no VictoriaLogs request is sent,
// and a failed VictoriaLogs read is Loki's 500.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestLabelReplaceAggregationKeepsTheCallsFailure(t *testing.T) {
	var calls atomic.Int64
	p := newTestProxy(t, wrapperBackend(t, &calls).URL)
	rec := askWrapper(p, `sum by (n) (label_replace(count_over_time({app="a"}[1m]), "n", "$1", "app", "("))`, true)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("a regexp Loki refuses: HTTP %d, want 400: %s", rec.Code, rec.Body)
	}
	if calls.Load() != 0 {
		t.Errorf("a refused regexp sent %d VictoriaLogs requests", calls.Load())
	}
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "storage unavailable", http.StatusInternalServerError)
	}))
	t.Cleanup(down.Close)
	p = newTestProxy(t, down.URL)
	for _, instant := range []bool{true, false} {
		rec := askWrapper(p, `count by (n) (label_replace(count_over_time({app="a"}[1m]), "n", "x", "", ""))`, instant)
		if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "storage unavailable") {
			t.Errorf("instant=%v: a failed VictoriaLogs read answers HTTP %d %q, want Loki's 500 without VictoriaLogs' text", instant, rec.Code, rec.Body)
		}
	}
}

// The call's answer is read without the series limit and the folded answer is held to it: Loki counts
// max_query_series on the answer of the whole query, so an aggregation that folds the call's series into fewer than the
// limit answers, and one that keeps more is Loki's limit error.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestLabelReplaceAggregationLimitsTheFoldedAnswer(t *testing.T) {
	p := newTestProxy(t, wrapperBackend(t, nil).URL)
	p.maxStatsQuerySeries = 1
	rec := askWrapper(p, `count by (n) (label_replace(count_over_time({app="a"}[1m]), "n", "x", "", ""))`, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("two series folded into one: HTTP %d, want 200: %s", rec.Code, rec.Body)
	}
	if got := instantSamples(t, rec.Body.Bytes()); got[`{"n":"x"}`] != "2" {
		t.Errorf("got %v, want n=x 2", got)
	}
	if rng := askWrapper(p, `count by (n) (label_replace(count_over_time({app="a"}[1m]), "n", "x", "", ""))`, false); rng.Code != http.StatusOK || !strings.Contains(rng.Body.String(), `"matrix"`) {
		t.Fatalf("query_range, two series folded into one: HTTP %d, want a matrix: %s", rng.Code, rng.Body)
	}
	rec = askWrapper(p, `sum by (n) (label_replace(count_over_time({app="a"}[1m]), "n", "$1", "app", "(.*)"))`, true)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "maximum number of series") {
		t.Errorf("two series kept over a limit of one: HTTP %d %q, want Loki's series limit error", rec.Code, rec.Body)
	}
}

// An aggregation over a label_replace call costs VictoriaLogs what the call alone costs (one stats query here), and a
// repeat of it on query_range is served from the response cache: no VictoriaLogs request. An instant repeat costs what
// the call's own instant repeat costs.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestLabelReplaceAggregationCostsTheCallsReads(t *testing.T) {
	var calls atomic.Int64
	p := newTestProxy(t, wrapperBackend(t, &calls).URL)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	ask := func(q string, instant bool) (*httptest.ResponseRecorder, int64) {
		params := url.Values{"query": {q}, "time": {"1704067200"}, "start": {"1704063600"}, "end": {"1704067200"}, "step": {"60"}}
		path := "/loki/api/v1/query_range?"
		if instant {
			path = "/loki/api/v1/query?"
		}
		req := httptest.NewRequest(http.MethodGet, path+params.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		rec := httptest.NewRecorder()
		before := calls.Load()
		mux.ServeHTTP(rec, req)
		return rec, calls.Load() - before
	}
	const call = `label_replace(sum by (app) (count_over_time({app="a"}[1m])), "n", "x", "", "")`
	const q = `count by (n) (` + call + `)`
	for _, instant := range []bool{true, false} {
		_, callCold := ask(call, instant)
		_, callRepeat := ask(call, instant)
		first, cold := ask(q, instant)
		if first.Code != http.StatusOK {
			t.Fatalf("instant=%v: HTTP %d: %s", instant, first.Code, first.Body)
		}
		again, repeat := ask(q, instant)
		if again.Code != http.StatusOK || resultOf(t, again.Body.Bytes()) != resultOf(t, first.Body.Bytes()) {
			t.Fatalf("instant=%v: the repeat answers HTTP %d %s, want %s", instant, again.Code, again.Body, first.Body)
		}
		if cold > callCold {
			t.Errorf("instant=%v: the aggregation sent %d VictoriaLogs requests cold, the call alone %d", instant, cold, callCold)
		}
		if repeat > callRepeat || !instant && repeat != 0 {
			t.Errorf("instant=%v: the repeat sent %d VictoriaLogs requests, the call's repeat %d", instant, repeat, callRepeat)
		}
	}
}

// A constant the handlers route is answered from the tree as the binary evaluator answers a constant operand, with no
// VictoriaLogs request: a number and vector(n) on query_range, and vector(n) under label_replace calls on either
// endpoint; main sent each as a log query (a streams answer, or Loki's 400 for an instant log query).
//
// conformance: semantics/label-replace-aggregation-over-transform, semantics/label-replace-around-vector
func TestConstantsAreAnsweredFromTheTree(t *testing.T) {
	var calls atomic.Int64
	p := newTestProxy(t, wrapperBackend(t, &calls).URL)
	for _, tc := range []struct {
		query   string
		instant bool
		labels  string
		value   string
	}{
		{`1`, false, `{}`, "1"},
		{`vector(2)`, false, `{}`, "2"},
		{`label_replace(vector(1), "n", "x", "", "")`, false, `{"n":"x"}`, "1"},
		{`label_replace(vector(1), "n", "x", "", "")`, true, `{"n":"x"}`, "1"},
	} {
		rec := askWrapper(p, tc.query, tc.instant)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s instant=%v: HTTP %d: %s", tc.query, tc.instant, rec.Code, rec.Body)
		}
		var resp struct {
			Data struct {
				ResultType string `json:"resultType"`
				Result     []struct {
					Metric map[string]string `json:"metric"`
					Value  []any             `json:"value"`
					Values [][]any           `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		want := "matrix"
		if tc.instant {
			want = "vector"
		}
		if resp.Data.ResultType != want || len(resp.Data.Result) != 1 || canonicalLabelKey(resp.Data.Result[0].Metric) != tc.labels {
			t.Fatalf("%s instant=%v: %s, want one %s series %s", tc.query, tc.instant, rec.Body, want, tc.labels)
		}
		points := resp.Data.Result[0].Values
		if tc.instant {
			points = [][]any{resp.Data.Result[0].Value}
		} else if len(points) != 61 {
			t.Errorf("%s: %d points, want one per step (61)", tc.query, len(points))
		}
		for _, pt := range points {
			if pt[1] != tc.value {
				t.Errorf("%s instant=%v: point %v, want %s", tc.query, tc.instant, pt, tc.value)
				break
			}
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("constants sent %d VictoriaLogs requests, want 0", n)
	}
}

// The tree decides whether a query is a log query: a metric expression whose translation is no stats query is never
// answered as a log query (Loki's 400 for an instant log query, or a streams answer), and a log query keeps Loki's 400
// on the instant endpoint.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestUnservedMetricAnswerReadsTheResolver(t *testing.T) {
	for _, tc := range []struct {
		query     string
		instant   bool
		wantNil   bool
		wantState int
	}{
		{`sum(count_over_time({a="b"}[1m]))`, true, false, http.StatusInternalServerError},
		{`sum(count_over_time({a="b"}[1m]))`, false, false, http.StatusInternalServerError},
		{`label_replace(rate({a="b"}[1m]), "c", "x", "", "")`, false, false, http.StatusInternalServerError},
		{`{a="b"} |= "x"`, true, false, http.StatusBadRequest},
		{`{a="b"} |= "x"`, false, true, 0},
	} {
		plan := resolvedPlan(tc.query)
		if plan == nil {
			t.Fatalf("%s: no plan", tc.query)
		}
		got := unservedMetricAnswer(plan, tc.instant)
		if tc.wantNil {
			if got != nil {
				t.Errorf("%s instant=%v: %v, want none (a log query)", tc.query, tc.instant, got)
			}
			continue
		}
		if got == nil || got.Status() != tc.wantState {
			t.Errorf("%s instant=%v: %v, want status %d", tc.query, tc.instant, got, tc.wantState)
		}
	}
	if got := unservedMetricAnswer(nil, true); got == nil || got.Status() != http.StatusBadRequest {
		t.Errorf("an unparsed query on the instant endpoint: %v, want Loki's 400", got)
	}
}

// No metric query of the plan corpus, nor its aggregation over a label_replace call, is answered as a log query: not
// with Loki's 400 for an instant log query, not with a streams answer on query_range. Before the fix, every sum, avg,
// min, max or count over a label_replace call was.
//
// conformance: semantics/label-replace-aggregation-over-transform, semantics/sort-over-keep-read-as-log-query
func TestMetricQueriesAreNeverAnsweredAsLogQueries(t *testing.T) {
	qs, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	p := newTestProxy(t, wrapperBackend(t, nil).URL)
	metrics, wrapped := 0, 0
	for _, q := range qs {
		q = routeHandlerText(q)
		expr, err := logqlpkg.Parse(q)
		if err != nil || !exprProducesSamples(expr) {
			continue
		}
		queries := []string{q}
		if _, ok := expr.(*logqlpkg.LiteralExpr); !ok {
			queries = append(queries, `count by (lvp_n) (label_replace(`+q+`, "lvp_n", "x", "", ""))`)
		}
		for i, query := range queries {
			if i > 0 {
				wrapped++
			} else {
				metrics++
			}
			for _, instant := range []bool{true, false} {
				rec := askWrapper(p, query, instant)
				body := rec.Body.String()
				if rec.Code == http.StatusBadRequest && strings.Contains(body, "log queries are not supported as an instant query type") {
					t.Errorf("instant: a metric query answers Loki's 400 for a log query: %.300s", query)
				}
				if rec.Code == http.StatusOK && strings.Contains(body, `"resultType":"streams"`) {
					t.Errorf("query_range: a metric query answers a streams answer: %.300s", query)
				}
			}
		}
	}
	if metrics < 100 || wrapped < 100 {
		t.Fatalf("checked %d corpus metric queries and %d wrapped ones: the corpus no longer holds them", metrics, wrapped)
	}
	t.Logf("%d corpus metric queries and %d wrapped in an aggregation over a label_replace call, none answered as a log query", metrics, wrapped)
}

// BenchmarkLabelReplaceAggregationChain times the tree check every query and query_range request whose translation is a
// stats query makes after the binary aggregation check: a grouped rate (no label_replace under it, the common miss), a
// label_replace at the root (a miss) and an aggregation over a label_replace call (the match).
func BenchmarkLabelReplaceAggregationChain(b *testing.B) {
	for _, tc := range []struct{ name, query string }{
		{"miss-grouped-rate", `sum by (level) (rate({app="a"} |= "error" [5m]))`},
		{"miss-root-label-replace", `label_replace(sum by (x) (rate({app="a"}[5m])), "p", "x-$1", "x", "(.*)")`},
		{"match", `count by (n) (label_replace(sum by (q) (count_over_time({app="a"} | json q="query" [1h])), "n", "x", "", ""))`},
	} {
		expr, err := logqlpkg.Parse(tc.query)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _, _ = labelReplaceAggregationChain(expr)
			}
		})
	}
}

// Nested aggregations over label_replace calls recurse through the query handlers one evaluation per level, bounded by
// -binary-metric-max-depth (the binary evaluation's resolver bound): 64 levels answer with the one VictoriaLogs read of
// the innermost call, and a nesting past the bound answers Loki's limit error before any VictoriaLogs request.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestLabelReplaceAggregationNestingIsBounded(t *testing.T) {
	nest := func(levels int) string {
		q := `count_over_time({app="a"}[1m])`
		for i := 0; i < levels; i++ {
			q = `sum by (n) (label_replace(` + q + `, "n", "x", "", ""))`
		}
		return q
	}
	var calls atomic.Int64
	p := newTestProxy(t, wrapperBackend(t, &calls).URL)
	rec := askWrapper(p, nest(64), true)
	if rec.Code != http.StatusOK || calls.Load() != 1 {
		t.Fatalf("64 levels: HTTP %d with %d VictoriaLogs requests, want 200 with 1: %.200s", rec.Code, calls.Load(), rec.Body)
	}
	if got := instantSamples(t, rec.Body.Bytes()); got[`{"n":"x"}`] != "12" {
		t.Errorf("64 levels: %v, want n=x 12", got)
	}
	calls.Store(0)
	for _, instant := range []bool{true, false} {
		rec := askWrapper(p, nest(200), instant)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "limit reached while evaluating the query") {
			t.Errorf("200 levels instant=%v: HTTP %d %.200q, want Loki's limit error", instant, rec.Code, rec.Body)
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("a nesting past the bound sent %d VictoriaLogs requests, want 0", n)
	}
}

// Loki's error for an answer class depends on the endpoint only for a log query: its 400 on the instant endpoint.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestAnswerError(t *testing.T) {
	if err := answerError(queryplan.AnswerLogQuery, true); err == nil || err.Status() != http.StatusBadRequest {
		t.Errorf("an instant log query: %v, want Loki's 400", err)
	}
	for _, c := range []struct {
		a       queryplan.Answer
		instant bool
	}{{queryplan.AnswerLogQuery, false}, {queryplan.AnswerData, true}, {queryplan.AnswerData, false}} {
		if err := answerError(c.a, c.instant); err != nil {
			t.Errorf("answer %d instant=%v: %v, want data", c.a, c.instant, err)
		}
	}
}
