package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// conformance: semantics/sum-vector-literal, semantics/label-replace-around-vector, loki_api_v1_query_range, loki_api_v1_query
func TestConstantSeriesAnswers(t *testing.T) {
	var calls atomic.Int32
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(502) }))
	defer vl.Close()
	const add = `label_replace(vector(2.5), "zone", "east", "src", "(.*)")`
	for _, cache := range []bool{false, true} {
		p := newAlignTestProxy(t, vl.URL, true, cache, nil)
		mux := alignRouteMux(p)
		for _, tc := range []struct{ q, value, zone string }{
			{add, "2.5", "east"},
			{`label_replace(` + add + `, "zone", "$1-west", "zone", "(.*)")`, "2.5", "east-west"},
			{`sum by (zone) (` + add + `)`, "2.5", "east"},
			{`avg without (zone) (` + add + `)`, "2.5", ""},
			{"stdvar(vector(2.5))", "0", ""},
			{"count(vector(2.5))", "1", ""},
			{"sort(vector(2))", "2", ""},
			{"topk(1,vector(2))", "2", ""},
			{"max(vector(2)+1)", "3", ""},
			{"min(4-vector(3))", "1", ""},
			{"avg(vector(3)*2)", "6", ""},
			{"sum(vector(1))", "1", ""},
			{"sum(vector(2.5))", "2.5", ""},
		} {
			for _, endpoint := range []string{"query", "query_range"} {
				args := url.Values{"query": {tc.q}}
				typ := "vector"
				if endpoint == "query_range" {
					typ = "matrix"
					args.Set("start", "1700000000")
					args.Set("end", "1700000002")
					args.Set("step", "1")
				} else {
					args.Set("time", "1700000000")
				}
				for range 2 {
					w := httptest.NewRecorder()
					mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/"+endpoint+"?"+args.Encode(), nil))
					var body struct {
						Data struct {
							ResultType string
							Stats      map[string]any
							Result     []struct {
								Metric map[string]string
								Value  []any
								Values [][]any
							}
						}
					}
					if w.Code != 200 || w.Header().Get("Content-Type") != lokiJSONUTF8 || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Data.ResultType != typ || len(body.Data.Result) != 1 || len(body.Data.Stats) == 0 {
						t.Fatalf("%s %s: HTTP %d %q %.240s", endpoint, tc.q, w.Code, w.Header().Get("Content-Type"), w.Body.String())
					}
					got := body.Data.Result[0]
					labels := map[string]string{}
					if tc.zone != "" {
						labels["zone"] = tc.zone
					}
					want := [][]any{{1700000000.0, tc.value}}
					if typ == "matrix" {
						want = append(want, []any{1700000001.0, tc.value}, []any{1700000002.0, tc.value})
					} else {
						got.Values = [][]any{got.Value}
					}
					if !reflect.DeepEqual(got.Metric, labels) || !reflect.DeepEqual(got.Values, want) {
						t.Fatalf("%s %s: got %+v, want %v %v", endpoint, tc.q, got, labels, want)
					}
				}
			}
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("%d backend reads", n)
	}
}

// conformance: semantics/label-replace-around-vector, loki_api_v1_query_range, loki_api_v1_query
func TestConstantSeriesCache(t *testing.T) {
	p := newAlignTestProxy(t, "http://127.0.0.1:1", true, true, nil)
	for _, endpoint := range []string{"query", "query_range"} {
		for _, q := range []string{"1.25", "sum(vector(3))", `label_replace(vector(1),"a","x","b",".*")`} {
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/"+endpoint+"?query="+url.QueryEscape(q), nil)
			if _, ok := p.compatCacheKey(endpoint, r); ok {
				t.Errorf("%s %s: implicit time cached", endpoint, q)
			}
			for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
				if got := strings.Contains(responseKeyFences(r, q, site), "constantSeries1"); got != (site != responseKeyInnerQueryRange) {
					t.Errorf("%s site %v versioned=%v", q, site, got)
				}
			}
		}
	}
}

// conformance: semantics/vector-aggregation-over-scalar-rejected, loki_api_v1_query, loki_api_v1_query_range
func TestConstantSeriesLiteralFailure(t *testing.T) {
	addr := newLokiErrorReplayProxy(t)
	const want = "unexpected expr type (*syntax.LiteralExpr) for Evaluator type (*logql.DefaultEvaluator) "
	for _, q := range []string{"max(1+1)", "min(1)", "stddev(3)", `label_replace(1,"a","foo","b",".*")`} {
		for _, endpoint := range []string{"query", "query_range"} {
			got := getRefusalAnswer(t, addr, endpoint, refusalParams(endpoint, q))
			if got.status != 500 || got.body != want || got.contentType != "text/plain; charset=utf-8" || got.nosniff != "nosniff" {
				t.Fatalf("%s %q: %+v", endpoint, q, got)
			}
			assertNoInternalWording(t, got.body)
		}
	}
}

func TestConstantSeriesBoundedExpansion(t *testing.T) {
	const src = "ęast"
	re := regexp.MustCompile("(?P<label>.*)")
	idx := re.FindStringSubmatchIndex(src)
	for _, template := range []string{"$0$0", "$%", "$$1", "$missing$1", "$$$0", "$$$", "$${label}", "$1$$$1", "a$1b", "${label}-$0", "${label$$}", "$", ""} {
		want := string(re.ExpandString(nil, template, src, idx))
		for budget := 0; budget <= len(want)+1; budget++ {
			got, ok := expandLabel(re, template, src, idx, budget)
			if ok != (len(want) <= budget) || (ok && string(got) != want) {
				t.Fatalf("template %q budget %d: %q, %t want %q", template, budget, got, ok, want)
			}
		}
	}
	base := &queryplan.LabelReplace{In: &queryplan.VectorLit{V: 1}, Dst: "a", Src: "b", Replacement: src, Regex: ".*"}
	repeated := &queryplan.LabelReplace{In: base, Dst: "a", Src: "a", Replacement: strings.Repeat("$1", 1024), Regex: "(.*)"}
	fold := singletonFold{remaining: 64}
	if _, _, ok := fold.series(repeated); ok || !fold.exceeded {
		t.Fatal("unbounded intermediate expansion")
	}
}

// conformance: semantics/label-replace-around-vector, loki_api_v1_query_range
func TestConstantSeriesGridEncoding(t *testing.T) {
	labels := map[string]string{"app": "雪<&", "zone": "east"}
	for _, tc := range []struct {
		start, step int64
		count       int
		v           float64
	}{
		{-1000001, 333333, 12, math.Copysign(0, -1)},
		{1700000000000000000, 1000000000, 2001, 2.5},
		{1700000000123456789, 1000100, 4, math.SmallestNonzeroFloat64},
		{0, 1000000, 1, math.Inf(1)},
		{0, 1000000, 2, math.NaN()},
	} {
		points := make([]metricPoint, tc.count)
		for i := range points {
			points[i] = metricPoint{ts: lokiSampleSeconds(tc.start + int64(i)*tc.step), v: tc.v}
		}
		series := map[string]*binaryMatchedSeries{"{}": {labels: labels, points: points}}
		grid := constantMatrix{start: tc.start, step: tc.step, count: tc.count, value: strconv.FormatFloat(tc.v, 'f', -1, 64)}
		single := map[string]*binaryMatchedSeries{"{}": {labels: labels}}
		for _, bounds := range [][2]int{{1 << 20, 1 << 20}, {110, 150}, {150, 110}, {119, 119}, {1, 1}} {
			ref, ctx := binaryEvaluationContext(t.Context()), binaryEvaluationContext(t.Context())
			binaryOutputBudget(ref).bytes = bounds[1]
			binaryOutputBudget(ctx).bytes = bounds[1]
			want, wantErr := encodeBinarySeriesBody(ref, series, "matrix", bounds[0], nil, nil)
			got, err := encodeBinarySeriesBody(ctx, single, "matrix", bounds[0], nil, &grid)
			if !bytes.Equal(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) || binaryOutputBudget(ctx).bytes != binaryOutputBudget(ref).bytes {
				t.Fatalf("grid %+v, bounds %v: got %d bytes, %v, want %d bytes, %v", grid, bounds, len(got), err, len(want), wantErr)
			}
		}
	}
}

// conformance: query-complexity-limits, semantics/sum-vector-literal
func TestConstantSeriesPlanningBudget(t *testing.T) {
	rig := newComplexityRig(t, ExecutionLimitsConfig{MaxQueryPlanTime: time.Second}, nil)
	for _, query := range []string{"1", "sum(vector(1))", `label_replace(vector(1),"zone","east","src","(.*)")`} {
		if resolvedPlan(query) == nil {
			t.Fatalf("no plan for %s", query)
		}
		for _, endpoint := range []string{"query", "query_range"} {
			ctx, rt := requestContext()
			rt.plan = &planBudget{validateDur: 2 * time.Second}
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/loki/api/v1/"+endpoint+"?query="+url.QueryEscape(query), nil)
			rec := httptest.NewRecorder()
			if !rig.p.answerEmptyResult(rec, req, endpoint, query, time.Now()) || rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "query planning took longer than the limit") {
				t.Fatalf("%s %s: %d %q", endpoint, query, rec.Code, rec.Body.String())
			}
			if rt.planChecked {
				t.Fatal("local evaluation consumed the backend check")
			}
		}
	}
}
