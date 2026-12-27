package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A nest of evaluated levels is served level by level: the deepest level the evaluated route takes is the ranking's
// own request, with its caches (an exact repeat asks VictoriaLogs nothing and answers the same bytes, a window moved
// back a minute answers what a proxy without the extent cache answers), and the stddev above it is the population
// standard deviation of the ranked values at each step, computed here apart from the proxy. With the lowering off the
// route does not serve the query.
//
// conformance: semantics/stddev-stdvar-nested-or-binary, quality/query-range-extent-cache
func TestNestedEvaluatedRouteKeepsTheLevelCaches(t *testing.T) {
	end := time.Unix(rankedTopKEnd, 0).UTC()
	lines := rankedTopKLines(7, end, 3*time.Hour)
	step := 15 * time.Second
	ranking := `topk(3, ` + fmt.Sprintf(rankedTopKInner, "5m") + `)`
	query := `stddev(` + ranking + `)`
	on := newRankedTopKStack(t, lines, true, nil)
	off := newRankedTopKStack(t, lines, false, nil)
	start := end.Add(-time.Hour)
	code, cold := on.ask(t, query, start, end, step, nil)
	if code != http.StatusOK {
		t.Fatalf("cold: HTTP %d %s", code, cold)
	}
	b, g, r := on.vlCalls()
	code, repeat := on.ask(t, query, start, end, step, nil)
	if b2, g2, r2 := on.vlCalls(); code != http.StatusOK || b2+g2+r2 != b+g+r || string(repeat) != string(cold) {
		t.Fatalf("exact repeat: HTTP %d, %d more VictoriaLogs calls, same answer %v", code, b2+g2+r2-b-g-r, string(repeat) == string(cold))
	}
	// The level asked alone after the nest, and the nest after the level asked alone on a proxy of its own, read the
	// cached level: no VictoriaLogs call.
	if code, _ := on.ask(t, ranking, start, end, step, nil); code != http.StatusOK {
		t.Fatalf("the ranking alone: HTTP %d", code)
	}
	if b2, g2, r2 := on.vlCalls(); b2+g2+r2 != b+g+r {
		t.Fatalf("the ranking alone after the nest: %d more VictoriaLogs calls", b2+g2+r2-b-g-r)
	}
	levelFirst := newRankedTopKStack(t, lines, true, nil)
	if code, _ := levelFirst.ask(t, ranking, start, end, step, nil); code != http.StatusOK {
		t.Fatalf("the ranking alone: HTTP %d", code)
	}
	b3, g3, r3 := levelFirst.vlCalls()
	if code, body := levelFirst.ask(t, query, start, end, step, nil); code != http.StatusOK || string(body) != string(cold) {
		t.Fatalf("the nest after the ranking: HTTP %d, same answer %v", code, string(body) == string(cold))
	}
	if b4, g4, r4 := levelFirst.vlCalls(); b4+g4+r4 != b3+g3+r3 {
		t.Fatalf("the nest after the ranking alone: %d more VictoriaLogs calls", b4+g4+r4-b3-g3-r3)
	}
	_, ranked := off.ask(t, ranking, start, end, step, nil)
	got, want := stepValues(t, cold), stddevPerStep(t, ranked)
	if len(got) != len(want) || len(got) == 0 {
		t.Fatalf("%d steps, the ranking has %d: %s", len(got), len(want), cold)
	}
	for ts, w := range want {
		if g, ok := got[ts]; !ok || math.Abs(g-w) > 1e-9*math.Max(1, math.Abs(w)) {
			t.Fatalf("at %v: %v, the stddev of the ranked values is %v", ts, g, w)
		}
	}
	moved := func(s *rankedTopKStack) []byte {
		code, body := s.ask(t, query, start.Add(-time.Minute), end.Add(-time.Minute), step, nil)
		if code != http.StatusOK {
			t.Fatalf("moved: HTTP %d %s", code, body)
		}
		return body
	}
	if a, b := moved(on), moved(off); !sameAnswer(t, a, b) {
		t.Fatalf("moved window, cached and uncached differ:\n%s\n%s", a, b)
	}
	rollback := newRankedTopKStack(t, lines, true, func(c *Config) { c.DisableQueryPlanLowering = true })
	if _, served := nestedEvaluationOf(query); !served {
		t.Fatalf("%s: not a nest", query)
	}
	rec := httptest.NewRecorder()
	if _, served := rollback.p.serveNestedEvaluated(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil), query, false); served {
		t.Fatalf("served with the lowering off")
	}
}

// stepValues reads a matrix answer of one series with no labels, or none: its value at each step.
func stepValues(t *testing.T, body []byte) map[float64]float64 {
	t.Helper()
	var doc struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][2]any          `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	if len(doc.Data.Result) > 1 || len(doc.Data.Result) == 1 && len(doc.Data.Result[0].Metric) > 0 {
		t.Fatalf("not one series with no labels: %s", body)
	}
	out := map[float64]float64{}
	for _, s := range doc.Data.Result {
		for _, p := range s.Values {
			v, err := strconv.ParseFloat(p[1].(string), 64)
			if err != nil {
				t.Fatal(err)
			}
			out[p[0].(float64)] = v
		}
	}
	return out
}

// stddevPerStep is the population standard deviation of the values of every series of a matrix answer at each step,
// computed in two passes (the proxy uses Welford's update).
func stddevPerStep(t *testing.T, body []byte) map[float64]float64 {
	t.Helper()
	var doc struct {
		Data struct {
			Result []struct {
				Values [][2]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	at := map[float64][]float64{}
	for _, s := range doc.Data.Result {
		for _, p := range s.Values {
			v, err := strconv.ParseFloat(p[1].(string), 64)
			if err != nil {
				t.Fatal(err)
			}
			at[p[0].(float64)] = append(at[p[0].(float64)], v)
		}
	}
	out := map[float64]float64{}
	for ts, vs := range at {
		mean := 0.0
		for _, v := range vs {
			mean += v
		}
		mean /= float64(len(vs))
		sq := 0.0
		for _, v := range vs {
			sq += (v - mean) * (v - mean)
		}
		out[ts] = math.Sqrt(sq / float64(len(vs)))
	}
	return out
}

// A nest whose deepest level fails answers that level's failure: the same status and body as the level asked alone,
// for both endpoints.
//
// conformance: semantics/stddev-stdvar-nested-or-binary
func TestNestedEvaluatedRouteAnswersTheLevelsFailure(t *testing.T) {
	var calls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "storage is down", http.StatusInternalServerError)
	}))
	defer backend.Close()
	const deepest = `stddev by (app) (count_over_time({env="production"}[5m]))`
	for _, endpoint := range []string{"query", "query_range"} {
		for _, nest := range []string{`sum(` + deepest + `)`, `topk(2, ` + deepest + `)`, `label_replace(` + deepest + `, "a", "$1", "app", "(.*)")`} {
			alone := nestedAsk(t, newTestProxy(t, backend.URL), endpoint, deepest)
			got := nestedAsk(t, newTestProxy(t, backend.URL), endpoint, nest)
			if alone.Code == http.StatusOK || got.Code != alone.Code || got.Body.String() != alone.Body.String() ||
				got.Header().Get("Content-Type") != alone.Header().Get("Content-Type") {
				t.Errorf("%s %s: HTTP %d %q (%s), the level alone HTTP %d %q (%s)", endpoint, nest, got.Code, got.Body.String(),
					got.Header().Get("Content-Type"), alone.Code, alone.Body.String(), alone.Header().Get("Content-Type"))
			}
		}
	}
	if calls.Load() == 0 {
		t.Fatal("no VictoriaLogs call")
	}
}

func nestedAsk(t testing.TB, p *Proxy, endpoint, q string) *httptest.ResponseRecorder {
	t.Helper()
	v := url.Values{"query": {q}, "start": {"1704067200"}, "end": {"1704067260"}, "step": {"60"}, "time": {"1704067260"}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/"+endpoint+"?"+v.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	if endpoint == "query" {
		p.handleQuery(rec, req)
	} else {
		p.handleQueryRange(rec, req)
	}
	return rec
}

// The nest's answers live under a response key of their own with the lowering on, also under a binary operation
// (each operand is a request of its own, and the whole answer is cached too), and every other key stays: a query with
// no stddev or stdvar and a stddev the evaluated route takes whole keep the keys they had.
//
// conformance: semantics/stddev-stdvar-nested-or-binary, cache-response-key-versions
func TestNestedEvaluatedResponseKeyVersion(t *testing.T) {
	const x = `count_over_time({env="production"}[5m])`
	for _, tc := range []struct {
		q    string
		want bool
	}{
		{`sum(stddev by (app) (` + x + `))`, true},
		{`stddev(topk(3, ` + x + `))`, true},
		{`label_replace(stdvar by (app) (` + x + `), "a", "$1", "app", "(.*)")`, true},
		{`stddev by (app) (` + x + `)`, false},
		{`sum(stddev by (app) (` + x + `)) / 2`, true},
		{`stddev by (app) (` + x + `) / 2`, false},
		{`topk(2, sum by (app) (` + x + `))`, false},
		{`sum(` + x + `)`, false},
	} {
		r := fenceShapeRequest(tc.q)
		on := responseKeyFencesForMode(r, tc.q, responseKeyCompatQueryRange, true)
		off := responseKeyFencesForMode(r, tc.q, responseKeyCompatQueryRange, false)
		if got := strings.Contains(on, nestedEvaluatedResponseVersion); got != tc.want || strings.Contains(off, nestedEvaluatedResponseVersion) {
			t.Errorf("%s: lowering on %q, off %q; want the fence %v with the lowering on only", tc.q, on, off, tc.want)
		}
		if !tc.want && on != off {
			t.Errorf("%s: the keys differ with the lowering on and off: %q, %q", tc.q, on, off)
		}
	}
}

// BenchmarkNestedEvaluatedRoute measures a nest served end to end against its deepest level asked alone, over a
// VictoriaLogs stand-in that answers at once: the proxy work the nest adds (the nested request, the decode and fold of
// the levels above). Each run asks a new instant, so the response cache answers none.
func BenchmarkNestedEvaluatedRoute(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var series []string
		for i := 0; i < 20; i++ {
			series = append(series, fmt.Sprintf(`{"metric":{"app":"app-%d","pod":"p%d"},"value":[1704067260,"%d"]}`, i%5, i, 3+i*7%11))
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[` + strings.Join(series, ",") + `]}}`))
	}))
	defer backend.Close()
	const deepest = `stddev by (app) (count_over_time({env="production"}[5m]))`
	for _, tc := range []struct{ name, q string }{
		{"deepest_alone", deepest},
		{"sum_over_it", `sum(` + deepest + `)`},
		{"topk_over_it", `topk(2, ` + deepest + `)`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := cache.New(time.Minute, 100000)
			defer c.Close()
			p, err := New(Config{BackendURL: backend.URL, Cache: c, LogLevel: "error"})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				v := url.Values{"query": {tc.q}, "time": {strconv.Itoa(1704067260 + i)}}
				req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+v.Encode(), nil)
				req.Header.Set("X-Scope-OrgID", "0")
				rec := httptest.NewRecorder()
				p.handleQuery(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("HTTP %d %s", rec.Code, rec.Body.String())
				}
			}
		})
	}
}

// A nest asked on one replica is answered on the others from the fleet, at peer replication factors 1 and 2: the same
// data with no further VictoriaLogs call, and another tenant's same query reads VictoriaLogs for its own answer.
//
// conformance: semantics/stddev-stdvar-nested-or-binary, peer-cache-fleet-single-flight, peer-cache-replication
func TestFleetNestedEvaluatedAnswerIsShared(t *testing.T) {
	q := url.Values{"query": {`sum(stddev by (app) (count_over_time({app="api"}[5m])))`}, "time": {"1700000000"}}
	target := "/loki/api/v1/query?" + q.Encode()
	for _, rf := range []int{1, 2} {
		t.Run(fmt.Sprintf("rf%d", rf), func(t *testing.T) {
			old := fleetPeersReplicationFactor
			fleetPeersReplicationFactor = rf
			t.Cleanup(func() { fleetPeersReplicationFactor = old })
			fp := newFleetPeers(t, 3, nil)
			first := fp.get(t, 0, target, "team-a")
			if first.code != http.StatusOK || !strings.Contains(first.body, `"result":[{"metric":{}`) {
				t.Fatalf("replica 0: HTTP %d %s", first.code, first.body)
			}
			calls := fp.vl.total.Load()
			for _, i := range []int{1, 2, 0} {
				a := fp.get(t, i, target, "team-a")
				if a.code != http.StatusOK || answerData(httptestRecorder(a)) != answerData(httptestRecorder(first)) {
					t.Fatalf("replica %d: HTTP %d %s, replica 0 %s", i, a.code, a.body, first.body)
				}
			}
			if got := fp.vl.total.Load(); got != calls {
				t.Fatalf("%d more VictoriaLogs calls for the nest asked again across the fleet", got-calls)
			}
			other := fp.get(t, 1, target, "team-b")
			if other.code != http.StatusOK || fp.vl.total.Load() == calls {
				t.Fatalf("team-b: HTTP %d, VictoriaLogs calls %d (team-a's %d): another tenant read the cached answer", other.code, fp.vl.total.Load(), calls)
			}
		})
	}
}

// The values a ranking hands to a fold are folded in rank order at each step, whatever order the matrix holds its
// series in: per group, at the steps where a series is ranked. Series, times and the set of values at a step stay, and
// a fold whose result no order changes, a level over no ranking and an instant answer are returned as they are.
//
// conformance: semantics/stddev-stdvar-nested-or-binary
func TestInRankOrder(t *testing.T) {
	body := []byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"app":"a","pod":"1"},"values":[[60,"0.1"],[120,"0.7"]]},` +
		`{"metric":{"app":"a","pod":"2"},"values":[[60,"0.3"]]},` +
		`{"metric":{"app":"a","pod":"3"},"values":[[60,"0.2"],[120,"0.9"]]},` +
		`{"metric":{"app":"b","pod":"4"},"values":[[60,"0.9"],[120,"0.1"]]}]}}`)
	fold := func(op logqlpkg.VectorOp, by ...string) *logqlpkg.VectorAggregation {
		agg := &logqlpkg.VectorAggregation{Op: op}
		if len(by) > 0 {
			agg.Grouping = &logqlpkg.Grouping{Labels: by}
		}
		return agg
	}
	values := func(body []byte) string {
		var resp struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Values [][2]any          `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, s := range resp.Data.Result {
			out = append(out, fmt.Sprint(s.Metric["pod"], s.Values))
		}
		return strings.Join(out, " ")
	}
	for _, tc := range []struct {
		name  string
		agg   *logqlpkg.VectorAggregation
		below logqlpkg.VectorOp
		want  string
	}{
		{"highest first by group", fold(logqlpkg.VectorStddev, "app"), logqlpkg.VectorTopK, "1[[60 0.3] [120 0.9]] 2[[60 0.2]] 3[[60 0.1] [120 0.7]] 4[[60 0.9] [120 0.1]]"},
		{"highest first over all", fold(logqlpkg.VectorSum), logqlpkg.VectorSortDesc, "1[[60 0.9] [120 0.9]] 2[[60 0.3]] 3[[60 0.2] [120 0.7]] 4[[60 0.1] [120 0.1]]"},
		{"lowest first over all", fold(logqlpkg.VectorStdvar), logqlpkg.VectorBottomK, "1[[60 0.1] [120 0.1]] 2[[60 0.2]] 3[[60 0.3] [120 0.7]] 4[[60 0.9] [120 0.9]]"},
		{"lowest first by group", fold(logqlpkg.VectorAvg, "app"), logqlpkg.VectorSort, "1[[60 0.1] [120 0.7]] 2[[60 0.2]] 3[[60 0.3] [120 0.9]] 4[[60 0.9] [120 0.1]]"},
	} {
		if got := values(inRankOrder(bytes.Clone(body), tc.agg, tc.below)); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}
	for name, got := range map[string][]byte{
		"max":                inRankOrder(bytes.Clone(body), fold(logqlpkg.VectorMax), logqlpkg.VectorTopK),
		"over a sum":         inRankOrder(bytes.Clone(body), fold(logqlpkg.VectorStddev), logqlpkg.VectorSum),
		"over a range level": inRankOrder(bytes.Clone(body), fold(logqlpkg.VectorStddev), ""),
	} {
		if !bytes.Equal(got, body) {
			t.Errorf("%s: changed to %s", name, got)
		}
	}
}
