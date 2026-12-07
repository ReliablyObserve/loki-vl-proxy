package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// BenchmarkConstantQuery is one constant query through the handlers, as an instant query and as a range query of
// 121 steps (the proxy's default step alignment), with a VictoriaLogs stand-in that answers nothing. Each request has
// another evaluation time, so no answer is read from a cache.
func BenchmarkConstantQuery(b *testing.B) {
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer vl.Close()
	p, err := New(Config{BackendURL: vl.URL, Cache: cache.New(time.Minute, 100), LogLevel: "error", AlignQueriesWithStep: true})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	for _, q := range []string{`1 + 2`, `vector(1)`, `vector(1) + vector(2) * 3`, `vector(1) > bool 0`} {
		for _, kind := range []string{"instant", "range"} {
			b.Run(kind+"/"+q, func(b *testing.B) {
				b.ReportAllocs()
				targets := make([]string, 4096)
				for i := range targets {
					at := 1700000000 + int64(i)*30
					path, form := "/loki/api/v1/query", url.Values{"query": {q}, "time": {strconv.FormatInt(at, 10)}}
					if kind == "range" {
						path, form = "/loki/api/v1/query_range", url.Values{"query": {q}, "start": {strconv.FormatInt(at, 10)}, "end": {strconv.FormatInt(at+3600, 10)}, "step": {"30"}}
					}
					targets[i] = path + "?" + form.Encode()
				}
				i := 0
				for b.Loop() {
					target := targets[i%len(targets)]
					i++
					req := httptest.NewRequest(http.MethodGet, target, nil)
					req.Header.Set("X-Scope-OrgID", "0")
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						b.Fatalf("%s: %d %s", target, rec.Code, rec.Body.String())
					}
				}
			})
		}
	}
}

// BenchmarkConstantQueryGate is what serveConstantQuery adds to a query that is not constant: the text gate for a query
// with a stream selector, and the memoised plan's root for one that names label_replace.
func BenchmarkConstantQueryGate(b *testing.B) {
	for _, q := range []string{`sum by (app) (rate({app="a"}[5m]))`, `label_replace(rate({app="a"}[5m]), "d", "$1", "app", "(.*)")`} {
		_ = resolvedPlan(q)
		b.Run(q, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if constantPlanOp(q) != nil {
					b.Fatal("a constant query")
				}
			}
		})
	}
}

// FuzzConstantQuery holds the evaluation of any constant query: what the plan takes as one is evaluated, and the
// answer on query and query_range is JSON of one result type with at most one series.
//
// conformance: semantics/constant-query-from-plan
func FuzzConstantQuery(f *testing.F) {
	for _, q := range append(append([]string(nil), constantQueryEdges...), `1`, `vector(1) or vector(2)`, `label_replace(vector(1), "a", "$1", "b", "(.*)")`) {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		op := constantPlanOp(q)
		if op == nil {
			return
		}
		value, ok := evalConstant(op)
		if !ok {
			// A label_replace regexp that does not compile is left to the request's own path, which answers Loki's
			// 400; anything else is an operator the evaluator does not know.
			if lm, isMap := op.(physical.LabelMap); isMap && slices.ContainsFunc(lm.Replace, func(s physical.LabelReplace) bool {
				_, err := regexp.Compile("^(?:" + s.Regex + ")$")
				return err != nil
			}) {
				return
			}
			t.Fatalf("%q: a constant plan the handlers cannot evaluate: %#v", q, op)
		}
		for _, target := range []string{"/loki/api/v1/query?time=1700000100", "/loki/api/v1/query_range?start=1700000000&end=1700000100&step=30"} {
			r := httptest.NewRequest(http.MethodGet, target, nil)
			body, err := constantResponse(r, value, strings.Contains(target, "time="))
			if err != nil {
				t.Fatalf("%q %s: %v", q, target, err)
			}
			var resp struct {
				Data struct {
					ResultType string            `json:"resultType"`
					Result     []json.RawMessage `json:"result"`
				} `json:"data"`
			}
			if err := json.Unmarshal(body, &resp); err != nil || resp.Data.ResultType == "" {
				t.Fatalf("%q %s: %v: %s", q, target, err, body)
			}
			if resp.Data.ResultType != "scalar" && len(resp.Data.Result) > 1 {
				t.Fatalf("%q %s: %d series", q, target, len(resp.Data.Result))
			}
		}
	})
}
