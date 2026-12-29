//go:build e2e

package e2e_compat

import (
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"testing"
	"time"
)

// conformance: semantics/sum-vector-literal, semantics/label-replace-around-vector, semantics/vector-aggregation-over-scalar-rejected, loki_api_v1_query, loki_api_v1_query_range
func TestQuerySemanticsMatrixConstantSeries(t *testing.T) {
	tenant := isolatedNumericTenantID(t)
	_, target := newQuerySemanticsNativeProxy(t, tenant, false)
	end := time.Now().Add(-time.Hour).Truncate(time.Minute)
	for _, sample := range []struct {
		name, query string
		bad         bool
	}{
		{"sum", `sum(1)`, true},
		{"count", `count(1.5) by ()`, true},
		{"avg", `avg(2.5)`, true},
		{"by", `sum by(a) (1)`, true},
		{"neg", `sum(-2.5)`, true},
		{"nested", `avg(sum(1))`, true},
		{"maxsum", `max(sum(1))`, true},
		{"sumcalc", `sum(1+2)`, true},
		{"vector", `sum(vector(1))`, false},
		{"countvec", `count(vector(3))`, false},
		{"label", `label_replace(vector(1), "a", "$1", "b", "(.*)")`, false},
		{"labelinvalid", `label_replace(vector(1), "a", "$1", "b", "[")`, true},
		{"bad", `sum(vector(abc))`, true},
		{"wrapped", `sum(avg(vector(2)))`, false},
		{"arithmetic", "1+2", false},
		{"maxarith", "max(vector(2)+1)", false},
		{"minarith", "min(4-vector(3))", false},
		{"avgarith", "avg(vector(3)*2)", false},
		{"scalar", `2.5`, false},
		{"nestedvec", `sum by(a)(label_replace(vector(1),"a","east","b",".*"))`, false},
	} {
		for _, endpoint := range []string{"query", "query_range"} {
			t.Run(endpoint+"/"+sample.name, func(t *testing.T) {
				params := url.Values{"query": {sample.query}}
				stamp := strconv.FormatInt(end.UnixNano(), 10)
				typ := "vector"
				if endpoint == "query_range" {
					params.Set("start", strconv.FormatInt(end.Add(-time.Minute).UnixNano(), 10))
					params.Set("end", stamp)
					params.Set("step", "5")
					typ = "matrix"
				} else {
					params.Set("time", stamp)
					if sample.name == "scalar" || sample.name == "arithmetic" {
						typ = "scalar"
					}
				}
				ls, lb, lr, lh := querySemanticsGET(t, lokiURL, endpoint, params, tenant)
				ps, pb, pr, ph := querySemanticsGET(t, target, endpoint, params, tenant)
				if ps != ls || ph.Get("Content-Type") != lh.Get("Content-Type") || lh.Get("Content-Type") == "" {
					t.Fatalf("proxy HTTP %d %q, Loki HTTP %d %q", ps, ph.Get("Content-Type"), ls, lh.Get("Content-Type"))
				}
				if sample.bad {
					if ls != http.StatusBadRequest || pb != lb || lb == "" {
						t.Fatalf("HTTP %d proxy %q Loki %q", ls, pb, lb)
					}
					return
				}
				got, want := extractMap(pr, "data"), extractMap(lr, "data")
				if ls != http.StatusOK || !checkStatus(pr) || !checkStatus(lr) || got["resultType"] != typ || want["resultType"] != typ || !reflect.DeepEqual(got["result"], want["result"]) {
					t.Fatalf("HTTP %d proxy %s Loki %s", ls, pb, lb)
				}
				if points, ok := want["result"].([]any); !ok || len(points) == 0 {
					t.Fatal("empty oracle result")
				}
				if _, ok := got["stats"].(map[string]any); !ok {
					t.Fatal("missing stats")
				}
			})
		}
	}
}
