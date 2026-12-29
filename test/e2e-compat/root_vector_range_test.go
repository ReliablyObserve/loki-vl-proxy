//go:build e2e

package e2e_compat

import (
	"net/url"
	"strconv"
	"testing"
	"time"
)

// conformance: semantics/root-vector-range, loki_api_v1_query_range
func TestQuerySemanticsMatrixRootVector(t *testing.T) {
	tenant := isolatedNumericTenantID(t)
	_, target := newQuerySemanticsNativeProxy(t, tenant, false)
	end := time.Now().Add(-time.Hour).Truncate(time.Minute)
	for _, sample := range []struct {
		q, step string
		bad     bool
	}{
		{"vector(2.5)", "", false}, {"vector ( 1 )", "1", false}, {"(vector(0))", "5s", false},
		{"vector(0.125)", "0.5", false}, {"vector(-1)", "1", true}, {"vector(abc)", "1", true}, {"vector(1,2)", "1", true},
	} {
		t.Run(sample.q, func(t *testing.T) {
			params := url.Values{"query": {sample.q}, "start": {strconv.FormatInt(end.Add(-time.Minute).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
			if sample.step != "" {
				params.Set("step", sample.step)
			}
			tc := querySemanticsCase{ID: "root_vector_range", Endpoint: "query_range", Query: sample.q, Expectation: "success", ExpectResultType: "matrix", Compare: "metric_points", RequireNonEmpty: true}
			ls, lb, lr, lh := querySemanticsGET(t, lokiURL, tc.Endpoint, params, tenant)
			ps, pb, pr, ph := querySemanticsGET(t, target, tc.Endpoint, params, tenant)
			if ph.Get("Content-Type") != lh.Get("Content-Type") {
				t.Fatalf("Content-Type proxy=%q Loki=%q", ph.Get("Content-Type"), lh.Get("Content-Type"))
			}
			if sample.bad {
				if ls != 400 || ps != ls || pb != lb {
					t.Fatalf("proxy %d %q Loki %d %q", ps, pb, ls, lb)
				}
				return
			}
			if _, ok := extractMap(pr, "data")["stats"].(map[string]interface{}); !ok {
				t.Fatalf("missing query stats: %s", pb)
			}
			querySemanticsStrictAnswers(t, tc, ps, ls, pb, lb, pr, lr, ph, lh)
		})
	}
}
