package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// groupDLeaf is operand i: each reads its own selector, so no operand read is shared.
func groupDLeaf(i int) string {
	return fmt.Sprintf(`sum by (pod) (count_over_time({app="a%d"}[1m]))`, i)
}

// groupDDeepQuery nests depth binary operators: ((leaf / leaf) / leaf) / ...
func groupDDeepQuery(depth int) string {
	q := groupDLeaf(0)
	for i := 1; i <= depth; i++ {
		q = "(" + q + ") / " + groupDLeaf(i)
	}
	return q
}

// groupDWideQuery is a balanced binary expression over the leaves [from, from+leaves): leaves-1 binary operators.
func groupDWideQuery(from, leaves int) string {
	if leaves == 1 {
		return groupDLeaf(from)
	}
	return "(" + groupDWideQuery(from, leaves/2) + ") + (" + groupDWideQuery(from+leaves/2, leaves-leaves/2) + ")"
}

// TestGroupDDefaultBoundsAnswer: with no flag set, binary operators nested 64 deep and an expression of 513 operands
// (1,024 operand evaluations) are served; 65 nested (one past -binary-metric-max-depth) and 514 operands (1,026
// evaluations, past -binary-metric-max-evaluations) answer Loki's 400 `limit reached while evaluating the query`.
// Every operand reads its own selector (shared operand reads would not evaluate it again) and every case runs on a
// fresh proxy (a cached inner answer would not either). Loki answers all four 200 (TestGroupDBoundsLokiAnswers).
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver
func TestGroupDDefaultBoundsAnswer(t *testing.T) {
	now := time.Now().Truncate(time.Minute)
	ts := now.Add(-30 * time.Minute).Unix()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/stats_query_range") {
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"a"},"values":[[%d,"2"]]}]}}`, ts)
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	defer srv.Close()
	for _, tc := range groupDDefaultCases {
		c := cache.New(time.Minute, 100)
		p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error"})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		v := url.Values{"query": {tc.query}, "start": {fmt.Sprint(now.Add(-time.Hour).Unix())}, "end": {fmt.Sprint(now.Unix())}, "step": {"60"}}
		w := httptest.NewRecorder()
		shippedChain(mux).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil))
		t.Logf("%s: %d %.80q", tc.name, w.Code, w.Body.String())
		if w.Code != tc.code || (tc.code == http.StatusBadRequest && w.Body.String() != "limit reached while evaluating the query") {
			t.Errorf("%s: %d %.200q, want %d", tc.name, w.Code, w.Body.String(), tc.code)
		}
		_ = p.Shutdown(t.Context())
		c.Close()
	}
}

var groupDDefaultCases = []struct {
	name, query string
	code        int
}{
	{"nested 64", groupDDeepQuery(64), http.StatusOK},
	{"nested 65", groupDDeepQuery(65), http.StatusBadRequest},
	{"513 operands", groupDWideQuery(0, 513), http.StatusOK},
	{"514 operands", groupDWideQuery(0, 514), http.StatusBadRequest},
}
