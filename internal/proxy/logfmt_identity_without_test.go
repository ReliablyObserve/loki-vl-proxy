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

// A without aggregation over a bare logfmt range function counts its window's distinct lines first, with the
// handlers' answer asked beside the count: past the folded operands' ceiling the handlers' answer is the query's and
// the identity's line read is never sent; within it the identity's operand answers (every parsed key a label). The
// verdict is kept on the replica per range function and window length: a window moved back by a step reads no count
// of this route again, past the ceiling the handlers alone answer it.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped
func TestLogfmtIdentityWithoutCountsBeforeTheLineRead(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	count := func(calls []string, kind string) int {
		n := 0
		for _, c := range calls {
			if strings.HasPrefix(c, kind) {
				n++
			}
		}
		return n
	}
	for _, tc := range []struct {
		name     string
		distinct int64
		past     bool
	}{
		{"past the ceiling", foldedGroupsSeriesCeiling + 5, true},
		{"within the ceiling", 12, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, calls := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%tc.distinct) },
				tc.distinct, time.Minute, 0)
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			ask := func(end time.Time) *httptest.ResponseRecorder {
				params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				return rec
			}
			got := ask(end)
			first := calls()
			if got.Code != http.StatusOK {
				t.Fatalf("%d %.300s", got.Code, got.Body.String())
			}
			if tc.past {
				if count(first, "bound") != 1 || count(first, "line") != 0 {
					t.Fatalf("calls %v: want one count and no line read", first)
				}
				if strings.Contains(got.Body.String(), `"id"`) {
					t.Fatalf("past the ceiling: %.300s, want the handlers' answer", got.Body.String())
				}
			} else {
				if count(first, "bound") == 0 || count(first, "line") == 0 {
					t.Fatalf("calls %v: want the count and the identity's line read", first)
				}
				if !strings.Contains(got.Body.String(), `"id":"11"`) {
					t.Fatalf("within the ceiling: %.300s, want the parsed keys as labels", got.Body.String())
				}
			}
			moved := ask(end.Add(-time.Minute))
			second := calls()[len(first):]
			if moved.Code != http.StatusOK {
				t.Fatalf("moved: %d %.300s", moved.Code, moved.Body.String())
			}
			if tc.past && (count(second, "bound") != 0 || count(second, "line") != 0) {
				t.Fatalf("moved, past the ceiling: calls %v, want the handlers' reads alone", second)
			}
			if !tc.past && count(second, "line") == 0 {
				t.Fatalf("moved, within the ceiling: calls %v, want the identity's line read", second)
			}
		})
	}
}

// The folded answer of a without aggregation over a bare logfmt range function is kept per settled step: a window
// moved back by a step reads its answer from the steps held and folds the one step it does not hold, and the answer is
// the answer of a proxy that keeps no steps, to the byte (a sum over a rate is the sum of the counts divided once). The
// control is the proxy without the steps cache, which keeps none.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped
func TestLogfmtIdentityWithoutKeepsFoldedSteps(t *testing.T) {
	for _, q := range []string{
		`sum without (app) (count_over_time({app="a"} | logfmt [1m]))`,
		`sum without (app) (rate({app="a"} | logfmt [5m]))`,
	} {
		t.Run(q, func(t *testing.T) {
			srv, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%12) }, 12, time.Minute, 0)
			defer srv.Close()
			newProxy := func(steps bool) *Proxy {
				p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
					QueryRangeExtentCache: steps, QueryRangeExtentCacheTTL: time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { closeTestProxy(p) })
				return p
			}
			on, off := newProxy(true), newProxy(false)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			ask := func(p *Proxy, end time.Time) (int, string) {
				params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				return rec.Code, rec.Body.String()
			}
			for i, e := range []time.Time{end, end.Add(-time.Minute), end.Add(-2 * time.Minute)} {
				code, got := ask(on, e)
				wantCode, want := ask(off, e)
				if code != http.StatusOK || code != wantCode || got != want {
					t.Fatalf("window %d: %d %.200s, without the steps %d %.200s", i, code, got, wantCode, want)
				}
			}
			// The folded answer's steps are kept besides the range function's own (the leaf asked alone): without them
			// only the leaf's are (one kept answer, the control measured with the folded steps never kept).
			if out := queryStepsOutcomes(t, on); out["partial"] < 2 || out["stored"] < 3 {
				t.Fatalf("steps outcomes %v, want the moved windows answered from steps and the folded steps kept", out)
			}
			if out := queryStepsOutcomes(t, off); len(out) != 0 {
				t.Fatalf("the proxy without the steps cache counted %v", out)
			}
		})
	}
}
