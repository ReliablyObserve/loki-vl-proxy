package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A short request builds the retained state. Refuse only the timeline of
// the older windows, leaving the concurrent groups read free to succeed
// or be cancelled. The two line sets are the oracle for the 24h count.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts, semantics/error-layer-silent-success, vl-shared-query-memory-budget
func TestPatternHistoryMemoryRefusal(t *testing.T) {
	ranges := patternHistoryRanges
	patternHistoryRanges = nil
	t.Cleanup(func() { patternHistoryRanges = ranges })
	for _, tc := range []struct {
		name     string
		refusal  string
		status   int
		terminal bool
	}{
		{"shared_split", vlSharedMemoryRefusal(1), http.StatusBadRequest, false},
		{"fixed_split", vlSortMemoryRefusal(1), http.StatusBadGateway, false},
		{"shared_terminal", vlSharedMemoryRefusal(1), http.StatusBadRequest, true},
		{"unrelated_terminal", "broken response", http.StatusInternalServerError, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := stateNow
			vl := &fakeStateVL{}
			vl.add(stateLines("api/a", "info", "order %d shipped to berlin", now.Add(-10*time.Hour), 300)...)
			vl.add(stateLines("api/a", "info", "order %d shipped to berlin", now.Add(-30*time.Minute), 100)...)
			var recovered atomic.Bool
			var refused atomic.Int32
			vl.rejectCollapse = func(w http.ResponseWriter, q string, span time.Duration) bool {
				if recovered.Load() || !strings.Contains(q, "stats by (_time:") || (!tc.terminal && span <= 6*time.Hour) {
					return false
				}
				refused.Add(1)
				http.Error(w, tc.refusal, tc.status)
				return true
			}
			p := historyRowsProxy(t, vl, &now, 10000)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			h := shippedChain(mux)
			read := func(span time.Duration) *httptest.ResponseRecorder {
				params := url.Values{"query": {`{app="api"}`}, "start": {strconv.FormatInt(now.Add(-span).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
				req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+params.Encode(), nil)
				req.Header.Set("X-Scope-OrgID", "0")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				return rec
			}
			requireLines := func(rec *httptest.ResponseRecorder, want int) {
				t.Helper()
				var result patternsResponse
				if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &result) != nil || len(result.Data) != 1 || countOf(result.Data[0]) != want {
					t.Fatalf("want exactly %d lines, got HTTP %d %.240s", want, rec.Code, rec.Body.String())
				}
			}
			requireLines(read(time.Hour), 100)
			if tc.terminal {
				for range 2 {
					before := refused.Load()
					rec := read(24 * time.Hour)
					if rec.Code != http.StatusInternalServerError || rec.Body.String() != lokiErrInternal || rec.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
						t.Fatalf("failed history served HTTP %d %.240s", rec.Code, rec.Body.String())
					}
					if refused.Load() == before {
						t.Fatal("failed history did not retry on next request")
					}
					if tc.status == http.StatusInternalServerError && refused.Load() != before+1 {
						t.Fatal("non-memory error caused a split")
					}
				}
				recovered.Store(true)
			}
			requireLines(read(24*time.Hour), 400)
			if refused.Load() == 0 {
				t.Fatal("history denial was not exercised")
			}
			calls := vl.received.Load()
			requireLines(read(24*time.Hour), 400)
			if vl.received.Load() != calls {
				t.Fatal("repeated complete answer reread the backend")
			}
		})
	}
}
