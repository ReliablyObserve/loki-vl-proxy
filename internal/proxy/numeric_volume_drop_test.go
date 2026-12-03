package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Grafana's log volume over a numeric filter, `sum by (level, detected_level) (count_over_time({…} |= "\"status\"" |
// json | method>=1 | drop __error__ [$__auto]))`, is served from the guarded text (lower.SummedNumericErrorDrop): its
// response key carries the numeric fence, so an answer cached before (the unguarded text, which dropped the lines Loki
// keeps) is not served again; range and instant requests send that text to VictoriaLogs' stats, with no first-slice
// probe and no raw read, and answer 200. A count of the series keeps the earlier text and key.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericVolumeOverDropOfErrorAlone(t *testing.T) {
	const volume = `sum by (level, detected_level) (count_over_time({env="production",app="api-gateway"} |= "\"status\"" | json | method>=1 | drop __error__ [$__auto]))`
	if got := numericEqualityResponseKeyVersion(volume); got != numericEqualityResponseVersion {
		t.Fatalf("volume fence %q, want %q", got, numericEqualityResponseVersion)
	}
	if got := numericEqualityResponseKeyVersion(`count by (level) (count_over_time({app="a"} | json | method>=1 | drop __error__ [1m]))`); got != "" {
		t.Fatalf("count of the series fenced %q, want none", got)
	}
	end := time.Unix(1700003600, 0)
	query := strings.Replace(volume, "$__auto", "1m", 1)
	for _, path := range []string{"query_range", "query"} {
		t.Run(path, func(t *testing.T) {
			var mu sync.Mutex
			var sent []string
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				mu.Lock()
				sent = append(sent, r.URL.Path+" "+r.Form.Get("query"))
				mu.Unlock()
				if strings.HasPrefix(r.URL.Path, "/select/logsql/stats_query") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
					return
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
			}))
			defer backend.Close()
			p := newTestProxy(t, backend.URL)
			q := url.Values{"query": {query}}
			rec := httptest.NewRecorder()
			if path == "query" {
				q.Set("time", strconv.FormatInt(end.Unix(), 10))
				p.handleQuery(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+q.Encode(), nil))
			} else {
				q.Set("start", strconv.FormatInt(end.Add(-time.Hour).Unix(), 10))
				q.Set("end", strconv.FormatInt(end.Unix(), 10))
				q.Set("step", "60")
				p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil))
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body.String())
			}
			mu.Lock()
			defer mu.Unlock()
			guarded := false
			for _, s := range sent {
				stats := strings.HasPrefix(s, "/select/logsql/stats_query")
				if stats && strings.Contains(s, "__lvp_nc") && strings.Contains(s, "stats by (level, detected_level") {
					guarded = true
				}
				if !stats && strings.Contains(s, "__lvp_nc") {
					t.Errorf("a raw read of the guarded text (a probe or the row evaluator): %.300s", s)
				}
			}
			if !guarded {
				t.Fatalf("no stats request of the guarded text; sent:\n%s", strings.Join(sent, "\n"))
			}
		})
	}
}
