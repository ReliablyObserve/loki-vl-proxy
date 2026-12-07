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
// probe and no raw read, and answer 200. An ungrouped instant sum of a rate over the same drop takes stats too: the
// proxy's row evaluator it took before answered one series per stream there instead of Loki's one. A count of the
// series keeps the earlier text and key.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericVolumeOverDropOfErrorAlone(t *testing.T) {
	const volume = `sum by (level, detected_level) (count_over_time({env="production",app="api-gateway"} |= "\"status\"" | json | method>=1 | drop __error__ [$__auto]))`
	if got, want := numericEqualityResponseKeyVersion(volume), numericEqualityResponseVersion+numericUnpackProjectionResponseVersion; got != want {
		t.Fatalf("volume fence %q, want %q", got, want)
	}
	if got := numericEqualityResponseKeyVersion(`count by (level) (count_over_time({app="a"} | json | method>=1 | drop __error__ [1m]))`); got != "" {
		t.Fatalf("count of the series fenced %q, want none", got)
	}
	end := time.Unix(1700003600, 0)
	for _, tc := range []struct{ name, query, stats string }{
		{"volume", strings.Replace(volume, "$__auto", "1m", 1), "stats by (level, detected_level"},
		{"ungrouped-rate", `sum(rate({service_name="api-gateway"} | json | status>=500 | drop __error__ [1m]))`, "stats "},
	} {
		for _, path := range []string{"query_range", "query"} {
			testNumericDropRoute(t, tc.name+"/"+path, path, tc.query, tc.stats, end)
		}
	}
}

// testNumericDropRoute asks query on path and checks that the guarded text reaches VictoriaLogs' stats (its pipe
// holding stats) and never a raw read, with a 200 answer.
func testNumericDropRoute(t *testing.T, name, path, query, statsPipe string, end time.Time) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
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
			if stats && strings.Contains(s, "__lvp_nc") && strings.Contains(s, statsPipe) {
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
