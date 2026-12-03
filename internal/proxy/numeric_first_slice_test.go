package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// isNumericSliceProbeText reports whether a VictoriaLogs query text is a number filter's first-slice probe: the
// marked-row filter and a limit of 3.
func isNumericSliceProbeText(q string) bool {
	return strings.Contains(q, numericErrorLookupPipe) && strings.HasSuffix(q, "| limit 3")
}

// isNumericSliceProbe reports whether a request to VictoriaLogs is a number filter's first-slice probe.
func isNumericSliceProbe(r *http.Request) bool {
	_ = r.ParseForm()
	return isNumericSliceProbeText(r.Form.Get("query"))
}

func TestNumericSliceSpan(t *testing.T) {
	for span, want := range map[time.Duration]time.Duration{
		time.Minute: 15 * time.Second, 10 * time.Minute: 15 * time.Second, 32 * time.Minute: 30 * time.Second,
		time.Hour: 56250 * time.Millisecond, 2 * time.Hour: time.Minute, 24 * time.Hour: time.Minute,
	} {
		if got := numericProbeBoundsOf(Config{}).numericSliceSpan(span); got != want {
			t.Errorf("numericSliceSpan(%v) = %v, want %v", span, got, want)
		}
	}
}

// A metric with one number filter probes the newest slice once, over that slice only; a window shorter than sixteen
// slices is not probed (the slice would be a large share of it), and a query without a number filter is not.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericFirstSliceProbesOnceOverTheNewestSlice(t *testing.T) {
	end := time.Unix(1700003600, 0)
	for _, tc := range []struct {
		name, path, query string
		start             time.Time
		probes            int64
	}{
		{"range-1h", "query_range", `sum(count_over_time({app="a"} | json | status >= 500 [1m]))`, end.Add(-time.Hour), 1},
		{"instant-1m", "query", `sum(count_over_time({app="a"} | json | status >= 500 [1m]))`, end, 0},
		{"no-number-filter", "query_range", `sum(count_over_time({app="a"} | json | method="GET" [1m]))`, end.Add(-time.Hour), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes atomic.Int64
			var from, to atomic.Value
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/select/logsql/query" && isNumericSliceProbe(r) {
					probes.Add(1)
					from.Store(r.Form.Get("start"))
					to.Store(r.Form.Get("end"))
					w.Header().Set("Content-Type", "application/x-ndjson")
					return
				}
				if strings.HasPrefix(r.URL.Path, "/select/logsql/stats_query") {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
					return
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
			}))
			defer backend.Close()
			p := newTestProxy(t, backend.URL)
			q := url.Values{"query": {tc.query}}
			if tc.path == "query" {
				q.Set("time", strconv.FormatInt(end.Unix(), 10))
			} else {
				q.Set("start", strconv.FormatInt(tc.start.Unix(), 10))
				q.Set("end", strconv.FormatInt(end.Unix(), 10))
				q.Set("step", "60")
			}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/"+tc.path+"?"+q.Encode(), nil)
			if tc.path == "query" {
				p.handleQuery(rec, req)
			} else {
				p.handleQueryRange(rec, req)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body.String())
			}
			if got := probes.Load(); got != tc.probes {
				t.Fatalf("probed %d times, want %d", got, tc.probes)
			}
			if tc.probes == 0 {
				return
			}
			start, _ := time.Parse(time.RFC3339Nano, from.Load().(string))
			stop, _ := time.Parse(time.RFC3339Nano, to.Load().(string))
			if span := stop.Sub(start); span <= 0 || span > DefaultNumericFilterProbeMaxSlice {
				t.Fatalf("probe read %s..%s, want at most %v", from.Load(), to.Load(), DefaultNumericFilterProbeMaxSlice)
			}
		})
	}
}

// A probe that found nothing is not sent again for a minute, nor while the same probe runs; one that found a marked
// row, or failed, is sent again at once; the memo stays bounded.
func TestNumericSliceMemo(t *testing.T) {
	var m numericSliceMemo
	now := time.Unix(1700000000, 0)
	if !m.begin("a", now) || m.begin("a", now) {
		t.Fatal("a probe runs once at a time")
	}
	m.end("a", true, now, DefaultNumericFilterProbeCleanTTL, DefaultNumericFilterProbeMemoEntries)
	if m.begin("a", now.Add(59*time.Second)) {
		t.Fatal("a clean probe is skipped for a minute")
	}
	if !m.begin("a", now.Add(DefaultNumericFilterProbeCleanTTL)) {
		t.Fatal("a clean probe is sent again after a minute")
	}
	m.end("a", false, now, DefaultNumericFilterProbeCleanTTL, DefaultNumericFilterProbeMemoEntries)
	if !m.begin("a", now) {
		t.Fatal("a probe that found a row is sent again")
	}
	m.end("a", false, now, DefaultNumericFilterProbeCleanTTL, DefaultNumericFilterProbeMemoEntries)
	for i := 0; i < DefaultNumericFilterProbeMemoEntries+10; i++ {
		k := strconv.Itoa(i)
		m.begin(k, now)
		m.end(k, true, now, DefaultNumericFilterProbeCleanTTL, DefaultNumericFilterProbeMemoEntries)
	}
	if len(m.clean) > DefaultNumericFilterProbeMemoEntries || len(m.running) != 0 {
		t.Fatalf("memo holds %d clean and %d running", len(m.clean), len(m.running))
	}
}
