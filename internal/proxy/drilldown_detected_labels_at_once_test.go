package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A Logs Drilldown /detected_labels whose window moved is answered at once
// from the last answer of the same view, marked stale, even when VictoriaLogs
// would answer within -drilldown-answer-budget: its whole-window answer is
// never shared by a moved window, so every refresh would otherwise wait the
// budget. The read runs behind and stores the exact answer of the moved
// window, which the next request of that window gets from the response
// cache. Another client still waits for VictoriaLogs and gets the exact
// answer.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_detected_labels
func TestDrilldownAnswer_DetectedLabelsMovedWindowAnsweredAtOnce(t *testing.T) {
	var pods, reads atomic.Int64
	pods.Store(2)
	const readDelay = 300 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.TrimPrefix(r.URL.Path, "/select/logsql/") != "streams" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		reads.Add(1)
		time.Sleep(readDelay)
		n := int(pods.Load())
		items := make([]string, n)
		for i := range items {
			items[i] = fmt.Sprintf(`{"value":"{app=\"api\",pod=\"api-%d\"}","hits":1}`, i)
		}
		_, _ = fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(items, ","))
	}))
	t.Cleanup(srv.Close)
	c := cache.New(time.Hour, 1000)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second,
		DrilldownMaxStaleness: 10 * time.Minute, DrilldownAnswerBudget: 2 * time.Second, DrilldownMaxBackgroundRefreshes: 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.setReleaseForTest("v1.50.0")
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)

	type answer struct {
		code  int
		stale bool
		pods  float64
		took  time.Duration
	}
	ask := func(end time.Time, drilldown bool) answer {
		t.Helper()
		q := url.Values{"query": {`{app="api"}`}, "start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/detected_labels?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "1")
		if drilldown {
			req.Header.Set("X-Query-Tags", drilldownQueryTags)
		}
		rec := httptest.NewRecorder()
		began := time.Now()
		mux.ServeHTTP(rec, req)
		out := answer{code: rec.Code, stale: rec.Header().Get(staleResponseHeader) != "", took: time.Since(began)}
		var body struct {
			DetectedLabels []struct {
				Label       string  `json:"label"`
				Cardinality float64 `json:"cardinality"`
			} `json:"detectedLabels"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("answer %d %.200s: %v", rec.Code, rec.Body.String(), err)
		}
		for _, l := range body.DetectedLabels {
			if l.Label == "pod" {
				out.pods = l.Cardinality
			}
		}
		return out
	}

	// The first window ends just before the current 5-minute boundary, so the
	// moved one is another response cache key (both ends bucketed by 5 minutes).
	now := time.Now()
	first := ask(now.Truncate(5*time.Minute).Add(-time.Second), true)
	if first.code != http.StatusOK || first.stale || first.pods != 2 {
		t.Fatalf("first answer %+v, want the exact answer with 2 pods", first)
	}
	pods.Store(3)
	before := reads.Load()
	// The window moved past the response cache key: the last answer at once,
	// although VictoriaLogs answers well within the 2 s budget.
	moved := ask(now, true)
	if moved.code != http.StatusOK || !moved.stale || moved.pods != 2 || moved.took >= readDelay {
		t.Fatalf("moved window answered %+v, want the last answer (2 pods) marked stale before the read's %s", moved, readDelay)
	}
	await(t, "the read behind the answer", func() bool { return reads.Load() > before })
	await(t, "the exact answer of the moved window", func() bool {
		a := ask(now, true)
		return a.code == http.StatusOK && !a.stale && a.pods == 3
	})
	// Another client waits for VictoriaLogs: the exact answer, never stale.
	if other := ask(now.Add(2*time.Minute), false); other.code != http.StatusOK || other.stale || other.pods != 3 {
		t.Fatalf("an API client answered %+v, want the exact answer", other)
	}
}

// A /detected_labels request of a longer range (15m to 3h) has no last answer
// of its own length. Answering at once is for a moved window of the same
// length only: while VictoriaLogs answers within -drilldown-answer-budget the
// request still gets the exact answer, as for a request that is not at once.
// The shorter range's answer stands in only after the budget (drilldown/new-range-partial-answer).
//
// conformance: quality/drilldown-answer-budget, drilldown/new-range-partial-answer, loki_api_v1_detected_labels
func TestDrilldownAnswer_DetectedLabelsLongerRangeStillWaitsTheBudget(t *testing.T) {
	var pods atomic.Int64
	pods.Store(2)
	const readDelay = 300 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(readDelay)
		n := int(pods.Load())
		items := make([]string, n)
		for i := range items {
			items[i] = fmt.Sprintf(`{"value":"{app=\"api\",pod=\"api-%d\"}","hits":1}`, i)
		}
		_, _ = fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(items, ","))
	}))
	t.Cleanup(srv.Close)
	c := cache.New(time.Hour, 1000)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second,
		DrilldownMaxStaleness: 10 * time.Minute, DrilldownAnswerBudget: 2 * time.Second, DrilldownMaxBackgroundRefreshes: 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.setReleaseForTest("v1.50.0")
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	ask := func(end time.Time, span time.Duration) (stale bool, pods float64, warned bool) {
		t.Helper()
		q := url.Values{"query": {`{app="api"}`}, "start": {strconv.FormatInt(end.Add(-span).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/detected_labels?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "1")
		req.Header.Set("X-Query-Tags", drilldownQueryTags)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var body struct {
			DetectedLabels []struct {
				Label       string  `json:"label"`
				Cardinality float64 `json:"cardinality"`
			} `json:"detectedLabels"`
			Warnings []string `json:"warnings"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("answer %d %.200s: %v", rec.Code, rec.Body.String(), err)
		}
		for _, l := range body.DetectedLabels {
			if l.Label == "pod" {
				pods = l.Cardinality
			}
		}
		return rec.Header().Get(staleResponseHeader) != "", pods, len(body.Warnings) > 0
	}
	now := time.Now()
	if stale, n, _ := ask(now.Truncate(5*time.Minute).Add(-time.Second), 15*time.Minute); stale || n != 2 {
		t.Fatalf("15m answer stale=%v pods=%v, want the exact answer with 2 pods", stale, n)
	}
	pods.Store(3)
	markDrilldownListReadsSlow(p)
	stale, n, warned := ask(now, 3*time.Hour)
	if stale || warned || n != 3 {
		t.Fatalf("3h answer stale=%v warned=%v pods=%v, want the exact answer (3 pods): the read ends within the budget", stale, warned, n)
	}
}
