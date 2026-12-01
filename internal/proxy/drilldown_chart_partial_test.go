package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// holdingVL holds every call while closed.
type holdingVL struct {
	inner http.Handler
	mu    sync.Mutex
	gate  chan struct{}
	calls atomic.Int64
}

func (h *holdingVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.calls.Add(1)
	h.mu.Lock()
	gate := h.gate
	h.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	h.inner.ServeHTTP(w, r)
}

func (h *holdingVL) hold() {
	h.mu.Lock()
	h.gate = make(chan struct{})
	h.mu.Unlock()
}

func (h *holdingVL) release() {
	h.mu.Lock()
	if h.gate != nil {
		close(h.gate)
		h.gate = nil
	}
	h.mu.Unlock()
}

func newChartTestProxy(t testing.TB, backendURL string, staleness time.Duration) (*Proxy, *http.ServeMux) {
	t.Helper()
	c := cache.New(time.Hour, 100000)
	t.Cleanup(c.Close)
	p, err := New(Config{
		BackendURL: backendURL, Cache: c, LogLevel: "error", DisableLabelsCacheWarm: true,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour,
		DrilldownMaxStaleness: staleness, DrilldownAnswerBudget: 50 * time.Millisecond, DrilldownMaxBackgroundRefreshes: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return p, mux
}

type chartAnswer struct {
	code     int
	stale    bool
	warnings []string
	result   []struct {
		Metric map[string]string `json:"metric"`
		Values [][2]any          `json:"values"`
	}
	took time.Duration
}

func chartRequest(t *testing.T, mux *http.ServeMux, query string, start, end time.Time, step time.Duration, drilldown bool) chartAnswer {
	t.Helper()
	q := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "1")
	if drilldown {
		req.Header.Set("X-Query-Tags", drilldownQueryTags)
	}
	rec := httptest.NewRecorder()
	began := time.Now()
	mux.ServeHTTP(rec, req)
	out := chartAnswer{code: rec.Code, stale: rec.Header().Get(staleResponseHeader) != "", took: time.Since(began)}
	var body struct {
		Warnings []string `json:"warnings"`
		Data     struct {
			Result json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("answer %d %s: %v", rec.Code, rec.Body.String(), err)
	}
	out.warnings = body.Warnings
	_ = json.Unmarshal(body.Data.Result, &out.result)
	return out
}

// A Drilldown chart whose window moved while VictoriaLogs holds every read is
// answered within the budget with the exact answer of the window cut at the
// newest step the previous answer left in the caches: no VictoriaLogs call,
// no point after the cut (nothing zero-filled), Loki's warning, marked stale.
// The full read completes in the background and the next request is exact.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_query_range
func TestDrilldownChart_PartialIsTheExactCutWindowWithAWarning(t *testing.T) {
	for _, query := range []string{
		`sum by (app) (count_over_time({app="api"} [10s]))`,
		// The landing page's level chart.
		`sum by (detected_level) (count_over_time({app="api"} [10s]))`,
	} {
		t.Run(query, func(t *testing.T) { testDrilldownChartPartial(t, query, 0) })
		// With the previous answer's body kept: the cut window plus its
		// points from the cut to its end.
		t.Run(query+"/spliced", func(t *testing.T) { testDrilldownChartPartial(t, query, 256*1024) })
	}
}

func testDrilldownChartPartial(t *testing.T, query string, chartMaxBytes int) {
	now := time.Now().Truncate(time.Second)
	rows := extentJSONFixture(now.Add(-6*time.Hour), 6*time.Hour)
	newBackend := func() http.Handler {
		srv, fake := newPushdownFakeVL(t, rows, nil)
		fake.stored = NewLabelTranslator(LabelStyleUnderscores, nil).ToVL
		return srv.Config.Handler
	}
	shimSrv, _ := newExtentShim(t, newBackend())
	held := &holdingVL{inner: shimSrv.Config.Handler}
	heldSrv := httptest.NewServer(held)
	t.Cleanup(heldSrv.Close)
	refSrv, _ := newExtentShim(t, newBackend())
	p, mux := newChartTestProxy(t, heldSrv.URL, 5*time.Minute)
	p.drilldownChartMaxBytes = chartMaxBytes
	_, ref := newChartTestProxy(t, refSrv.URL, 0)

	step := 10 * time.Second
	first := chartRequest(t, mux, query, now.Add(-2*time.Hour), now, step, true)
	if first.code != http.StatusOK || first.stale || len(first.result) == 0 {
		t.Fatalf("first answer %+v", first)
	}

	held.hold()
	t.Cleanup(held.release)
	// Every stats_query_range slot is taken (by the reads of other charts):
	// the cache-only cut evaluation takes none.
	slots := make(chan struct{}, 1)
	p.statsQueryRangeSem = slots
	before := held.calls.Load()
	moved := now.Add(30 * time.Second)
	got := within(t, 5*time.Second, func() chartAnswer { return chartRequest(t, mux, query, moved.Add(-2*time.Hour), moved, step, true) })
	if got.code != http.StatusOK || !got.stale || len(got.warnings) != 1 || got.warnings[0] != drilldownPartialWarning {
		t.Fatalf("moved chart answered %+v, want the cut window with the warning", got)
	}
	cut := moved.Add(-2 * time.Hour).Add((now.Add(-10*time.Minute).Sub(moved.Add(-2*time.Hour)) / step) * step)
	want := chartRequest(t, ref, query, moved.Add(-2*time.Hour), cut, step, false)
	newestAllowed := cut.Unix()
	if chartMaxBytes > 0 {
		// The previous answer's points after the cut, up to its end, join
		// the exact cut window series by series.
		newestAllowed = now.Unix()
		at := map[string]int{}
		for i, s := range want.result {
			k, _ := json.Marshal(s.Metric)
			at[string(k)] = i
		}
		for _, s := range first.result {
			k, _ := json.Marshal(s.Metric)
			for _, v := range s.Values {
				if ts := int64(v[0].(float64)); ts > cut.Unix() && ts <= now.Unix() {
					i, ok := at[string(k)]
					if !ok {
						t.Fatalf("series %s has points after the cut only", k)
					}
					want.result[i].Values = append(want.result[i].Values, v)
				}
			}
		}
	}
	gotJSON, _ := json.Marshal(got.result)
	wantJSON, _ := json.Marshal(want.result)
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("partial answer differs from the exact answer of [start, %s] (plus the previous answer's points after it: %v):\n got %s\nwant %s", cut, chartMaxBytes > 0, gotJSON, wantJSON)
	}
	newest := int64(0)
	for _, s := range got.result {
		newest = max(newest, int64(s.Values[len(s.Values)-1][0].(float64)))
	}
	firstNewest := int64(0)
	for _, s := range first.result {
		firstNewest = max(firstNewest, int64(s.Values[len(s.Values)-1][0].(float64)))
	}
	if newest > newestAllowed || (chartMaxBytes > 0 && newest != firstNewest) {
		t.Fatalf("newest point %d, want at most %d and, spliced, the previous answer's newest %d (cut %d)", newest, newestAllowed, firstNewest, cut.Unix())
	}
	// Only the held full read reached VictoriaLogs, once a slot is free.
	slots <- struct{}{}
	await(t, "the full read at VictoriaLogs", func() bool { return held.calls.Load() > before })

	held.release()
	await(t, "the exact answer", func() bool {
		a := chartRequest(t, mux, query, moved.Add(-2*time.Hour), moved, step, true)
		return a.code == http.StatusOK && !a.stale && len(a.warnings) == 0
	})

	// The background read recorded the moved window's answer: the next
	// refresh, while VictoriaLogs holds again, is answered from it.
	held.hold()
	again := moved.Add(30 * time.Second)
	next := within(t, 5*time.Second, func() chartAnswer { return chartRequest(t, mux, query, again.Add(-2*time.Hour), again, step, true) })
	if next.code != http.StatusOK || !next.stale || len(next.warnings) != 1 {
		t.Fatalf("refresh after the background read answered %+v, want a partial answer from its record", next)
	}
}

// An Explore chart, and a Drilldown chart seen for the first time, wait for
// VictoriaLogs and answer exactly.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownChart_FirstViewAndOtherClientsWait(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	rows := extentJSONFixture(now.Add(-6*time.Hour), 6*time.Hour)
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.stored = NewLabelTranslator(LabelStyleUnderscores, nil).ToVL
	shimSrv, _ := newExtentShim(t, srv.Config.Handler)
	held := &holdingVL{inner: shimSrv.Config.Handler}
	heldSrv := httptest.NewServer(held)
	t.Cleanup(heldSrv.Close)
	_, mux := newChartTestProxy(t, heldSrv.URL, 5*time.Minute)
	query := `sum by (app) (count_over_time({app="api"} [10s]))`
	step := 10 * time.Second
	// Explore's chart first: it records nothing for Drilldown.
	if a := chartRequest(t, mux, query, now.Add(-2*time.Hour), now, step, false); a.code != http.StatusOK {
		t.Fatalf("explore answer %+v", a)
	}
	held.hold()
	t.Cleanup(held.release)
	for _, drilldown := range []bool{false, true} {
		done := make(chan chartAnswer, 1)
		go func() {
			done <- chartRequest(t, mux, query, now.Add(-2*time.Hour+time.Minute), now.Add(time.Minute), step, drilldown)
		}()
		select {
		case a := <-done:
			t.Fatalf("drilldown=%v answered %+v while VictoriaLogs held every read", drilldown, a)
		case <-time.After(200 * time.Millisecond):
		}
		held.release()
		if a := <-done; a.code != http.StatusOK || a.stale || len(a.warnings) != 0 {
			t.Fatalf("drilldown=%v answer %+v, want exact", drilldown, a)
		}
		held.hold()
	}
}

// The cache-only evaluation of a cut window gets half the answer budget,
// within [100 ms, 500 ms]: a partial chart answers within 1.5 times the budget
// (the budget plus 100 ms below 200 ms).
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownChart_CutTimeoutFollowsTheBudget(t *testing.T) {
	for budget, want := range map[time.Duration]time.Duration{
		0:                      100 * time.Millisecond,
		50 * time.Millisecond:  100 * time.Millisecond,
		200 * time.Millisecond: 100 * time.Millisecond,
		600 * time.Millisecond: 300 * time.Millisecond,
		time.Second:            500 * time.Millisecond,
		10 * time.Second:       500 * time.Millisecond,
		-1 * time.Millisecond:  100 * time.Millisecond,
	} {
		if got := drilldownCutTimeout(budget); got != want {
			t.Errorf("drilldownCutTimeout(%s) = %s, want %s", budget, got, want)
		}
	}
}

// A Drilldown chart the response cache holds is answered from it as the
// response cache answers every client: at once, exact, with no VictoriaLogs
// call, no detached read and no new record (a hit reads nothing, so the
// chart's record keeps the read start of the answer that read VictoriaLogs).
// A miss is looked up once: the layer's lookup is not repeated by the
// response cache middleware. Both with one name per field and with both
// names answered (the hit then goes through bothNamesLayer).
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownChart_ResponseCacheHitStartsNoRead(t *testing.T) {
	for _, both := range []bool{false, true} {
		t.Run("both-names="+strconv.FormatBool(both), func(t *testing.T) { testDrilldownChartResponseCacheHit(t, both) })
	}
}

func testDrilldownChartResponseCacheHit(t *testing.T, both bool) {
	now := time.Now().Truncate(10 * time.Second)
	rows := extentJSONFixture(now.Add(-6*time.Hour), 6*time.Hour)
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.stored = NewLabelTranslator(LabelStyleUnderscores, nil).ToVL
	held := &holdingVL{inner: srv.Config.Handler}
	heldSrv := httptest.NewServer(held)
	t.Cleanup(heldSrv.Close)
	p, mux := newChartTestProxy(t, heldSrv.URL, 5*time.Minute)
	if both {
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nameMatrixMappings())
		p.labelTranslator.SetFieldMappingLabelMode(FieldMappingLabelModeBoth)
		if !p.labelTranslator.answersBothNames() {
			t.Fatal("the translator does not answer both names")
		}
	}
	compat := cache.New(time.Hour, 1000)
	t.Cleanup(compat.Close)
	p.compatCache = compat
	lookups := func() (n int64) {
		for _, layer := range compat.LayerStats() {
			n += layer.L1.Requests
		}
		return n
	}
	query := `sum by (app) (count_over_time({app="api"} [10s]))`
	step := 10 * time.Second
	first := chartRequest(t, mux, query, now.Add(-2*time.Hour), now, step, true)
	if first.code != http.StatusOK || first.stale || len(first.result) == 0 {
		t.Fatalf("first answer %+v", first)
	}
	if n := lookups(); n != 1 {
		t.Fatalf("a missed Drilldown chart looked the response cache up %d times, want once", n)
	}
	held.hold()
	t.Cleanup(held.release)
	before := held.calls.Load()
	runs := func() float64 {
		return internalOperationCount(p, "drilldown_chart_refresh", "ok") + internalOperationCount(p, "drilldown_chart_refresh", "error") +
			internalOperationCount(p, "drilldown_chart", "exact") + internalOperationCount(p, "drilldown_chart", "partial") +
			internalOperationCount(p, "drilldown_chart", "waited")
	}
	runsBefore := runs()
	got := within(t, 2*time.Second, func() chartAnswer { return chartRequest(t, mux, query, now.Add(-2*time.Hour), now, step, true) })
	if got.code != http.StatusOK || got.stale || len(got.warnings) != 0 {
		t.Fatalf("repeat answered %+v, want the cached exact answer", got)
	}
	gotJSON, _ := json.Marshal(got.result)
	firstJSON, _ := json.Marshal(first.result)
	if string(gotJSON) != string(firstJSON) {
		t.Fatalf("repeat differs from the first answer:\n got %s\nwant %s", gotJSON, firstJSON)
	}
	if calls := held.calls.Load(); calls != before {
		t.Fatalf("a response cache hit made %d VictoriaLogs calls", calls-before)
	}
	if n := runs() - runsBefore; n != 0 {
		t.Fatalf("a response cache hit ran the chart layer's read or record path %v times", n)
	}
}
