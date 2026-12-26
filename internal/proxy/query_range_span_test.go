package proxy

import (
	"context"
	"encoding/json"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// newSpanTestProxy runs the windowed log path with the production defaults
// (newLeadWindowProxy) and -query-range-span-max=spanMax.
func newSpanTestProxy(t *testing.T, backendURL string, spanMax time.Duration, c *cache.Cache, mutate func(*Config)) *Proxy {
	t.Helper()
	if c == nil {
		c = cache.New(60*time.Second, 50000)
		t.Cleanup(c.Close) // after the proxy's Shutdown (cleanups run last-in first-out)
	}
	cfg := Config{
		BackendURL:                      backendURL,
		Cache:                           c,
		LogLevel:                        "error",
		QueryRangeWindowingEnabled:      true,
		QueryRangeSplitInterval:         time.Hour,
		QueryRangeMaxParallel:           2,
		QueryRangeAdaptiveParallel:      true,
		QueryRangeParallelMin:           2,
		QueryRangeParallelMax:           8,
		QueryRangeLatencyTarget:         1500 * time.Millisecond,
		QueryRangeLatencyBackoff:        3 * time.Second,
		QueryRangeAdaptiveCooldown:      30 * time.Second,
		QueryRangeErrorBackoffThreshold: 0.02,
		QueryRangeFreshness:             10 * time.Minute,
		QueryRangeHistoryCacheTTL:       24 * time.Hour,
		QueryRangePrefilterIndexStats:   true,
		QueryRangePrefilterMinWindows:   8,
		QueryRangeStreamAwareBatching:   true,
		QueryRangeExpensiveHitThreshold: 2000,
		QueryRangeExpensiveMaxParallel:  1,
		QueryRangeAlignWindows:          true,
		QueryRangeWindowTimeout:         20 * time.Second,
		QueryRangeSpanMax:               spanMax,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatalf("failed to create proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func spanAsk(t *testing.T, ctx context.Context, p *Proxy, query string, start, end time.Time, limit int, direction string) *httptest.ResponseRecorder {
	t.Helper()
	q := url.Values{}
	q.Set("query", query)
	q.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	q.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	q.Set("limit", strconv.Itoa(limit))
	if direction != "" {
		q.Set("direction", direction)
	}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)
	return rec
}

// spanCanonicalAnswer is a query_range answer with its stream label maps in
// key order (the proxy writes them in map order) and without the request's
// own statistics: what two answers must share to be the same answer.
func spanCanonicalAnswer(body []byte) string {
	var v map[string]any
	if err := json.Unmarshal(body, &v); err != nil {
		return string(body)
	}
	if data, ok := v["data"].(map[string]any); ok {
		delete(data, "stats")
	}
	out, _ := json.Marshal(v)
	return string(out)
}

// spanTestRows builds rows over [from, to) hour by hour, each hour empty,
// sparse or dense, with rows on the last nanosecond of an hour, rows sharing
// a timestamp and rows VictoriaLogs answers that the proxy cannot decode.
func spanTestRows(rng *rand.Rand, from, to time.Time) ([]int64, map[int64]bool) {
	var rows []int64
	undecodable := map[int64]bool{}
	for h := from.Truncate(time.Hour); h.Before(to); h = h.Add(time.Hour) {
		n := 0
		switch rng.Intn(4) {
		case 1:
			n = 1 + rng.Intn(5)
		case 2:
			n = 20 + rng.Intn(60)
		case 3:
			n = 300 + rng.Intn(900)
		}
		for k := 0; k < n; k++ {
			ts := h.UnixNano() + rng.Int63n(int64(time.Hour))
			rows = append(rows, ts)
			switch rng.Intn(40) {
			case 0:
				rows = append(rows, ts) // a tie
			case 1:
				undecodable[ts] = true
			}
		}
		if rng.Intn(3) == 0 {
			rows = append(rows, h.Add(time.Hour).UnixNano()-1) // the hour's last nanosecond
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i] < rows[j] })
	return rows, undecodable
}

// TestQueryRangeSpanReadsAnswerLikeWindowReads holds span reads to the
// window reads they replace: over random data (empty, sparse and dense
// hours, rows on a window's last nanosecond, equal timestamps, undecodable
// rows), ranges, directions and limits, the answer is byte for byte the same
// and VictoriaLogs gets no more calls.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanReadsAnswerLikeWindowReads(t *testing.T) {
	now := time.Now().UTC()
	for seed := int64(1); seed <= 150; seed++ {
		spanCompareWithWindowReads(t, now, seed)
	}
}

// TestQueryRangeSpanReadsUnplacedCut replays the case where a span stops at
// its limit on a row the proxy cannot decode, so the span cannot place its
// cut: the windows it covered are then read window by window, not spanned
// again over the same row (seed 134 at 52m28.616075s past the hour: once
// three spans and three window reads, 6 rows from VictoriaLogs where window
// reads get 4).
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanReadsUnplacedCut(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour).Add(52*time.Minute + 28616075*time.Microsecond)
	window, span := spanCompareWithWindowReads(t, now, 134)
	if span.spans != 1 || span.rows > window.rows {
		t.Fatalf("span reads made %d spans and got %d rows from VictoriaLogs, window reads %d rows; want one span and no more rows", span.spans, span.rows, window.rows)
	}
}

// spanReadCounts is what VictoriaLogs answered one request.
type spanReadCounts struct {
	calls, rows, spans int64
}

// spanCompareWithWindowReads asks the case of seed (over data ending at now)
// with window reads and with span reads: the answer is byte for byte the same,
// VictoriaLogs gets no more calls and at most one limit's worth more rows.
func spanCompareWithWindowReads(t *testing.T, now time.Time, seed int64) (window, span spanReadCounts) {
	t.Helper()
	limits := []int{1, 7, 100, 1000}
	rng := rand.New(rand.NewSource(seed))
	rows, undecodable := spanTestRows(rng, now.Add(-80*time.Hour), now)
	end := now.Add(-time.Duration(rng.Int63n(int64(30 * time.Hour))))
	if rng.Intn(3) == 0 {
		end = now
	}
	width := time.Duration(1+rng.Intn(48))*time.Hour + time.Duration(rng.Int63n(int64(time.Hour)))
	start := end.Add(-width)
	limit := limits[rng.Intn(len(limits))]
	direction := ""
	if rng.Intn(3) == 0 {
		direction = "forward"
	}
	var bodies [2]string
	var got [2]spanReadCounts
	for k, spanMax := range []time.Duration{0, 24 * time.Hour} {
		vl := &slowVL{rows: rows, selectorRows: rows, undecodable: undecodable}
		srv := httptest.NewServer(vl)
		p := newSpanTestProxy(t, srv.URL, spanMax, nil, nil)
		rec := spanAsk(t, context.Background(), p, `{app="svc"}`, start, end, limit, direction)
		srv.Close()
		if rec.Code != http.StatusOK {
			t.Fatalf("seed %d span=%s: status %d: %s", seed, spanMax, rec.Code, rec.Body.String())
		}
		bodies[k] = spanCanonicalAnswer(rec.Body.Bytes())
		got[k] = spanReadCounts{calls: vl.reads.Load() + vl.hits.Load(), rows: vl.rowsReturned.Load(), spans: vl.spanReads.Load()}
	}
	if bodies[0] != bodies[1] {
		t.Fatalf("seed %d now %s (%s..%s, limit %d, %q): span reads answer differently\nwindow reads: %.600s\nspan reads:   %.600s",
			seed, now.Format(time.RFC3339Nano), start.Format(time.RFC3339), end.Format(time.RFC3339), limit, direction, bodies[0], bodies[1])
	}
	// A span that reaches the limit inside a window answers part of that
	// window, which is then read on its own with the whole limit (so it is
	// kept): at most one limit's worth of rows more than window reads.
	if got[1].rows > got[0].rows+int64(limit) {
		t.Errorf("seed %d now %s (%s, limit %d, %q): span reads got %d rows from VictoriaLogs, window reads %d", seed, now.Format(time.RFC3339Nano), width, limit, direction, got[1].rows, got[0].rows)
	}
	if got[1].calls > got[0].calls {
		t.Errorf("seed %d now %s (%s, limit %d, %q): span reads made %d VictoriaLogs calls, window reads %d", seed, now.Format(time.RFC3339Nano), width, limit, direction, got[1].calls, got[0].calls)
	}
	return got[0], got[1]
}

// TestQueryRangeSpanReadsSparseRangeCalls pins the calls of a sparse 24h log
// query: the first window, then one span read for the other 24 windows, no
// /hits prefilter; and windows the span proved complete are reused.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanReadsSparseRangeCalls(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Hour).Add(30 * time.Minute)
	var rows []int64
	for h := now.Add(-48 * time.Hour).Truncate(time.Hour); h.Before(now); h = h.Add(4 * time.Hour) {
		rows = append(rows, h.Add(7*time.Minute).UnixNano())
	}
	vl := &slowVL{rows: rows, selectorRows: rows}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	p := newSpanTestProxy(t, srv.URL, 24*time.Hour, nil, nil)
	end := now.Add(-2 * time.Hour)
	rec := spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-24*time.Hour), end, 1000, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if reads, hits, spans := vl.reads.Load(), vl.hits.Load(), vl.spanReads.Load(); reads != 2 || hits != 0 || spans != 1 {
		t.Fatalf("got %d reads (%d spans) and %d /hits calls, want the first window and one span", reads, spans, hits)
	}
	if !strings.Contains(collectMetricsText(t, p.metrics), "loki_vl_proxy_window_span_read_total 1") {
		t.Fatalf("span read not counted")
	}
	// The same range moved by a minute: the response cache misses, every
	// window the span proved complete comes from the window cache; only the
	// first window (its start moved) and the new last one are read.
	vl.resetCounts()
	rec = spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-24*time.Hour+time.Minute), end.Add(time.Minute), 1000, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if reads := vl.reads.Load(); reads > 2 {
		t.Fatalf("moved range read %d windows, want at most the two edge windows", reads)
	}
}

// TestQueryRangeSpanKeepsWindowsAsWindowReads holds the window cache entries a
// span writes to the ones window reads write: a proxy reading windows one by
// one (-query-range-span-max=0, as an older replica of the fleet does) that
// shares the cache answers a moved range from the span's windows, reading
// only the edge windows, and answers as it does from its own reads.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanKeepsWindowsAsWindowReads(t *testing.T) {
	now := time.Now().UTC()
	// 20 lines an hour with a few equal timestamps: the range holds fewer
	// lines than the limit, so the span reads every window in full.
	var rows []int64
	for ts := now.Add(-40 * time.Hour); ts.Before(now); ts = ts.Add(3 * time.Minute) {
		rows = append(rows, ts.UnixNano())
		if ts.Minute()%30 == 0 {
			rows = append(rows, ts.UnixNano())
		}
	}
	undecodable := map[int64]bool{rows[len(rows)/2]: true}
	// Half past the hour: the range moved by a minute keeps its window
	// bounds, so only the two edge windows change.
	end := now.Add(-3 * time.Hour).Truncate(time.Hour).Add(30 * time.Minute)
	const query = `{app="svc"} |= "line"`
	moved := func(p *Proxy) *httptest.ResponseRecorder {
		return spanAsk(t, context.Background(), p, query, end.Add(-30*time.Hour+time.Minute), end.Add(time.Minute), 5000, "")
	}

	shared := cache.New(60*time.Second, 50000)
	vl := &slowVL{rows: rows, selectorRows: rows, undecodable: undecodable}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	spanProxy := newSpanTestProxy(t, srv.URL, 24*time.Hour, shared, nil)
	if rec := spanAsk(t, context.Background(), spanProxy, query, end.Add(-30*time.Hour), end, 5000, ""); rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if vl.spanReads.Load() == 0 {
		t.Fatal("no span read")
	}
	vl.resetCounts()
	windowProxy := newSpanTestProxy(t, srv.URL, 0, shared, nil)
	got := moved(windowProxy)
	if got.Code != http.StatusOK {
		t.Fatalf("status %d", got.Code)
	}
	// Only the two edge windows: every other window comes from the span.
	if reads := vl.reads.Load(); reads > 2 {
		t.Fatalf("window reads after a span read %d windows (and %d /hits calls), want at most the two edge windows", reads, vl.hits.Load())
	}

	freshVL := &slowVL{rows: rows, selectorRows: rows, undecodable: undecodable}
	freshSrv := httptest.NewServer(freshVL)
	defer freshSrv.Close()
	want := moved(newSpanTestProxy(t, freshSrv.URL, 0, nil, nil))
	if spanCanonicalAnswer(got.Body.Bytes()) != spanCanonicalAnswer(want.Body.Bytes()) {
		t.Fatalf("answer from span-kept windows differs\nwant %.400s\ngot  %.400s", want.Body.String(), got.Body.String())
	}
}

// TestQueryRangeSpanFallsBackWhenVictoriaLogsGivesUp holds a span VictoriaLogs
// cannot answer in time (its -search.maxQueryDuration answers 503) to
// window reads for the rest of the request, with the same answer.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanFallsBackWhenVictoriaLogsGivesUp(t *testing.T) {
	now := time.Now().UTC()
	rng := rand.New(rand.NewSource(11))
	rows, _ := spanTestRows(rng, now.Add(-30*time.Hour), now)
	end := now.Add(-time.Hour)
	ask := func(spanMax, failOver time.Duration) (string, *slowVL) {
		vl := &slowVL{rows: rows, selectorRows: rows, failOver: failOver}
		srv := httptest.NewServer(vl)
		defer srv.Close()
		p := newSpanTestProxy(t, srv.URL, spanMax, nil, nil)
		rec := spanAsk(t, context.Background(), p, `{app="svc"} |= "line"`, end.Add(-20*time.Hour), end, 5000, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("span=%s failOver=%s: status %d: %s", spanMax, failOver, rec.Code, rec.Body.String())
		}
		return spanCanonicalAnswer(rec.Body.Bytes()), vl
	}
	want, _ := ask(0, 0)
	got, vl := ask(24*time.Hour, 5*time.Hour)
	if got != want {
		t.Fatalf("answer after falling back differs\nwant %.400s\ngot  %.400s", want, got)
	}
	if vl.spanReads.Load() == 0 {
		t.Fatal("no span was tried")
	}
}

// TestQueryRangeSpanStopsOnCancel holds a span read to the request's context.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanStopsOnCancel(t *testing.T) {
	now := time.Now().UTC()
	vl := &slowVL{latency: 300 * time.Millisecond}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	p := newSpanTestProxy(t, srv.URL, 24*time.Hour, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 450*time.Millisecond)
	defer cancel()
	began := time.Now()
	rec := spanAsk(t, ctx, p, `{app="svc"}`, now.Add(-24*time.Hour), now.Add(-time.Hour), 1000, "")
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("cancelled request took %s", took)
	}
	if rec.Code == http.StatusOK {
		t.Fatalf("cancelled request answered 200")
	}
}

// TestQueryRangeSpanSkipsLabelFilterRefill keeps window reads for queries
// whose label filter refills rows per window.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanSkipsLabelFilterRefill(t *testing.T) {
	now := time.Now().UTC()
	vl := &slowVL{}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	p := newSpanTestProxy(t, srv.URL, 24*time.Hour, nil, func(cfg *Config) {
		cfg.LabelStyle, cfg.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
	})
	if !p.lokiCompatibleProfile() {
		t.Fatal("not the Loki-compatible profile")
	}
	rec := spanAsk(t, context.Background(), p, `{app="svc"} | logfmt | pod="1"`, now.Add(-24*time.Hour), now.Add(-time.Hour), 1000, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if spans := vl.spanReads.Load(); spans != 0 {
		t.Fatalf("label-filter query read %d spans", spans)
	}
}

func TestQueryRangeSpanWindowIndex(t *testing.T) {
	// Windows are read from their start up to their end left out (halfOpenQueryRangeWindows).
	asc := []queryRangeWindow{{0, 10}, {10, 20}, {20, 30}}
	desc := []queryRangeWindow{{20, 30}, {10, 20}, {0, 10}}
	for _, c := range []struct {
		ts        int64
		asc, desc int
	}{{-1, -1, -1}, {0, 0, 2}, {9, 0, 2}, {10, 1, 1}, {19, 1, 1}, {20, 2, 0}, {29, 2, 0}, {30, -1, -1}} {
		if got := queryRangeSpanWindowIndex(asc, c.ts); got != c.asc {
			t.Errorf("asc ts %d: got %d want %d", c.ts, got, c.asc)
		}
		if got := queryRangeSpanWindowIndex(desc, c.ts); got != c.desc {
			t.Errorf("desc ts %d: got %d want %d", c.ts, got, c.desc)
		}
	}
	if queryRangeSpanWindowIndex(nil, 1) != -1 {
		t.Error("empty span")
	}
}

func TestLineCountingReader(t *testing.T) {
	for in, want := range map[string]int{"": 0, "{}\n": 1, "{}\n{}": 2, "{}\n{}\n": 2, "{}\r\n{}\r\n": 2} {
		c := &lineCountingReader{r: strings.NewReader(in)}
		buf := make([]byte, 1)
		for {
			if _, err := c.Read(buf); err != nil {
				break
			}
		}
		if c.rows() != want {
			t.Errorf("%q: got %d rows want %d", in, c.rows(), want)
		}
	}
}

func TestQueryRangeSpanBatch(t *testing.T) {
	p := newSpanTestProxy(t, "http://127.0.0.1:1", 24*time.Hour, nil, nil) // parallel 2
	h := int64(time.Hour)
	windows := make([]queryRangeWindow, 30)
	for i := range windows {
		windows[i] = queryRangeWindow{startNs: int64(30-i) * h, endNs: int64(31-i)*h - 1}
	}
	for _, c := range []struct {
		name                     string
		i, lines, remaining, win int
		size                     int
		span                     bool
	}{
		{"no lines yet: one full span", 1, 0, 1000, 24, 24, true},
		{"short tail: the windows left", 20, 0, 1000, 24, 10, true},
		{"one span covers the need", 1, 100, 1000, 24, 24, true},
		{"dense: window reads", 1, 600, 1000, 24, 0, false},
		{"need equals parallel: window reads", 1, 500, 1000, 24, 0, false},
		{"spans of one window: off", 1, 0, 1000, 1, 0, false},
		{"one window left", 29, 0, 1000, 24, 0, false},
		{"limit met", 1, 0, 0, 24, 0, false},
	} {
		size, span := p.queryRangeSpanBatch(windows, c.i, c.lines, c.remaining, c.win)
		if size != c.size || span != c.span {
			t.Errorf("%s: got (%d, %v) want (%d, %v)", c.name, size, span, c.size, c.span)
		}
	}
}

// BenchmarkQueryRangeSpanSparse24h measures a cold sparse 24h log query
// (4 lines in every 4th hour) through the proxy against an in-process fake
// VictoriaLogs with no latency: window reads and the /hits prefilter
// (span-max=0) against span reads (span-max=24h). Proxy setup is untimed.
func BenchmarkQueryRangeSpanSparse24h(b *testing.B) {
	now := time.Now().UTC()
	var rows []int64
	for h := now.Add(-30 * time.Hour).Truncate(time.Hour); h.Before(now); h = h.Add(4 * time.Hour) {
		for k := 0; k < 4; k++ {
			rows = append(rows, h.Add(time.Duration(k)*15*time.Minute+7*time.Second).UnixNano())
		}
	}
	vl := &slowVL{rows: rows, selectorRows: rows}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	end := now.Add(-time.Hour)
	for _, spanMax := range []time.Duration{0, 24 * time.Hour} {
		b.Run("span-max="+spanMax.String(), func(b *testing.B) {
			t := &testing.T{}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				p := newSpanBenchProxy(b, srv.URL, spanMax)
				b.StartTimer()
				rec := spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-24*time.Hour), end, 1000, "")
				b.StopTimer()
				if rec.Code != http.StatusOK {
					b.Fatalf("status %d", rec.Code)
				}
				_ = p.Shutdown(context.Background())
				b.StartTimer()
			}
		})
	}
}

func newSpanBenchProxy(b *testing.B, backendURL string, spanMax time.Duration) *Proxy {
	b.Helper()
	p, err := New(Config{
		BackendURL: backendURL, Cache: cache.New(60*time.Second, 50000), LogLevel: "error",
		QueryRangeWindowingEnabled: true, QueryRangeSplitInterval: time.Hour, QueryRangeMaxParallel: 2,
		QueryRangeAdaptiveParallel: true, QueryRangeParallelMin: 2, QueryRangeParallelMax: 8,
		QueryRangeLatencyTarget: 1500 * time.Millisecond, QueryRangeLatencyBackoff: 3 * time.Second,
		QueryRangeAdaptiveCooldown: 30 * time.Second, QueryRangeErrorBackoffThreshold: 0.02,
		QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
		QueryRangePrefilterIndexStats: true, QueryRangePrefilterMinWindows: 8, QueryRangeStreamAwareBatching: true,
		QueryRangeExpensiveHitThreshold: 2000, QueryRangeExpensiveMaxParallel: 1, QueryRangeAlignWindows: true,
		QueryRangeWindowTimeout: 20 * time.Second, QueryRangeSpanMax: spanMax,
	})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// TestQueryRangeSpanRereadsOnlyTheWindowOfATiedCut pins the read after a span
// whose cut falls on equal timestamps: only the window of the cut is read
// on its own (full limit), never the windows after it.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanRereadsOnlyTheWindowOfATiedCut(t *testing.T) {
	end := time.Now().UTC().Add(-3 * time.Hour).Truncate(time.Hour)
	var rows []int64
	for h := 1; h <= 24; h++ {
		base := end.Add(-time.Duration(h) * time.Hour)
		for m := 1; m <= 10; m++ {
			rows = append(rows, base.Add(time.Duration(m)*time.Minute).UnixNano())
		}
	}
	// Window 6 (the seventh newest) holds two lines at minute 6: with a
	// limit of 65 the 55th and 56th lines the span answers share that
	// timestamp.
	rows = append(rows, end.Add(-7*time.Hour+6*time.Minute).UnixNano())
	sort.Slice(rows, func(i, j int) bool { return rows[i] < rows[j] })
	run := func(spanMax time.Duration) (string, *slowVL) {
		vl := &slowVL{rows: rows, selectorRows: rows}
		srv := httptest.NewServer(vl)
		defer srv.Close()
		p := newSpanTestProxy(t, srv.URL, spanMax, nil, nil)
		rec := spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-24*time.Hour), end, 65, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
		return spanCanonicalAnswer(rec.Body.Bytes()), vl
	}
	want, _ := run(0)
	got, vl := run(24 * time.Hour)
	if got != want {
		t.Fatalf("answer differs\nwant %.300s\ngot  %.300s", want, got)
	}
	if reads, spans, hits := vl.reads.Load(), vl.spanReads.Load(), vl.hits.Load(); reads != 3 || spans != 1 || hits != 0 {
		t.Fatalf("got %d reads (%d spans), %d /hits calls; want the first window, one span and the window of the cut", reads, spans, hits)
	}
}

// TestQueryRangeSpanTimesOutLikeAWindow holds a span VictoriaLogs does not
// answer to the per-window timeout (-query-range-window-timeout): the span
// gives up as a window read would, the batch back-off narrows it to window
// reads, and the answer (with or without -query-range-partial-responses) is
// the one window reads give.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanTimesOutLikeAWindow(t *testing.T) {
	now := time.Now().UTC()
	rng := rand.New(rand.NewSource(5))
	rows, _ := spanTestRows(rng, now.Add(-30*time.Hour), now)
	end := now.Add(-time.Hour)
	for _, partial := range []bool{false, true} {
		ask := func(spanMax time.Duration) (*httptest.ResponseRecorder, *slowVL) {
			vl := &slowVL{rows: rows, selectorRows: rows, spanDelay: 2 * time.Second}
			srv := httptest.NewServer(vl)
			defer srv.Close()
			p := newSpanTestProxy(t, srv.URL, spanMax, nil, func(cfg *Config) {
				cfg.QueryRangeWindowTimeout = 150 * time.Millisecond
				cfg.QueryRangePartialResponses = partial
			})
			return spanAsk(t, context.Background(), p, `{app="svc"} |= "line"`, end.Add(-20*time.Hour), end, 5000, ""), vl
		}
		want, _ := ask(0)
		began := time.Now()
		got, vl := ask(24 * time.Hour)
		took := time.Since(began)
		if got.Code != want.Code || spanCanonicalAnswer(got.Body.Bytes()) != spanCanonicalAnswer(want.Body.Bytes()) {
			t.Fatalf("partial=%v: span path answered %d, window reads %d\ngot  %.300s\nwant %.300s", partial, got.Code, want.Code, got.Body.String(), want.Body.String())
		}
		if got.Header().Get("X-Loki-VL-Partial-Response") != want.Header().Get("X-Loki-VL-Partial-Response") {
			t.Fatalf("partial=%v: partial-response header differs", partial)
		}
		if vl.spanReads.Load() == 0 {
			t.Fatalf("partial=%v: no span was tried", partial)
		}
		if took > 15*time.Second {
			t.Fatalf("partial=%v: took %s", partial, took)
		}
	}
}

// TestQueryRangeSpanWindowReadsKeepTheExpensiveCap holds the window reads of
// span mode (when the first window shows the limit needs few windows) to
// -query-range-expensive-max-parallel: with no /hits estimates every window
// may be expensive, so a quiet first window followed by dense hours never
// gets more rows from VictoriaLogs or more reads at once than the
// prefilter path.
// conformance: semantics/query-range-span-reads
func TestQueryRangeSpanWindowReadsKeepTheExpensiveCap(t *testing.T) {
	end := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Hour).Add(20 * time.Minute)
	var rows []int64
	// The first (partial) window: 200 lines in 20 minutes, 600 lines/h.
	for ts := end.Add(-20 * time.Minute); ts.Before(end); ts = ts.Add(6 * time.Second) {
		rows = append(rows, ts.UnixNano())
	}
	// Older hours: 3000 lines/h.
	for ts := end.Add(-12 * time.Hour); ts.Before(end.Add(-20 * time.Minute)); ts = ts.Add(1200 * time.Millisecond) {
		rows = append(rows, ts.UnixNano())
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i] < rows[j] })
	run := func(spanMax time.Duration) (string, *slowVL) {
		vl := &slowVL{rows: rows, selectorRows: rows, latency: 20 * time.Millisecond}
		srv := httptest.NewServer(vl)
		defer srv.Close()
		p := newSpanTestProxy(t, srv.URL, spanMax, nil, nil)
		rec := spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-10*time.Hour), end, 1000, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
		return spanCanonicalAnswer(rec.Body.Bytes()), vl
	}
	want, off := run(0)
	got, on := run(24 * time.Hour)
	if got != want {
		t.Fatalf("answer differs")
	}
	if on.rowsReturned.Load() > off.rowsReturned.Load() || on.maxInflight.Load() > off.maxInflight.Load() {
		t.Fatalf("span mode got %d rows with %d reads at once, the prefilter path %d rows with %d at once",
			on.rowsReturned.Load(), on.maxInflight.Load(), off.rowsReturned.Load(), off.maxInflight.Load())
	}
	if on.hits.Load() != 0 {
		t.Fatalf("span mode sent %d /hits calls", on.hits.Load())
	}
}
