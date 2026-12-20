package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A without aggregation over a bare logfmt range function counts its window's distinct lines first (the newest slice
// alone, then the handlers' answer asked beside the whole window's count): past identityWithoutLineCeiling (the cost of the per-line read, far under the folded operands' ceiling) the handlers' answer is the query's and
// the identity's line read is never sent; within it the identity's operand answers (every parsed key a label). The
// verdict is kept on the replica per range function and window length: a window moved back by a step reads no count
// of this route again, past the ceiling the handlers alone answer it.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped, semantics/logfmt-identity-without-busy-service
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
		{"past the ceiling", identityWithoutLineCeiling + 5, true},
		{"within the operand ceiling, past the line ceiling", foldedGroupsSeriesCeiling - 5, true},
		{"within the ceiling", 12, false},
		{"at the ceiling", identityWithoutLineCeiling, false},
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
				// The window's newest slice settles it (the window's own count, asked beside, is cancelled): no line read.
				if n := count(first, "bound"); n < 1 || n > 2 || count(first, "line") != 0 {
					t.Fatalf("calls %v: want the slice's count, the window's cancelled count at most, and no line read", first)
				}
				if strings.Contains(got.Body.String(), `"id"`) {
					t.Fatalf("past the ceiling: %.300s, want the handlers' answer", got.Body.String())
				}
			} else {
				// The window's count and its newest slice's, no more: the identity route's own bound is answered from them
				// (lineBoundCounts), not read again.
				if count(first, "bound") != 2 || count(first, "line") == 0 {
					t.Fatalf("calls %v: want the count, its slice's, and the identity's line read", first)
				}
				if !strings.Contains(got.Body.String(), `"id":"`) {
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

// A sum over a rate or a bytes_rate adds the counts or the bytes of its series and divides the sum by the range once, as
// Loki does: ten series of 0.1 a second add to 0.9999999999999999, six lines a minute over ten series are exactly one a
// second. Any other leaf is asked as it is and divided by nothing (an avg of rates, a sum of counts).
//
// conformance: semantics/logfmt-unterminated-quote-ends-line
func TestLogfmtIdentityWithoutCountsBeforeItDivides(t *testing.T) {
	plan := func(q string) (*templatePipelinePlan, *logqlpkg.RangeAggregation, string) {
		t.Helper()
		expr, ok := sharedLogQLExpr(q)
		if !ok {
			t.Fatalf("%s: not parsed", q)
		}
		leaf, ra := innermostRangeAggregation(expr)
		tp := logfmtFlaggedPlan(context.Background(), expr, false, false)
		if ra == nil || tp == nil {
			t.Fatalf("%s: no range function or plan", q)
		}
		return tp, ra, leaf.String()
	}
	for _, c := range []struct {
		query, leaf string
		seconds     float64
	}{
		{`sum without (pod) (rate({app="ks"} | logfmt [1m]))`, `count_over_time({app="ks"} | logfmt[1m])`, 60},
		{`sum without (pod) (bytes_rate({app="ks"} | logfmt [5m]))`, `bytes_over_time({app="ks"} | logfmt[5m])`, 300},
		{`sum without (pod) (count_over_time({app="ks"} | logfmt [1m]))`, `count_over_time({app="ks"} | logfmt[1m])`, 0},
		{`avg without (pod) (rate({app="ks"} | logfmt [1m]))`, `rate({app="ks"} | logfmt[1m])`, 0},
	} {
		tp, ra, text := plan(c.query)
		gotLeaf, gotSeconds := countingLeaf(tp, ra, text)
		if gotLeaf != c.leaf || gotSeconds != c.seconds {
			t.Errorf("%s: asked %q divided by %v, want %q by %v", c.query, gotLeaf, gotSeconds, c.leaf, c.seconds)
		}
	}

	// Ten series of six lines in the minute: the sum of their rates is 1, not 0.9999999999999999.
	var series []string
	for i := 0; i < 10; i++ {
		series = append(series, fmt.Sprintf(`{"metric":{"app":"ks","pod":"q%d"},"values":[[1700000000,"6"]]}`, i))
	}
	body := []byte(`{"status":"success","data":{"resultType":"matrix","result":[` + strings.Join(series, ",") + `]}}`)
	tp, ra, text := plan(`sum without (pod) (rate({app="ks"} | logfmt [1m]))`)
	_, seconds := countingLeaf(tp, ra, text)
	got := string(aggregateCountedLeaf(body, tp, true, seconds))
	if !strings.Contains(got, `"values":[[1700000000,"1"]]`) {
		t.Fatalf("the sum of ten rates of six lines a minute: %s, want 1", got)
	}
	// The control: the sum of each series' own quotient, which is what the division first gives.
	sum := 0.0
	for i := 0; i < 10; i++ {
		sum += 6.0 / 60
	}
	if sum == 1 {
		t.Fatal("the control no longer differs from 1: the fixture shows nothing")
	}
}

// The identity route's answer of a without aggregation is asked beside the count of the window's distinct lines (its own
// bound waits for that count, it does not read the lines again): its listings run while the count is in flight, where
// the proxy that asks it after the verdict (identityWithoutLeadOff) lists only once the count is back. Within the ceiling the
// answer is the same to the byte and the cache holds the same entries; past it the leaf is cancelled and drained, the
// handlers' answer is the query's, and nothing of the leaf is kept (the entries and bytes equal the control's).
//
// conformance: semantics/logfmt-without-parsed-labels-dropped, semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutAsksTheLeafBesideTheCount(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	type call struct {
		path string
		at   time.Time
		span time.Duration
	}
	for _, tc := range []struct {
		name     string
		distinct int64
		past     bool
	}{
		{"within the ceiling", 12, false},
		{"past the ceiling, within the window's newest slice", identityWithoutLineCeiling + 5, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(control bool) (body string, entries, size int, calls []call) {
				back, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%tc.distinct) }, tc.distinct, time.Minute, 300*time.Millisecond)
				defer back.Close()
				target, _ := url.Parse(back.URL)
				var mu sync.Mutex
				fwd := httputil.NewSingleHostReverseProxy(target)
				front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					raw, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(raw))
					form, _ := url.ParseQuery(string(raw))
					c := call{path: r.URL.Path, at: time.Now()}
					if strings.Contains(form.Get("query"), "count_uniq(") {
						from, _ := parseVLStatsTime(form.Get("start"))
						to, _ := parseVLStatsTime(form.Get("end"))
						c.span = time.Duration(to - from)
					}
					mu.Lock()
					calls = append(calls, c)
					mu.Unlock()
					if c.span > 0 && c.span <= identityWithoutSlice+time.Second {
						// The newest slice's count answers at once; the window's count (delayed) is still in flight.
						_, _ = fmt.Fprintf(w, `{"n":"%d"}`+"\n", tc.distinct)
						return
					}
					fwd.ServeHTTP(w, r)
				}))
				defer front.Close()
				p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
				})
				if err != nil {
					t.Fatal(err)
				}
				p.identityWithoutLeadOff = control
				defer closeTestProxy(p)
				end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
				params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				if rec.Code != http.StatusOK {
					t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
				}
				entries, size = p.cache.Size()
				return rec.Body.String(), entries, size, calls
			}
			body, entries, size, calls := run(false)
			wantBody, wantEntries, wantSize, _ := run(true)
			if body != wantBody {
				t.Fatalf("the answer differs from the control's (the leaf asked after the verdict):\n got  %.300s\n want %.300s", body, wantBody)
			}
			if entries != wantEntries || size != wantSize {
				t.Fatalf("cache holds %d entries, %d bytes; the control holds %d, %d", entries, size, wantEntries, wantSize)
			}
			if tc.past {
				if strings.Contains(body, `"id"`) {
					t.Fatalf("past the ceiling: %.300s, want the handlers' answer", body)
				}
				return
			}
			// The whole window's count (the longest) is in flight when the leaf's listing is asked.
			var whole call
			for _, c := range calls {
				if c.span > whole.span {
					whole = c
				}
			}
			listed := false
			for _, c := range calls {
				if c.path == "/select/logsql/field_names" && c.at.After(whole.at) && c.at.Before(whole.at.Add(250*time.Millisecond)) {
					listed = true
				}
			}
			if !listed {
				t.Fatalf("calls %v: want the leaf's field listing asked while the window's count is in flight", calls)
			}
		})
	}
}

// The handlers' answer is asked beside the window's count only when the window's newest slice holds a quarter of the
// ceiling's lines or more: a slice well under it is a window that holds the ceiling's lines or fewer, and the handlers'
// read beside would only share the backend's time with the count and the listings. A window past the ceiling after all
// is answered by the handlers once the count is back, with the same answer as when they are asked beside.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped, semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutAsksTheHandlersBesideOnlyForABusySlice(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	handlersAsked := func(calls []string) bool {
		for _, c := range calls {
			if strings.HasPrefix(c, "other") {
				return true
			}
		}
		return false
	}
	// The slice count and the whole window's count answer the same number, so the slice settles a window past the
	// ceiling by itself: only the counts of a slice under the ceiling reach the whole window's count here.
	for _, tc := range []struct {
		name     string
		distinct int64
		beside   bool
	}{
		{"a quiet slice", identityWithoutHedgeLines - 1, false},
		{"a busy slice within the ceiling", identityWithoutHedgeLines, true},
		{"a slice at the ceiling", identityWithoutLineCeiling, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, calls := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%tc.distinct) }, tc.distinct, time.Minute, 0)
			defer srv.Close()
			// A busy slice's window count is held until the handlers' read has reached the backend (they are asked
			// beside it), so the answer does not depend on how fast the two run.
			target, _ := url.Parse(srv.URL)
			fwd := httputil.NewSingleHostReverseProxy(target)
			seen := make(chan struct{})
			var once sync.Once
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(raw))
				form, _ := url.ParseQuery(string(raw))
				query := form.Get("query")
				switch {
				case r.URL.Path == "/select/logsql/stats_query_range" && !strings.Contains(query, "_msg) count() as c"):
					once.Do(func() { close(seen) })
				case tc.beside && strings.Contains(query, "count_uniq("):
					from, _ := parseVLStatsTime(form.Get("start"))
					to, _ := parseVLStatsTime(form.Get("end"))
					if time.Duration(to-from) > identityWithoutSlice+time.Second {
						select {
						case <-seen:
						case <-time.After(10 * time.Second):
						}
					}
				}
				fwd.ServeHTTP(w, r)
			}))
			defer front.Close()
			p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
			}
			if got := handlersAsked(calls()); got != tc.beside {
				t.Fatalf("handlers asked = %v, want %v (calls %v)", got, tc.beside, calls())
			}
		})
	}
	t.Run("a quiet slice of a window past the ceiling is answered by the handlers after the count", func(t *testing.T) {
		// The newest slice counts few lines, the window many: the handlers are asked once the whole count is back.
		var window atomic.Bool
		srv, calls := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k) }, identityWithoutLineCeiling+5, time.Minute, 0)
		defer srv.Close()
		target, _ := url.Parse(srv.URL)
		fwd := httputil.NewSingleHostReverseProxy(target)
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			form, _ := url.ParseQuery(string(raw))
			if strings.Contains(form.Get("query"), "count_uniq(") {
				from, _ := parseVLStatsTime(form.Get("start"))
				to, _ := parseVLStatsTime(form.Get("end"))
				if time.Duration(to-from) <= identityWithoutSlice+time.Second {
					_, _ = w.Write([]byte(`{"n":"7"}` + "\n")) // the newest slice: seven lines
					return
				}
				window.Store(true)
			}
			fwd.ServeHTTP(w, r)
		}))
		defer front.Close()
		p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
		params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
		}
		if !window.Load() || !handlersAsked(calls()) {
			t.Fatalf("the whole window's count was read = %v, the handlers asked = %v: want both (calls %v)", window.Load(), handlersAsked(calls()), calls())
		}
		if strings.Contains(rec.Body.String(), `"id"`) {
			t.Fatalf("past the ceiling: %.300s, want the handlers' answer", rec.Body.String())
		}
	})
}

// The window's count starts beside the newest slice's, not after it (a window within the ceiling does not wait for the
// slice), and an empty slice, which says nothing of the window, asks the handlers beside the count as a busy one does.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped, semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutCountsTheWindowBesideTheSlice(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`
	run := func(t *testing.T, sliceLines int, distinct int64, holdSliceForWindow, holdWindowForHandlers bool) (calls []string, body string) {
		srv, backendCalls := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }, distinct, time.Minute, 0)
		defer srv.Close()
		target, _ := url.Parse(srv.URL)
		fwd := httputil.NewSingleHostReverseProxy(target)
		windowSeen := make(chan struct{})
		handlersSeen := make(chan struct{})
		var onceW, onceH sync.Once
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			form, _ := url.ParseQuery(string(raw))
			query := form.Get("query")
			switch {
			case r.URL.Path == "/select/logsql/stats_query_range" && !strings.Contains(query, "_msg) count() as c"):
				onceH.Do(func() { close(handlersSeen) })
			case strings.Contains(query, "count_uniq("):
				from, _ := parseVLStatsTime(form.Get("start"))
				to, _ := parseVLStatsTime(form.Get("end"))
				if time.Duration(to-from) <= identityWithoutSlice+time.Second {
					if holdSliceForWindow {
						select {
						case <-windowSeen:
						case <-time.After(10 * time.Second):
						}
					}
					_, _ = fmt.Fprintf(w, `{"n":"%d"}`+"\n", sliceLines)
					return
				}
				onceW.Do(func() { close(windowSeen) })
				if holdWindowForHandlers {
					select {
					case <-handlersSeen:
					case <-time.After(10 * time.Second):
					}
				}
			}
			fwd.ServeHTTP(w, r)
		}))
		defer front.Close()
		p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
		params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
		}
		return backendCalls(), rec.Body.String()
	}
	t.Run("the window's count is asked while the slice's is still in flight", func(t *testing.T) {
		start := time.Now()
		run(t, 7, 12, true, false)
		if time.Since(start) > 8*time.Second {
			t.Fatal("the slice's count waited for the window's count to be asked: the counts are not asked together")
		}
	})
	t.Run("a slice past the ceiling settles the window and cancels its count", func(t *testing.T) {
		calls, body := run(t, identityWithoutLineCeiling+5, identityWithoutLineCeiling+5, false, false)
		if strings.Contains(body, `"id"`) {
			t.Fatalf("past the ceiling: %.300s, want the handlers' answer", body)
		}
		for _, c := range calls {
			if strings.HasPrefix(c, "line") {
				t.Fatalf("calls %v: a line read of a window the slice settled", calls)
			}
		}
	})
	t.Run("an empty slice asks the handlers beside the count", func(t *testing.T) {
		calls, body := run(t, 0, identityWithoutLineCeiling+5, false, true)
		asked := false
		for _, c := range calls {
			asked = asked || strings.HasPrefix(c, "other")
		}
		if !asked || strings.Contains(body, `"id"`) {
			t.Fatalf("handlers asked = %v, want true and the handlers' answer (calls %v, body %.200s)", asked, calls, body)
		}
	})
}
