package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A part of a request asked beside the count of its window's distinct lines waits for that count, whichever goroutine
// runs first: the leaf of a query the proxy found neutral on its last request, and the identity route's answer of a
// without aggregation. The first count to register is held back, as a busy processor holds it back; VictoriaLogs gets
// the counts it gets without the hold (before, the leaf sent a narrower count of its own first, which does not tell for
// the window, and the lines were counted twice), and the answer is the same.
//
// conformance: quality/line-count-asked-twice-when-busy
func TestLineCountRegistersBeforeThePartsAskedBesideIt(t *testing.T) {
	for _, tc := range []struct{ name, q string }{
		{"neutral leaf", `sum without (app) (count_over_time({app="a"} | logfmt --strict [1m]))`},
		{"without lead", `sum without (app) (count_over_time({app="a"} | logfmt [1m]))`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			run := func(hold bool) (body string, counts int64) {
				back, _ := logfmtIdentityRepeatBackend(t, 20, 5*time.Second)
				defer back.Close()
				target, _ := url.Parse(back.URL)
				fwd := httputil.NewSingleHostReverseProxy(target)
				var sent atomic.Int64
				front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					raw, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(strings.NewReader(string(raw)))
					form, _ := url.ParseQuery(string(raw))
					if strings.Contains(form.Get("query")+r.URL.Query().Get("query"), "count_uniq(") {
						sent.Add(1)
					}
					fwd.ServeHTTP(w, r)
				}))
				defer front.Close()
				p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
				if err != nil {
					t.Fatal(err)
				}
				defer closeTestProxy(p)
				ask := func(at time.Time, ctx context.Context) string {
					params := url.Values{"query": {tc.q}, "start": {fmt.Sprint(at.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(at.UnixNano())}, "step": {"60"}}
					rec := httptest.NewRecorder()
					p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil).WithContext(ctx))
					if rec.Code != http.StatusOK {
						t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
					}
					return rec.Body.String()
				}
				if strings.Contains(tc.q, "--strict") {
					ask(end, context.Background()) // leaves the hint the next request reads
					sent.Store(0)
				}
				held := withLineBoundCounts(context.Background())
				if hold {
					// The first count of the whole window is held, not the newest slice counted alone before it, and a count
					// asked meanwhile is not.
					var holding atomic.Bool
					held.Value(lineBoundCountsKey{}).(*lineBoundCounts).registering = func(k lineBoundKey) {
						if time.Duration(k.to-k.from) > identityWithoutSlice && holding.CompareAndSwap(false, true) {
							time.Sleep(300 * time.Millisecond)
						}
					}
				}
				return ask(end.Add(-2*time.Hour), held), sent.Load()
			}
			wantBody, want := run(false)
			body, counts := run(true)
			t.Logf("%d counts sent, %d with the whole window's held back", want, counts)
			if want == 0 {
				t.Fatal("no count was sent: the test checks nothing")
			}
			if counts != want {
				t.Errorf("%d counts sent with the whole window's held back, want %d", counts, want)
			}
			if body != wantBody {
				t.Errorf("the answer changed:\n got  %.300s\n want %.300s", body, wantBody)
			}
		})
	}
}

// lineCountProxy is a proxy in front of a VictoriaLogs answered by handle.
func lineCountProxy(t testing.TB, handle http.HandlerFunc) (*Proxy, *httptest.Server) {
	t.Helper()
	front := httptest.NewServer(handle)
	p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
	if err != nil {
		front.Close()
		t.Fatal(err)
	}
	return p, front
}

// The wait for a count's registration ends on every path of the count, the ones that never send it included: a count
// the request holds, one VictoriaLogs refuses, one that cannot be sent, a request without a count table, and a client
// that leaves while the count waits for another in flight.
//
// conformance: quality/line-count-asked-twice-when-busy
func TestLineCountRegistrationAlwaysEnds(t *testing.T) {
	const text, byHour = `app:="a" | stats count_uniq(_msg) limit 61 as n`, ``
	to := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	from := to.Add(-time.Hour)
	refused := func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "too many requests", http.StatusTooManyRequests)
	}
	counted := func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"n":"7"}`+"\n") }
	for _, tc := range []struct {
		name   string
		handle http.HandlerFunc
		down   bool // VictoriaLogs is gone: the count fails before it is sent
		setup  func(ctx context.Context) (context.Context, context.CancelFunc)
		known  bool
	}{
		{name: "sent and answered", handle: counted, known: true},
		{name: "held by the request", handle: refused, known: true, setup: func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx = withLineBoundCounts(ctx)
			counts, key := lineBoundCountOf(ctx, text, from, to, 60)
			counts.put(key, lineBoundCount{n: 7, budget: 60})
			return ctx, func() {}
		}},
		{name: "refused by a limit", handle: refused},
		{name: "fails before it is sent", handle: counted, down: true},
		{name: "no count table", handle: counted, known: true, setup: func(ctx context.Context) (context.Context, context.CancelFunc) { return ctx, func() {} }},
		{name: "client gone before", handle: counted, setup: func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(withLineBoundCounts(ctx))
			cancel()
			return ctx, cancel
		}},
		{name: "client leaves while it waits for another count", handle: counted, setup: func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(withLineBoundCounts(ctx))
			counts, key := lineBoundCountOf(ctx, text, from.Add(-time.Minute), to, 60)
			counts.startRead(key) // in flight and never finished
			time.AfterFunc(50*time.Millisecond, cancel)
			return ctx, cancel
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, front := lineCountProxy(t, tc.handle)
			defer closeTestProxy(p)
			defer front.Close()
			if tc.down {
				front.Close()
			}
			setup := tc.setup
			if setup == nil {
				setup = func(ctx context.Context) (context.Context, context.CancelFunc) {
					return withLineBoundCounts(ctx), func() {}
				}
			}
			ctx, cancel := setup(context.Background())
			defer cancel()
			bound := newCountRegistration()
			var known bool
			var wg sync.WaitGroup
			wg.Go(func() { _, known = p.logfmtIdentityLinesWithinFirst(ctx, bound.done, text, byHour, from, to, 60) })
			wg.Go(func() { bound.wait(ctx) })
			ended := make(chan struct{})
			go func() { wg.Wait(); close(ended) }()
			select {
			case <-ended:
			case <-time.After(20 * time.Second):
				t.Fatal("the count or the part waiting for it did not end")
			}
			select {
			case <-bound.ch:
			default:
				t.Error("the count ended without registering: a part under another context would wait for ever")
			}
			if known != tc.known {
				t.Errorf("known %v, want %v", known, tc.known)
			}
		})
	}
}

// A client that leaves while the count is held back leaves no goroutine behind, at both places that ask a part of the
// request beside the count.
//
// conformance: quality/line-count-asked-twice-when-busy
func TestLineCountRegistrationLeavesNoGoroutine(t *testing.T) {
	for _, q := range []string{
		`sum without (app) (count_over_time({app="a"} | logfmt --strict [1m]))`,
		`sum without (app) (count_over_time({app="a"} | logfmt [1m]))`,
	} {
		t.Run(q, func(t *testing.T) {
			back, _ := logfmtIdentityRepeatBackend(t, 20, 5*time.Second)
			defer back.Close()
			target, _ := url.Parse(back.URL)
			p, front := lineCountProxy(t, httputil.NewSingleHostReverseProxy(target).ServeHTTP)
			defer front.Close()
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			ask := func(ctx context.Context, at time.Time) {
				params := url.Values{"query": {q}, "start": {fmt.Sprint(at.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(at.UnixNano())}, "step": {"60"}}
				p.lowercaseQueryKeywords(p.handleQueryRange)(httptest.NewRecorder(),
					httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil).WithContext(ctx))
			}
			ask(context.Background(), end)
			settled := func() int { // idle connections of the pool are no leak
				p.client.CloseIdleConnections()
				front.CloseClientConnections()
				back.CloseClientConnections()
				return runtime.NumGoroutine()
			}
			before := settled()
			for i := range 10 {
				ctx, cancel := context.WithCancel(withLineBoundCounts(context.Background()))
				ctx.Value(lineBoundCountsKey{}).(*lineBoundCounts).registering = func(lineBoundKey) { cancel(); time.Sleep(5 * time.Millisecond) }
				ask(ctx, end.Add(-time.Duration(2+i)*time.Hour))
				cancel()
			}
			after := settled()
			for deadline := time.Now().Add(10 * time.Second); after > before+2 && time.Now().Before(deadline); after = settled() {
				time.Sleep(20 * time.Millisecond)
			}
			if after > before+2 {
				t.Fatalf("goroutines grew from %d to %d over 10 requests whose client left", before, after)
			}
		})
	}
}

// BenchmarkLineCountRegistration is a moved window of a query found neutral, on an idle proxy in front of a VictoriaLogs
// that takes 5 ms a call: the count and the leaf still overlap, so the wait for the registration adds no round.
func BenchmarkLineCountRegistration(b *testing.B) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt --strict [1m]))`
	back, _ := logfmtIdentityRepeatBackend(b, 20, 5*time.Second)
	defer back.Close()
	target, _ := url.Parse(back.URL)
	fwd := httputil.NewSingleHostReverseProxy(target)
	var calls atomic.Int64
	p, front := lineCountProxy(b, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(5 * time.Millisecond)
		fwd.ServeHTTP(w, r)
	})
	defer front.Close()
	defer closeTestProxy(p)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	ask := func(at time.Time) {
		params := url.Values{"query": {q}, "start": {fmt.Sprint(at.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(at.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			b.Fatalf("%d %.300s", rec.Code, rec.Body.String())
		}
	}
	ask(end)
	calls.Store(0)
	i := 0
	for b.Loop() {
		i++
		ask(end.Add(-time.Duration(2*i) * time.Hour))
	}
	b.ReportMetric(float64(calls.Load())/float64(i), "vlcalls/op")
}
