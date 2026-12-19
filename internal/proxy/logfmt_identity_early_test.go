package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// earlyBackend answers the line read's reads as logfmtIdentityGateBackend does, with VictoriaLogs' select gauges
// (gauges; "" for idle ones), and tells how the line read met its verdict: started closes when a line read arrives,
// the bound waits for one up to boundWait, and a line read whose answer the verdict may still turn away (block)
// waits for its connection to close up to five seconds. Every call is logged by its kind; "line_cancelled" counts a
// line read that saw its connection close, "line_before_bound" one that arrived before the bound was answered.
type earlyBackend struct {
	n         int
	extra     string
	gauges    string
	block     bool
	boundWait time.Duration
	blockFor  time.Duration // how long a blocked line read waits for its connection to close
	at        int64         // the line read's first bucket, Unix seconds

	mu        sync.Mutex
	calls     map[string]int
	started   chan struct{}
	startOnce sync.Once
	bounded   bool
	cancelled chan struct{}
}

func newEarlyBackend(n int, extra string) *earlyBackend {
	return &earlyBackend{n: n, extra: extra, blockFor: 5 * time.Second, at: 1799996400, calls: map[string]int{}, started: make(chan struct{}), cancelled: make(chan struct{}, 16)}
}

// set changes how the next reads are answered.
func (b *earlyBackend) set(block bool, boundWait time.Duration) {
	b.mu.Lock()
	b.block, b.boundWait = block, boundWait
	b.mu.Unlock()
}

func (b *earlyBackend) add(kind string) {
	b.mu.Lock()
	b.calls[kind]++
	b.mu.Unlock()
}

func (b *earlyBackend) take() map[string]int {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.calls
	b.calls = map[string]int{}
	return out
}

func (b *earlyBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	query := r.Form.Get("query")
	switch r.URL.Path {
	case "/metrics":
		gauges := b.gauges
		if gauges == "" {
			gauges = idleSelectGauges
		}
		_, _ = w.Write([]byte(gauges))
	case "/select/logsql/field_names":
		b.add("listing")
		fields := `{"value":"_msg","hits":100},{"value":"app","hits":100}`
		if b.extra != "" {
			fields += `,{"value":"` + b.extra + `","hits":100}`
		}
		_, _ = w.Write([]byte(`{"values":[` + fields + `]}`))
	case "/select/logsql/stream_field_names":
		_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
	case "/select/logsql/stats_query_range":
		if !strings.Contains(query, "| stats by (_stream, level, detected_level, _msg) count() as c") {
			b.add("screened")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			return
		}
		b.add("line")
		b.mu.Lock()
		if !b.bounded {
			b.calls["line_before_bound"]++
		}
		block := b.block
		b.mu.Unlock()
		b.startOnce.Do(func() { close(b.started) })
		if block {
			select {
			case <-r.Context().Done():
				b.add("line_cancelled")
				b.cancelled <- struct{}{}
				return
			case <-time.After(b.blockFor):
			}
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[`+
			`{"metric":{"__name__":"c","_stream":"{app=\"a\"}","_msg":"a=1 b=2"},"values":[[%[1]d,"2"]]},`+
			`{"metric":{"__name__":"c","_stream":"{app=\"a\"}","_msg":"b=2  a=1"},"values":[[%[1]d,"3"],[%[2]d,"1"]]}]}}`, b.at, b.at+60)
	case "/select/logsql/query":
		switch {
		case strings.Contains(query, "| stats count_uniq(_stream, level, detected_level, _msg) limit "):
			b.add("bound")
			b.mu.Lock()
			wait := b.boundWait
			b.mu.Unlock()
			if wait > 0 {
				select {
				case <-b.started:
				case <-time.After(wait):
				}
			}
			b.mu.Lock()
			b.bounded = true
			b.mu.Unlock()
			if b.n < 0 {
				http.Error(w, "busy", http.StatusServiceUnavailable)
				return
			}
			fmt.Fprintf(w, `{"n":"%d"}`+"\n", b.n)
		case strings.Contains(query, "| uniq by (__lvp_sid, __lvp_d)"):
			b.add("probe")
		}
	default:
		http.NotFound(w, r)
	}
}

// earlyProxy is a proxy over backend that reads VictoriaLogs' select gauges (the metadata-scan limiter on), with
// heavy heavy-query slots (0: none) for calls over half an hour.
func earlyProxy(t *testing.T, backend string, heavy int, extent bool) *Proxy {
	t.Helper()
	c := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: backend, Cache: c, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
		MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500,
		BackendMaxConcurrentMetadataScans: DefaultBackendMaxConcurrentMetadataScans,
		BackendMaxConcurrentHeavyQueries:  heavy, BackendHeavyQueryMinRange: 30 * time.Minute,
		QueryRangeExtentCache: extent, QueryRangeExtentCacheTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	return p
}

// earlyFetch reads the hour before end of a bare `| logfmt` count through the line read.
func earlyFetch(t *testing.T, p *Proxy, ctx context.Context, end time.Time) map[string]manualSeriesSamples {
	t.Helper()
	const q = `count_over_time({app="a"} | logfmt [1m])`
	if p.queryRangeExtentCache {
		ctx = context.WithValue(ctx, statsExtentRequestKey{}, true)
	}
	plan := p.logfmtIdentityPlan(q)
	spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), q)
	if plan == nil || !ok {
		t.Fatal("the route does not take the query")
	}
	spec, ok = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(end.Add(-time.Hour).Unix()), fmt.Sprint(end.Unix()), "60")
	if !ok {
		t.Fatal("unresolved window")
	}
	series, _, err := p.fetchLogfmtIdentityBuckets(ctx, plan, logfmtIdentityStage, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	return series
}

// waitEarlyFree waits for the replica's early read to be freed.
func waitEarlyFree(t *testing.T, p *Proxy) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for p.logfmtIdentityEarlyActive.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the early read is still held")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A cold window whose verdict takes the line read reads it beside the verdict (one round of calls: the line read
// arrives before the bound is answered), and the answer is the line read's; with the extent cache on, the kept read's
// buckets are stored as the read after the verdict stores them, so the same window again reads nothing.
//
// conformance: quality/logfmt-line-read-early-start
func TestLogfmtIdentityEarlyReadKept(t *testing.T) {
	for _, extent := range []bool{false, true} {
		t.Run(fmt.Sprint("extent=", extent), func(t *testing.T) {
			b := newEarlyBackend(2, "")
			b.set(false, 2*time.Second)
			srv := httptest.NewServer(b)
			defer srv.Close()
			p := earlyProxy(t, srv.URL, 2, extent)
			// A settled window (the extent cache stores settled buckets only), its answer's buckets inside it.
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
			b.at = end.Add(-time.Hour).Unix()
			series := earlyFetch(t, p, context.Background(), end)
			if got := b.take(); fmt.Sprint(got) != fmt.Sprint(map[string]int{"bound": 1, "line": 1, "line_before_bound": 1, "listing": 1}) {
				t.Fatalf("calls %v: the line read did not start beside its verdict", got)
			}
			for _, outcome := range []string{"early_started", "early_kept", "line"} {
				if internalOperationCount(p, logfmtIdentityLineOp, outcome) != 1 {
					t.Fatalf("%q not counted once", outcome)
				}
			}
			if len(series) != 1 {
				t.Fatalf("%d series: %v", len(series), series)
			}
			for _, s := range series {
				if s.Metric["a"] != "1" || s.Metric["b"] != "2" || len(s.Samples) != 2 || s.Samples[0].value != 5 || s.Samples[1].value != 1 {
					t.Fatalf("series %v", s)
				}
			}
			waitEarlyFree(t, p)
			if !extent {
				return
			}
			earlyFetch(t, p, context.Background(), end)
			if got := b.take(); got["line"] != 0 || got["bound"] != 0 {
				t.Fatalf("calls %v: the kept read's buckets were not stored", got)
			}
		})
	}
}

// A verdict that turns the line read away cancels the early read at once (VictoriaLogs sees its connection close
// before it answers) and frees the replica's early read; a declined verdict (past the limit, a stored field beside
// the line) is remembered, so the next read of the selection waits for its verdict, while a count that could not be
// read is not. A build that never cancels fails here: the blocked read would answer only after five seconds.
//
// conformance: quality/logfmt-line-read-early-start
func TestLogfmtIdentityEarlyReadCancelledOnVerdict(t *testing.T) {
	for _, c := range []struct {
		name     string
		n        int
		extra    string
		declined bool
	}{
		{"past the limit", 501, "", true},
		{"a field stored beside the line", 2, "trace_id", true},
		{"bound fails", -1, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The blocked read and the bound's wait for it are held for a minute (a fallback, never reached by a build
			// that cancels): what the test waits on is the cancellation event, so a loaded machine only makes it slower.
			b := newEarlyBackend(c.n, c.extra)
			b.blockFor = time.Minute
			b.set(true, time.Minute)
			srv := httptest.NewServer(b)
			defer srv.Close()
			p := earlyProxy(t, srv.URL, 0, false)
			// The calm check reads the gauges over HTTP with its own timeout, which a loaded machine can miss and turn
			// the early read away: the gauges are read from a fixed idle exposition here.
			p.metadataScanLimiter.sampler = func(context.Context) backendSignals {
				s := parseBackendSignals(strings.NewReader(idleSelectGauges))
				s.at = time.Now()
				return s
			}
			end := time.Unix(1_800_000_000, 0)
			started := time.Now()
			earlyFetch(t, p, context.Background(), end)
			select {
			case <-b.cancelled:
			case <-time.After(30 * time.Second):
				t.Fatal("the early read was not cancelled on its verdict")
			}
			if took := time.Since(started); took > 45*time.Second {
				t.Fatalf("the verdict waited %s for the early read", took)
			}
			waitEarlyFree(t, p)
			if internalOperationCount(p, logfmtIdentityLineOp, "early_dropped") != 1 {
				t.Fatal("the dropped read is not counted")
			}
			b.take()
			b.set(false, 0)
			earlyFetch(t, p, context.Background(), end)
			memo := internalOperationCount(p, logfmtIdentityLineOp, "early_skipped_memo")
			if c.declined != (memo == 1) {
				t.Fatalf("remembered %v, want declined %v", memo, c.declined)
			}
			if got := b.take(); c.declined && got["line"] != 0 {
				t.Fatalf("calls %v: a remembered decline read the line again", got)
			}
		})
	}
}

// The early read starts only on a calm VictoriaLogs and only one at a time per replica: another early read in
// flight, a heavy call of this replica running, too few spare heavy-query slots, other clients' selects or too few
// free select slots in VictoriaLogs' gauges, gauges that cannot be read, or a count the request already holds each
// keep the read after its verdict, with the same answer.
//
// conformance: quality/logfmt-line-read-early-start
func TestLogfmtIdentityEarlyReadOnlyWhenCalm(t *testing.T) {
	for _, c := range []struct {
		name    string
		heavy   int
		gauges  string
		setup   func(*Proxy) func()
		counted bool // the request counted the window's lines before (a read with another early read in flight)
		outcome string
	}{
		{name: "another early read in flight", setup: func(p *Proxy) func() {
			p.logfmtIdentityEarlyActive.Store(true)
			return func() { p.logfmtIdentityEarlyActive.Store(false) }
		}, outcome: "early_skipped_cap"},
		{name: "a heavy call running", heavy: 3, setup: func(p *Proxy) func() {
			release, err := p.heavyQueryLimiter.acquire(context.Background(), "")
			if err != nil {
				panic(err)
			}
			return release
		}, outcome: "early_skipped_busy"},
		{name: "one heavy slot", heavy: 1, outcome: "early_skipped_busy"},
		{name: "a split scan in flight", setup: func(p *Proxy) func() {
			p.statsSplitActive.Store(true)
			return func() { p.statsSplitActive.Store(false) }
		}, outcome: "early_skipped_busy"},
		{name: "adaptive backoff", setup: func(p *Proxy) func() {
			p.queryRangeAdaptiveMu.Lock()
			p.queryRangeAdaptiveParallel, p.queryRangeErrorEWMA, p.queryRangeErrorBackoffThreshold = true, 1, 0.5
			p.queryRangeAdaptiveMu.Unlock()
			return func() {}
		}, outcome: "early_skipped_adaptive"},
		{name: "other clients select", gauges: "vl_concurrent_select_current 3\nvl_concurrent_select_capacity 16\n", outcome: "early_skipped_busy"},
		{name: "one free select slot", gauges: "vl_concurrent_select_current 0\nvl_concurrent_select_capacity 1\n", outcome: "early_skipped_busy"},
		{name: "no select gauges", gauges: "process_resident_memory_bytes 1\n", outcome: "early_skipped_signal"},
		{name: "counted already", counted: true, outcome: "early_skipped_counted"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := newEarlyBackend(2, "")
			b.gauges = c.gauges
			srv := httptest.NewServer(b)
			defer srv.Close()
			p := earlyProxy(t, srv.URL, c.heavy, false)
			if c.setup != nil {
				defer c.setup(p)()
			}
			end := time.Unix(1_800_000_000, 0)
			ctx := context.Background()
			if c.counted {
				ctx = withLineBoundCounts(ctx)
				p.logfmtIdentityEarlyActive.Store(true)
				earlyFetch(t, p, ctx, end)
				p.logfmtIdentityEarlyActive.Store(false)
				b.take()
			}
			series := earlyFetch(t, p, ctx, end)
			if len(series) != 1 {
				t.Fatalf("%d series", len(series))
			}
			if got := b.take(); got["line_before_bound"] != 0 || got["line"] != 1 {
				t.Fatalf("calls %v: the line read started before its verdict", got)
			}
			if internalOperationCount(p, logfmtIdentityLineOp, "early_started") != 0 {
				t.Fatal("an early read started")
			}
			if c.outcome != "" && internalOperationCount(p, logfmtIdentityLineOp, c.outcome) != 1 {
				t.Fatalf("%q not counted", c.outcome)
			}
		})
	}
}

// A line read whose answer passes -backend-max-buffered-response-bytes (200 bytes here: the listing and the bound
// answer within it, the line read does not) answers the bound's typed failure, Loki's message-size answer (500
// ResourceExhausted, through the error layer), never the plain internal error nor an answer read past the operator's
// bound. The shared coalesced read past its own read limit is answered alike.
//
// conformance: semantics/logfmt-line-read-past-buffer-bound
func TestLogfmtIdentityLineReadPastBufferBoundIsTyped(t *testing.T) {
	b := newEarlyBackend(2, "")
	srv := httptest.NewServer(b)
	defer srv.Close()
	c := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
	defer c.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
		MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500, ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: 200}})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	end := time.Unix(b.at, 0).Add(30 * time.Minute)
	params := url.Values{"query": {`count_over_time({app="a"} | logfmt [1m])`}, "start": {fmt.Sprint(end.Add(-time.Hour).Unix())},
		"end": {fmt.Sprint(end.Unix())}, "step": {"60"}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	body := rec.Body.String()
	if rec.Code != http.StatusInternalServerError || !strings.Contains(body, "ResourceExhausted") || strings.Contains(body, "Internal Server Error") {
		t.Fatalf("answer %d %.300s, calls %v", rec.Code, body, b.calls)
	}
	if b.calls["line"] == 0 {
		t.Fatalf("the line read was not taken: calls %v", b.calls)
	}
	// The coalescer's own read limit, typed the same way by the error layer.
	rec = httptest.NewRecorder()
	p.fail(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil), fmt.Errorf("read: %w", &mw.BodyTooLargeError{Limit: 256 << 20}))
	if body := rec.Body.String(); rec.Code != http.StatusInternalServerError || !strings.Contains(body, "ResourceExhausted") || !strings.Contains(body, fmt.Sprint(256<<20)) {
		t.Fatalf("coalescer limit answer %d %.300s", rec.Code, body)
	}
}
