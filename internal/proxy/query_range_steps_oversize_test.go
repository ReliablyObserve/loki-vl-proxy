package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// oversizeProxy is rootSumProxy with the execution limits given.
func oversizeProxy(t *testing.T, backendURL string, steps bool, limits ExecutionLimitsConfig) *Proxy {
	t.Helper()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
		QueryRangeExtentCache: steps, QueryRangeExtentCacheTTL: time.Hour, Cache: cache.NewWithMaxBytes(time.Minute, 100000, 256<<20),
		ExecutionLimits: limits, StreamedAnswerWriteTimeout: 2 * time.Minute}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backendURL, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.debugVLCallsHeader = true
	return p
}

// oversizeServer serves p over a real connection: an answer above -backend-max-buffered-response-bytes streams only
// where the connection takes a write deadline, as the proxy's own server does.
func oversizeServer(t *testing.T, p *Proxy) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func oversizeGet(t *testing.T, p *Proxy, srv *httptest.Server, tenant, query string, w extentWindow) (int, []byte, http.Header) {
	t.Helper()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(w.start.UnixNano(), 10)}, "end": {strconv.FormatInt(w.end.UnixNano(), 10)},
		"step": {strconv.FormatFloat(w.step.Seconds(), 'f', -1, 64)}}
	req, err := http.NewRequest(http.MethodGet, srv.URL+"/loki/api/v1/query_range?"+params.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Scope-OrgID", tenant)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	p.statsExtentStores.wait()
	return resp.StatusCode, stripQueryStats(body), resp.Header
}

// oversizeFixture is the answer of a chunked root sum (about 86 KB: the rows of two hours, 1,200 series) and the
// proxies over it: the buffered limit scaled to 60 KiB, below the answer, and the steps of a given oversize budget.
type oversizeFixture struct {
	backend *httptest.Server
	calls   *atomic.Int64
	start   time.Time
	mu      sync.Mutex
	paths   []string
}

// note records the path of a backend call; since returns the paths called after mark.
func (f *oversizeFixture) note(path string) {
	f.mu.Lock()
	f.paths = append(f.paths, path)
	f.mu.Unlock()
}

func (f *oversizeFixture) since(mark int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.paths[mark:]...)
}

func (f *oversizeFixture) mark() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.paths)
}

func newOversizeFixture(t *testing.T) *oversizeFixture {
	t.Helper()
	start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
	var rows []vlemu.Row
	const n = 1200
	span := int64(2 * time.Hour)
	for i := 0; i < n; i++ {
		rows = append(rows, dynWindowRow(start.UnixNano()-int64(time.Minute)+int64(i)*span/n+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)+0.1))
	}
	f := &oversizeFixture{calls: &atomic.Int64{}}
	calls := f.calls
	emu := listing(len(rows))((&vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler())
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); f.note(r.URL.Path); emu.ServeHTTP(w, r) }))
	t.Cleanup(backend.Close)
	old := maxStatsBucketResponseBytes
	maxStatsBucketResponseBytes = 24 << 10
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	f.backend, f.start = backend, start
	return f
}

const oversizeBuffered = 60 << 10

func (f *oversizeFixture) proxy(t *testing.T, steps bool, oversize int) *Proxy {
	return oversizeProxy(t, f.backend.URL, steps, ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: oversizeBuffered, QueryRangeStepsOversizeBytes: oversize})
}

const oversizeQuery = `sum_over_time({app="dw"} | json | unwrap amount [40s])`

// An answer above the buffered limit keeps its settled steps while the oversize budget has room: the exact repeat
// reads VictoriaLogs 0 times and a moved window reads its gap, every answer byte-equal to the one without the steps,
// and the budget is whole again when each request is done. The uncached answer is 200 (it streams, as Loki's does).
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsOversizeKept(t *testing.T) {
	// The bare sum and the extraction list, which the exact sample read serves and the steps keep alike.
	for name, query := range map[string]string{
		"bare": oversizeQuery,
		"list": `sum_over_time({app="dw"} | json req,amount | unwrap amount [40s])`,
	} {
		t.Run(name, func(t *testing.T) { oversizeKept(t, query) })
	}
}

func oversizeKept(t *testing.T, oversizeQuery string) {
	f := newOversizeFixture(t)
	off, on := f.proxy(t, false, 0), f.proxy(t, true, 256<<10)
	offSrv, onSrv := oversizeServer(t, off), oversizeServer(t, on)
	partial := 0
	for i, shift := range []time.Duration{0, 0, time.Minute, 2 * time.Minute, -time.Minute} {
		w := extentWindow{f.start.Add(shift), f.start.Add(time.Hour + shift), 20 * time.Second}
		wantCode, want, _ := oversizeGet(t, off, offSrv, "1", oversizeQuery, w)
		if wantCode != http.StatusOK || len(want) <= oversizeBuffered {
			t.Fatalf("run %d: the uncached answer is %d, %d bytes: the fixture must answer 200 above the buffered limit %d", i, wantCode, len(want), oversizeBuffered)
		}
		before := f.calls.Load()
		code, got, h := oversizeGet(t, on, onSrv, "1", oversizeQuery, w)
		reads := f.calls.Load() - before
		if code != wantCode || !bytes.Equal(got, want) {
			t.Fatalf("run %d: %d answer differs from the uncached one", i, code)
		}
		trace := h.Get(vlStepsHeader)
		t.Logf("run %d (shift %s): %s, %d backend calls", i, shift, trace, reads)
		switch {
		case i == 0 && !strings.Contains(trace, "cache=miss"):
			t.Fatalf("first request: %q", trace)
		case i == 1 && (!strings.Contains(trace, "cache=hit") || reads != 0):
			t.Fatalf("exact repeat of an answer above the buffered limit: %q, %d backend calls", trace, reads)
		case strings.Contains(trace, "cache=partial"):
			partial++
		case i > 1 && !strings.Contains(trace, "fallback="):
			t.Fatalf("moved window %d: %q", i, trace)
		}
		if held := on.queryStepsHeld.Load(); held != 0 {
			t.Fatalf("run %d: %d bytes of the oversize budget still held", i, held)
		}
	}
	if partial == 0 {
		t.Fatal("no moved window reused the steps of an answer above the buffered limit")
	}
}

// With a budget of 1 byte (the earlier behaviour) or a budget taken by another request, an answer above the buffered
// limit is written as always and its steps are not kept: nothing is stored, the repeat reads again, the answer is the
// uncached one, and the budget returns to what it was.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsOversizeBudgetSpent(t *testing.T) {
	f := newOversizeFixture(t)
	off := f.proxy(t, false, 0)
	offSrv := oversizeServer(t, off)
	w := extentWindow{f.start, f.start.Add(time.Hour), 20 * time.Second}
	_, want, _ := oversizeGet(t, off, offSrv, "1", oversizeQuery, w)
	for _, tc := range []struct {
		name     string
		oversize int
		take     int64 // bytes another request holds
		outcome  string
	}{
		{"off (1 byte)", 1, 0, "oversize"},
		{"taken by another request", 256 << 10, 250 << 10, "budget"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			on := f.proxy(t, true, tc.oversize)
			srv := oversizeServer(t, on)
			if tc.take > 0 && !on.queryStepsReserve(tc.take) {
				t.Fatal("budget not taken")
			}
			for i := 0; i < 2; i++ {
				before := f.calls.Load()
				code, got, h := oversizeGet(t, on, srv, "1", oversizeQuery, w)
				if code != http.StatusOK || !bytes.Equal(got, want) {
					t.Fatalf("request %d: %d, answer differs from the uncached one", i, code)
				}
				if f.calls.Load() == before {
					t.Fatalf("request %d read nothing: steps were kept (%q)", i, h.Get(vlStepsHeader))
				}
			}
			if held := on.queryStepsHeld.Load(); held != tc.take {
				t.Fatalf("budget held %d after the requests, want %d", held, tc.take)
			}
			if n := queryStepsAdmission(t, on, tc.outcome); n == 0 {
				t.Fatalf("no query_steps_admission outcome %q", tc.outcome)
			}
		})
	}
}

// The steps of an answer above the buffered limit are the tenant's: another tenant's first request does not read
// them, and a second proxy over the same cache (a restart that restored it, or a peer that holds it) answers the
// first tenant's repeat from them with the bytes of the uncached answer.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsOversizeTenantAndSharedCache(t *testing.T) {
	f := newOversizeFixture(t)
	shared := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
	mk := func() *Proxy {
		cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
			QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour, Cache: shared, StreamedAnswerWriteTimeout: 2 * time.Minute,
			ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: oversizeBuffered, QueryRangeStepsOversizeBytes: 256 << 10}}
		cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = f.backend.URL, "error", "v1.49.0", time.Second
		p, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
			t.Fatal(err)
		}
		p.debugVLCallsHeader = true
		return p
	}
	first, second := mk(), mk()
	firstSrv, secondSrv := oversizeServer(t, first), oversizeServer(t, second)
	off := f.proxy(t, false, 0)
	offSrv := oversizeServer(t, off)
	w := extentWindow{f.start, f.start.Add(time.Hour), 20 * time.Second}
	_, want, _ := oversizeGet(t, off, offSrv, "1", oversizeQuery, w)
	coldFrom := f.calls.Load()
	if code, got, h := oversizeGet(t, first, firstSrv, "1", oversizeQuery, w); code != http.StatusOK || !bytes.Equal(got, want) || !strings.Contains(h.Get(vlStepsHeader), "cache=miss") {
		t.Fatalf("tenant 1 first request: %d %q", code, h.Get(vlStepsHeader))
	}
	cold := f.calls.Load() - coldFrom
	// Another tenant starts cold, whatever tenant 1 stored.
	if code, got, h := oversizeGet(t, second, secondSrv, "2", oversizeQuery, w); code != http.StatusOK || !bytes.Equal(got, want) || !strings.Contains(h.Get(vlStepsHeader), "cache=miss") {
		t.Fatalf("tenant 2 first request read tenant 1's steps: %d %q", code, h.Get(vlStepsHeader))
	}
	// The same tenant, another proxy over the same cache: the steps.
	before := f.calls.Load()
	code, got, h := oversizeGet(t, second, secondSrv, "1", oversizeQuery, w)
	if code != http.StatusOK || !bytes.Equal(got, want) || !strings.Contains(h.Get(vlStepsHeader), "cache=hit") || f.calls.Load()-before > cold/8 {
		t.Fatalf("tenant 1 on the second proxy: %d %q, %d calls", code, h.Get(vlStepsHeader), f.calls.Load()-before)
	}
}

// The steps of an answer reach the disk tier and come back after a restart: a proxy started over the reopened disk cache
// (nothing in memory) answers the exact repeat from them with the bytes of the uncached answer. The one backend call it
// makes is the stream field names of the tenant (the label inventory every fresh process reads once for its first
// request, whatever the answer size): the same call, and no other, for an answer above the buffered limit and for one
// under it, so the steps add no read of their own.
//
// conformance: quality/query-range-settled-steps
func TestQueryRangeStepsOversizeSurviveRestart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		buffered int
		over     bool
	}{{"above the buffered limit", oversizeBuffered, true}, {"under the buffered limit", 8 << 20, false}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOversizeFixture(t)
			path := filepath.Join(t.TempDir(), "l2.db")
			open := func() (*Proxy, *cache.DiskCache) {
				disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: path, MinTTL: time.Second, FlushInterval: time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				l1 := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
				l1.SetL2(disk)
				cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
					QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour, Cache: l1, StreamedAnswerWriteTimeout: 2 * time.Minute,
					ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: tc.buffered, QueryRangeStepsOversizeBytes: 256 << 10}}
				cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = f.backend.URL, "error", "v1.49.0", time.Second
				p, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
					t.Fatal(err)
				}
				p.debugVLCallsHeader = true
				return p, disk
			}
			off := oversizeProxy(t, f.backend.URL, false, ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: tc.buffered})
			w := extentWindow{f.start, f.start.Add(time.Hour), 20 * time.Second}
			_, want, _ := oversizeGet(t, off, oversizeServer(t, off), "1", oversizeQuery, w)
			if (len(want) > tc.buffered) != tc.over {
				t.Fatalf("the answer is %d bytes against a buffered limit of %d", len(want), tc.buffered)
			}

			first, disk := open()
			firstSrv := oversizeServer(t, first)
			if code, got, h := oversizeGet(t, first, firstSrv, "1", oversizeQuery, w); code != http.StatusOK || !bytes.Equal(got, want) || !strings.Contains(h.Get(vlStepsHeader), "cache=miss") {
				t.Fatalf("first request: %d %q", code, h.Get(vlStepsHeader))
			}
			firstSrv.Close()
			closeTestProxy(first)
			if err := disk.Close(); err != nil {
				t.Fatal(err)
			}

			second, disk2 := open()
			t.Cleanup(func() { closeTestProxy(second); _ = disk2.Close() })
			mark := f.mark()
			code, got, h := oversizeGet(t, second, oversizeServer(t, second), "1", oversizeQuery, w)
			paths := f.since(mark)
			if code != http.StatusOK || !bytes.Equal(got, want) || !strings.Contains(h.Get(vlStepsHeader), "cache=hit") {
				t.Fatalf("repeat after the restart: %d %q", code, h.Get(vlStepsHeader))
			}
			if len(paths) != 1 || paths[0] != "/select/logsql/stream_field_names" {
				t.Fatalf("backend calls of the repeat after a restart: %v, want only the stream field names", paths)
			}
		})
	}
}

// queryStepsAdmission is the count of query_steps_admission outcome in p's metrics.
func queryStepsAdmission(t testing.TB, p *Proxy, outcome string) int {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	prefix := `loki_vl_proxy_internal_operation_total{operation="query_steps_admission",outcome="` + outcome + `"} `
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			n, _ := strconv.Atoi(strings.TrimSpace(rest))
			return n
		}
	}
	return 0
}

// The oversize budget never goes above its limit under concurrent reservations and is whole again once every
// holder released: the memory the steps hold above the buffered limit is bounded by construction.
//
// conformance: quality/query-range-settled-steps
func TestQueryStepsOversizeBudgetBound(t *testing.T) {
	p := &Proxy{}
	p.execLimits = defaultExecutionLimits()
	p.execLimits.QueryStepsOversizeBytes = 1000
	if !p.queryStepsReserve(1000) || p.queryStepsReserve(1) || p.queryStepsReserve(-1) {
		t.Fatal("a budget of 1000 holds exactly 1000 bytes and refuses a negative reservation")
	}
	p.queryStepsRelease(1000)
	var wg sync.WaitGroup
	var peak, taken atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if p.queryStepsReserve(300) {
					now := taken.Add(300)
					for old := peak.Load(); now > old && !peak.CompareAndSwap(old, now); old = peak.Load() {
					}
					taken.Add(-300)
					p.queryStepsRelease(300)
				}
			}
		}()
	}
	wg.Wait()
	if peak.Load() > 1000 {
		t.Fatalf("%d bytes held at once, budget 1000", peak.Load())
	}
	if held := p.queryStepsHeld.Load(); held != 0 {
		t.Fatalf("%d bytes still held", held)
	}
}

// renderQuerySteps is renderQueryStepsHeld for a test that does not keep the body: the budget is given back at once.
func (p *Proxy) renderQuerySteps(ctx context.Context, key string, pieces, fresh []*statsExtentFragment) ([]byte, bool) {
	body, held, ok := p.renderQueryStepsHeld(ctx, key, pieces, fresh)
	p.queryStepsRelease(held)
	return body, ok
}
