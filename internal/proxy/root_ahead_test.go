package proxy

import (
	"context"
	stdjson "encoding/json"
	"math/rand"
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

// A window whose probes let the stats read through reads the next window's stats beside its probes: the stats read of
// the second request reaches VictoriaLogs before its field listing answers, and its answer is the raw evaluator's. A
// window the probes then refuse (a stored field appeared) gets the raw evaluator's answer, and the pass is forgotten:
// the request after it reads its stats only after the probes again.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootStatsAhead(t *testing.T) {
	// The scenario's windows end after now (near now: verdicts in memory only), or two days ago (settled: verdicts on
	// disk and at the peer owner too).
	t.Run("near now", func(t *testing.T) { testBareRootStatsAhead(t, 0) })
	t.Run("settled", func(t *testing.T) { testBareRootStatsAhead(t, time.Now().Add(-48*time.Hour).UnixNano()) })
}

func testBareRootStatsAhead(t *testing.T, at int64) {
	rnd := rand.New(rand.NewSource(43))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	if at != 0 {
		s.start = at
	}
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	from, span := s.start-int64(time.Hour), s.end-s.start+int64(2*time.Hour)
	var rows []vlemu.Row
	for i := 0; i < 1200; i++ {
		rows = append(rows, dynWindowRow(from+int64(i)*span/1200+1, "a", "json", map[string]string{"route": []string{"/x", "/y", "/z"}[i%3]}, float64(i%13)))
	}
	target := func(shift int64) string {
		return "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt((s.start+shift)/1e9, 10)},
			"end": {strconv.FormatInt((s.end+shift)/1e9, 10)}, "step": {"20"}}.Encode()
	}
	var mu sync.Mutex
	statsSeen, statsFirst := make(chan struct{}, 64), false
	var extra []string
	wrap := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			switch {
			case r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(r.Form.Get("query"), dynamicSeriesHashLabel):
				statsSeen <- struct{}{}
			case r.URL.Path == "/select/logsql/field_names":
				// The listing answers once the merge's stats read arrived, or after a short wait: a read started ahead
				// of the probes arrives first.
				select {
				case <-statsSeen:
					mu.Lock()
					statsFirst = true
					mu.Unlock()
				case <-time.After(300 * time.Millisecond):
				}
				mu.Lock()
				names := extra
				mu.Unlock()
				if len(names) > 0 {
					listing(500, names...)(h).ServeHTTP(w, r)
					return
				}
			}
			h.ServeHTTP(w, r)
		})
	}
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(wrap(emu.Handler()))
	defer backend.Close()
	// The merge keeps its verdicts in the proxy's cache (rootVerdictSet), on disk only for a settled window.
	store := cache.New(time.Minute, 1000)
	disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	store.SetL2(disk)
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1_000_000,
		Cache: store, QueryRangeHistoryCacheTTL: 24 * time.Hour}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	run := func(shift int64) (int, any, bool) {
		for len(statsSeen) > 0 {
			<-statsSeen
		}
		mu.Lock()
		statsFirst = false
		mu.Unlock()
		res := doCompatProxyRequest(p, target(shift), map[string]string{"X-Scope-OrgID": "0"})
		var decoded any
		_ = stdjson.Unmarshal(res.Body.Bytes(), &decoded)
		sortMatrix(decoded)
		mu.Lock()
		defer mu.Unlock()
		return res.Code, decoded, statsFirst
	}
	want := func(shift int64, extraNames ...string) (int, any) {
		wrap := func(h http.Handler) http.Handler { return h }
		if len(extraNames) > 0 {
			wrap = listing(500, extraNames...)
		}
		code, body, _ := rootRunWith(t, rows, false, 1_000_000, wrap, target(shift), nil)
		return code, body
	}
	steps := []struct {
		name       string
		shift      int64
		extra      []string
		wantFirst  bool
		wantServed bool
	}{
		{"first window: probes, then stats", 0, nil, false, true},
		{"moved window: stats read ahead", int64(7 * time.Minute), nil, true, true},
		{"a stored field appears: the raw evaluator answers", int64(14 * time.Minute), []string{"trace"}, true, false},
		{"the pass is forgotten", int64(21 * time.Minute), nil, false, true},
	}
	for _, step := range steps {
		mu.Lock()
		extra = step.extra
		mu.Unlock()
		before := shadowCounts(t, p)["flipped "+rootServed]
		code, got, first := run(step.shift)
		wantCode, wantBody := want(step.shift, step.extra...)
		if diff := raceAnswerDiff(got, wantBody, "$"); code != wantCode || diff != "" {
			t.Fatalf("%s: answer %d, want (merge off) %d: %s", step.name, code, wantCode, diff)
		}
		if first != step.wantFirst {
			t.Fatalf("%s: stats read ahead of the field listing %v, want %v", step.name, first, step.wantFirst)
		}
		if served := shadowCounts(t, p)["flipped "+rootServed] > before; served != step.wantServed {
			t.Fatalf("%s: served by the merge %v, want %v: %v", step.name, served, step.wantServed, shadowCounts(t, p))
		}
	}
}

// The read ahead's own decisions: none for an instant query or a selector without a pass; take reads now when there is
// none; stop ends one nobody took and waits for it.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootStatsAheadParts(t *testing.T) {
	var a *rootStatsAhead
	if got := a.take(func() rootStatsAnswer { return rootStatsAnswer{verdict: "now"} }); got.verdict != "now" {
		t.Fatalf("take without a read ahead = %v", got)
	}
	a.stop()
	a.refused(nil, context.Background(), rootChunkRead{}, "x")
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	a = &rootStatsAhead{cancel: cancel, done: make(chan struct{})}
	go func() {
		<-ctx.Done()
		close(stopped)
		close(a.done)
	}()
	a.stop()
	select {
	case <-stopped:
	default:
		t.Fatal("stop did not cancel the read ahead")
	}
	if (&Proxy{}).startRootStatsAhead(context.Background(), rootChunkRead{}, 10, true) != nil {
		t.Fatal("an instant query reads ahead")
	}
}

// The bucket merge's verdicts go to disk and the peer owner only for a settled window, with the history TTL of a
// settled query_range window; a window near now, or any window with the history TTL off, keeps its verdict in this
// replica's memory with its class's TTL. A refusal replaces a pass.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootVerdictTiers(t *testing.T) {
	build := func(history time.Duration) (*Proxy, *cache.Cache, *cache.DiskCache) {
		store := cache.New(time.Minute, 1000)
		disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		store.SetL2(disk)
		p, err := New(Config{BackendURL: "http://unused", Cache: store, LogLevel: "error", QueryRangeHistoryCacheTTL: history})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		return p, store, disk
	}
	ctx := context.Background()
	settled, near := time.Now().Add(-time.Hour), time.Now()
	p, store, disk := build(24 * time.Hour)
	p.rootVerdictSet("rootv:settled", []byte("{}"), settled, time.Minute)
	p.rootVerdictSet("rootv:near", []byte("{}"), near, time.Minute)
	disk.Flush()
	if _, ttl, ok := disk.GetWithTTL("rootv:settled"); !ok || ttl < 23*time.Hour {
		t.Fatalf("settled verdict on disk %v with TTL %s, want the history TTL", ok, ttl)
	}
	if _, ok := disk.Get("rootv:near"); ok {
		t.Fatal("a verdict near now reached the disk")
	}
	if _, ttl, ok := store.GetWithTTL("rootv:near"); !ok || ttl > time.Minute {
		t.Fatalf("verdict near now in memory %v with TTL %s, want its class TTL", ok, ttl)
	}
	for key, end := range map[string]time.Time{"rootv:settled": settled, "rootv:near": near} {
		if v, ok := p.rootVerdictGet(ctx, key, end); !ok || string(v) != "{}" {
			t.Fatalf("%s read back %q %v", key, v, ok)
		}
	}
	c := rootChunkRead{base: `{app="a"} | json`, startT: settled.Add(-time.Hour), endT: settled}
	c.spec.unwrapField = "amount"
	p.noteRootProceed(ctx, c, true)
	if !p.rootProceedNoted(ctx, c) {
		t.Fatal("a pass is not noted")
	}
	p.noteRootProceed(ctx, c, false)
	if p.rootProceedNoted(ctx, c) {
		t.Fatal("a refusal did not replace the pass")
	}

	p, _, disk = build(0)
	p.rootVerdictSet("rootv:settled", []byte("{}"), settled, time.Minute)
	disk.Flush()
	if _, ok := disk.Get("rootv:settled"); ok {
		t.Fatal("with the history TTL off a verdict reached the disk")
	}
}

// A previous pass can start stats beside the series count, but cannot bypass
// that count or change the error the raw evaluator returns for the next window.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-series-bucket-merge
func TestRootAheadSeriesLimit(t *testing.T) {
	const start int64 = 1_800_000_000
	var rows []vlemu.Row
	for i := range 6 {
		rows = append(rows, dynWindowRow((start-30+int64(i))*1e9, "a", "json", map[string]string{"req": "one"}, float64(i)))
		rows = append(rows, dynWindowRow((start+3600-30+int64(i))*1e9, "a", "json", map[string]string{"req": strconv.Itoa(i)}, float64(i)))
	}
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	var warm, blocked atomic.Bool
	listing := make(chan struct{})
	cancelled := make(chan struct{})
	handler := emu.Handler()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if warm.Load() {
			_ = r.ParseForm()
			switch {
			case r.URL.Path == "/select/logsql/field_names" && blocked.CompareAndSwap(false, true):
				close(listing)
				select {
				case <-r.Context().Done():
					close(cancelled)
				case <-time.After(5 * time.Second):
					t.Error("over-limit count left the field listing blocked")
				}
				return
			case strings.Contains(r.FormValue("query"), "count_uniq_hash(__lvp_sid)"):
				select {
				case <-listing:
				case <-time.After(5 * time.Second):
					t.Error("series count did not overlap the field listing")
				}
			}
		}
		handler.ServeHTTP(w, r)
	}))
	defer backend.Close()
	run := func(off bool) (int, string) {
		store := cache.New(time.Minute, 1000)
		defer store.Close()
		cfg := Config{BackendURL: backend.URL, LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
			MaxStatsQuerySeries: 2, Cache: store, DisableQueryPlanLowering: off, ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: 256 << 10}}
		p, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
			t.Fatal(err)
		}
		target := func(at int64) string {
			return "/loki/api/v1/query_range?" + url.Values{"query": {`avg_over_time({app="dw"} | json | unwrap amount [5m])`}, "start": {strconv.FormatInt(at, 10)}, "end": {strconv.FormatInt(at+60, 10)}, "step": {"60"}}.Encode()
		}
		headers := map[string]string{"X-Scope-OrgID": "0"}
		cold := doCompatProxyRequest(p, target(start), headers)
		if cold.Code != 200 || !off && shadowCounts(t, p)["flipped "+rootServed] == 0 {
			t.Fatalf("first window: %d %.240s", cold.Code, cold.Body.String())
		}
		warm.Store(!off)
		next := doCompatProxyRequest(p, target(start+3600), headers)
		if !off && shadowCounts(t, p)["not_lowered "+rootSeriesLimit] == 0 {
			t.Fatal("second window skipped the series limit")
		}
		return next.Code, next.Body.String()
	}
	wantCode, want := run(true)
	gotCode, got := run(false)
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("field listing was not cancelled")
	}
	if wantCode != 400 || gotCode != wantCode || got != want {
		t.Fatalf("second window got %d %.240s, want %d %.240s", gotCode, got, wantCode, want)
	}
}
