package proxy

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// gridReadsVL is slowVL (VictoriaLogs' answers: end left out, newest or
// oldest first, the limit counting rows that do not decode) that also notes
// the range, rows and bytes of each read.
type gridReadsVL struct {
	vl *slowVL

	mu    sync.Mutex
	reads []gridRead
	bytes int64
}

type gridRead struct{ start, end int64 }

type gridCountingWriter struct {
	http.ResponseWriter
	n int64
}

func (w *gridCountingWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.n += int64(n)
	return n, err
}

func (g *gridReadsVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	cw := &gridCountingWriter{ResponseWriter: w}
	g.vl.ServeHTTP(cw, r)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bytes += cw.n
	if r.URL.Path == "/select/logsql/query" {
		start, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
		end, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
		g.reads = append(g.reads, gridRead{start, end})
	}
}

// gridCounts is what VictoriaLogs answered since the last call.
type gridCounts struct {
	calls, rows, bytes int64
	reads              []gridRead
}

func (g *gridReadsVL) take() gridCounts {
	g.mu.Lock()
	defer g.mu.Unlock()
	c := gridCounts{calls: g.vl.reads.Load() + g.vl.hits.Load(), rows: g.vl.rowsReturned.Load(), bytes: g.bytes, reads: g.reads}
	g.vl.reads.Store(0)
	g.vl.hits.Store(0)
	g.vl.rowsReturned.Store(0)
	g.bytes, g.reads = 0, nil
	return c
}

func newGridReadsVL(t testing.TB, rows []int64, undecodable map[int64]bool) (*gridReadsVL, string) {
	g := &gridReadsVL{vl: &slowVL{rows: rows, selectorRows: rows, undecodable: undecodable}}
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	return g, srv.URL
}

// advanceCacheClock moves the clock the window cache judges freshness and
// expiry by, for the rest of the test.
func advanceCacheClock(t testing.TB, d time.Duration) {
	restore := cache.AdvanceClockForTesting(d)
	t.Cleanup(restore)
}

// A dashboard refreshing a relative range every 30 s reads only what is new:
// the head window comes from its split window (read once, whole), the settled
// tail pieces from the cache, and VictoriaLogs answers one call per refresh
// for the newest pieces only. In the first minutes of an hour the previous
// split window is not settled yet: its settled pieces come from the cache and
// a refresh makes a second call for its newest piece. Every answer is the one
// a cold proxy gives.
//
// conformance: semantics/query-range-window-grid-pieces
func TestQueryRangeWindow_RefreshReadsOnlyNewestPieces(t *testing.T) {
	for _, minute := range []time.Duration{30 * time.Minute, 3 * time.Minute} {
		for _, spanMax := range []time.Duration{0, 24 * time.Hour} {
			for _, rng := range []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour} {
				t.Run(fmt.Sprintf("at+%s/%s/span=%s", minute, rng, spanMax), func(t *testing.T) {
					gridRefreshCheck(t, minute, rng, spanMax)
				})
			}
		}
	}
}

func gridRefreshCheck(t *testing.T, minute, rng, spanMax time.Duration) {
	// The clock the window cache reads, moved to minute past the hour.
	at := cache.Now()
	advanceCacheClock(t, (minute-at.Sub(at.Truncate(time.Hour))+time.Hour)%time.Hour)
	now := cache.Now().UTC()
	var rows []int64
	for ts := now.Add(-30 * time.Hour).Truncate(time.Minute).Add(1500 * time.Millisecond); ts.Before(now.Add(time.Hour)); ts = ts.Add(2 * time.Minute) {
		rows = append(rows, ts.UnixNano())
	}
	vl, backend := newGridReadsVL(t, rows, nil)
	p := newSpanTestProxy(t, backend, spanMax, nil, nil)
	ask := func(p *Proxy, end time.Time) string {
		rec := spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-rng), end, 1000, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
		return spanCanonicalAnswer(rec.Body.Bytes())
	}
	ask(p, now)
	if c := vl.take(); c.calls == 0 {
		t.Fatal("cold request read nothing")
	}
	g := p.queryRangeTailGrid()
	// Before minute 10 the previous split window is not settled: its newest
	// piece is read too, its /hits estimate is asked again without spans, a
	// span read covers it whole, and a 1h range's head lies in it (a head
	// whose split window is not settled is read alone, as before).
	early := minute < 10*time.Minute
	wantCalls := int64(1)
	if early {
		wantCalls = 3
	}
	var shift time.Duration
	for refresh := 1; refresh <= 10; refresh++ {
		advanceCacheClock(t, 30*time.Second)
		shift += 30 * time.Second
		end := now.Add(shift)
		got := ask(p, end)
		c := vl.take()
		fresh := newSpanTestProxy(t, backend, spanMax, nil, nil)
		if want := ask(fresh, end); got != want {
			t.Fatalf("refresh %d: answer differs from a cold proxy's", refresh)
		}
		vl.take()
		if c.calls > wantCalls || (!early && c.calls != wantCalls) {
			t.Fatalf("refresh %d: %d VictoriaLogs calls (%v), want %d", refresh, c.calls, c.reads, wantCalls)
		}
		if early {
			continue
		}
		// Only the newest pieces: from the last tail-grid edge before now -
		// freshness at the earliest, one piece back.
		settled := end.Add(-10 * time.Minute).UnixNano()
		oldest := settled - floorModNs(settled, g) - g
		for _, r := range c.reads {
			if r.start < oldest {
				t.Fatalf("refresh %d read [%d, %d), want nothing before %d", refresh, r.start, r.end, oldest)
			}
		}
		// The head window is never kept; its split window is.
		head, cell := gridHeadKeys(t, p, end.Add(-rng), 1000, "")
		if gridKept(p, head) {
			t.Fatalf("refresh %d: the head window was kept", refresh)
		}
		if !gridKept(p, cell) && rng > time.Hour {
			t.Fatalf("refresh %d: the head's split window is not kept", refresh)
		}
	}
}

func gridKept(p *Proxy, key string) bool {
	_, ok := p.cache.Peek(key)
	return ok
}

// gridHeadKeys returns the window cache keys of the head window of a
// {app="svc"} request starting at start, and of its split window.
func gridHeadKeys(t *testing.T, p *Proxy, start time.Time, limit int, direction string) (head, cell string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22svc%22%7D&direction="+direction, nil)
	headEnd := start.Truncate(time.Hour).Add(time.Hour).UnixNano() // windows leave their end out
	view := queryRangeWindow{startNs: start.UnixNano(), endNs: headEnd}
	c, ok := p.queryRangeHeadCell(view, p.newLogQueryShape(`{app="svc"}`))
	if !ok {
		t.Fatalf("%v is not a head window", view)
	}
	shape := p.newLogQueryShape(`{app="svc"}`)
	lim := strconv.Itoa(limit)
	return p.queryRangeWindowCacheKey(req, `app:="svc"`, lim, limit, view, shape, false, false),
		p.queryRangeWindowCacheKey(req, `app:="svc"`, lim, limit, c, shape, false, false)
}

// A cold head window read newest first is read as its whole split window and
// kept under the split window's key; a head with another start (the range
// moved) is answered from it; a head read oldest first is never kept.
//
// conformance: semantics/query-range-window-grid-pieces
func TestQueryRangeWindow_HeadReadsItsSplitWindow(t *testing.T) {
	now := cache.Now().UTC().Add(-3 * time.Hour).Truncate(time.Hour)
	var rows []int64
	for ts := now.Add(-10 * time.Hour).Add(700 * time.Millisecond); ts.Before(now); ts = ts.Add(time.Minute) {
		rows = append(rows, ts.UnixNano())
	}
	vl, backend := newGridReadsVL(t, rows, nil)
	p := newSpanTestProxy(t, backend, 0, nil, nil)
	end := now.Add(-20 * time.Minute)
	start := end.Add(-3*time.Hour + 7*time.Second) // head [start, start's hour end), off the grid
	cellStart := start.Truncate(time.Hour)
	rec := spanAsk(t, context.Background(), p, `{app="svc"}`, start, end, 1000, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	c := vl.take()
	readCell := false
	for _, r := range c.reads {
		if r.start == cellStart.UnixNano() {
			readCell = true
		}
		if r.start == start.UnixNano() {
			t.Fatalf("head read on its own [%d, %d), want its split window", r.start, r.end)
		}
	}
	if !readCell {
		t.Fatalf("reads %v: the head's split window was not read", c.reads)
	}
	for _, move := range []time.Duration{time.Minute, 17 * time.Minute} {
		moved := start.Add(move)
		rec := spanAsk(t, context.Background(), p, `{app="svc"}`, moved, end, 1000, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d", rec.Code)
		}
		if c := vl.take(); c.calls != 0 {
			t.Fatalf("start moved %s: %d VictoriaLogs calls (%v), want the head from its kept split window", move, c.calls, c.reads)
		}
		fresh := newSpanTestProxy(t, backend, 0, nil, nil)
		want := spanAsk(t, context.Background(), fresh, `{app="svc"}`, moved, end, 1000, "")
		vl.take()
		if spanCanonicalAnswer(rec.Body.Bytes()) != spanCanonicalAnswer(want.Body.Bytes()) {
			t.Fatalf("start moved %s: answer differs from a cold proxy's", move)
		}
	}
	if head, cell := gridHeadKeys(t, p, start, 1000, ""); gridKept(p, head) || !gridKept(p, cell) {
		t.Fatal("newest first: the head window was kept, or its split window was not")
	}
	// Read oldest first: the head is read alone and kept nowhere.
	q := newSpanTestProxy(t, backend, 0, nil, nil)
	if rec := spanAsk(t, context.Background(), q, `{app="svc"}`, start, start.Add(90*time.Minute), 30, "forward"); rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	c = vl.take()
	if len(c.reads) == 0 || c.reads[0].start != start.UnixNano() {
		t.Fatalf("forward head reads %v, want the head alone first", c.reads)
	}
	if head, cell := gridHeadKeys(t, q, start, 30, "forward"); gridKept(q, head) || gridKept(q, cell) {
		t.Fatal("oldest first: the head window or its split window was kept")
	}
}

// Differential: random data (empty, sparse and dense hours, equal timestamps,
// rows that do not decode, rows on an hour's last nanosecond), ranges,
// limits, directions and span settings; each request is moved and repeated
// with the clock moving, and every answer of the proxy that keeps its cache
// equals the answer of a cold proxy, with no more VictoriaLogs calls (no more
// rows than one limit over with span reads). Answers on data that decodes are
// Loki's.
//
// conformance: semantics/query-range-window-grid-pieces
func TestQueryRangeWindow_GridPiecesMatchColdDifferential(t *testing.T) {
	for seed := int64(1); seed <= 60; seed++ {
		// A subtest per seed: its proxies shut down, its caches close and its clock moves back when the seed ends, so
		// the test holds one seed's proxies at a time (all 60 seeds' took about 2.7 GB of heap).
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			gridPiecesCheck(t, seed, uint8(seed%7), uint8(seed%5), uint8(seed%3), seed%2 == 0)
		})
	}
}

func FuzzQueryRangeWindowGridPieces(f *testing.F) {
	f.Add(int64(1), uint8(0), uint8(0), uint8(0), false)
	f.Add(int64(7), uint8(3), uint8(2), uint8(1), true)
	f.Add(int64(42), uint8(6), uint8(4), uint8(2), false)
	f.Fuzz(func(t *testing.T, seed int64, endBack, moveKind, limitKind uint8, forward bool) {
		gridPiecesCheck(t, seed, endBack%7, moveKind%5, limitKind%4, forward)
	})
}

func gridPiecesCheck(t *testing.T, seed int64, endBack, moveKind, limitKind uint8, forward bool) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	// The clock at 3, 12 or 30 minutes past the hour (the previous split
	// window not settled yet, just settled, long settled), or where it is.
	if minute := []time.Duration{3 * time.Minute, 12 * time.Minute, 30 * time.Minute, -1}[uint64(seed)%4]; minute >= 0 {
		at := cache.Now()
		advanceCacheClock(t, (minute-at.Sub(at.Truncate(time.Hour))+time.Hour)%time.Hour)
	}
	now := cache.Now().UTC()
	rows, undecodable := spanTestRows(rng, now.Add(-40*time.Hour), now.Add(2*time.Hour))
	clean := rng.Intn(3) == 0
	if clean {
		// Loki's lines: every row decodes, none on a split window's last
		// nanosecond (a window read leaves its end out, as before).
		undecodable = nil
		kept := rows[:0]
		for _, ts := range rows {
			if floorModNs(ts+1, int64(time.Hour)) != 0 {
				kept = append(kept, ts)
			}
		}
		rows = kept
	}
	vl, backend := newGridReadsVL(t, rows, undecodable)
	spanMax := time.Duration(0)
	if rng.Intn(2) == 0 {
		spanMax = 24 * time.Hour
	}
	limit := []int{1, 7, 100, 1000}[limitKind%4]
	direction := ""
	if forward {
		direction = "forward"
	}
	end := now.Add(-time.Duration(endBack) * 37 * time.Minute)
	width := time.Duration(1+rng.Intn(30))*time.Hour + time.Duration(rng.Int63n(int64(time.Hour)))
	warm := newSpanTestProxy(t, backend, spanMax, nil, nil)
	var clock time.Duration
	for step := 0; step < 5; step++ {
		var move time.Duration
		switch moveKind {
		case 0: // refresh: the clock and the range move together
			move = time.Duration(1+rng.Intn(120)) * time.Second
			advanceCacheClock(t, move)
			clock += move
		case 1: // the range moves back
			move = -time.Duration(rng.Intn(20)) * time.Minute
		case 2: // the clock moves, the range stays
			advanceCacheClock(t, 3*time.Minute)
			clock += 3 * time.Minute
		case 3: // zoom: the start moves
			width += time.Duration(rng.Intn(90)-45) * time.Minute
		default: // the range moves forward a few minutes
			move = time.Duration(rng.Intn(7)) * time.Minute
		}
		// A nanosecond on: every step misses the response cache, which this
		// differential is not about.
		end = end.Add(move + 1)
		if width < 2*time.Hour {
			width = 2 * time.Hour
		}
		start := end.Add(-width)
		vl.take()
		got := spanAsk(t, context.Background(), warm, `{app="svc"}`, start, end, limit, direction)
		wc := vl.take()
		warmCalls := wc.calls
		cold := newSpanTestProxy(t, backend, spanMax, nil, nil)
		want := spanAsk(t, context.Background(), cold, `{app="svc"}`, start, end, limit, direction)
		// Span reads size their batches by the lines already collected,
		// which cached windows change (a cached window is read in no batch),
		// so with spans the bound is on rows: a stop inside a window costs at
		// most one limit more, as in TestQueryRangeSpanReadsAnswerLikeWindowReads.
		if cc := vl.take(); (spanMax == 0 && warmCalls > cc.calls) || wc.rows > cc.rows+int64(limit) {
			t.Fatalf("seed %d step %d: kept cache made %d VictoriaLogs calls for %d rows, a cold proxy %d for %d (span %s start %d end %d)\nwarm %v\ncold %v",
				seed, step, warmCalls, wc.rows, cc.calls, cc.rows, spanMax, start.UnixNano(), end.UnixNano(), wc.reads, cc.reads)
		}
		if got.Code != http.StatusOK || want.Code != http.StatusOK {
			t.Fatalf("seed %d step %d: status %d / %d", seed, step, got.Code, want.Code)
		}
		if a, b := spanCanonicalAnswer(got.Body.Bytes()), spanCanonicalAnswer(want.Body.Bytes()); a != b {
			// The lines one answer has and the other has not.
			counts := map[int64]int{}
			for _, ts := range gridAnswerTimes(t, got.Body.Bytes(), forward) {
				counts[ts]++
			}
			for _, ts := range gridAnswerTimes(t, want.Body.Bytes(), forward) {
				counts[ts]--
			}
			for ts, n := range counts {
				if n != 0 {
					t.Logf("line %d: kept-cache answer has %+d (undecodable %v)", ts, n, undecodable[ts])
				}
			}
			t.Fatalf("seed %d step %d (%s..%s, limit %d, %q, span %s, clock +%s): kept-cache answer differs from a cold proxy's\nwarm: %.400s\ncold: %.400s",
				seed, step, start.Format(time.RFC3339Nano), end.Format(time.RFC3339Nano), limit, direction, spanMax, clock, a, b)
		}
		if clean {
			if a, b := gridAnswerTimes(t, got.Body.Bytes(), forward), lokiNewestOrOldest(rows, nil, start.UnixNano(), end.UnixNano(), limit, direction); !gridSameTimes(a, b) {
				t.Fatalf("seed %d step %d: %d lines, want Loki's %d", seed, step, len(a), len(b))
			}
		}
	}
}

// gridAnswerTimes returns the line timestamps of a log answer in answer order.
func gridAnswerTimes(t *testing.T, body []byte, forward bool) []int64 {
	t.Helper()
	var got []int64
	for _, part := range strings.Split(string(body), `["`)[1:] {
		ts, err := strconv.ParseInt(part[:strings.IndexByte(part, '"')], 10, 64)
		if err == nil {
			got = append(got, ts)
		}
	}
	sortTimes(got, forward)
	return got
}

func sortTimes(ts []int64, forward bool) {
	for i := 1; i < len(ts); i++ {
		for j := i; j > 0 && ((forward && ts[j] < ts[j-1]) || (!forward && ts[j] > ts[j-1])); j-- {
			ts[j], ts[j-1] = ts[j-1], ts[j]
		}
	}
}

func gridSameTimes(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Two replicas sharing the peer tier: the head split window, history windows
// and settled tail pieces one replica read reach the other, which answers a
// refresh of the same range with only the newest pieces read from
// VictoriaLogs: pushed to it when it is a replica of every key (replication
// factor 2), or fetched from the other replica's memory (factor 1, peer hits).
//
// conformance: semantics/query-range-window-grid-pieces
func TestQueryRangeWindow_GridPiecesReachPeers(t *testing.T) {
	for _, rf := range []int{2, 1} {
		t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
			// With one copy of every key the ring puts each key on one of the two
			// replicas by their addresses, which are loopback ports chosen at
			// random: in about one run in a thousand it puts every key the first
			// replica wrote on the second one, which then holds all of them and
			// has nothing to fetch from the first. Such a ring cannot show a
			// fetch, so the check runs again on new ports; the claim (the second
			// replica reads a window from the first one's memory) is asserted on
			// every ring that can show it.
			for attempt := 0; attempt < 20; attempt++ {
				if !gridPeersCheck(t, rf) {
					return
				}
			}
			t.Fatal("twenty rings in a row put every key on the second replica")
		})
	}
}

// gridPeersCheck reports true when the ring it ran on gave the first replica no
// key (nothing to fetch from it), after the checks that hold on any ring.
func gridPeersCheck(t *testing.T, rf int) bool {
	at := cache.Now()
	advanceCacheClock(t, (30*time.Minute-at.Sub(at.Truncate(time.Hour))+time.Hour)%time.Hour)
	now := cache.Now().UTC()
	var rows []int64
	for ts := now.Add(-30 * time.Hour).Truncate(time.Minute).Add(1500 * time.Millisecond); ts.Before(now.Add(time.Hour)); ts = ts.Add(2 * time.Minute) {
		rows = append(rows, ts.UnixNano())
	}
	vl, backend := newGridReadsVL(t, rows, nil)
	listeners := make([]net.Listener, 2)
	addrs := make([]string, 2)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i], addrs[i] = l, l.Addr().String()
	}
	proxies := make([]*Proxy, 2)
	peers := make([]*cache.PeerCache, 2)
	var written struct {
		sync.Mutex
		keys []string
	}
	for i := range listeners {
		pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: addrs[i], DiscoveryType: "static", StaticPeers: strings.Join(addrs, ","),
			Timeout: 2 * time.Second, AuthToken: "fleet-token", WriteThrough: true, WriteThroughMinTTL: time.Second, ReplicationFactor: rf})
		t.Cleanup(pc.Close)
		peers[i] = pc
		if i == 0 {
			// The keys the first replica writes: which of them it owns decides
			// whether the second one has anything to fetch from it.
			pc.SetPushFilter(func(key string) bool {
				written.Lock()
				written.keys = append(written.keys, key)
				written.Unlock()
				return true
			})
		}
		c := cache.New(60*time.Second, 50000)
		c.SetL3(pc)
		t.Cleanup(c.Close)
		p := newSpanTestProxy(t, backend, 24*time.Hour, c, func(cfg *Config) {
			cfg.PeerCache, cfg.PeerAuthToken = pc, "fleet-token"
		})
		proxies[i] = p
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func(l net.Listener) { _ = server.Serve(l) }(listeners[i])
		t.Cleanup(func() { _ = server.Close() })
	}
	ask := func(p *Proxy, end time.Time) *httptest.ResponseRecorder {
		rec := spanAsk(t, context.Background(), p, `{app="svc"}`, end.Add(-6*time.Hour), end, 1000, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
		return rec
	}
	ask(proxies[0], now)
	cold := vl.take()
	// Every entry A kept that B is a replica of reached B through the peer
	// tier (both replicas of every key at factor 2, the keys B owns at
	// factor 1).
	written.Lock()
	toB := int64(0)
	for _, key := range written.keys {
		if peers[1].IsReplica(key) {
			toB++
		}
	}
	written.Unlock()
	waitFor(t, func() bool {
		pushed := peers[0].WTPushes.Load()
		got, _ := proxies[1].cache.Size()
		return pushed >= toB && int64(got) >= pushed
	})
	advanceCacheClock(t, 30*time.Second)
	end := now.Add(30 * time.Second)
	got := ask(proxies[1], end)
	refresh := vl.take()
	if refresh.calls != 1 {
		t.Fatalf("replica B's refresh: %d VictoriaLogs calls (%v), want only the newest pieces (cold on A: %d)", refresh.calls, refresh.reads, cold.calls)
	}
	fresh := newSpanTestProxy(t, backend, 24*time.Hour, nil, nil)
	if want := ask(fresh, end); spanCanonicalAnswer(got.Body.Bytes()) != spanCanonicalAnswer(want.Body.Bytes()) {
		t.Fatal("replica B's answer differs from a cold proxy's")
	}
	if rf == 1 && peers[1].PeerHits.Load() == 0 {
		written.Lock()
		owned := 0
		for _, key := range written.keys {
			if peers[0].IsOwner(key) {
				owned++
			}
		}
		written.Unlock()
		if owned == 0 {
			t.Logf("rf=%d: the ring owns none of the first replica's keys on it; checking again on new ports", rf)
			return true
		}
		t.Fatalf("replica B read no window from replica A, which owns %d of its keys", owned)
	}
	t.Logf("rf=%d cold on A: %d calls %d rows %d bytes; refresh on B: %d calls %d rows %d bytes, %d peer hits", rf, cold.calls, cold.rows, cold.bytes, refresh.calls, refresh.rows, refresh.bytes, peers[1].PeerHits.Load())
	return false
}

// queryRangeHeadCell, queryRangeTailPieces and queryRangeWindowKeepable on
// grid edges.
func TestQueryRangeWindow_GridPieceBounds(t *testing.T) {
	p := &Proxy{queryRangeSplitInterval: time.Hour, queryRangeAlignWindows: true, queryRangeFreshness: 10 * time.Minute, queryRangeHistoryCacheTTL: 24 * time.Hour}
	h := cache.Now().Add(-5 * time.Hour).Truncate(time.Hour).UnixNano()
	hour, g := int64(time.Hour), int64(5*time.Minute)
	if got := p.queryRangeTailGrid(); got != g {
		t.Fatalf("tail grid %d, want 5m", got)
	}
	for _, tc := range []struct {
		w            queryRangeWindow
		head, keep   bool
		pieces, last int
	}{
		{w: queryRangeWindow{h, h + hour}, keep: true},                                          // a split window (its end left out)
		{w: queryRangeWindow{h, h + hour - 1}, keep: true, pieces: 11, last: 1},                 // a tail ending 1 ns before the grid
		{w: queryRangeWindow{h + 7, h + hour}, head: true},                                      // a head
		{w: queryRangeWindow{h + g, h + hour}, head: true, keep: true},                          // a head on the tail grid
		{w: queryRangeWindow{h, h + 23*int64(time.Minute) + 5}, keep: true, pieces: 4, last: 1}, // a tail: 4 pieces and the rest
		{w: queryRangeWindow{h, h + 20*int64(time.Minute)}, keep: true, pieces: 4},              // a tail ending on the tail grid
		{w: queryRangeWindow{h, h + 3*int64(time.Minute)}, keep: true},                          // a tail shorter than a piece
	} {
		if _, ok := p.queryRangeHeadCell(tc.w, logQueryShape{}); ok != tc.head {
			t.Errorf("%v: head %v, want %v", tc.w, ok, tc.head)
		}
		if got := p.queryRangeWindowKeepable(tc.w); got != tc.keep {
			t.Errorf("%v: keepable %v, want %v", tc.w, got, tc.keep)
		}
		req := httptest.NewRequest(http.MethodGet, "/?direction=forward", nil)
		pieces := p.queryRangeTailPieces(req, tc.w, logQueryShape{})
		if len(pieces) != tc.pieces+tc.last {
			t.Errorf("%v: %d pieces, want %d", tc.w, len(pieces), tc.pieces+tc.last)
			continue
		}
		for i, piece := range pieces {
			if i < tc.pieces && (piece.endNs-piece.startNs != g || !p.queryRangeWindowKeepable(piece)) {
				t.Errorf("%v: piece %d %v is not a tail-grid piece", tc.w, i, piece)
			}
			if i > 0 && piece.startNs != pieces[i-1].endNs {
				t.Errorf("%v: pieces %v not adjacent", tc.w, pieces)
			}
		}
		if n := len(pieces); n > 0 && (pieces[0].startNs != tc.w.startNs || pieces[n-1].endNs != tc.w.endNs) {
			t.Errorf("%v: pieces %v do not cover the tail", tc.w, pieces)
		}
	}
	// Near now: pieces stop before now - freshness.
	now := cache.Now().UnixNano()
	tailStart := now - floorModNs(now, hour)
	if now-tailStart > int64(15*time.Minute) {
		pieces := p.queryRangeTailPieces(httptest.NewRequest(http.MethodGet, "/", nil), queryRangeWindow{tailStart, now}, logQueryShape{})
		for _, piece := range pieces[1:] { // newest first: the rest up to now leads
			if piece.endNs > now-int64(10*time.Minute) {
				t.Errorf("piece %v ends after now - freshness", piece)
			}
		}
	}
	// Unaligned splitting keeps every window, as before, and cuts nothing.
	p.queryRangeAlignWindows = false
	if !p.queryRangeWindowKeepable(queryRangeWindow{h + 7, h + hour - 1}) || p.queryRangeTailPieces(httptest.NewRequest(http.MethodGet, "/", nil), queryRangeWindow{h, h + hour/2}, logQueryShape{}) != nil {
		t.Fatal("unaligned splitting changed")
	}
}

// A tail whose limit its first held pieces fill counts as window cache hits
// only the pieces it used, not the ones looked up ahead.
//
// conformance: semantics/query-range-window-grid-pieces
func TestQueryRangeWindow_TailCountsOnlyUsedPieces(t *testing.T) {
	at := cache.Now()
	advanceCacheClock(t, (40*time.Minute-at.Sub(at.Truncate(time.Hour))+time.Hour)%time.Hour)
	now := cache.Now().UTC()
	h := now.Truncate(time.Hour).Add(-2 * time.Hour)
	var rows []int64
	for ts := h.Add(-time.Hour).Add(1500 * time.Millisecond); ts.Before(now); ts = ts.Add(time.Minute) {
		rows = append(rows, ts.UnixNano())
	}
	vl, backend := newGridReadsVL(t, rows, nil)
	p := newSpanTestProxy(t, backend, 0, nil, nil)
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22svc%22%7D&direction=forward", nil)
	shape := p.newLogQueryShape(`{app="svc"}`)
	tail := queryRangeWindow{startNs: h.UnixNano(), endNs: h.Add(37*time.Minute + 3*time.Second).UnixNano()}
	pieces := p.queryRangeTailPieces(req, tail, shape)
	if len(pieces) != 8 {
		t.Fatalf("%d pieces, want seven 5m pieces and the rest", len(pieces))
	}
	if _, err := p.fetchQueryRangeTailWindow(context.Background(), req, `app:="svc"`, "1000", 1000, tail, pieces, shape, false, false); err != nil {
		t.Fatal(err)
	}
	vl.take()
	hits := func() string {
		for _, line := range strings.Split(collectMetricsText(t, p.metrics), "\n") {
			if strings.HasPrefix(line, "loki_vl_proxy_window_cache_hit_total ") {
				return strings.TrimPrefix(line, "loki_vl_proxy_window_cache_hit_total ")
			}
		}
		return "0"
	}
	before := hits()
	// Seven lines still missing (oldest first): the first two pieces hold them.
	got, err := p.fetchQueryRangeTailWindow(context.Background(), req, `app:="svc"`, "1000", 7, tail, pieces, shape, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Entries) != 7 || vl.take().calls != 0 {
		t.Fatalf("%d lines, want 7 from the cache", len(got.Entries))
	}
	b, _ := strconv.Atoi(before)
	if a, _ := strconv.Atoi(hits()); a-b != 2 {
		t.Fatalf("%d window cache hits counted, want the 2 pieces used", a-b)
	}
}
