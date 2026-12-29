package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// TestFlagScreenCleanKeyKeepsEveryFieldApart: the clean verdict's key names its version, the VictoriaLogs gate set, the
// request's scope, the read's filter text and the hour, each length-prefixed: two filters that would join to the same
// text with a delimiter, two tenants and two hours get keys of their own, and a key computed with forwarded
// credentials stays recognisable (no peer push).
//
// conformance: quality/logfmt-flag-screen-clean-verdicts
func TestFlagScreenCleanKeyKeepsEveryFieldApart(t *testing.T) {
	p := newTestProxyWithOptions(t)
	ctx := context.WithValue(context.Background(), orgIDKey, "a")
	other := context.WithValue(context.Background(), orgIDKey, "b")
	hour := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	keys := map[string]string{}
	for name, k := range map[string]string{
		"base":         p.flagScreenCleanKey(ctx, `{app="a"} NOT _msg:~"x"`, hour),
		"other filter": p.flagScreenCleanKey(ctx, `{app="a"} NOT _msg:~"y"`, hour),
		"other tenant": p.flagScreenCleanKey(other, `{app="a"} NOT _msg:~"x"`, hour),
		"other hour":   p.flagScreenCleanKey(ctx, `{app="a"} NOT _msg:~"x"`, hour.Add(time.Hour)),
		"split field":  p.flagScreenCleanKey(ctx, `{app="a"} NOT _msg:~"x"`+"\x00", hour),
	} {
		if prev, dup := keys[k]; dup {
			t.Fatalf("%s and %s share the key %s", name, prev, k)
		}
		keys[k] = name
		if !strings.HasPrefix(k, "logfmt-flag-screen-clean:v"+flagScreenCleanVersion+":") || !peerPushAllowed(k) {
			t.Fatalf("%s: key %q", name, k)
		}
	}
	if got := appendField(appendField(nil, "ab"), "c"); string(got) == string(appendField(appendField(nil, "a"), "bc")) {
		t.Fatal("appendField joins two field lists to the same bytes")
	}
}

// flagScreenBackend is a VictoriaLogs serving app="a" lines of a key each (more distinct lines than any series limit),
// one a second from first to last, every one plain for the flag screen unless bad names it: a candidate --strict
// rejects. It counts each kind of read and keeps the windows of the screen's counts. When overlap is set, a screen's
// count and the unflagged query's stats read each wait (up to two seconds) for the other, and overlapped tells
// whether both were in flight at once.
type flagScreenBackend struct {
	mu          sync.Mutex
	first, last time.Time
	bad         time.Time
	calls       map[string]int
	screened    [][2]time.Time
	screenTexts []string
	statsTexts  []string // the stats reads' query text
	overlap     bool
	statsSeen   chan struct{}
	screenSeen  chan struct{}
	overlapped  bool
	statsAlone  bool
	screenFails bool // the screen's count answers 500: the screen cannot decide
	// unterminated, when set, answers the unterminated-quote screen's count: the distinct lines it matches.
	unterminated *regexp.Regexp
	paths        map[string]int
}

// once closes c unless it is closed.
func once(c chan struct{}) {
	select {
	case <-c:
	default:
		close(c)
	}
}

func (b *flagScreenBackend) line(at time.Time) string {
	if at.Equal(b.bad) {
		return `k="unterminated method=GET`
	}
	return fmt.Sprintf("method=GET k%d=1", at.Unix())
}

func (b *flagScreenBackend) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls, b.screened, b.screenTexts = map[string]int{}, nil, nil
	b.statsSeen, b.screenSeen, b.overlapped, b.statsAlone = make(chan struct{}), make(chan struct{}), false, false
}

func (b *flagScreenBackend) server(t *testing.T) *httptest.Server {
	plain := regexp.MustCompile(lower.LogfmtFlagCandidates(false).(logsql.FieldFilter).Value)
	stamp := func(v string) time.Time {
		if ns, err := strconv.ParseInt(v, 10, 64); err == nil {
			return time.Unix(0, ns)
		}
		at, _ := time.Parse(time.RFC3339Nano, v)
		return at
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		if b.paths != nil {
			b.mu.Lock()
			b.paths[r.URL.Path]++
			b.mu.Unlock()
		}
		from, to := stamp(r.Form.Get("start")), stamp(r.Form.Get("end"))
		lines := func(fn func(at time.Time)) {
			for at := b.first; !at.After(b.last); at = at.Add(time.Second) {
				if !at.Before(from) && at.Before(to) {
					fn(at)
				}
			}
		}
		switch r.URL.Path {
		case "/select/logsql/field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			b.mu.Lock()
			b.calls["stats"]++
			b.statsTexts = append(b.statsTexts, query)
			seen, screenSeen, wait := b.statsSeen, b.screenSeen, b.overlap
			b.mu.Unlock()
			once(seen)
			if wait {
				// Both reads in flight at once: the stats read waits for the screen's count as the count waits for it.
				select {
				case <-screenSeen:
				case <-time.After(2 * time.Second):
					b.mu.Lock()
					b.statsAlone = true
					b.mu.Unlock()
				}
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/select/logsql/query":
			switch {
			case b.unterminated != nil && strings.Contains(query, `method\"?=.*`) && !strings.Contains(query, `=\"(?:[^`) && strings.Contains(query, "count_uniq("):
				// the alike-key screen alone (no line writes method twice here)
				b.mu.Lock()
				b.calls["screen"]++
				b.screened = append(b.screened, [2]time.Time{from, to})
				b.screenTexts = append(b.screenTexts, query)
				b.mu.Unlock()
				_, _ = w.Write([]byte(`{"n":"0"}` + "\n"))
			case strings.Contains(query, "NOT _msg:~") && strings.Contains(query, "count_uniq("):
				b.mu.Lock()
				b.calls["screen"]++
				b.screened = append(b.screened, [2]time.Time{from, to})
				b.screenTexts = append(b.screenTexts, query)
				wait, seen, screenSeen := b.overlap, b.statsSeen, b.screenSeen
				b.mu.Unlock()
				once(screenSeen)
				if wait {
					select {
					case <-seen:
						b.mu.Lock()
						b.overlapped = true
						b.mu.Unlock()
					case <-time.After(2 * time.Second):
					}
				}
				if b.screenFails {
					http.Error(w, "unavailable", http.StatusInternalServerError)
					return
				}
				groups := map[string]bool{}
				var newest time.Time
				lines(func(at time.Time) {
					if l := b.line(at); !plain.MatchString(l) {
						groups[l] = true
						newest = at
					}
				})
				writeScreenCount(w, query, len(groups), newest)
			case b.unterminated != nil && strings.Contains(query, "_msg:~") && strings.Contains(query, "count_uniq("):
				b.mu.Lock()
				b.calls["screen"]++
				b.screened = append(b.screened, [2]time.Time{from, to})
				b.screenTexts = append(b.screenTexts, query)
				b.mu.Unlock()
				groups := map[string]bool{}
				var newest time.Time
				lines(func(at time.Time) {
					if l := b.line(at); b.unterminated.MatchString(l) {
						groups[l] = true
						newest = at
					}
				})
				writeScreenCount(w, query, len(groups), newest)
			case strings.Contains(query, "NOT _msg:~") && strings.Contains(query, "min(_time)"):
				b.mu.Lock()
				b.calls["list"]++
				b.mu.Unlock()
				lines(func(at time.Time) {
					if l := b.line(at); !plain.MatchString(l) {
						fmt.Fprintf(w, `{"_stream":"{app=\"a\"}","level":"","detected_level":"","_msg":%q,"n":%q}`+"\n", l, at.UTC().Format(time.RFC3339Nano))
					}
				})
			case strings.Contains(query, "count_uniq("):
				b.mu.Lock()
				b.calls["bound"]++
				b.mu.Unlock()
				_, _ = w.Write([]byte(`{"n":"1000000"}` + "\n"))
			default:
				b.mu.Lock()
				b.calls["rows"]++
				b.mu.Unlock()
				lines(func(at time.Time) {
					fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":%q}`+"\n", at.UTC().Format(time.RFC3339Nano), b.line(at))
				})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (b *flagScreenBackend) snapshot() (map[string]int, [][2]time.Time, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	calls := map[string]int{}
	for k, v := range b.calls {
		calls[k] = v
	}
	return calls, append([][2]time.Time(nil), b.screened...), b.overlapped && !b.statsAlone
}

func flagScreenProxy(t *testing.T, backend string, historyTTL time.Duration) *Proxy {
	t.Helper()
	p, err := New(Config{BackendURL: backend, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 30,
		QueryRangeHistoryCacheTTL: historyTTL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	return p
}

// flagScreenPin, when set, moves the cache clock back to the instant a test pinned it at, before each request: the
// clock keeps running, and a subtest pinned seconds before a freshness limit crossed it when the host was slow.
var flagScreenPin func()

func askFlagScreen(p *Proxy, q string, start, end time.Time) *httptest.ResponseRecorder {
	if flagScreenPin != nil {
		flagScreenPin()
	}
	params := url.Values{"query": {q}, "start": {fmt.Sprint(start.UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	rec := httptest.NewRecorder()
	p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	return rec
}

// TestLogfmtFlagScreenKeepsSettledHoursClean: a clean screen (no candidate row) keeps each settled hour it read as
// clean, so the next window of the selector reads only the part no verdict covers: a window inside the covered hours
// reads nothing, a window moved past them reads the new part alone (one read), a window moved back inside its first
// hour reads only the part before the covered one (with the recent hours, a read of each part, both at once), a window near now
// reads its recent hours again on every request (never kept), a window with a candidate keeps nothing, and with the history TTL off
// nothing is kept. Every answer is the query without the flags, as without the verdicts.
//
// The clock is pinned (cache.AdvanceClockForTesting moves the clock the proxy decides "settled" on; the test reads
// the same one) at instants whose minute and second decide which hours the windows near now cover: the hour's
// first seconds, minute 1, just before and at the freshness limit, half past, the last seconds of an hour and of a
// day, so no minute of the real clock can make it fail.
//
// conformance: quality/logfmt-flag-screen-clean-verdicts
func TestLogfmtFlagScreenKeepsSettledHoursClean(t *testing.T) {
	day := time.Date(2026, time.March, 14, 0, 0, 0, 0, time.UTC)
	var instants []time.Time
	for _, at := range []time.Duration{
		14*time.Hour + 0*time.Minute, 14*time.Hour + 30*time.Second, 14*time.Hour + time.Minute, 14*time.Hour + 9*time.Minute + 59*time.Second,
		14*time.Hour + 10*time.Minute, 14*time.Hour + 10*time.Minute + time.Second, 14*time.Hour + 30*time.Minute, 14*time.Hour + 59*time.Minute + 55*time.Second,
		23*time.Hour + 59*time.Minute + 55*time.Second, 24*time.Hour + 5*time.Second,
	} {
		instants = append(instants, day.Add(at))
	}
	for m := 0; m < 60; m++ { // and every minute of an hour
		instants = append(instants, day.Add(15*time.Hour+time.Duration(m)*time.Minute+20*time.Second))
	}
	for _, target := range instants {
		t.Run(target.Format("15-04-05"), func(t *testing.T) {
			var restores []func()
			pin := func() { restores = append(restores, cache.AdvanceClockForTesting(target.Sub(cache.Now()))) }
			pin()
			flagScreenPin = pin
			defer func() {
				flagScreenPin = nil
				for _, restore := range restores {
					restore()
				}
			}()
			logfmtFlagScreenKeepsSettledHoursClean(t, cache.Now())
		})
	}
}

func logfmtFlagScreenKeepsSettledHoursClean(t *testing.T, now time.Time) {
	const q = `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`
	const unflagged = `sum by (method) (count_over_time({app="a"} | logfmt [1m]))`
	h := now.Truncate(time.Hour).Add(-6 * time.Hour)
	b := &flagScreenBackend{first: h.Add(-time.Hour), last: now.Add(time.Hour)}
	srv := b.server(t)
	check := func(p *Proxy, start, end time.Time, wantScreens int, what string) [][2]time.Time {
		t.Helper()
		b.reset()
		got := askFlagScreen(p, q, start, end)
		calls, screened, _ := b.snapshot()
		if calls["screen"] != wantScreens {
			t.Fatalf("%s: %d screen reads %v (calls %v), want %d", what, calls["screen"], screened, calls, wantScreens)
		}
		want := askFlagScreen(flagScreenProxy(t, srv.URL, 0), unflagged, start, end)
		if got.Code != http.StatusOK || got.Code != want.Code || got.Body.String() != want.Body.String() {
			t.Fatalf("%s: %d %.200s, the unflagged query %d %.200s", what, got.Code, got.Body.String(), want.Code, want.Body.String())
		}
		return screened
	}
	p := flagScreenProxy(t, srv.URL, time.Hour)
	start, end := h.Add(10*time.Minute), h.Add(3*time.Hour+20*time.Minute) // settled: ends hours before now
	if s := check(p, start, end, 1, "cold"); !s[0][0].Equal(start.Add(-time.Minute)) {
		t.Fatalf("cold: read %v, want the whole window from %v", s, start.Add(-time.Minute))
	}
	check(p, start.Add(5*time.Minute), end.Add(-5*time.Minute), 0, "inside the covered hours")
	moved := check(p, start.Add(20*time.Minute), end.Add(20*time.Minute), 1, "moved past them")
	if got := moved[0]; got[0].Before(end) || got[1].After(end.Add(20*time.Minute+time.Second)) {
		t.Fatalf("moved: read %v, want only (%v, %v]", got, end, end.Add(20*time.Minute))
	}
	check(p, start.Add(20*time.Minute), end.Add(20*time.Minute), 0, "the moved window again")

	// Moved back inside its first hour: only the front the verdicts do not cover is read.
	back := check(p, start.Add(-5*time.Minute), end, 1, "moved back")
	if got := back[0]; !got[0].Equal(start.Add(-6*time.Minute)) || !got[1].Before(start) {
		t.Fatalf("moved back: read %v, want only [%v, %v)", got, start.Add(-6*time.Minute), start.Add(-time.Minute))
	}
	check(p, start.Add(-5*time.Minute), end, 0, "the moved-back window again")

	// Near now: the rows after the settled edge are read on every request and never kept; the part of the hour that holds
	// the edge before it is kept (flagScreenEdge), so a moved window reads from the edge on, not from the hour's start.
	// Its start is 20 minutes into an hour whatever the minute of now: the front the moved-back window adds (two
	// minutes before the covered part) then stays inside that hour. At minutes 30 to 32 of the real clock, 90 minutes
	// before now left it in the minute or two after an hour's start, the front crossed the boundary into an hour with
	// no verdict, and the screen read the whole span in one read, as it should.
	recentStart := now.Add(-90 * time.Minute).Truncate(time.Hour).Add(20 * time.Minute)
	check(p, recentStart, now, 1, "near now")
	s := check(p, recentStart.Add(time.Minute), now.Add(time.Minute), 1, "near now, moved")
	edge := now.Add(-10 * time.Minute) // -query-range-freshness 10m
	// The first request's edge is the covered part's end: the real clock runs between the pin and the request (a slow
	// host under the race detector took a second), so the read starts a little after the edge computed here.
	if s[0][0].Before(edge.Add(-time.Second)) || s[0][0].After(edge.Add(time.Minute)) {
		t.Fatalf("near now, moved: read %v, want from the settled edge (%v) on", s, edge)
	}
	// Near now and moved back inside its first settled hour: the front and the hours not settled, each read over its
	// own span (two reads in flight at once), the covered hours between them not read again.
	fresh := flagScreenProxy(t, srv.URL, time.Hour)
	b.reset()
	askFlagScreen(fresh, q, recentStart.Add(-2*time.Hour), now)
	b.reset()
	askFlagScreen(fresh, q, recentStart.Add(-2*time.Hour-time.Minute), now)
	calls, screened, _ := b.snapshot()
	b.mu.Lock()
	texts := append([]string(nil), b.screenTexts...)
	b.mu.Unlock()
	sort.Slice(screened, func(i, j int) bool { return screened[i][0].Before(screened[j][0]) })
	frontFrom, firstCovered := recentStart.Add(-2*time.Hour-2*time.Minute), recentStart.Add(-2*time.Hour-time.Minute)
	if calls["screen"] != 2 || len(texts) != 2 || strings.Contains(texts[0]+texts[1], "_time:[") ||
		!screened[0][0].Equal(frontFrom) || screened[0][1].After(firstCovered) ||
		!screened[1][0].After(firstCovered.Add(time.Hour)) {
		t.Fatalf("near now, moved back: %d reads %v %q, want the front from %v and the hours not settled, each alone", calls["screen"],
			screened, texts, frontFrom)
	}
	if _, to, ok := p.flagScreenCovered(context.Background(), "", now.Truncate(time.Hour)); ok && !to.Before(edge) {
		t.Fatalf("an hour near now holds a verdict up to %v, past the settled edge %v", to, edge)
	}

	// Without the history TTL nothing is kept.
	off := flagScreenProxy(t, srv.URL, 0)
	check(off, start, end, 1, "history TTL off, cold")
	check(off, start.Add(5*time.Minute), end.Add(-5*time.Minute), 1, "history TTL off, inside")
}

// TestLogfmtFlagScreenKeepsNothingWithCandidates: a window holding a row --strict rejects keeps no clean verdict for
// any of its hours, and its answer is Loki's pipeline error as before.
//
// conformance: quality/logfmt-flag-screen-clean-verdicts
func TestLogfmtFlagScreenKeepsNothingWithCandidates(t *testing.T) {
	const q = `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`
	h := time.Now().Truncate(time.Hour).Add(-6 * time.Hour)
	// overlap: the screen's count waits for a stats read in flight (up to 2 s), so a read asked beside it is seen.
	b := &flagScreenBackend{first: h.Add(-time.Hour), last: h.Add(5 * time.Hour), bad: h.Add(2*time.Hour + 30*time.Minute), overlap: true}
	srv := b.server(t)
	p := flagScreenProxy(t, srv.URL, time.Hour)
	start, end := h.Add(10*time.Minute), h.Add(3*time.Hour+20*time.Minute)
	for i, w := range [][2]time.Time{{start, end}, {start.Add(5 * time.Minute), end.Add(-5 * time.Minute)}} {
		b.reset()
		got := askFlagScreen(p, q, w[0], w[1])
		calls, _, beside := b.snapshot()
		if got.Code != http.StatusBadRequest || !strings.Contains(got.Body.String(), "LogfmtParserErr") || calls["screen"] != 1 {
			t.Fatalf("request %d: %d %.200s, calls %v: want Loki's pipeline error after one screen read", i, got.Code, got.Body.String(), calls)
		}
		// The first request asks the unflagged answer beside the screen and drops it; the replica then remembers the
		// candidates, so the next request of the query starts no read to drop.
		if beside != (i == 0) {
			t.Fatalf("request %d: an unflagged read beside the screen: %v, want %v", i, beside, i == 0)
		}
	}
}

// TestLogfmtFlagScreenUndecidedAsksAfter: a screen that cannot decide (its count fails) refuses the window to the
// flagged routes, which drop the unflagged answer asked beside it; the replica remembers it, so the next request of
// the query starts no read to drop.
//
// conformance: quality/logfmt-flag-screen-clean-verdicts
func TestLogfmtFlagScreenUndecidedAsksAfter(t *testing.T) {
	const q = `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`
	h := time.Now().Truncate(time.Hour).Add(-6 * time.Hour)
	b := &flagScreenBackend{first: h.Add(-time.Hour), last: h.Add(5 * time.Hour), overlap: true, screenFails: true}
	srv := b.server(t)
	p := flagScreenProxy(t, srv.URL, time.Hour)
	for i := 0; i < 2; i++ {
		b.reset()
		shift := time.Duration(i) * 5 * time.Minute // another window: the first one's unflagged answer is cached
		_ = askFlagScreen(p, q, h.Add(10*time.Minute+shift), h.Add(2*time.Hour+shift))
		calls, _, beside := b.snapshot()
		if calls["screen"] != 1 || beside != (i == 0) {
			t.Fatalf("request %d: calls %v, an unflagged read beside the screen: %v, want %v", i, calls, beside, i == 0)
		}
	}
}

// TestLogfmtFlagScreenAsksUnflaggedBeside: the unflagged query's answer is asked while the screen reads (its stats
// read arrives before the screen's count answers), so a clean window costs the longer of the two reads.
//
// conformance: quality/logfmt-flag-screen-clean-verdicts
func TestLogfmtFlagScreenAsksUnflaggedBeside(t *testing.T) {
	const q = `sum by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`
	h := time.Now().Truncate(time.Hour).Add(-6 * time.Hour)
	b := &flagScreenBackend{first: h.Add(-time.Hour), last: h.Add(5 * time.Hour), overlap: true}
	srv := b.server(t)
	p := flagScreenProxy(t, srv.URL, time.Hour)
	b.reset()
	got := askFlagScreen(p, q, h.Add(10*time.Minute), h.Add(2*time.Hour))
	calls, _, overlapped := b.snapshot()
	if got.Code != http.StatusOK || calls["screen"] != 1 || !overlapped {
		t.Fatalf("%d %.200s, calls %v, the unflagged read beside the screen: %v", got.Code, got.Body.String(), calls, overlapped)
	}
}

// writeScreenCount answers a screen's count read: the distinct groups and, when the read asks for it (max(_time)), the
// time of the newest row it counted.
func writeScreenCount(w http.ResponseWriter, query string, n int, newest time.Time) {
	if strings.Contains(query, "max(_time)") && !newest.IsZero() {
		fmt.Fprintf(w, `{"n":"%d","t":%q,"t0":%q}`+"\n", n, newest.UTC().Format(time.RFC3339Nano), newest.UTC().Format(time.RFC3339Nano))
		return
	}
	fmt.Fprintf(w, `{"n":"%d"}`+"\n", n)
}

// TestFlagScreenDirtyIndexKeepsBothEnds holds the dirty index's lookup: a window holds a kept time at either end of the
// candidate rows (the oldest and the newest), and misses between them.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFlagScreenDirtyIndexKeepsBothEnds(t *testing.T) {
	p := flagScreenProxy(t, "http://127.0.0.1:1", time.Hour)
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0)
	p.storeFlagScreenDirty(ctx, "f", base.Add(10*time.Minute).UnixNano())
	p.storeFlagScreenDirty(ctx, "f", base.Add(50*time.Minute).UnixNano())
	for _, c := range []struct {
		from, to int
		want     bool
	}{{5, 12, true}, {20, 40, false}, {45, 60, true}, {0, 100, true}} {
		if got := p.flagScreenDirtyKnown(ctx, "f", base.Add(time.Duration(c.from)*time.Minute), base.Add(time.Duration(c.to)*time.Minute)); got != c.want {
			t.Fatalf("window %d..%d min: known %v, want %v", c.from, c.to, got, c.want)
		}
	}
	if p.flagScreenDirtyKnown(ctx, "other", base, base.Add(100*time.Minute)) {
		t.Fatal("another filter's index answered")
	}
}
