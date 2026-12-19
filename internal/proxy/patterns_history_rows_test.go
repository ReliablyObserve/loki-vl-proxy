package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// historyRowsProxy is a state proxy whose counts queries may return at most maxRows rows each.
func historyRowsProxy(t *testing.T, vl *fakeStateVL, now *time.Time, maxRows int) *Proxy {
	t.Helper()
	p := newPatternCountsProxy(t, vl.server(t).URL, maxRows)
	p.patternsExactMaxLines = 100_000
	p.patternState = newPatternStateStore(1<<30, DefaultPatternsStateStreamIdle)
	p.patternState.now = func() time.Time { return *now }
	p.patternsFullRange = true
	p.queryRangeHistoryCacheTTL = time.Hour // settled windows are cached, as with the deployed default
	return p
}

// A 24h range's history (the 21h before the state's samples) whose timeline over the whole span passes
// -patterns-max-counts-rows is read in chunks of windows that fit, halving the span until each read does, and the
// chunk size is remembered: the next read of the selector's history goes straight to it. Read over the whole history
// at once only, a busy selector's history was dropped and read again on every request (a 24h Drilldown patterns page
// answered the retention's samples alone, in seconds, each time). A history that fits is still read in one round.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternHistoryCountsEachWindowWithinTheRowBound(t *testing.T) {
	vl := &fakeStateVL{}
	now := stateNow
	start := now.Add(-24 * time.Hour)
	retainFrom := now.Add(-lokiPatternRetention)
	var history []time.Time
	// A line a minute over the history: about 21 steps of 345 s per 2h window, 220 over the 21h.
	for at := start.Add(30 * time.Second); at.Before(retainFrom); at = at.Add(time.Minute) {
		vl.add(stateRow{stream: "api/a", level: "info", msg: fmt.Sprintf("order %d shipped to berlin", len(history)), at: at})
		history = append(history, at)
	}
	// Loki answers the steps inside the range: a line counts when its step starts at or after the range's start.
	inRange := func(from time.Time) int {
		n := 0
		for _, at := range history {
			if at.Unix()/345*345 >= from.Unix() {
				n++
			}
		}
		return n
	}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", now.Add(-90*time.Minute), 100)...)
	ranges := patternHistoryRanges
	patternHistoryRanges = nil // no history counted ahead: this test counts the request's own reads
	t.Cleanup(func() { patternHistoryRanges = ranges })

	// 70 rows: three 2h windows of about 22 steps fit, a fourth does not.
	p := historyRowsProxy(t, vl, &now, 70)
	got, _ := statePatterns(t, p, "", `{app="api"}`, start, now)
	if want := fmt.Sprintf("info order <_> shipped to berlin=%d", inRange(start)+100); got != want {
		t.Fatalf("24h answer %q, want %q: the state's pattern with every line of the range", got, want)
	}
	// The request's history: its scope (the selector's filter with the minable-lines filter), up to the retention.
	scope, ok := p.patternScope(p.labelTranslator, `{app="api"}`, strconv.FormatInt(start.UnixNano(), 10), strconv.FormatInt(retainFrom.Add(3*time.Hour).UnixNano(), 10), "")
	if !ok {
		t.Fatal("no scope")
	}
	scope.endNs = retainFrom.UnixNano()
	filter := scope.filter
	windows := patternHistoryWindows(scope)
	if len(windows) < 10 {
		t.Fatalf("%d history windows, want a 21h history's", len(windows))
	}
	r := patternHistoryRequest(context.Background())
	memo, ok := p.cache.Get(p.patternHistoryChunkKey(r, scope))
	size, _ := strconv.Atoi(string(memo))
	if !ok || size < 1 || size > 3 {
		t.Fatalf("remembered chunk %q (%v), want the windows a read fits (3 at most)", memo, ok)
	}
	calls := vl.countsCalls
	now = now.Add(30 * time.Second)
	again, _ := statePatterns(t, p, "", `{app="api"}`, now.Add(-24*time.Hour), now)
	if want := fmt.Sprintf("info order <_> shipped to berlin=%d", inRange(now.Add(-24*time.Hour))+100); again != want {
		t.Fatalf("refresh answers %q, want %q", again, want)
	}
	if n := vl.countsCalls - calls; n != 0 {
		t.Fatalf("refresh counted %d queries again, want none: every history window is cached", n)
	}
	// The windows lost (a restart): read again straight in chunks of the remembered size, no read over the bound.
	for _, w := range windows {
		p.cache.Invalidate(p.patternHistoryWindowKey(r, filter, scope.step, w))
	}
	calls = vl.countsCalls
	if _, err := p.patternHistoryInputsWith(r, scope, 1); err != nil {
		t.Fatal("history not counted again")
	}
	if n, want := vl.countsCalls-calls, 2*((len(windows)+size-1)/size); n != want {
		t.Fatalf("history counted again in %d queries, want %d: a groups and a timeline query per chunk of %d windows", n, want, size)
	}
}

// The history's counts are the lines' own, step by step, whichever windows were cached and however the missing ones
// were split into reads: over random lines, ranges, steps and row bounds, the counts of every group and step the
// history answers equal the lines of the range in that step, a step that crosses a window's or a read's edge
// included. A differential against the lines themselves.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts, loki_api_v1_patterns
func TestPatternHistoryCountsMatchTheLinesWhicheverWindowsAreCached(t *testing.T) {
	rng := rand.New(rand.NewSource(20261202))
	vl := &fakeStateVL{}
	origin := stateNow.Add(-26 * time.Hour)
	var rows []stateRow
	texts := []string{"order %d shipped to berlin", "disk %d nearly full", "user %d logged in from 10.0.0.%d"}
	levels := []string{"info", "warn", "error"}
	for i := 0; i < 6000; i++ {
		at := origin.Add(time.Duration(rng.Int63n(int64(26 * time.Hour))))
		if i%50 == 0 {
			// Lines on a window's edge and on a step's edge.
			at = origin.Add(time.Duration(rng.Intn(26)) * time.Hour)
		}
		at = at.Truncate(time.Second)
		msg := strings.ReplaceAll(texts[rng.Intn(len(texts))], "%d", strconv.Itoa(rng.Intn(1000)))
		rows = append(rows, stateRow{stream: "api/a", level: levels[rng.Intn(len(levels))], msg: msg, at: at})
	}
	vl.add(rows...)
	groupKey := func(level, msg string) string {
		var p fj.Parser
		encoded, _ := json.Marshal(map[string]string{"level": level, patternCountsGroupHash: stateDigits.ReplaceAllString(msg, "<N>")})
		v, _ := p.ParseBytes(encoded)
		return patternGroupKey(v)
	}
	for round := 0; round < 12; round++ {
		now := stateNow
		r := patternHistoryRequest(context.Background())
		filter, _ := historyRowsProxy(t, vl, &now, 0).patternSelectorFilter(nil, `{app="api"}`)
		span := time.Duration(4+rng.Intn(20)) * time.Hour
		end := stateNow.Add(-time.Duration(rng.Intn(3600)) * time.Second)
		start := end.Add(-span).Add(-time.Duration(rng.Intn(3600)) * time.Second)
		step, _ := patternCountsStep(start.UnixNano(), end.UnixNano(), []string{"", "", "60s", "10s", "137s"}[rng.Intn(5)])
		scope := patternQueryScope{filter: filter, startNs: start.UnixNano(), endNs: end.UnixNano(), step: step}
		windows := patternHistoryWindows(scope)
		// The default bound, or one a window's rows fit (9 groups, its steps and the edges) but not two windows': the
		// missing windows are then read in chunks.
		maxRows := 0
		if rng.Intn(2) == 0 {
			widest := int64(0)
			for _, w := range windows {
				widest = max(widest, w.endNs-w.startNs)
			}
			maxRows = 9 * (int(widest/int64(step)) + 3)
		}
		p := historyRowsProxy(t, vl, &now, maxRows)
		// An earlier read cached the windows; some are lost since (evicted, a restart), so the read mixes cached
		// windows with runs of missing ones read again.
		if _, err := p.patternHistoryInputsWith(r, scope, 1); err != nil {
			t.Fatalf("round %d: first history read failed", round)
		}
		for _, w := range windows {
			if rng.Intn(2) == 0 {
				p.cache.Invalidate(p.patternHistoryWindowKey(r, filter, step, w))
			}
		}
		inputs, err := p.patternHistoryInputsWith(r, scope, 1+rng.Intn(4))
		if err != nil {
			t.Fatalf("round %d: history not counted", round)
		}
		got := map[string]int{}
		for _, w := range inputs {
			for _, row := range w.Timeline {
				got[fmt.Sprintf("%s@%d", w.Keys[row.Group], row.Bucket)] += row.Count
			}
		}
		want := map[string]int{}
		stepS := int64(step / time.Second)
		for _, row := range rows {
			bucket := row.at.Unix() / 10 * 10 / stepS * stepS
			if bucket*int64(time.Second) < scope.startNs || row.at.UnixNano() >= scope.endNs {
				continue
			}
			want[fmt.Sprintf("%s@%d", groupKey(row.level, row.msg), bucket)]++
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round %d (%s, step %s, %d windows, row bound %d): %d counted steps, want %d from the lines", round, span, step, len(windows), maxRows, len(got), len(want))
		}
	}
}

// A history VictoriaLogs fails to count is not answered: nothing of it is cached, and the request answers the
// state's patterns without the history (addPatternHistory), as before.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts
func TestPatternHistoryFailureCachesNothing(t *testing.T) {
	vl := patternHistoryLines()
	p, _, scope := patternHistoryProxy(t, vl)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	p.backend = u
	r := patternHistoryRequest(context.Background())
	if _, err := p.patternHistoryInputsWith(r, scope, 1); err == nil {
		t.Fatal("a failed history answered")
	}
	for _, w := range patternHistoryWindows(scope) {
		if _, ok := p.cache.Get(p.patternHistoryWindowKey(r, scope.filter, scope.step, w)); ok {
			t.Fatal("a window of a failed history was cached")
		}
	}
	if _, ok := p.cache.Get(p.patternHistoryChunkKey(r, scope)); ok {
		t.Fatal("a failure was remembered as a chunk size")
	}
	entries := []patternResultEntry{{Pattern: "order <_> shipped to berlin", Level: "info", Samples: [][]interface{}{{int64(1), 3}}}}
	if got, err := p.addPatternHistory(r, scope, entries); err == nil || got != nil {
		t.Fatalf("a failed history returned entries=%+v err=%v", got, err)
	}
}

// The history windows one replica counted reach the others through the peer tier, not through the state owner's
// forwarding: a replica whose memory holds none of them (a restart, a disk lost) reads every window from the peers,
// answers the same inputs, and asks VictoriaLogs nothing.
//
// conformance: semantics/patterns-history-window-row-bound, peer-cache-patterns, drilldown/patterns-full-range-counts
func TestPatternHistoryWindowsReachAnotherReplicaThroughThePeers(t *testing.T) {
	vl := patternHistoryLines()
	// A busy selector's windows: 2,000 groups (texts without digits, so each is its own group) with a line in every
	// hour, so a window record holds thousands of groups and timeline rows, as on a busy environment.
	letters := func(n int) string {
		var b strings.Builder
		for ; n > 0; n /= 26 {
			b.WriteByte(byte('a' + n%26))
		}
		return b.String()
	}
	for g := 1; g <= 2000; g++ {
		for h := 1; h <= 22; h++ {
			vl.add(stateRow{stream: "api/a", level: "info", msg: "job " + letters(g) + " finished on worker " + letters(g*7), at: stateNow.Add(-time.Duration(h)*time.Hour - time.Duration(g%3000)*time.Second)})
		}
	}
	now := stateNow
	// Write-through on, as deployed (-peer-write-through, -peer-write-through-min-ttl 30s).
	sp := newStatePeersWith(t, vl, &now, 3, func(cfg *cache.PeerConfig) {
		cfg.WriteThrough, cfg.WriteThroughMinTTL = true, 30*time.Second
	})
	for _, p := range sp.proxies {
		p.queryRangeHistoryCacheTTL = time.Hour // settled windows are cached, as with the deployed default
		p.cache.SetL3(p.peerCache)              // the peer tier behind the local cache, as cmd/proxy wires it
	}
	writer, reader := sp.proxies[0], sp.proxies[1]
	filter, _ := writer.patternSelectorFilter(writer.labelTranslator, `{app="api"}`)
	start := now.Add(-24 * time.Hour)
	step, _ := patternCountsStep(start.UnixNano(), now.UnixNano(), "")
	scope := patternQueryScope{filter: filter, startNs: start.UnixNano(), endNs: now.Add(-lokiPatternRetention).UnixNano(), step: step}
	r := patternHistoryRequest(context.Background())
	windows := patternHistoryWindows(scope)
	keys := make([]string, len(windows))
	for i, w := range windows {
		keys[i] = writer.patternHistoryWindowKey(r, filter, step, w)
	}
	counts := func() int {
		vl.mu.Lock()
		defer vl.mu.Unlock()
		return vl.countsCalls
	}

	for name, fill := range map[string]func() ([]patternWindowInputs, error){
		"history": func() ([]patternWindowInputs, error) { return writer.patternHistoryInputsWith(r, scope, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, p := range sp.proxies {
				p.cache.PurgeAll()
			}
			first, err := fill()
			if err != nil {
				t.Fatal("the writer did not count the windows")
			}
			// Wait for both ring replicas before purging the reader. When the writer is
			// outside the pair, the first remote copy can be the reader's own.
			want := len(keys) * writer.peerCache.ReplicationFactor()
			deadline := time.Now().Add(5 * time.Second)
			for {
				copies := 0
				for _, key := range keys {
					for _, p := range sp.proxies {
						if !p.peerCache.IsReplica(key) {
							continue
						}
						if _, ok := p.cache.GetLocal(key); ok {
							copies++
						}
					}
				}
				if copies == want {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d of %d window copies reached their ring replicas", copies, want)
				}
				time.Sleep(20 * time.Millisecond)
			}
			largest := 0
			for _, key := range keys {
				if v, ok := writer.cache.GetLocal(key); ok {
					largest = max(largest, len(v))
				}
			}
			t.Logf("largest window record: %d bytes", largest)
			if largest < 256<<10 {
				t.Fatalf("largest window record %d bytes: want a busy selector's", largest)
			}
			reader.cache.PurgeAll() // the reader holds no window: every one comes from a peer
			hits := reader.peerCache.PeerHits.Load()
			before := counts()
			got, err := reader.patternHistoryInputsWith(r, scope, 2)
			if err != nil {
				t.Fatal("the reader's history was not answered")
			}
			if n := counts() - before; n != 0 {
				t.Fatalf("the reader asked VictoriaLogs %d counts queries, want none", n)
			}
			if !reflect.DeepEqual(got, first) {
				t.Fatal("the reader's windows differ from the writer's")
			}
			if n := reader.peerCache.PeerHits.Load() - hits; n == 0 {
				t.Fatal("no window was read from a peer")
			}
		})
	}
}
