package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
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

// A 24h range's history (the 21h before the state's samples) is counted window by window: each window's counts stay
// within -patterns-max-counts-rows whatever the range's length. Counted over the whole history at once, a busy
// selector's timeline (its groups times the range's steps) passed the bound, the history was dropped and read again
// on every request (a 24h Drilldown patterns page answered the retention's samples alone, in seconds, each time).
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

	p := historyRowsProxy(t, vl, &now, 40)
	got, _ := statePatterns(t, p, "", `{app="api"}`, start, now)
	if want := fmt.Sprintf("info order <_> shipped to berlin=%d", inRange(start)+100); got != want {
		t.Fatalf("24h answer %q, want %q: the state's pattern with every line of the range", got, want)
	}
	scope := patternQueryScope{startNs: start.UnixNano(), endNs: retainFrom.UnixNano(), step: 345 * time.Second}
	windows := len(patternHistoryWindows(scope))
	if windows < 10 {
		t.Fatalf("%d history windows, want a 21h history's", windows)
	}
	if vl.countsCalls != 2*windows {
		t.Fatalf("the history was counted in %d queries, want a groups and a timeline query for each of its %d windows", vl.countsCalls, windows)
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
}

// The history's counts are the lines' own, step by step, whichever windows were counted by this request, by an
// earlier one, or by the counts flow (patternsFromCounts caches the windows it counts under the same keys): over
// random lines, ranges and steps, the counts of every group and step the history answers equal the lines of the range
// in that step, a step that crosses a window's edge included. A differential against the lines themselves.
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
		p := historyRowsProxy(t, vl, &now, 0)
		r := patternHistoryRequest(context.Background())
		filter, _ := p.patternSelectorFilter(p.labelTranslator, `{app="api"}`)
		span := time.Duration(4+rng.Intn(20)) * time.Hour
		end := stateNow.Add(-time.Duration(rng.Intn(3600)) * time.Second)
		start := end.Add(-span).Add(-time.Duration(rng.Intn(3600)) * time.Second)
		step, _ := patternCountsStep(start.UnixNano(), end.UnixNano(), []string{"", "", "60s", "10s", "137s"}[rng.Intn(5)])
		scope := patternQueryScope{filter: filter, startNs: start.UnixNano(), endNs: end.UnixNano(), step: step}
		windows := patternHistoryWindows(scope)
		// Some windows are counted ahead by the counts flow, as a first ask over the range caches them.
		for _, w := range windows {
			if rng.Intn(3) == 0 && p.queryRangeWindowTTL(w.endNs) > 0 {
				if _, ok := p.patternWindowInputsCached(r, filter, step, w, true); !ok {
					t.Fatal("counts flow window not counted")
				}
			}
		}
		inputs, ok := p.patternHistoryInputsWith(r, scope, 1+rng.Intn(4))
		if !ok {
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
			bucket := row.at.Unix() / stepS * stepS
			if bucket*int64(time.Second) < scope.startNs || row.at.UnixNano() >= scope.endNs {
				continue
			}
			want[fmt.Sprintf("%s@%d", groupKey(row.level, row.msg), bucket)]++
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round %d (%s, step %s, %d windows): %d counted steps, want %d from the lines", round, span, step, len(windows), len(got), len(want))
		}
	}
}

// A missing window that another reader counted after the lookup (a request while the prewarm reads one window at a
// time, or the prewarm after a request) is read from the cache, not counted from VictoriaLogs again.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts
func TestPatternHistoryWindowCountedMeanwhileIsNotCountedAgain(t *testing.T) {
	vl := patternHistoryLines()
	p, rec, scope := patternHistoryProxy(t, vl)
	r := patternHistoryRequest(context.Background())
	first, ok := p.patternHistoryInputsWith(r, scope, 1)
	if !ok {
		t.Fatal("first read failed")
	}
	rec.take()
	windows := patternHistoryWindows(scope)
	keys := make([]string, len(windows))
	missing := make([]int, len(windows))
	for i, w := range windows {
		keys[i] = p.patternWindowInputsKey(r, scope.filter, scope.step, w)
		missing[i] = i
	}
	inputs := make([]patternWindowInputs, len(windows))
	if !p.countPatternHistoryWindows(r.Context(), scope, windows, missing, inputs, keys, 2) {
		t.Fatal("windows not counted")
	}
	if forms := rec.take(); len(forms) != 0 {
		t.Fatalf("%d VictoriaLogs requests for windows counted meanwhile, want none", len(forms))
	}
	for i := range inputs {
		inputs[i] = inputs[i].from(scope.startNs)
	}
	if !reflect.DeepEqual(inputs, first) {
		t.Fatal("windows read from the cache differ from the counted ones")
	}
}

// A history window VictoriaLogs fails to count fails the history: the windows after it are not read, the failed one
// is not cached, and the request answers the state's patterns without the history (addPatternHistory), as before.
//
// conformance: semantics/patterns-history-window-row-bound, drilldown/patterns-full-range-counts
func TestPatternHistoryWindowFailureStopsTheRest(t *testing.T) {
	vl := patternHistoryLines()
	backend := vl.server(t).URL
	p, _, scope := patternHistoryProxy(t, vl)
	windows := patternHistoryWindows(scope)
	failStart := windows[2].startNs
	var mu sync.Mutex
	var starts []int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		start, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
		mu.Lock()
		starts = append(starts, start)
		mu.Unlock()
		if start == failStart {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		resp, err := http.PostForm(backend+r.URL.Path, r.Form)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	p.backend = u
	r := patternHistoryRequest(context.Background())
	if _, ok := p.patternHistoryInputsWith(r, scope, 1); ok {
		t.Fatal("a history with a failed window answered")
	}
	mu.Lock()
	read := append([]int64(nil), starts...)
	mu.Unlock()
	// One at a time, the windows are read in their order (newest first): none after the failed one.
	later := map[int64]bool{}
	for _, w := range windows[3:] {
		later[w.startNs] = true
	}
	for _, start := range read {
		if later[start] {
			t.Fatalf("a window after the failed one was read (start %d)", start)
		}
	}
	if _, ok := p.cache.Get(p.patternWindowInputsKey(r, scope.filter, scope.step, windows[2])); ok {
		t.Fatal("the failed window was cached")
	}
	entries := []patternResultEntry{{Pattern: "order <_> shipped to berlin", Level: "info", Samples: [][]interface{}{{int64(1), 3}}}}
	if got := p.addPatternHistory(r, scope, entries); !reflect.DeepEqual(got, entries) {
		t.Fatalf("a failed history changed the state's patterns: %+v", got)
	}
}

// The history windows one replica counted reach the others through the peer tier, not through the state owner's
// forwarding: a replica whose memory holds none of them (a restart, a disk lost) reads every window from the peers,
// answers the same inputs, and asks VictoriaLogs nothing. The counts flow's windows reach a replica's history the same
// way, under the same keys.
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
		keys[i] = writer.patternWindowInputsKey(r, filter, step, w)
	}
	counts := func() int {
		vl.mu.Lock()
		defer vl.mu.Unlock()
		return vl.countsCalls
	}

	for name, fill := range map[string]func() ([]patternWindowInputs, bool){
		"history": func() ([]patternWindowInputs, bool) { return writer.patternHistoryInputsWith(r, scope, 1) },
		"counts flow": func() ([]patternWindowInputs, bool) {
			out := make([]patternWindowInputs, len(windows))
			for i, w := range windows {
				var ok bool
				if out[i], ok = writer.patternWindowInputsCached(r, filter, step, w, true); !ok {
					return nil, false
				}
				out[i] = out[i].from(scope.startNs)
			}
			return out, true
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, p := range sp.proxies {
				p.cache.PurgeAll()
			}
			first, ok := fill()
			if !ok {
				t.Fatal("the writer did not count the windows")
			}
			// The write reaches the keys' owners in the ring.
			deadline := time.Now().Add(5 * time.Second)
			for {
				pushed := 0
				for _, key := range keys {
					for _, p := range sp.proxies[1:] {
						if _, ok := p.cache.GetLocal(key); ok {
							pushed++
							break
						}
					}
				}
				if pushed == len(keys) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d of %d windows reached another replica", pushed, len(keys))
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
			got, ok := reader.patternHistoryInputsWith(r, scope, 2)
			if !ok {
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
