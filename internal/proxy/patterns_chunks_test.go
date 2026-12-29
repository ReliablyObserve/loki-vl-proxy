package proxy

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"testing"
	"time"
)

// Loki's pattern ingester keeps a cluster's 10 s samples in chunks: one starts at the cluster's first sample and
// takes the samples less than an hour after it, the next sample starts the next chunk.
//
// conformance: drilldown/patterns-retention-edge, loki_api_v1_patterns, patterns-loki-mining
func TestPatternChunksStartAtTheFirstSampleAndSpanLessThanAnHour(t *testing.T) {
	at := []int64{1000, 1010, 4590, 4600, 4609, 4610, 9000, 12210, 12220}
	got := patternChunks(at)
	want := [][]int64{{1000, 1010, 4590}, {4600, 4609, 4610}, {9000, 12210, 12220}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("chunks %v, want %v", got, want)
	}
	if len(patternChunks(nil)) != 0 {
		t.Fatal("no samples, no chunk")
	}
}

// A chunk goes once its last sample is older than the retention, whole.
//
// conformance: drilldown/patterns-retention-edge, loki_api_v1_patterns, patterns-loki-mining
func TestPatternChunkPrunedWhenItsLastSampleIsOlderThanTheRetention(t *testing.T) {
	now := time.Unix(100000, 0)
	for _, tc := range []struct {
		last   int64
		pruned bool
	}{{100000 - 3*3600, false}, {100000 - 3*3600 - 1, true}, {100000, false}} {
		if got := patternChunkPruned(tc.last, now); got != tc.pruned {
			t.Errorf("last sample %d: pruned %v, want %v", tc.last, got, tc.pruned)
		}
	}
	samples := map[int64]int{}
	// Chunk one: 0..3590 s; chunk two starts at 3600 and ends at 7190; chunk three starts at 7200.
	for _, at := range []int64{0, 10, 3590, 3600, 7190, 7200, 7210} {
		samples[at] = 2
	}
	dropPrunedPatternChunks(samples, time.Unix(3590+3*3600+1, 0), patternModel{}) // only chunk one is older than 3h
	if _, ok := samples[3590]; ok || len(samples) != 4 {
		t.Fatalf("samples after pruning chunk one: %v", samples)
	}
	if _, ok := samples[3600]; !ok {
		t.Fatalf("chunk two kept: %v", samples)
	}
}

func stepGrid(start, end time.Time, step time.Duration) *patternStepGrid {
	return newPatternStepGrid(patternQueryScope{startNs: start.UnixNano(), endNs: end.UnixNano(), step: step}, patternModel{})
}

// The steps between a chunk's first and last sample are zero-filled; those between two chunks are not.
//
// conformance: drilldown/patterns-retention-edge, loki_api_v1_patterns, patterns-loki-mining
func TestPatternStepGridFillsInsideAChunkOnly(t *testing.T) {
	now := time.Unix(5000, 0)
	g := stepGrid(time.Unix(0, 0), time.Unix(10000, 0), 100*time.Second)
	// Chunk one: samples at 100 and 300 (zero-filled at 200); chunk two starts at 5000 s, 4900 s later... one
	// hour after chunk one's first sample, so it is a chunk of its own: sample at 4000 starts chunk two.
	g.addChunks("info", "a b c d", map[int64]int{100: 3, 300: 4, 3700: 1, 3900: 2}, now)
	g.endStream()
	e := g.sums[patternStepKey{"info", "a b c d"}]
	var present []int
	_, presentSteps := e.dense(g.steps)
	for i, ok := range presentSteps {
		if ok {
			present = append(present, i*100)
		}
	}
	// Chunk one holds 100, 300; chunk two (3700 is 3600 after 100) holds 3700, 3900: 100..300 and 3700..3900.
	if fmt.Sprint(present) != "[100 200 300 3700 3800 3900]" {
		t.Fatalf("steps present %v", present)
	}
	if e.total != 10 {
		t.Fatalf("total %d", e.total)
	}
}

// A stream that went idle and resumed holds its cluster folded and live: Loki's is one, so the samples are added
// together before the chunks are cut.
//
// conformance: drilldown/patterns-retention-edge, loki_api_v1_patterns, patterns-loki-mining
func TestMergePatternSamplePartsAddsTheSamePatternOfAStream(t *testing.T) {
	a := map[int64]int{10: 1, 20: 1}
	b := map[int64]int{20: 2, 30: 1}
	parts := mergePatternSampleParts([]patternSamplePart{{"info", "x", a}, {"warn", "x", map[int64]int{10: 9}}, {"info", "x", b}})
	if len(parts) != 2 {
		t.Fatalf("parts %v", parts)
	}
	if fmt.Sprint(parts[0].samples) != "map[10:1 20:3 30:1]" || fmt.Sprint(a) != "map[10:1 20:1]" {
		t.Fatalf("merged %v, input changed to %v", parts[0].samples, a)
	}
}

func TestPatternsTrainHorizonIsNeverUnderTheRetention(t *testing.T) {
	for in, want := range map[time.Duration]time.Duration{0: DefaultPatternsTrainHorizon, time.Hour: lokiPatternRetention, 12 * time.Hour: 12 * time.Hour} {
		if got := patternsTrainHorizon(in, patternModel{}); got != want {
			t.Errorf("horizon %v: %v, want %v", in, got, want)
		}
	}
}

// Another horizon is another state: a replica trained from further back holds other clusters and samples.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternStateKeyCarriesTheTrainingHorizon(t *testing.T) {
	a := newStateProxy(t, &fakeStateVL{}, new(time.Time), 1<<20)
	scope, _ := a.patternScope(a.labelTranslator, `{app="a"}`, "1", "2", "")
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	a.patternsTrainHorizon = 6 * time.Hour
	six := a.patternStateKey(r, scope)
	a.patternsTrainHorizon = 9 * time.Hour
	if nine := a.patternStateKey(r, scope); nine == six {
		t.Fatal("two horizons share one state key")
	}
	a.patternsTrainHorizon = 6 * time.Hour
	if a.patternStateKey(r, scope) != six {
		t.Fatal("the same horizon has two state keys")
	}
}

// The samples of Loki's answer the replay compares: Loki's recorded /patterns answer to a 6h request over the
// history fixture (eight pods born between 5h50m and 50m before the end, one line every 20 s).
const lokiPatternHistory = "testdata/loki_pattern_history.json.gz"

type lokiPatternHistoryFile struct {
	EndMs, NowMs, RangeMs int64
	Streams               []struct {
		Pod       string
		Level     string
		Lines     []string
		OffsetsMs []int64 `json:"offsets_ms"`
	}
	Loki []struct {
		Pattern, Level string
		Samples        [][2]int64
	}
}

// With the state trained from the horizon, the answer is Loki's: the same patterns, and the same samples
// at the same steps with the same counts, from the step after Loki's first on. Before it Loki's answer has no
// samples: when a bulk push is read, its ingester prunes by the clock of each tick, so where its retention
// starts follows the push's timeline, which the lines in VictoriaLogs do not hold (registry case
// drilldown/patterns-retention-edge, accepted by the owner as the one difference).
//
// conformance: drilldown/patterns-dp-service-plain, drilldown/patterns-dp-environment, drilldown/patterns-dp-level-selector, drilldown/patterns-retention-edge, loki_api_v1_patterns, patterns-loki-mining
func TestPatternStateMatchesLokisRecordedHistory(t *testing.T) {
	matchLokisRecordedHistory(t, func(p *Proxy) {})
}

// TestPatternReadsWithoutStateMatchLokisRecordedHistory is the cold wide ask: a fresh proxy with no state
// (its build declined or not started) answers the recorded 6h range from the exact tier, and from the counts
// tier when the exact one is off, with the patterns and samples Loki recorded for it from its first step on.
func TestPatternReadsWithoutStateMatchLokisRecordedHistory(t *testing.T) {
	t.Run("exact", func(t *testing.T) {
		matchLokisRecordedHistory(t, func(p *Proxy) { p.patternState = nil }, true)
	})
	t.Run("counts", func(t *testing.T) {
		matchLokisRecordedHistory(t, func(p *Proxy) { p.patternState = nil; p.patternsExactMaxLines = 0 }, true)
	})
}

// TestColdWideAskBuildsTheStateInTheRequestAndMatchesLokisRecordedHistory is the cold wide ask of the default
// (-patterns-full-range=false) with the lines of the retention past the exact tier's bound: the state is built
// inside the request, up to the build cap, and the answer is Loki's recorded one from its first step on, as
// the answer of a state built before.
//
// conformance: drilldown/patterns-cold-wide-ask, drilldown/patterns-retention-edge, loki_api_v1_patterns, patterns-loki-mining
func TestColdWideAskBuildsTheStateInTheRequestAndMatchesLokisRecordedHistory(t *testing.T) {
	matchLokisRecordedHistory(t, func(p *Proxy) {
		p.patternsExactMaxLines = 50
		p.patternState.maxBuildLines = 1_000_000
	})
}

func matchLokisRecordedHistory(t *testing.T, configure func(*Proxy), dropZeros ...bool) {
	t.Helper()
	skipZeros := len(dropZeros) > 0 && dropZeros[0]
	f, err := os.Open(lokiPatternHistory)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec lokiPatternHistoryFile
	if err := json.NewDecoder(zr).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	end := time.UnixMilli(rec.EndMs).UTC()
	now := time.UnixMilli(rec.NowMs).UTC()
	vl := &fakeStateVL{}
	for _, s := range rec.Streams {
		for i, line := range s.Lines {
			vl.add(stateRow{stream: "history/" + s.Pod, level: s.Level, msg: line, at: end.Add(time.Duration(s.OffsetsMs[i]) * time.Millisecond)})
		}
	}
	p := newStateProxy(t, vl, &now, 1<<30)
	p.patternsTrainHorizon = DefaultPatternsTrainHorizon
	p.patternsFullRange = false
	configure(p)
	body := statePatternAnswer(t, p, `{app="history"}`, end.Add(-time.Duration(rec.RangeMs)*time.Millisecond), end)
	step := int64(86) // Loki's step for 6h without one: the range over 250 points, in whole seconds
	first := int64(1) << 62
	for _, e := range rec.Loki {
		for _, s := range e.Samples {
			if s[0] < first {
				first = s[0]
			}
		}
	}
	cut := first + step
	type key struct{ level, pattern string }
	tail := func(entries map[key]map[int64]int64) map[key]map[int64]int64 {
		out := map[key]map[int64]int64{}
		for k, samples := range entries {
			var total int64
			kept := map[int64]int64{}
			for at, n := range samples {
				if skipZeros && n == 0 {
					continue
				}
				if at >= cut {
					kept[at] = n
					total += n
				}
			}
			// A step of zero lines before a pattern's first line (the cluster born a step before the line Loki
			// charts it from) shows no line of the pattern, and is not compared.
			var times []int64
			for at := range kept {
				times = append(times, at)
			}
			sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
			for _, at := range times {
				if kept[at] != 0 {
					break
				}
				delete(kept, at)
			}
			if total >= lokiPatternMinLines {
				out[k] = kept
			}
		}
		return out
	}
	loki := map[key]map[int64]int64{}
	for _, e := range rec.Loki {
		m := map[int64]int64{}
		for _, s := range e.Samples {
			m[s[0]] = s[1]
		}
		loki[key{e.Level, e.Pattern}] = m
	}
	proxy := map[key]map[int64]int64{}
	for _, e := range body.Data {
		m := map[int64]int64{}
		for _, s := range e.Samples {
			m[patternSampleCount(s[0])] = patternSampleCount(s[1])
		}
		proxy[key{e.Level, e.Pattern}] = m
	}
	l, g := tail(loki), tail(proxy)
	if len(l) == 0 {
		t.Fatal("no pattern in Loki's answer after its first step")
	}
	var keys []key
	for k := range l {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].pattern < keys[j].pattern })
	for _, k := range keys {
		if fmt.Sprint(l[k]) != fmt.Sprint(g[k]) {
			t.Errorf("%s %q: Loki %v\nproxy %v", k.level, k.pattern, l[k], g[k])
		}
	}
	for k := range g {
		if _, ok := l[k]; !ok {
			t.Errorf("proxy-only pattern %s %q", k.level, k.pattern)
		}
	}
}

// statePatternAnswer is the proxy's /patterns answer to a request over [start, end).
func statePatternAnswer(t *testing.T, p *Proxy, query string, start, end time.Time) patternsResponse {
	t.Helper()
	q := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	w := httptest.NewRecorder()
	p.handlePatterns(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+q.Encode(), nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var resp patternsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestFillPatternStepsJoinsGapsWithZeros(t *testing.T) {
	in := [][]interface{}{{int64(100), 3}, {int64(110), 4}, {int64(140), 5}}
	got := fillPatternSteps(in, 10)
	want := [][]interface{}{{int64(100), 3}, {int64(110), 4}, {int64(120), 0}, {int64(130), 0}, {int64(140), 5}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	whole := [][]interface{}{{int64(100), 1}, {int64(110), 2}}
	if out := fillPatternSteps(whole, 10); !reflect.DeepEqual(out, whole) {
		t.Fatalf("a continuous series changed: %v", out)
	}
	if out := fillPatternSteps(nil, 10); out != nil {
		t.Fatalf("empty series: %v", out)
	}
}

func TestDropPatternSamplesBeforeKeepsThePattern(t *testing.T) {
	in := []patternResultEntry{{Pattern: "a <_>", Samples: [][]interface{}{{int64(100), 1}, {int64(200), 2}, {int64(300), 3}}}}
	got := dropPatternSamplesBefore(in, 200*int64(time.Second))
	if len(got) != 1 || got[0].Pattern != "a <_>" || len(got[0].Samples) != 2 {
		t.Fatalf("got %v", got)
	}
	if end := patternHistoryEndNs(5*int64(time.Hour), time.Hour); end != 6*int64(time.Hour) {
		t.Fatalf("history end %d", end)
	}
}

// patternChunks (the tests' view of the default model) splits a cluster's 10 s sample times (unix seconds, ascending) into the chunks Loki's pattern
// ingester keeps them in: a chunk starts at the first sample and holds the samples less than lokiPatternChunkAge
// after it. Each chunk is a sub-slice of at.
func patternChunks(at []int64) [][]int64 { return patternModel{}.chunks(at) }

// patternChunkPruned reports whether Loki prunes a chunk whose last sample starts at lastSec when the time is now:
// its last sample is older than the retention.
func patternChunkPruned(lastSec int64, now time.Time) bool {
	return patternModel{}.pruned(lastSec, now)
}
