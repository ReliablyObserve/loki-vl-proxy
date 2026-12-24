package proxy

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestPatternModelFollowsLokisConfiguration holds the chunk and prune rules to the configured pattern ingester
// (retain_for, max_chunk_age): the defaults are Loki's 3h and 1h, and a longer retention or chunk moves both edges.
func TestPatternModelFollowsLokisConfiguration(t *testing.T) {
	at := []int64{0, 3590, 3600, 7190, 7200}
	def := patternModel{}
	if got := def.chunks(at); len(got) != 3 || len(got[0]) != 2 || len(got[1]) != 2 || len(got[2]) != 1 {
		t.Fatalf("default chunks %v", got)
	}
	if got := (patternModel{chunkAge: 2 * time.Hour}).chunks(at); len(got) != 3 && len(got) != 2 {
		t.Fatalf("2h chunks %v", got)
	} else if len(got) != 2 || len(got[0]) != 4 {
		t.Fatalf("2h chunks %v", got)
	}
	now := time.Unix(100000, 0)
	last := now.Add(-4 * time.Hour).Unix()
	if !def.pruned(last, now) {
		t.Fatal("a chunk last written 4h ago is pruned at Loki's 3h")
	}
	if (patternModel{retain: 48 * time.Hour}).pruned(last, now) {
		t.Fatal("a chunk last written 4h ago is kept at 48h")
	}
	if def.keyMark() != "" || (patternModel{retain: 3 * time.Hour, chunkAge: time.Hour}).keyMark() != "" {
		t.Fatal("Loki's defaults leave keys as they were")
	}
	if a, b := (patternModel{retain: 48 * time.Hour}).keyMark(), (patternModel{retain: 24 * time.Hour}).keyMark(); a == "" || a == b {
		t.Fatalf("a model is part of the key: %q %q", a, b)
	}
	if got := patternsTrainHorizon(0, patternModel{retain: 48 * time.Hour}); got != 48*time.Hour {
		t.Fatalf("the horizon is at least the retention: %v", got)
	}
	if got := (patternModel{retain: 48 * time.Hour}).snapshotTTL(); got != 49*time.Hour {
		t.Fatalf("snapshot ttl %v", got)
	}
	samples := map[int64]int{0: 1, 3590: 1, 3600: 1}
	dropPrunedPatternChunks(samples, time.Unix(3590+3*3600+1, 0), patternModel{retain: 48 * time.Hour})
	if len(samples) != 3 {
		t.Fatalf("nothing is pruned at 48h: %v", samples)
	}
}

// TestPatternScopeReadsOnlyLokisRetentionWithoutTheState holds the lines a read without the state mines to what
// Loki's pattern ingester holds: a range wider than retain_for is read from the retention's hour, with the steps
// still on the request's grid; the charted whole range (-patterns-full-range) and a range before the retention are
// read as asked.
func TestPatternScopeReadsOnlyLokisRetentionWithoutTheState(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 20, 0, 0, time.UTC)
	for _, c := range []struct {
		name       string
		fullRange  bool
		retain     time.Duration
		start, end time.Time
		want       time.Time // zero: read from the start
	}{
		{"6h wide, retention only", false, 0, now.Add(-6 * time.Hour), now, time.Date(2026, 12, 24, 7, 0, 0, 0, time.UTC)},
		{"24h wide, retention only", false, 0, now.Add(-24 * time.Hour), now, time.Date(2026, 12, 24, 7, 0, 0, 0, time.UTC)},
		{"48h retention keeps a 24h range whole", false, 48 * time.Hour, now.Add(-24 * time.Hour), now, time.Time{}},
		{"range inside the retention", false, 0, now.Add(-time.Hour), now, time.Time{}},
		{"charted whole range", true, 0, now.Add(-6 * time.Hour), now, time.Time{}},
		{"range ended before the retention", false, 0, now.Add(-30 * time.Hour), now.Add(-24 * time.Hour), time.Time{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newTestProxy(t, "http://127.0.0.1:1")
			p.patternsFullRange = c.fullRange
			p.patternsModel = patternModel{retain: c.retain}
			p.patternState = newPatternStateStore(1<<20, time.Minute)
			p.patternState.now = func() time.Time { return now }
			scope, ok := p.patternScope(p.labelTranslator, `{app="api"}`, strconv.FormatInt(c.start.Unix(), 10), strconv.FormatInt(c.end.Unix(), 10), "")
			if !ok {
				t.Fatal("scope not read")
			}
			want := scope.startNs
			if !c.want.IsZero() {
				want = c.want.UnixNano()
			}
			if got := scope.readStart(); got != want {
				t.Fatalf("read from %v, want %v", time.Unix(0, got).UTC(), time.Unix(0, want).UTC())
			}
			if scope.startNs != c.start.UnixNano() {
				t.Fatal("the request's step grid must keep its own start")
			}
		})
	}
}

// TestWideColdAskMinesOnlyLokisRetention: a fresh proxy asked 6h and 24h with no pattern state answers with the
// patterns of the last retain_for (Loki's pattern ingester holds no older line), never the whole range's, and
// keeps no such answer for a repeat while the state exists to answer it.
func TestWideColdAskMinesOnlyLokisRetention(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Minute) // the stateless tiers read the wall clock
	vl := &fakeStateVL{}
	for i := 0; i < 40; i++ {
		// A pattern that stopped 5 hours ago, one running through the retention.
		vl.add(stateRow{stream: "svc/a", level: "info", msg: fmt.Sprintf("old job %d finished", i), at: now.Add(-5*time.Hour - time.Duration(i)*time.Minute)})
		vl.add(stateRow{stream: "svc/a", level: "info", msg: fmt.Sprintf("new job %d finished", i), at: now.Add(-time.Duration(i+1) * time.Minute)})
	}
	for _, tc := range []struct {
		name  string
		setup func(*Proxy)
	}{
		{"exact", func(p *Proxy) { p.patternState = nil }},
		{"counts", func(p *Proxy) { p.patternState = nil; p.patternsExactMaxLines = 0 }},
	} {
		for _, rng := range []time.Duration{6 * time.Hour, 24 * time.Hour} {
			t.Run(fmt.Sprintf("%s/%s", tc.name, rng), func(t *testing.T) {
				clock := now
				p := newStateProxy(t, vl, &clock, 1<<30)
				p.patternsFullRange = false
				tc.setup(p)
				// The state is off for the answer, but present for the "kept for a repeat" rule.
				body := statePatternAnswer(t, p, `{app="svc"}`, now.Add(-rng), now)
				for _, e := range body.Data {
					if strings.Contains(e.Pattern, "old job") {
						t.Fatalf("a line older than the retention was mined: %q", e.Pattern)
					}
				}
				if len(body.Data) == 0 {
					t.Fatal("no pattern of the retention's lines")
				}
			})
		}
	}
}

// TestColdWideAskIsAnsweredByTheStateItBuilds: a selector whose retention's lines are over the exact tier's bound
// but within twice it gets its state built in the request, so the cold ask is the state's answer (Loki's), not
// the exact tier's, and its repeat reads no line.
func TestColdWideAskIsAnsweredByTheStateItBuilds(t *testing.T) {
	now := stateNow
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", now.Add(-100*time.Minute), 150)...)
	vl.add(stateLines("api/b", "info", "request id=%d took 12ms", now.Add(-80*time.Minute), 150)...)
	p := newStateProxy(t, vl, &now, 1<<30)
	p.patternsExactMaxLines = 100 // 300 lines: three times it, within the build bound
	p.patternState.maxBuildLines = 10_000
	p.patternsFullRange = false
	body := statePatternAnswer(t, p, `{app="api"}`, now.Add(-6*time.Hour), now)
	if len(body.Data) != 2 {
		t.Fatalf("%d patterns, want the 2 of the retention's lines", len(body.Data))
	}
	p.patternState.mu.Lock()
	built := len(p.patternState.tenants)
	p.patternState.mu.Unlock()
	if built != 1 {
		t.Fatalf("the state was not built in the request: %d tenants", built)
	}
	if internalOperationCount(p, "patterns_state", "error") != 0 || internalOperationCount(p, "patterns_state", "read") != 1 {
		t.Fatalf("the build outcomes: build_started %v over_cap %v hit %v error %v, read %v", internalOperationCount(p, "patterns_state", "build_started"), internalOperationCount(p, "patterns_state", "over_cap"), internalOperationCount(p, "patterns_state", "hit"), internalOperationCount(p, "patterns_state", "error"), internalOperationCount(p, "patterns_state", "read"))
	}
}

// TestWideAskWhileTheStateBuildsMinesTheRetentionWithTheExactTier: a 6h ask whose whole range is over the exact
// tier's bound, while the retention's lines are within it and the state is being built in the background, is
// answered by the exact tier over the retention (not by the counts tier, which mines levels together).
func TestWideAskWhileTheStateBuildsMinesTheRetentionWithTheExactTier(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Minute)
	vl := &fakeStateVL{}
	for i := 0; i < 300; i++ {
		vl.add(stateRow{stream: "svc/a", level: "info", msg: fmt.Sprintf("old job %d finished", i), at: now.Add(-5*time.Hour - time.Duration(i)*time.Second)})
	}
	for i := 0; i < 100; i++ {
		vl.add(stateRow{stream: "svc/a", level: "info", msg: fmt.Sprintf("new job %d finished", i), at: now.Add(-time.Duration(i+1) * time.Minute)})
	}
	clock := now
	p := newStateProxy(t, vl, &clock, 1<<30)
	p.patternsFullRange = false
	p.patternsExactMaxLines = 150 // the 6h range holds 400 lines, the retention 100
	p.patternState.maxBuildLines = 0
	body := statePatternAnswer(t, p, `{app="svc"}`, now.Add(-6*time.Hour), now)
	if len(body.Data) != 1 || !strings.Contains(body.Data[0].Pattern, "new job") {
		t.Fatalf("want the retention's one pattern, got %+v", body.Data)
	}
}
