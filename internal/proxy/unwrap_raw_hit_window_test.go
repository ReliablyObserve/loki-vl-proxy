package proxy

import (
	"testing"
	"time"
)

// A raw row whose unwrapped value the conversion rejects is a hit only when a window of the probe holds it: with a
// range shorter than the step, the rows between two windows fail no sample in Loki. They spent the lookups (at most
// unwrapMaxLookups, in time order) the rows inside a window needed, so a range query whose first rejected rows fell
// between windows answered 200 where Loki answers its pipeline error (issue 2072: a root sum over time, read raw).
//
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-bare-root-sum-series
func TestRawRowRejectedSkipsRowsBetweenWindows(t *testing.T) {
	start := time.Unix(36000, 0)
	probe := unwrapErrorProbe{label: "n", window: time.Minute}
	c := &unwrapCheck{start: start, end: start.Add(time.Hour), step: 3 * time.Minute, probes: []unwrapErrorProbe{probe}}
	bad := func(string) string { return "abc" }
	// The windows are (t-1m, t] for t = start + k*3m.
	between := []time.Duration{90 * time.Second, 2 * time.Minute, 4*time.Minute + 30*time.Second, 5 * time.Minute}
	for _, d := range between {
		c.rawRowRejected("q", start.Add(d).UnixNano(), bad)
	}
	inside := start.Add(6*time.Minute - 10*time.Second)
	c.rawRowRejected("q", inside.UnixNano(), bad)
	c.rawRowRejected("q", start.Add(7*time.Minute).UnixNano(), func(string) string { return "12" })
	if len(c.hits) != 1 || !c.hits[0].from.Equal(inside) {
		t.Fatalf("hits %v, want the one row inside a window (%s)", c.hits, inside)
	}
	// An instant query's one window, and a range at least the step, hold every row the read returns.
	instant := &unwrapCheck{instant: true, start: start, end: start, probes: []unwrapErrorProbe{probe}}
	instant.rawRowRejected("q", start.Add(-30*time.Second).UnixNano(), bad)
	instant.rawRowRejected("q", start.Add(-90*time.Second).UnixNano(), bad)
	if len(instant.hits) != 1 {
		t.Fatalf("instant hits %v, want the row inside its window", instant.hits)
	}
	wide := &unwrapCheck{start: start, end: start.Add(time.Hour), step: time.Minute, probes: []unwrapErrorProbe{probe}}
	for _, d := range between {
		wide.rawRowRejected("q", start.Add(d).UnixNano(), bad)
	}
	if len(wide.hits) != len(between) {
		t.Fatalf("step = range: hits %v, want every row", wide.hits)
	}
}
