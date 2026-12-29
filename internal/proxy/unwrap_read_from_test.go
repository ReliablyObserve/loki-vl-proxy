package proxy

import (
	"testing"
	"time"
)

// A range request whose counting reads start after the start of the first evaluation window (a read shifted one step
// back on a range longer than the step) has not counted the early lines of that window, so the check looks the first
// window up once the read met a rejected value; a read that covers the window, an instant request, or no counting read
// does not.
//
// conformance: semantics/unwrap-conversion-error-postfilter-forms
func TestUnwrapReadFromMissesFirstWindow(t *testing.T) {
	start := time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC)
	probe := unwrapErrorProbe{label: "msg", window: 5 * time.Minute}
	hit := unwrapHit{field: "msg", from: start, to: start.Add(time.Minute)}
	c := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: start, end: start.Add(time.Hour), step: time.Minute}

	if c.missesFirstWindow(hit, time.Time{}) {
		t.Fatal("no counting read: nothing to miss")
	}
	c.noteReadFrom(start.Add(-time.Minute).Add(1)) // the shifted read: one step before the start
	if !c.missesFirstWindow(hit, c.readFrom) {
		t.Fatal("a read from one step before the start misses the first window's early lines")
	}
	c.noteReadFrom(start.Add(-5 * time.Minute).Add(1)) // a read from the first window's start: the earliest is kept
	if c.missesFirstWindow(hit, c.readFrom) {
		t.Fatalf("a read from %v covers the first window", c.readFrom)
	}
	c.noteReadFrom(start) // a later read does not move the earliest start
	if c.missesFirstWindow(hit, c.readFrom) {
		t.Fatal("the earliest read start is the one that counts")
	}
	instant := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: start, end: start, instant: true}
	if instant.missesFirstWindow(hit, start) {
		t.Fatal("an instant request has one window, read whole")
	}
	if c.missesFirstWindow(unwrapHit{field: "other", from: start, to: start.Add(time.Minute)}, start) {
		t.Fatal("a hit of a field no probe reads has no window")
	}
	offset := &unwrapCheck{probes: []unwrapErrorProbe{{label: "msg", window: 5 * time.Minute, offset: time.Hour}}, start: start, end: start.Add(time.Hour), step: time.Minute}
	if offset.missesFirstWindow(hit, start.Add(-time.Hour-5*time.Minute).Add(1)) || !offset.missesFirstWindow(hit, start.Add(-time.Hour)) {
		t.Fatal("an offset moves the first window back by the offset")
	}
}

// The lookup of a hit widened by a bucket on each side keeps the rows whose first evaluation time is at most the
// hit's own, earliest first: Loki fails at the first evaluation time holding a rejected value, and VictoriaLogs may
// return a row of a later step first. The hit's own bucket read alone, a numeric check and an instant request keep
// their rows as read.
//
// conformance: semantics/unwrap-conversion-error-postfilter-forms, semantics/unwrap-conversion-error-first-failing-window
func TestUnwrapHitStepRows(t *testing.T) {
	start := time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC)
	probe := unwrapErrorProbe{label: "msg", window: 5 * time.Minute}
	c := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: start, end: start.Add(time.Hour), step: time.Minute}
	hit := unwrapHit{field: "msg", from: start, to: start.Add(time.Minute)} // its middle belongs to 23:01
	row := func(at string) map[string]string {
		return map[string]string{"_time": "2025-12-31T" + at + "Z", "at": at}
	}
	rows := []map[string]string{row("23:01:30"), row("23:00:56"), row("22:59:30"), row("23:01:00")}

	own, narrowed := c.hitStepRows(probe, hit, hit.from.Add(-time.Minute), hit.to.Add(time.Minute), rows)
	var got []string
	for _, r := range own {
		got = append(got, r["at"])
	}
	if !narrowed || len(got) != 3 || got[0] != "22:59:30" || got[1] != "23:00:56" || got[2] != "23:01:00" {
		t.Fatalf("rows of the hit's step, earliest step first: %v (narrowed %v)", got, narrowed)
	}
	if _, narrowed := c.hitStepRows(probe, hit, hit.from, hit.to.Add(-1), rows); narrowed {
		t.Fatal("the hit's own bucket read alone keeps its rows")
	}
	numeric := unwrapErrorProbe{label: "msg", window: 5 * time.Minute, numeric: true}
	if _, narrowed := c.hitStepRows(numeric, hit, hit.from.Add(-time.Minute), hit.to.Add(time.Minute), rows); narrowed {
		t.Fatal("a numeric check reads every marked row")
	}
	instant := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: start, end: start, instant: true}
	if _, narrowed := instant.hitStepRows(probe, hit, hit.from.Add(-time.Minute), hit.to.Add(time.Minute), rows); narrowed {
		t.Fatal("an instant request has one evaluation time")
	}
	if own, _ := c.hitStepRows(probe, hit, hit.from.Add(-time.Minute), hit.to.Add(time.Minute), []map[string]string{row("23:01:30")}); len(own) != 0 {
		t.Fatalf("a row of a later step only: %v", own)
	}

	for _, tc := range []struct {
		at     time.Time
		offset time.Duration
		want   time.Time
	}{
		{start.Add(-3 * time.Minute), 0, start},                                     // inside the first window
		{start, 0, start},                                                           // on the first evaluation time
		{start.Add(1), 0, start.Add(time.Minute)},                                   // just after it
		{start.Add(time.Minute), 0, start.Add(time.Minute)},                         // on a step
		{start.Add(-time.Hour + 30*time.Second), time.Hour, start.Add(time.Minute)}, // stored an hour earlier
	} {
		if got := c.firstStepAt(tc.at, unwrapErrorProbe{window: 5 * time.Minute, offset: tc.offset}); got != tc.want.UnixNano() {
			t.Errorf("firstStepAt(%v, offset %v) = %v, want %v", tc.at, tc.offset, time.Unix(0, got).UTC(), tc.want)
		}
	}
}
