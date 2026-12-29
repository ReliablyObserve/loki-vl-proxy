package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A fake clock: now advances only by what the run sleeps.
type clock struct {
	at    time.Time
	slept []time.Duration
}

func (c *clock) now() time.Time { return c.at }
func (c *clock) sleep(d time.Duration) {
	c.slept = append(c.slept, d)
	c.at = c.at.Add(d)
}

func TestWaitForWindowEndsAfterTheSetupData(t *testing.T) {
	start := time.Date(2026, 12, 29, 8, 21, 31, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		after   time.Time
		replay  string
		wait    time.Duration
		refused bool
	}{
		// The daily run: the setup's lines end at 08:20:10, the window would end at 08:16:31.
		{name: "data written after the settled end", after: time.Date(2026, 12, 29, 8, 20, 10, 0, time.UTC), wait: 3*time.Minute + 39*time.Second},
		{name: "data written at the start", after: start, wait: minSettle},
		{name: "data the window already holds", after: start.Add(-minSettle), wait: 0},
		{name: "older data", after: start.Add(-time.Hour), wait: 0},
		{name: "no time given", wait: 0},
		{name: "a replay reads its recorded window", after: start, replay: "answers.jsonl", wait: 0},
		{name: "a time after the start", after: start.Add(time.Second), refused: true},
	} {
		c := &clock{at: start}
		cfg := config{settle: minSettle, now: c.now, sleep: c.sleep, replay: tc.replay}
		if !tc.after.IsZero() {
			cfg.windowEndAfter = tc.after.Unix()
		}
		var errs bytes.Buffer
		got, err := waitForWindow(cfg, &errs)
		if (err != nil) != tc.refused {
			t.Errorf("%s: error %v", tc.name, err)
			continue
		}
		if tc.refused {
			continue
		}
		var slept time.Duration
		for _, d := range c.slept {
			slept += d
		}
		if slept != tc.wait || !got.Equal(start.Add(tc.wait)) {
			t.Errorf("%s: slept %s, started %s; want %s", tc.name, slept, got, tc.wait)
		}
		if end := got.Add(-minSettle).Truncate(time.Second); tc.replay == "" && !tc.after.IsZero() && end.Before(tc.after) {
			t.Errorf("%s: the window ends at %s, before %s", tc.name, end, tc.after)
		}
		if (tc.wait > 0) != strings.Contains(errs.String(), "waiting") {
			t.Errorf("%s: log %q", tc.name, errs.String())
		}
	}
}

// The run refuses a -window-end-after in the future before it sends anything.
func TestRunRefusesAWindowEndInTheFuture(t *testing.T) {
	root := writeRegistry(t, map[string]string{"x/labels": "request: {method: GET, path: /loki/api/v1/labels}\ncompare: {mode: exact, fields: [status]}\n"})
	cfg := config{registry: root, loki: "http://127.0.0.1:1", proxy: "http://127.0.0.1:1", out: filepath.Join(t.TempDir(), "cases.json"),
		tenant: "0", noReuse: true, settle: minSettle, timeout: time.Second, now: func() time.Time { return testNow },
		windowEndAfter: testNow.Add(time.Minute).Unix()}
	var out, errs bytes.Buffer
	if code := run(cfg, &out, &errs); code != 2 || !strings.Contains(errs.String(), "-window-end-after") {
		t.Errorf("run: %d %s", code, errs.String())
	}
}
