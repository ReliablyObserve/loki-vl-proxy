//go:build e2e

package e2e_compat

import (
	"fmt"
	"testing"
	"time"
)

// The checks of a stream grouped sum remember a window they found clean (semantics/stream-grouped-sum-skips-parsers).
// A line written late, with a timestamp minutes old, lands inside such a window: here a line Loki's JSON parser
// rejects, three minutes old, under a sum that keeps the parser errors. Loki answers 400 once it holds the line; the
// proxy's answer caches read every bucket newer than -query-range-freshness again, so the cut query counts the line,
// and the checks must see it too: the memo keeps no part of a window newer than that boundary. Before, it kept all
// but the last two minutes, and the proxy answered 200 where Loki answered 400.
//
// conformance: semantics/stream-grouped-sum-skips-parsers, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_StreamGroupedChecksSeeLateLines(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	app := fmt.Sprintf("sglate%d", time.Now().UnixNano())
	labels := map[string]string{"app": app, "level": "info"}
	var lines []string
	for i := 0; i < 90; i++ {
		lines = append(lines, fmt.Sprintf(`{"route":"/a","n":%d}`, i))
	}
	pushStream(t, now.Add(-16*time.Minute), streamDef{Labels: labels, Lines: lines, Interval: 10 * time.Second})
	forceVLFlush(t)
	s := fmt.Sprintf(`{app=%q}`, app)
	waitStreamGroupedLines(t, s, len(lines))
	query := `sum by (level) (count_over_time(` + s + ` | json | logfmt [5m]))`
	first := time.Now()
	// Every line is a JSON object: Loki answers 200, and the proxy's checks find the window clean.
	for _, endpoint := range []string{"query", "query_range"} {
		unpackAgainstLoki(t, query, endpoint, first)
	}
	pushStream(t, first.Add(-3*time.Minute), streamDef{Labels: labels, Lines: []string{`{"level":"x","n":1`}, Interval: time.Second})
	forceVLFlush(t)
	waitStreamGroupedLines(t, s, len(lines)+1)
	// A later window (the range moved to the next minute), still holding the late line, inside the memo's lifetime.
	if wait := time.Until(first.Truncate(time.Minute).Add(time.Minute + time.Second)); wait > 0 {
		time.Sleep(wait)
	}
	if elapsed := time.Since(first); elapsed > 2*time.Minute {
		t.Skipf("the late line took %s to become searchable: the instant window no longer holds it", elapsed)
	}
	for _, endpoint := range []string{"query", "query_range"} {
		unpackAgainstLoki(t, query, endpoint, time.Now())
	}
}
