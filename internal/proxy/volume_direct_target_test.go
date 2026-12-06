package proxy

import (
	"fmt"
	"math/rand"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestVolumeSegmentsDirectTargetMatchesWholeWindow is the differential of a volume whose target is one stored field
// (Logs Drilldown's landing page with a primary label such as env, and a label tab such as namespace): its segments
// hold every row, without VictoriaLogs' own sort and limit, and the proxy names, limits and orders the summed rows.
// Over random windows, targets, limits (including ties at the cut) and aggregateBy=series, the segmented answer equals
// the whole-window call's, whose rows VictoriaLogs sorted and limited itself; no segment call carries a sort or a
// limit; and a repeat with the window moved by seconds reads only its edges.
//
// conformance: quality/volume-direct-target-segments, quality/index-volume-settled-segments, loki_api_v1_index_volume
func TestVolumeSegmentsDirectTargetMatchesWholeWindow(t *testing.T) {
	vl := newSegVL(t)
	now := time.Now()
	rng := rand.New(rand.NewSource(20261205))
	var rows []segRow
	for i := 0; i < 3000; i++ {
		ts := now.Add(-26 * time.Hour).Add(time.Duration(rng.Int63n(int64(26 * time.Hour))))
		if i%5 == 0 {
			ts = ts.Truncate(time.Hour)
		}
		labels := map[string]string{
			"env":       []string{"prod", "staging", "dev"}[rng.Intn(3)],
			"namespace": fmt.Sprintf("ns%d", rng.Intn(9)),
			"pod":       fmt.Sprintf("pod-%02d", rng.Intn(40)),
		}
		// Equal sizes make ties at a limit's cut.
		rows = append(rows, segRow{ts: ts.UnixNano(), labels: labels, size: 10 * (1 + rng.Intn(3))})
	}
	vl.add("", rows...)
	seg := newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
	whole := newSegProxy(t, vl.URL, -1, DefaultMaxStatsCacheFreshness)
	compared := 0
	for it := 0; it < 60; it++ {
		// Whole minutes keep start and end at 5 seconds past a minute, so the 7-second
		// move never crosses a segment boundary, whatever the time the test runs at.
		end := segRepeatEnd(now).Add(-time.Duration(rng.Intn(180)) * time.Minute)
		start := end.Add(-time.Duration(20+rng.Intn(23*60)) * time.Minute)
		target := []string{"env", "namespace", "pod"}[rng.Intn(3)]
		limit := []string{"1", "2", "5", "5000"}[rng.Intn(4)]
		params := url.Values{"query": {`{` + target + `=~".+"}`}, "targetLabels": {target}, "limit": {limit}, "aggregateBy": {"series"}}
		for _, moved := range []time.Duration{0, 7 * time.Second} {
			w := segWindow(params, start.Add(moved), end.Add(moved))
			got := segVolume(t, seg, "", w, drilldownHeaders)
			calls := vl.take()
			want := segVolume(t, whole, "", w, drilldownHeaders)
			wholeCalls := vl.take()
			if got != want {
				t.Fatalf("iteration %d (%s): segmented answer differs from the whole-window answer\n got: %s\nwant: %s", it, w.Encode(), got, want)
			}
			if len(wholeCalls) != 1 || !strings.Contains(wholeCalls[0].query, "| sort by (") {
				t.Fatalf("iteration %d: the whole-window read is not VictoriaLogs-limited: %+v", it, wholeCalls)
			}
			for _, c := range calls {
				if strings.Contains(c.query, "| sort by (") || strings.Contains(c.query, ") limit ") {
					t.Fatalf("iteration %d: a segment read carries VictoriaLogs' sort or limit: %s", it, c.query)
				}
			}
			if moved > 0 {
				n, span := segCallsSummary(calls)
				if n > 4 || span > DefaultMaxStatsCacheFreshness+3*time.Minute {
					t.Fatalf("iteration %d: the moved window read %d calls over %s; only the edges should be read", it, n, span)
				}
			}
			compared++
		}
	}
	if compared == 0 {
		t.Fatal("nothing compared")
	}
}
