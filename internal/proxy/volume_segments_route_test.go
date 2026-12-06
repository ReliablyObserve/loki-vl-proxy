package proxy

import (
	"math/rand"
	"net/url"
	"testing"
	"time"
)

// TestVolumeSegmentsRoute: an instant volume keeps its one whole-window read while that read is fast, so a cold
// small window costs one VictoriaLogs call; a whole-window read that took -volume-segments-after or more, or timed
// out (a 504), sends the query's later reads to segments, with the same answer; a negative setting never does and 0
// always does. Direct targets (env) and derived ones (service_name) route alike.
//
// conformance: quality/index-volume-settled-segments, quality/volume-direct-target-segments
func TestVolumeSegmentsRoute(t *testing.T) {
	now := time.Now()
	end := segRepeatEnd(now).Add(-time.Hour)
	start := end.Add(-3 * time.Hour)
	rows := segFixture(rand.New(rand.NewSource(5)), start.Add(-time.Hour), end.Add(time.Hour), 1500)
	for i := range rows {
		rows[i].labels["env"] = []string{"prod", "staging"}[i%2]
	}
	// A request that made the whole-window read took the whole route, also
	// when a slow read then filled its segments in the background.
	route := func(calls []segCall) string {
		for _, c := range calls {
			if c.path == "/select/logsql/stats_query" && c.start == start.UnixNano() && c.end >= end.UnixNano() {
				return "whole"
			}
		}
		return "segments"
	}
	for _, params := range []url.Values{
		{"query": {`{env=~".+"}`}, "targetLabels": {"env"}, "limit": {"5000"}, "aggregateBy": {"series"}},
		landingParams(),
	} {
		for _, c := range []struct {
			name  string
			after time.Duration
			delay time.Duration
			fail  bool
			want  [2]string
		}{
			{"fast read keeps the whole window", time.Hour, 0, false, [2]string{"whole", "whole"}},
			{"slow read moves to segments", 30 * time.Millisecond, 60 * time.Millisecond, false, [2]string{"whole", "segments"}},
			{"timed-out read moves to segments", time.Hour, 0, true, [2]string{"whole", "segments"}},
			{"negative never", -1, 60 * time.Millisecond, false, [2]string{"whole", "whole"}},
			{"zero always", 0, 0, false, [2]string{"segments", "segments"}},
		} {
			t.Run(params.Get("targetLabels")+"/"+c.name, func(t *testing.T) {
				vl := newSegVL(t)
				vl.add("", rows...)
				p := newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
				p.volumeSegmentsAfter = c.after
				whole := newSegProxy(t, vl.URL, -1, DefaultMaxStatsCacheFreshness)
				failed := c.fail
				vl.delay = func(call segCall) time.Duration {
					if call.start == start.UnixNano() && call.end == end.UnixNano() {
						return c.delay
					}
					return 0
				}
				vl.fail = func(call segCall) (int, string) {
					if failed && call.start == start.UnixNano() && call.end == end.UnixNano() {
						return 504, "timeout"
					}
					return 0, ""
				}
				for i := range 2 {
					w := segWindow(params, start, end.Add(time.Duration(i)*time.Nanosecond)) // no answer cache hit
					code, got := segVolumeStatus(t, p, w, drilldownHeaders)
					waitSegmentFills(t, p)
					calls := vl.take()
					if i == 0 && c.fail {
						if code != 504 {
							t.Fatalf("a timed-out whole read answered %d %s", code, got)
						}
						failed = false
						continue
					}
					want := segVolume(t, whole, "", w, drilldownHeaders)
					vl.take()
					if code != 200 || got != want {
						t.Fatalf("request %d: %d %s, whole-window %s", i, code, got, want)
					}
					if r := route(calls); r != c.want[i] {
						t.Fatalf("request %d: the %s route (%d calls), want the %s route", i, r, len(calls), c.want[i])
					}
				}
			})
		}
	}
}
