package proxy

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

// waitSegmentFills waits until no background inventory read of p runs.
func waitSegmentFills(t *testing.T, p *Proxy) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for p.inventoryBackgroundRunning.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the background segment fill did not finish")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestVolumeSegmentsSlowReadFillsInBackground: a slow whole-window read answers
// its own request with that one read, and the segments of its window are then
// read in the background, so the next request (a refresh with the window moved
// by seconds) sums kept segments and reads only its edges. A slow read that
// fails, and a request cancelled during its read, start no fill.
//
// conformance: quality/index-volume-settled-segments
func TestVolumeSegmentsSlowReadFillsInBackground(t *testing.T) {
	now := time.Now()
	end := segRepeatEnd(now).Add(-2 * time.Hour)
	start := end.Add(-6 * time.Hour)
	rows := segFixture(rand.New(rand.NewSource(11)), start.Add(-time.Hour), end.Add(time.Hour), 2000)
	for i := range rows {
		rows[i].labels["env"] = []string{"prod", "staging", "dev"}[i%3]
	}
	for _, params := range []url.Values{landingParams()} {
		t.Run(params.Get("targetLabels"), func(t *testing.T) {
			vl := newSegVL(t)
			vl.add("", rows...)
			p := newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
			p.volumeSegmentsAfter = 30 * time.Millisecond
			whole := newSegProxy(t, vl.URL, -1, DefaultMaxStatsCacheFreshness)
			vl.delay = func(call segCall) time.Duration {
				if call.path == "/select/logsql/stats_query" && call.start == start.UnixNano() {
					return 60 * time.Millisecond
				}
				return 0
			}
			w := segWindow(params, start, end)
			code, got := segVolumeStatus(t, p, w, drilldownHeaders)
			if want := segVolume(t, whole, "", w, drilldownHeaders); code != 200 || got != want {
				t.Fatalf("slow read: %d %s, whole-window %s", code, got, want)
			}
			waitSegmentFills(t, p)
			calls := vl.take()
			wholeCalls, rangeCalls := 0, 0
			for _, c := range calls {
				switch c.path {
				case "/select/logsql/stats_query_range":
					rangeCalls++
				case "/select/logsql/stats_query":
					if c.start == start.UnixNano() && c.end > end.UnixNano()-int64(time.Second) {
						wholeCalls++
					}
				}
			}
			if wholeCalls != 2 || rangeCalls == 0 {
				// the proxy's whole read and the reference proxy's
				t.Fatalf("after a slow read: %d whole-window reads, %d segment reads (%+v); want the request's one read, then a background fill", wholeCalls, rangeCalls, calls)
			}
			moved := segWindow(params, start.Add(7*time.Second), end.Add(7*time.Second))
			code, got = segVolumeStatus(t, p, moved, drilldownHeaders)
			refresh := vl.take()
			if want := segVolume(t, whole, "", moved, drilldownHeaders); code != 200 || got != want {
				t.Fatalf("refresh: %d %s, whole-window %s", code, got, want)
			}
			vl.take()
			if n, span := segCallsSummary(refresh); n > 4 || span > DefaultMaxStatsCacheFreshness+3*time.Minute {
				t.Fatalf("the refresh after the background fill read %d calls over %s; only the edges should be read: %+v", n, span, refresh)
			}
		})
	}
	// Nothing of an edge is kept, so the background fill reads none: a window
	// that starts and ends between minutes costs the request's one read and the
	// calls of its sealed segments.
	t.Run("the fill reads no edge", func(t *testing.T) {
		vl := newSegVL(t)
		vl.add("", rows...)
		p := newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
		p.volumeSegmentsAfter = 30 * time.Millisecond
		from, to := start.Add(7*time.Second), end.Add(7*time.Second)
		vl.delay = func(call segCall) time.Duration {
			if call.start == from.UnixNano() && call.end-call.start > int64(time.Hour) {
				return 60 * time.Millisecond
			}
			return 0
		}
		if code, body := segVolumeStatus(t, p, segWindow(landingParams(), from, to), drilldownHeaders); code != 200 {
			t.Fatalf("slow read: %d %s", code, body)
		}
		waitSegmentFills(t, p)
		calls := vl.take()
		if len(calls) < 2 {
			t.Fatalf("no background fill: %+v", calls)
		}
		for _, c := range calls[1:] {
			if c.start%int64(time.Minute) != 0 || c.end%int64(time.Minute) != 0 {
				t.Errorf("the background fill read an edge: %+v", c)
			}
		}
	})
	t.Run("failed or cancelled read starts no fill", func(t *testing.T) {
		vl := newSegVL(t)
		vl.add("", rows...)
		p := newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
		p.volumeSegmentsAfter = 30 * time.Millisecond
		vl.delay = func(segCall) time.Duration { return 60 * time.Millisecond }
		vl.fail = func(segCall) (int, string) { return 504, "timeout" }
		params := landingParams()
		if code, _ := segVolumeStatus(t, p, segWindow(params, start, end), drilldownHeaders); code == 200 {
			t.Fatal("a failed read answered 200")
		}
		waitSegmentFills(t, p)
		for _, c := range vl.take() {
			if c.path == "/select/logsql/stats_query_range" {
				t.Fatalf("a failed read started a segment fill: %+v", c)
			}
		}
		// A fresh proxy: the failed read above marked its query for segments.
		vl.fail = nil
		p = newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
		p.volumeSegmentsAfter = 30 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/index/volume?"+segWindow(params, start.Add(time.Minute), end).Encode(), nil).WithContext(ctx)
		for k, v := range drilldownHeaders {
			r.Header.Set(k, v)
		}
		time.AfterFunc(20*time.Millisecond, cancel)
		p.handleVolume(httptest.NewRecorder(), r)
		waitSegmentFills(t, p)
		for _, c := range vl.take() {
			if c.path == "/select/logsql/stats_query_range" {
				t.Fatalf("a cancelled read started a segment fill: %+v", c)
			}
		}
	})
}
