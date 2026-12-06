package proxy

import (
	"context"
	"math/rand"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestStatsSegmentsTimedOutFillIsSplitAndKept injects VictoriaLogs timeouts (a
// 504 for the call that reads a run of hours, then for one hour) into a 6h
// landing-page volume:
//   - a request whose fill timed out answers Loki's 504 (never a sum of the
//     segments that finished) and makes the read's later fills one segment
//     per call;
//   - the next request, with one hour still timing out, fails again, but
//     every hour that finished is kept;
//   - the request after it reads only the hour that was missing (and the
//     edges), and its answer equals the whole-window answer and Loki's.
//
// conformance: quality/index-volume-settled-segments, quality/stats-segments-timeout-split
func TestStatsSegmentsTimedOutFillIsSplitAndKept(t *testing.T) {
	vl := newSegVL(t)
	now := time.Now()
	end := now.Add(-2 * time.Hour).Truncate(time.Minute).Add(17 * time.Second)
	start := end.Add(-6 * time.Hour)
	rows := segFixture(rand.New(rand.NewSource(11)), start.Add(-time.Hour), end.Add(time.Hour), 3000)
	vl.add("", rows...)
	seg := newSegProxy(t, vl.URL, 0, DefaultMaxStatsCacheFreshness)
	whole := newSegProxy(t, vl.URL, -1, DefaultMaxStatsCacheFreshness)
	params := segWindow(landingParams(), start, end)
	hour := int64(time.Hour)
	stuck := start.Truncate(time.Hour).Add(2 * time.Hour).UnixNano()

	vl.fail = func(call segCall) (int, string) {
		if call.step == hour {
			return http.StatusGatewayTimeout, "timeout"
		}
		return 0, ""
	}
	status, body := segVolumeStatus(t, seg, params, drilldownHeaders)
	if status != http.StatusGatewayTimeout {
		t.Fatalf("first request: status %d %s, want Loki's 504", status, body)
	}
	first := vl.take()
	if !segHasRun(first, hour) {
		t.Fatalf("first request read no run of hours: %+v", first)
	}

	vl.fail = func(call segCall) (int, string) {
		if call.start == stuck && call.end == stuck+hour {
			return http.StatusGatewayTimeout, "timeout"
		}
		return 0, ""
	}
	status, body = segVolumeStatus(t, seg, params, drilldownHeaders)
	if status != http.StatusGatewayTimeout {
		t.Fatalf("second request: status %d %s, want Loki's 504", status, body)
	}
	second := vl.take()
	if segHasRun(second, hour) {
		t.Fatalf("second request still read a run of hours after a timeout: %+v", second)
	}
	hours := 0
	for _, c := range second {
		if c.step == 0 && c.end-c.start == hour {
			hours++
		}
	}
	if hours < 4 {
		t.Fatalf("second request read %d single hours, want every missing hour alone: %+v", hours, second)
	}

	vl.fail = nil
	got := segVolume(t, seg, "", params, drilldownHeaders)
	third := vl.take()
	want := segVolume(t, whole, "", params, drilldownHeaders)
	vl.take()
	if got != want {
		t.Fatalf("answer after the timeouts differs from the whole-window answer\n got: %s\nwant: %s", got, want)
	}
	segJSONEqual(t, "answer after the timeouts vs Loki reference", got, lokiServiceVolumes(rows, start, end, 5000))
	for _, c := range third {
		if c.end-c.start == hour && c.start != stuck {
			t.Errorf("third request read the hour %s again, which the second request kept", time.Unix(0, c.start).UTC())
		}
		if c.end-c.start > hour {
			t.Errorf("third request read %s at once", time.Duration(c.end-c.start))
		}
	}
	if !segReads(third, stuck, stuck+hour) {
		t.Errorf("third request did not read the missing hour: %+v", third)
	}
}

func segHasRun(calls []segCall, step int64) bool {
	for _, c := range calls {
		if c.step == step {
			return true
		}
	}
	return false
}

func segReads(calls []segCall, start, end int64) bool {
	for _, c := range calls {
		if c.start == start && c.end == end {
			return true
		}
	}
	return false
}

// TestStatsSegmentsSettledTTLAndDeleteQuietPeriod: a sealed segment is kept for
// at least -query-range-extent-cache-ttl; a delete request through the proxy
// starts the delete quiet period, within which new segments keep the shorter
// schedule, and leaves the segment key base as it was (a key that carried the
// delete epoch stopped matching across a replication-factor-1 fleet after the
// epoch's owner lost its disk).
//
// conformance: quality/index-volume-settled-segments
func TestStatsSegmentsSettledTTLAndDeleteQuietPeriod(t *testing.T) {
	p := newSegProxy(t, "http://unused", 0, DefaultMaxStatsCacheFreshness)
	p.queryRangeExtentCacheTTL = time.Hour
	p.answerSettledDeleteQuiet = time.Hour
	now := time.Now().UnixNano()
	seg := inventorySegment{start: now - int64(2*time.Hour), end: now - int64(time.Hour) - 1, level: 1}
	schedule := metadataInventoryRevalidateAfter(seg.end, now, p.inventoryBaseTTL("/select/logsql/stream_field_names"))
	if schedule >= time.Hour {
		t.Fatalf("schedule %s is not shorter than the extent TTL; the test needs a younger segment", schedule)
	}
	if got := p.statsSegmentTTL(seg, now, true); got != time.Hour {
		t.Errorf("settled segment TTL %s, want the extent TTL 1h", got)
	}
	if got := p.statsSegmentTTL(seg, now, false); got != schedule {
		t.Errorf("segment TTL within the delete quiet period %s, want the schedule %s", got, schedule)
	}
	p.queryRangeExtentCacheTTL = 0
	if got := p.statsSegmentTTL(seg, now, true); got != schedule {
		t.Errorf("segment TTL with the extent cache off %s, want the schedule %s", got, schedule)
	}

	ctx := segOrgCtx("team-a")
	before, settled := p.statsSegmentKeyBase(ctx, volumeSegmentKeyVersion, "* | stats by (app) count()")
	if !settled {
		t.Fatal("a tenant without a delete is within the quiet period")
	}
	again, _ := p.statsSegmentKeyBase(ctx, volumeSegmentKeyVersion, "* | stats by (app) count()")
	if again != before {
		t.Fatalf("key base moved without a delete: %s then %s", before, again)
	}
	other, _ := p.statsSegmentKeyBase(segOrgCtx("team-b"), volumeSegmentKeyVersion, "* | stats by (app) count()")
	time.Sleep(2 * time.Millisecond) // a new generation is later than the first one
	p.answerEpochs.bump("team-a")
	after, settled := p.statsSegmentKeyBase(ctx, volumeSegmentKeyVersion, "* | stats by (app) count()")
	if after != before {
		t.Fatalf("a delete request moved the segment key base: %s then %s", before, after)
	}
	if settled {
		t.Error("a tenant just after its delete request is not within the quiet period")
	}
	if b, settledB := p.statsSegmentKeyBase(segOrgCtx("team-b"), volumeSegmentKeyVersion, "* | stats by (app) count()"); b != other || !settledB {
		t.Errorf("a delete of team-a moved team-b's segment key base or quiet period")
	}
	if other == before {
		t.Errorf("team-a and team-b share the key base %s", before)
	}
	if !strings.HasPrefix(after, volumeSegmentKeyVersion+":team-a:") {
		t.Errorf("key base %s", after)
	}
}

func segOrgCtx(org string) context.Context {
	return context.WithValue(context.Background(), orgIDKey, org)
}
