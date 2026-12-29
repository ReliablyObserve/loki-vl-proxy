package proxy

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// conformance: semantics/query-range-window-last-nanosecond

// checkHalfOpenTiling fails unless windows tile [startNs, endNs) in read order:
// each window from its start up to its end left out, every window starting
// where the one before it ends (backward: ending where the one before it
// starts), with no gap and no overlap, the first and last on the range's ends.
func checkHalfOpenTiling(t *testing.T, windows []queryRangeWindow, startNs, endNs int64, forward bool) {
	t.Helper()
	if len(windows) == 0 {
		t.Fatalf("[%d, %d): no windows", startNs, endNs)
	}
	ordered := windows
	if !forward {
		ordered = make([]queryRangeWindow, len(windows))
		for i, w := range windows {
			ordered[len(windows)-1-i] = w
		}
	}
	if ordered[0].startNs != startNs {
		t.Fatalf("[%d, %d): first window starts at %d", startNs, endNs, ordered[0].startNs)
	}
	for i, w := range ordered {
		if w.endNs < w.startNs {
			t.Fatalf("[%d, %d): window %d %v ends before it starts", startNs, endNs, i, w)
		}
		if i > 0 && w.startNs != ordered[i-1].endNs {
			t.Fatalf("[%d, %d): window %d %v does not start where %v ends", startNs, endNs, i, w, ordered[i-1])
		}
	}
	if last := ordered[len(ordered)-1]; last.endNs != endNs && len(ordered) < maxQueryRangeWindows {
		t.Fatalf("[%d, %d): last window %v does not end at the range's end", startNs, endNs, last)
	}
}

// TestHalfOpenQueryRangeWindowsTile: the windows a request is split into read
// every nanosecond of [start, end) once. Before 2026-12-24 each window but the
// last ended 1 ns before the next one started, and VictoriaLogs, reading its
// end left out, read that nanosecond in no window.
func TestHalfOpenQueryRangeWindowsTile(t *testing.T) {
	hour := int64(time.Hour)
	base := int64(1_798_000_000) * int64(time.Second) / hour * hour
	for _, tc := range []struct {
		name       string
		start, end int64
		interval   time.Duration
		direction  string
		align      bool
	}{
		{"aligned hours, off-grid ends, backward", base - 10*int64(time.Minute), base + 2*hour + 50*int64(time.Minute), time.Hour, "backward", true},
		{"aligned hours, off-grid ends, forward", base - 10*int64(time.Minute), base + 2*hour + 50*int64(time.Minute), time.Hour, "forward", true},
		{"aligned hours, grid ends", base, base + 3*hour, time.Hour, "backward", true},
		{"unaligned", base + 7, base + 5*hour + 3, time.Hour, "backward", false},
		{"unaligned forward", base + 7, base + 5*hour + 3, time.Hour, "forward", false},
		{"end 1 ns after a window", base, base + 2*hour + 1, time.Hour, "backward", true},
		{"one window", base, base + hour/2, time.Hour, "backward", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			windows := halfOpenQueryRangeWindows(splitQueryRangeWindowsWithOptions(tc.start, tc.end, tc.interval, tc.direction, tc.align), tc.end)
			checkHalfOpenTiling(t, windows, tc.start, tc.end, tc.direction == "forward")
		})
	}
	// A row 1 ns before each interior boundary is in exactly one window.
	windows := halfOpenQueryRangeWindows(splitQueryRangeWindowsWithOptions(base-10*int64(time.Minute), base+2*hour, time.Hour, "backward", true), base+2*hour)
	for _, ts := range []int64{base - 1, base, base + hour - 1, base + hour, base + 2*hour - 1} {
		n := 0
		for _, w := range windows {
			if ts >= w.startNs && ts < w.endNs {
				n++
			}
		}
		if n != 1 {
			t.Errorf("row at %d is in %d windows (%v), want 1", ts, n, windows)
		}
	}
}

// FuzzHalfOpenQueryRangeWindows: any range, interval, direction and alignment
// tiles [start, end) with no gap and no overlap.
//
// conformance: semantics/query-range-window-last-nanosecond
func FuzzHalfOpenQueryRangeWindows(f *testing.F) {
	f.Add(int64(1_798_000_000_000_000_000), int64(3*time.Hour+50*time.Minute), int64(time.Hour), true, true)
	f.Add(int64(1_798_000_000_000_000_007), int64(time.Hour)+1, int64(time.Hour), false, false)
	f.Add(int64(0), int64(5000), int64(1), true, false)
	f.Fuzz(func(t *testing.T, start, span, interval int64, forward, align bool) {
		if start < 0 || span < 0 || interval <= 0 || start > 1<<62 || span > 1<<40 || interval > 1<<40 {
			t.Skip()
		}
		end := start + span
		direction := "backward"
		if forward {
			direction = "forward"
		}
		windows := halfOpenQueryRangeWindows(splitQueryRangeWindowsWithOptions(start, end, time.Duration(interval), direction, align), end)
		if len(windows) == 0 {
			return
		}
		checkHalfOpenTiling(t, windows, start, end, forward)
	})
}

// TestTrimQueryRangeWindowEntryLeavesTheEndOut: a head window kept from its
// split window's entry keeps the rows VictoriaLogs reads for it, from its start
// up to its end left out: the row at its end belongs to the next window.
//
// conformance: semantics/query-range-window-last-nanosecond
func TestTrimQueryRangeWindowEntryLeavesTheEndOut(t *testing.T) {
	window := queryRangeWindow{startNs: 1_000, endNs: 2_000}
	entry := queryRangeWindowCacheEntry{Complete: true}
	for _, ts := range []string{"999", "1000", "1500", "1999", "2000"} {
		entry.Entries = append(entry.Entries, queryRangeWindowEntry{Ts: ts})
	}
	got, ok := trimQueryRangeWindowEntry(entry, window)
	if !ok || !got.Complete {
		t.Fatalf("trim: ok %v, complete %v", ok, got.Complete)
	}
	var kept []string
	for _, e := range got.Entries {
		kept = append(kept, e.Ts)
	}
	if want := []string{"1000", "1500", "1999"}; !reflect.DeepEqual(kept, want) {
		t.Fatalf("kept %v, want %v", kept, want)
	}
}

// TestQueryRangeWindowEntriesKeptBeforeTheBoundsChangeAreNotRead: a window
// entry kept before 2026-12-24 holds the rows of [start, end) of the bounds in
// its key, as every entry does: its window ended 1 ns before the next one
// started and VictoriaLogs read it with that end left out. Windows now end where
// the next one starts, so an interior window's key names other bounds than the
// old entry's and the old entry is not read for it; the last window's bounds
// (the request's end) are unchanged, and so are its rows. A cache holding the
// old entries (memory, disk, peers: one key layout) answers Loki's lines, those
// at each hour's last nanosecond included, with no key version change.
//
// conformance: semantics/query-range-window-last-nanosecond
func TestQueryRangeWindowEntriesKeptBeforeTheBoundsChangeAreNotRead(t *testing.T) {
	rows := windowLastNsRows()
	fake := &leadWindowFakeVL{rows: rows}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	p := newLeadWindowProxy(t, srv.URL, 6)
	start, end := windowLastNsBase.Add(-time.Hour), windowLastNsBase.Add(2*time.Hour)
	const limit = 5000
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22svc%22%7D", nil)
	shape := p.newLogQueryShape(`{app="svc"}`)
	windows := halfOpenQueryRangeWindows(splitQueryRangeWindowsWithOptions(start.UnixNano(), end.UnixNano(), time.Hour, "backward", true), end.UnixNano())
	if len(windows) != 3 {
		t.Fatalf("windows %v, want three hours", windows)
	}
	var keys []string
	for _, w := range windows {
		key := p.queryRangeWindowCacheKey(req, `app:="svc"`, strconv.Itoa(limit), limit, w, shape, false, false)
		keys = append(keys, key)
		// The entry the proxy kept for this hour before the change: its window
		// (but the last) ending 1 ns earlier, its rows without the hour's last
		// nanosecond.
		old := w
		if w.endNs < end.UnixNano() {
			old.endNs-- // the last window ended at the request's end then too
		}
		oldKey := p.queryRangeWindowCacheKey(req, `app:="svc"`, strconv.Itoa(limit), limit, old, shape, false, false)
		entry := queryRangeWindowCacheEntry{Complete: true}
		for _, ts := range fake.between(old.startNs, old.endNs) {
			entry.Entries = append(entry.Entries, queryRangeWindowEntry{Stream: map[string]string{"app": "svc"}, Key: `{app="svc"}`, Ts: strconv.FormatInt(ts, 10), Msg: "line " + strconv.FormatInt(ts, 10)})
		}
		p.keepQueryRangeWindow(oldKey, old, entry, metrics.VLWork{}, false)
		if !gridKept(p, oldKey) {
			t.Fatalf("old entry %q not kept", oldKey)
		}
	}
	code, got := leadWindowQuery(t, p, start, end, limit, "")
	want := lokiNewestOrOldest(rows, nil, start.UnixNano(), end.UnixNano(), limit, "backward")
	if code != http.StatusOK || !sameTimestamps(got, want) {
		t.Fatalf("status %d, %d lines, Loki %d; missing %v", code, len(got), len(want), missingTimestamps(want, got))
	}
	if reads, _, _, _ := fake.counts(); reads == 0 {
		t.Fatal("answered from entries kept before the bounds change: no VictoriaLogs read")
	}
	// The keys the request kept are the ones built above (so the old ones were
	// the ones it would have looked up had the key not changed).
	for _, key := range keys {
		if !gridKept(p, key) {
			t.Errorf("window key %q not kept by the request", key)
		}
	}
}

// TestWindowBoundsResponseFence: the query_range answers of a log query (any
// range that is not empty may be read in windows) are kept under keys the
// answers cached before 2026-12-24 do not have, in the compat answer cache
// (memory, disk, peers, settled answers kept up to 168h) and the handler's own
// cache; a metric query's, an empty range's and an instant query's keys are
// unchanged. /patterns answers (kept for years) moved to patterns:v8: and
// patterns:v7-selector:.
//
// conformance: semantics/query-range-window-last-nanosecond
func TestWindowBoundsResponseFence(t *testing.T) {
	for _, tc := range []struct {
		query, start, end string
		want              string
	}{
		{`{app="a"}`, "1700000000", "1700003600", windowBoundsResponseVersion},
		{`{app="a"} |= "x" | json`, "1700000000", "1700086400", windowBoundsResponseVersion},
		{`sum(rate({app="a"}[5m]))`, "1700000000", "1700003600", ""},
		{`count_over_time({app="a"}[1m])`, "1700000000", "1700003600", ""},
		{`{app="a"}`, "1700000000", "1700000000", ""},
		{`{app="a"`, "1700000000", "1700003600", ""},
	} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start="+tc.start+"&end="+tc.end, nil)
		if got := windowBoundsResponseKeyVersion(r, tc.query); got != tc.want {
			t.Errorf("%q [%s, %s]: fence %q, want %q", tc.query, tc.start, tc.end, got, tc.want)
		}
		for _, site := range []responseKeySite{responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if got := responseKeyFences(r, tc.query, site); tc.want != "" && !strings.HasSuffix(got, tc.want) {
				t.Errorf("%q at site %d: chain %q does not end with the fence", tc.query, site, got)
			}
		}
		if got := responseKeyFences(r, tc.query, responseKeyCompatQuery); strings.Contains(got, windowBoundsResponseVersion) {
			t.Errorf("%q: instant chain %q holds the window bounds fence", tc.query, got)
		}
		if got := responseKeyFences(nil, tc.query, responseKeyLogWindowShape); strings.Contains(got, windowBoundsResponseVersion) {
			t.Errorf("%q: window shape chain %q holds the fence (the window cache keeps its keys)", tc.query, got)
		}
	}
	p := &Proxy{}
	if prefix := p.patternsKeyPrefix(); prefix != "patterns:v8:" {
		t.Errorf("patterns prefix %q", prefix)
	}
	p.patternsSelectorScope = true
	if prefix := p.patternsKeyPrefix(); prefix != "patterns:v7-selector:" {
		t.Errorf("selector patterns prefix %q", prefix)
	}
}
