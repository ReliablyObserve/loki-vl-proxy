package proxy

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

func newIndexStatsSegProxy(t testing.TB, backend string, inventory int, c *cache.Cache) *Proxy {
	t.Helper()
	if c == nil {
		c = cache.New(60*time.Second, 100000)
	}
	p, err := New(Config{BackendURL: backend, Cache: c, LogLevel: "error", MetadataInventoryParallelism: inventory,
		MaxStatsCacheFreshness: DefaultMaxStatsCacheFreshness, DebugVLCallsHeader: true})
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// indexStatsCall asks index/stats through the routes and returns the answer,
// its status and its own VictoriaLogs calls (X-Loki-VL-Backend-Calls).
func indexStatsCall(t testing.TB, p *Proxy, params url.Values) (indexStatsAnswer, int, string) {
	t.Helper()
	w := doCompatProxyRequest(p, "/loki/api/v1/index/stats?"+params.Encode(), nil)
	var got indexStatsAnswer
	if w.Code == http.StatusOK {
		if err := jsonUnmarshalStrict(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("index/stats %s: %v %s", params.Encode(), err, w.Body)
		}
	}
	return got, w.Code, w.Header().Get("X-Loki-VL-Backend-Calls")
}

func jsonUnmarshalStrict(b []byte, v *indexStatsAnswer) error {
	_, err := fmt.Sscanf(strings.TrimSpace(string(b)), `{"streams":%d,"chunks":%d,"bytes":%d,"entries":%d}`, &v.Streams, &v.Chunks, &v.Bytes, &v.Entries)
	return err
}

func indexStatsWindowParams(query string, start, end int64) url.Values {
	return url.Values{"query": {query}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(end, 10)}}
}

// TestIndexStatsSegmentsMatchWholeWindowAndLoki is the differential test of
// segmented index/stats: over random rows (streams that span many segments,
// lines on minute, 5-minute and hour boundaries and on the window's end) and
// random windows of 10 minutes to 26 hours, settled or reaching now, the
// segmented answer (whose segments fill and are reused across windows) equals
// the whole-window call's and Loki's (lines and streams of the window, its end
// included).
//
// conformance: loki_api_v1_index_stats, quality/index-stats-segments
func TestIndexStatsSegmentsMatchWholeWindowAndLoki(t *testing.T) {
	fake := &indexStatsFakeVL{}
	srv := fake.server(t)
	seg := newIndexStatsSegProxy(t, srv.URL, 0, nil)
	whole := newIndexStatsSegProxy(t, srv.URL, -1, nil)
	rng := rand.New(rand.NewSource(20261205))
	now := time.Now()
	from := now.Add(-30 * time.Hour)
	var rows []indexStatsRow
	for i := 0; i < 5000; i++ {
		ts := from.Add(time.Duration(rng.Int63n(int64(30 * time.Hour))))
		switch i % 6 {
		case 0:
			ts = ts.Truncate(time.Minute)
		case 1:
			ts = ts.Truncate(5 * time.Minute)
		case 2:
			ts = ts.Truncate(time.Hour)
		}
		rows = append(rows, indexStatsRow{tenant: "0", stream: fmt.Sprintf("s%02d", rng.Intn(40)), ns: ts.UnixNano()})
	}
	fake.set(rows)
	segmented := 0
	for it := 0; it < 120; it++ {
		end := now.Add(-time.Duration(rng.Int63n(int64(3 * time.Hour))))
		switch it % 4 {
		case 0:
			end = end.Truncate(time.Minute) // on a boundary, and on any line there
		case 1:
			end = time.Unix(0, rows[rng.Intn(len(rows))].ns) // on a line
		}
		span := 10*time.Minute + time.Duration(rng.Int63n(int64(26*time.Hour)))
		start := end.Add(-span)
		params := indexStatsWindowParams(`{app="x"}`, start.UnixNano(), end.UnixNano())
		got, code, _ := indexStatsCall(t, seg, params)
		want, wcode, _ := indexStatsCall(t, whole, params)
		if code != http.StatusOK || wcode != http.StatusOK {
			t.Fatalf("window %d: status %d / %d", it, code, wcode)
		}
		if got != want {
			t.Fatalf("window %d [%s, %s]: segmented %+v, whole-window %+v", it, start.UTC(), end.UTC(), got, want)
		}
		streams, entries, _ := lokiIndexStatsReference(rows, []string{"0"}, strconv.FormatInt(start.UnixNano(), 10), strconv.FormatInt(end.UnixNano(), 10), "", now)
		if got.Streams != streams || got.Entries != entries {
			t.Fatalf("window %d: proxy %+v, Loki streams=%d entries=%d", it, got, streams, entries)
		}
		segmented++
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if !strings.Contains(strings.Join(fake.windows, ","), " ") || segmented == 0 {
		t.Fatal("no window was compared")
	}
}

// TestIndexStatsSegmentsReuse: a cold settled window reads its segments, an
// exact repeat makes no VictoriaLogs call, and Explore's refresh (the window
// moved by seconds) reads only the edges, whose span is the move plus the
// unsealed tail; every answer equals the whole-window call's.
//
// conformance: loki_api_v1_index_stats, quality/index-stats-segments
func TestIndexStatsSegmentsReuse(t *testing.T) {
	fake := &indexStatsFakeVL{}
	srv := fake.server(t)
	seg := newIndexStatsSegProxy(t, srv.URL, 0, nil)
	whole := newIndexStatsSegProxy(t, srv.URL, -1, nil)
	now := time.Now()
	var rows []indexStatsRow
	for i := 0; i < 3000; i++ {
		rows = append(rows, indexStatsRow{tenant: "0", stream: fmt.Sprintf("s%d", i%25), ns: now.Add(-time.Duration(i) * 7 * time.Second).UnixNano()})
	}
	fake.set(rows)
	end := segRepeatEnd(now)
	start := end.Add(-6 * time.Hour)
	for i := 0; i < 4; i++ {
		params := indexStatsWindowParams(`{app="x"}`, start.UnixNano(), end.UnixNano())
		fake.mu.Lock()
		fake.calls, fake.windows = 0, nil
		fake.mu.Unlock()
		got, _, header := indexStatsCall(t, seg, params)
		fake.mu.Lock()
		calls, windows := fake.calls, append([]string(nil), fake.windows...)
		fake.mu.Unlock()
		want, _, _ := indexStatsCall(t, whole, params)
		if got != want {
			t.Fatalf("request %d: segmented %+v, whole-window %+v", i, got, want)
		}
		if header != strconv.Itoa(calls) {
			t.Fatalf("request %d: X-Loki-VL-Backend-Calls %q, VictoriaLogs saw %d calls", i, header, calls)
		}
		var span time.Duration
		for _, w := range windows {
			parts := strings.Fields(w)
			a, _ := strconv.ParseInt(parts[0], 10, 64)
			b, _ := strconv.ParseInt(parts[1], 10, 64)
			span += time.Duration(b - a)
		}
		t.Logf("request %d: %d VictoriaLogs calls over %s", i, calls, span)
		if i > 0 && (calls > 3 || span > DefaultMaxStatsCacheFreshness+2*time.Minute+time.Duration(i)*7*time.Second) {
			t.Errorf("refresh %d read %d calls over %s; only the edges should be read", i, calls, span)
		}
		if _, _, repeat := indexStatsCall(t, seg, params); repeat != "0" {
			t.Errorf("request %d: the exact repeat made %s VictoriaLogs calls, want 0", i, repeat)
		}
		start, end = start.Add(7*time.Second), end.Add(7*time.Second)
	}
}

// TestIndexStatsSegmentsConcurrentRequestsShareEveryCall: identical segmented
// index/stats requests in flight together cost VictoriaLogs one call per
// segment run and edge, not one per request.
//
// conformance: loki_api_v1_index_stats, quality/index-stats-segments
func TestIndexStatsSegmentsConcurrentRequestsShareEveryCall(t *testing.T) {
	fake := &indexStatsFakeVL{}
	release := make(chan struct{})
	fake.block = func(*http.Request) bool { return false }
	srv := fake.server(t)
	var held atomic.Int64 // the calls the gate holds: the flights' leaders
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		held.Add(1)
		<-release
		srv.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(gate.Close)
	p := newIndexStatsSegProxy(t, gate.URL, 0, nil)
	end := time.Unix(1790875320, 0)
	params := indexStatsWindowParams(`{app="nginx"}`, end.Add(-time.Hour).UnixNano(), end.UnixNano())
	fake.set([]indexStatsRow{{"0", "a", end.Add(-30 * time.Minute).UnixNano()}, {"0", "b", end.Add(-time.Minute).UnixNano()}})
	segs, _ := p.statsSegmentPlan(end.Add(-time.Hour).UnixNano(), end.UnixNano()+1, `* | stats by (_stream_id) count() as entries`, time.Now())
	jobs := len(volumeSegmentJobs(segs, func() []int {
		all := make([]int, len(segs))
		for i := range all {
			all[i] = i
		}
		return all
	}(), false))
	const n = 8
	var wg sync.WaitGroup
	var started atomic.Int64
	answers := make([]indexStatsAnswer, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			started.Add(1)
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/index/stats?"+params.Encode(), nil)
			p.handleIndexStats(w, r)
			_ = jsonUnmarshalStrict(w.Body.Bytes(), &answers[i])
		}(i)
	}
	// The gate holds every flight's leader, so the flights stay open until it
	// releases them. Release only once every request has started and every
	// job's leader is held, and then after a pause for the last requests to
	// join their flights: a fixed pause alone let a request scheduled late
	// (-race under CPU load) start a second round after the first ended.
	deadline := time.Now().Add(30 * time.Second)
	for started.Load() < n || held.Load() < int64(jobs) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d requests started, %d of %d leaders held", started.Load(), n, held.Load(), jobs)
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	close(release)
	wg.Wait()
	fake.mu.Lock()
	calls := fake.calls
	fake.mu.Unlock()
	if calls != jobs {
		t.Fatalf("%d concurrent identical requests made %d VictoriaLogs calls, want one per job (%d)", n, calls, jobs)
	}
	for i, a := range answers {
		if a != (indexStatsAnswer{2, 2, 200, 2}) {
			t.Fatalf("answer %d = %+v", i, a)
		}
	}
}

// TestIndexStatsSegmentsTimedOutFillIsKept: a segmented index/stats request
// whose hour run times out answers Loki's 504, never a sum of what finished;
// the next request fills one segment per call and keeps every segment that
// finished, and the answer once every segment is read equals Loki's.
//
// conformance: loki_api_v1_index_stats, quality/index-stats-segments, quality/stats-segments-timeout-split
func TestIndexStatsSegmentsTimedOutFillIsKept(t *testing.T) {
	fake := &indexStatsFakeVL{}
	srv := fake.server(t)
	p := newIndexStatsSegProxy(t, srv.URL, 0, nil)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute).Add(13 * time.Second)
	start := end.Add(-6 * time.Hour)
	var rows []indexStatsRow
	for i := 0; i < 2000; i++ {
		rows = append(rows, indexStatsRow{tenant: "0", stream: fmt.Sprintf("s%d", i%17), ns: start.Add(time.Duration(i) * (6 * time.Hour / 2000)).UnixNano()})
	}
	fake.set(rows)
	params := indexStatsWindowParams(`{app="x"}`, start.UnixNano(), end.UnixNano())
	stuck := start.Truncate(time.Hour).Add(3 * time.Hour)

	fake.mu.Lock()
	fake.block = func(r *http.Request) bool { return r.Form.Get("step") == "3600s" }
	fake.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/index/stats?"+params.Encode(), nil).WithContext(ctx)
	w := httptest.NewRecorder()
	p.handleIndexStats(w, r)
	cancel()
	if w.Code == http.StatusOK {
		t.Fatalf("a request whose hour run timed out answered %d %s", w.Code, w.Body)
	}

	fake.mu.Lock()
	fake.block = func(r *http.Request) bool {
		return r.Form.Get("start") == strconv.FormatInt(stuck.UnixNano(), 10) && r.Form.Get("end") == strconv.FormatInt(stuck.Add(time.Hour).UnixNano(), 10)
	}
	fake.mu.Unlock()
	ctx, cancel = context.WithTimeout(context.Background(), 300*time.Millisecond)
	r = httptest.NewRequest(http.MethodGet, "/loki/api/v1/index/stats?"+params.Encode(), nil).WithContext(ctx)
	w = httptest.NewRecorder()
	p.handleIndexStats(w, r)
	cancel()
	if w.Code == http.StatusOK {
		t.Fatalf("a request with one hour still timing out answered %d %s", w.Code, w.Body)
	}

	fake.mu.Lock()
	fake.block, fake.windows = nil, nil
	fake.mu.Unlock()
	got, code, _ := indexStatsCall(t, p, params)
	if code != http.StatusOK {
		t.Fatalf("status %d", code)
	}
	streams, entries, _ := lokiIndexStatsReference(rows, []string{"0"}, strconv.FormatInt(start.UnixNano(), 10), strconv.FormatInt(end.UnixNano(), 10), "", time.Now())
	if got.Streams != streams || got.Entries != entries {
		t.Fatalf("proxy %+v, Loki streams=%d entries=%d", got, streams, entries)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	for _, win := range fake.windows {
		parts := strings.Fields(win)
		a, _ := strconv.ParseInt(parts[0], 10, 64)
		b, _ := strconv.ParseInt(parts[1], 10, 64)
		if b-a == int64(time.Hour) && a != stuck.UnixNano() {
			t.Errorf("the hour %s was read again after the request before kept it", time.Unix(0, a).UTC())
		}
		if b-a > int64(time.Hour) {
			t.Errorf("a read of %s after the timeouts; only the missing hour and the edges are read", time.Duration(b-a))
		}
	}
}

// TestIndexStatsVLEnd: Loki's inclusive end, in every encoding the proxy reads, is sent to VictoriaLogs one
// nanosecond later; a value it cannot read is passed on for the error layer, and the largest value is not wrapped.
//
// conformance: loki_api_v1_index_stats, quality/index-stats-segments
func TestIndexStatsVLEnd(t *testing.T) {
	for in, want := range map[string]string{
		"1700000000":                     "1700000000000000001",
		"1700000000000000000":            "1700000000000000001",
		"1700000000.5":                   "1700000000500000001",
		"2023-11-14T22:13:20Z":           "1700000000000000001",
		"9223372036854775807":            "9223372036854775807",
		"not-a-time":                     "not-a-time",
		"2023-11-14T22:13:20.000000001Z": "1700000000000000002",
	} {
		if got := indexStatsVLEnd(in); got != want {
			t.Errorf("indexStatsVLEnd(%q) = %q, want %q", in, got, want)
		}
	}
}

// BenchmarkIndexStatsRefresh measures Explore's index/stats of a 6h window repeated with the window moved by a second
// each time (a refresh), on the whole-window read and from segments: proxy time per request (including the fake
// VictoriaLogs), VictoriaLogs calls and the time range they read.
func BenchmarkIndexStatsRefresh(b *testing.B) {
	for _, mode := range []struct {
		name      string
		inventory int
	}{{"whole_window", -1}, {"segments", 0}} {
		b.Run(mode.name, func(b *testing.B) {
			fake := &indexStatsFakeVL{}
			now := time.Now()
			var rows []indexStatsRow
			for i := 0; i < 4000; i++ {
				rows = append(rows, indexStatsRow{tenant: "0", stream: fmt.Sprintf("s%03d", i%200), ns: now.Add(-time.Duration(i) * 6 * time.Second).UnixNano()})
			}
			fake.set(rows)
			p := newIndexStatsSegProxy(b, fake.server(b).URL, mode.inventory, nil)
			end := now.Add(-time.Second)
			indexStatsCall(b, p, indexStatsWindowParams(`{app="x"}`, end.Add(-6*time.Hour).UnixNano(), end.UnixNano())) // cold, not measured
			fake.mu.Lock()
			fake.calls, fake.windows = 0, nil
			fake.mu.Unlock()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				end = end.Add(time.Second)
				indexStatsCall(b, p, indexStatsWindowParams(`{app="x"}`, end.Add(-6*time.Hour).UnixNano(), end.UnixNano()))
			}
			b.StopTimer()
			fake.mu.Lock()
			defer fake.mu.Unlock()
			var span time.Duration
			for _, w := range fake.windows {
				parts := strings.Fields(w)
				a, _ := strconv.ParseInt(parts[0], 10, 64)
				z, _ := strconv.ParseInt(parts[1], 10, 64)
				span += time.Duration(z - a)
			}
			b.ReportMetric(float64(fake.calls)/float64(b.N), "vl_calls/op")
			b.ReportMetric(span.Seconds()/float64(b.N), "vl_range_s/op")
		})
	}
}

// TestIndexStatsSegmentKindReadsAndKeeps: a segment's answer becomes its lines and unique stream hashes, a kept
// segment reads back to the same sum, a body that is not VictoriaLogs JSON or a bucket that is no segment fails the
// fill (never an empty segment), an entry of the wrong size is a miss, and a sum past its budget fails.
//
// conformance: quality/index-stats-segments
func TestIndexStatsSegmentKindReadsAndKeeps(t *testing.T) {
	kind := indexStatsSegmentKind{}
	vector := []byte(`{"status":"success","data":{"resultType":"vector","result":[` +
		`{"metric":{"__name__":"entries","_stream_id":"a"},"value":[1,"3"]},` +
		`{"metric":{"__name__":"entries","_stream_id":"b"},"value":[1,"4"]},` +
		`{"metric":{"__name__":"entries","_stream_id":"a"},"value":[1,"x"]}]}}`)
	parts, err := kind.parse(vector, nil)
	if err != nil || len(parts) != 1 {
		t.Fatalf("parse: %v %d", err, len(parts))
	}
	raw, _ := parts[0].encode()
	back, ok := kind.decode(raw)
	if !ok {
		t.Fatal("a kept segment does not read back")
	}
	sum := kind.newSum(0).(*indexStatsSum)
	for _, part := range []statsSegmentPart{parts[0], back} {
		if err := sum.addPart(part); err != nil {
			t.Fatal(err)
		}
	}
	if sum.entries != 14 || len(sum.streams) != 2 {
		t.Fatalf("sum entries=%d streams=%d, want 14 and 2", sum.entries, len(sum.streams))
	}
	matrix := []byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"_stream_id":"a"},"values":[[60,"1"],[120,"2"]]}]}}`)
	parts, err = kind.parse(matrix, map[int64]int{60 * int64(time.Second): 0, 120 * int64(time.Second): 1})
	if err != nil || len(parts) != 2 || parts[1].(indexStatsPart).entries() != 2 {
		t.Fatalf("matrix parse: %v %+v", err, parts)
	}
	if _, err := kind.parse(matrix, map[int64]int{60 * int64(time.Second): 0}); err != errVolumeSegmentBucket {
		t.Fatalf("an unexpected bucket: %v", err)
	}
	if _, err := kind.parse([]byte("upstream failure"), nil); err == nil {
		t.Fatal("a body that is not JSON made a segment")
	}
	if parts, err := kind.parse(nil, nil); err != nil || parts[0].(indexStatsPart).entries() != 0 {
		t.Fatalf("an empty answer: %v", err)
	}
	if _, ok := kind.decode([]byte{1, 2, 3}); ok {
		t.Fatal("an entry of the wrong size read back")
	}
	tight := kind.newSum(indexStatsStreamBytes)
	if err := tight.addPart(back); err != errVolumeSegmentTooLarge {
		t.Fatalf("a sum past its budget: %v", err)
	}
	if n, ok := parseDecimal([]byte("99999999999999999999")); ok {
		t.Fatalf("an overflowing count read as %d", n)
	}
}

// TestIndexStatsSegmentsRoute: index/stats keeps its one whole-window read while that read is fast; a whole-window
// read that took -index-stats-segments-after or more, or timed out, sends the query's later reads to segments (with
// the same answer); a negative setting never does, and 0 always does.
//
// conformance: loki_api_v1_index_stats, quality/index-stats-segments
func TestIndexStatsSegmentsRoute(t *testing.T) {
	now := time.Now()
	var rows []indexStatsRow
	for i := 0; i < 600; i++ {
		rows = append(rows, indexStatsRow{tenant: "0", stream: fmt.Sprintf("s%d", i%9), ns: now.Add(-time.Duration(i) * 30 * time.Second).UnixNano()})
	}
	params := indexStatsWindowParams(`{app="x"}`, now.Add(-4*time.Hour).UnixNano(), now.Add(-time.Hour).UnixNano())
	paths := func(f *indexStatsFakeVL, p *Proxy) (whole, segments int) {
		f.mu.Lock()
		f.windows = nil
		f.calls = 0
		f.mu.Unlock()
		got, code, _ := indexStatsCall(t, p, params)
		if code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
		streams, entries, _ := lokiIndexStatsReference(rows, []string{"0"}, params.Get("start"), params.Get("end"), "", now)
		if got.Streams != streams || got.Entries != entries {
			t.Fatalf("proxy %+v, Loki streams=%d entries=%d", got, streams, entries)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, w := range f.windows {
			if strings.HasSuffix(w, "|whole") {
				whole++
			}
		}
		return whole, f.calls - whole
	}
	for _, c := range []struct {
		name  string
		after time.Duration
		delay time.Duration
		want  [2]string // route of the first and the second request
	}{
		{"fast read keeps the whole window", time.Hour, 0, [2]string{"whole", "whole"}},
		{"slow read moves to segments", 30 * time.Millisecond, 60 * time.Millisecond, [2]string{"whole", "segments"}},
		{"negative never", -1, 60 * time.Millisecond, [2]string{"whole", "whole"}},
		{"zero always", 0, 0, [2]string{"segments", "segments"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &indexStatsFakeVL{wholeDelay: c.delay, markWhole: true}
			fake.set(rows)
			p := newIndexStatsSegProxy(t, fake.server(t).URL, 0, nil)
			p.indexStatsSegmentsAfter = c.after
			for i := range 2 {
				params.Set("end", strconv.FormatInt(now.Add(-time.Hour).UnixNano()+int64(i), 10)) // no answer cache hit
				whole, segments := paths(fake, p)
				route := "whole"
				if segments > 0 {
					route = "segments"
				}
				if route != c.want[i] || (route == "whole" && whole != 1) {
					t.Fatalf("request %d: %d whole-window and %d segment calls, want the %s route", i, whole, segments, c.want[i])
				}
			}
		})
	}
	t.Run("timed-out read moves to segments", func(t *testing.T) {
		fake := &indexStatsFakeVL{markWhole: true}
		fake.set(rows)
		p := newIndexStatsSegProxy(t, fake.server(t).URL, 0, nil)
		p.indexStatsSegmentsAfter = time.Hour
		fake.block = func(r *http.Request) bool { return r.URL.Path == "/select/logsql/query" }
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/index/stats?"+params.Encode(), nil).WithContext(ctx)
		w := httptest.NewRecorder()
		p.handleIndexStats(w, r)
		cancel()
		if w.Code == http.StatusOK {
			t.Fatalf("a timed-out whole-window read answered %d %s", w.Code, w.Body)
		}
		fake.mu.Lock()
		fake.block = nil
		fake.mu.Unlock()
		params.Set("end", strconv.FormatInt(now.Add(-time.Hour).UnixNano()+7, 10))
		if whole, segments := paths(fake, p); whole != 0 || segments == 0 {
			t.Fatalf("after a timed-out whole-window read: %d whole-window and %d segment calls", whole, segments)
		}
	})
}
