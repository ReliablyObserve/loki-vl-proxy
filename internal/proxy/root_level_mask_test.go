package proxy

import (
	"context"
	"encoding/json"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// rootReadCalls counts the merge's VictoriaLogs reads of a request: the detected_level presence probes and the stats
// reads of the series value.
type rootReadCalls struct {
	mu                sync.Mutex
	presence, buckets int
	seen              []string
}

func (c *rootReadCalls) wrap(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		c.mu.Lock()
		switch {
		case r.URL.Path == "/select/logsql/query" && strings.Contains(q, `"1" as __p_h | stats count() if (`):
			c.presence++
			c.seen = append(c.seen, "presence "+r.Form.Get("start")+" "+r.Form.Get("end"))
			c.mu.Unlock()
			// The emulator does not evaluate the probe's conditional counts: every level field and key is present, so
			// the reads keep the full chain.
			counts := map[string]string{}
			for i := 0; i < levelPresenceMaskLen(); i++ {
				counts["p"+strconv.Itoa(i)] = "1"
			}
			_ = json.NewEncoder(w).Encode(counts)
			return
		case r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(q, dynamicSeriesHashLabel):
			c.buckets++
			c.seen = append(c.seen, "stats "+r.Form.Get("start")+" "+r.Form.Get("end"))
		default:
			c.seen = append(c.seen, r.URL.Path)
		}
		c.mu.Unlock()
		h.ServeHTTP(w, r)
	})
}

// rootPartsTarget is the query_range request of s, with the step in seconds.
func rootPartsTarget(s dynWindowScenario, step string) string {
	return "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)},
		"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {step}}.Encode()
}

// rootScenarioRows are n JSON rows of three routes spread over the read window of s.
func rootScenarioRows(s dynWindowScenario, n int) []vlemu.Row {
	from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
	rows := make([]vlemu.Row, 0, n)
	for i := 0; i < n; i++ {
		rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", map[string]string{"route": []string{"/x", "/y", "/z"}[i%3]}, float64(i%11)))
	}
	return rows
}

// A window read in time parts probes the detected_level fields and keys of its rows once, for the whole window beside
// the series probes, where each part probed its own window before; the answer is the raw evaluator's.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootLevelMaskProbedOnce(t *testing.T) {
	rnd := rand.New(rand.NewSource(41))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(2*time.Hour)
	rows := rootScenarioRows(s, 900)
	target := rootPartsTarget(s, "20")
	wantCode, want, _ := rootRun(t, rows, false, 1_000_000, func(h http.Handler) http.Handler { return h }, target)
	calls := &rootReadCalls{}
	gotCode, got, counts := rootRun(t, rows, true, 1_000_000, calls.wrap, target)
	if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
		t.Fatalf("answer %d, want (merge off) %d: %s", gotCode, wantCode, diff)
	}
	if counts["flipped "+rootServed] == 0 {
		t.Fatalf("the merge did not answer: %v", counts)
	}
	if calls.buckets < 2 || calls.presence != 1 {
		t.Fatalf("%d stats reads with %d presence probes, want parts and one probe:\n%s", calls.buckets, calls.presence, strings.Join(calls.seen, "\n"))
	}
}

// The parts of a window: the long-window rule reads as many as the free slots allow; under it a part per rootPartRows
// rows, at most rootSmallParts, and one read below two parts.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootPartsFor(t *testing.T) {
	for _, tc := range []struct {
		buckets, rows int64
		free, want    int
	}{
		{rootPartsBuckets, 0, 6, 6},
		{rootPartsMinBuckets, rootPartsRows, 8, 8},
		{66, 7_800, 6, rootSmallParts},
		{66, 7_800, 3, 3},
		{20, 2_400, 6, 2},
		{20, 2_399, 6, 1},
		{20, 0, 6, 0},
		{66, 9_000, 1, 1},
	} {
		if got := rootPartsFor(tc.buckets, tc.rows, tc.free); got != tc.want {
			t.Errorf("rootPartsFor(%d, %d, %d) = %d, want %d", tc.buckets, tc.rows, tc.free, got, tc.want)
		}
	}
}

// The window's mask answers a read of the same base inside the window once the probe has answered, and no other read.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestWindowLevelMaskFor(t *testing.T) {
	from, to := time.Unix(1000, 0), time.Unix(2000, 0)
	m := &rootLevelMask{base: "b", from: from, to: to, done: make(chan struct{}), mask: "101"}
	close(m.done)
	ctx := context.WithValue(context.Background(), rootLevelMaskKey{}, m)
	for _, tc := range []struct {
		base       string
		start, end time.Time
		ok         bool
	}{
		{"b", from, to, true},
		{"b", from.Add(time.Second), to.Add(-time.Second), true},
		{"b", from.Add(-time.Nanosecond), to, false},
		{"b", from, to.Add(time.Nanosecond), false},
		{"c", from, to, false},
	} {
		if mask, ok := windowLevelMaskFor(ctx, tc.base, tc.start, tc.end); ok != tc.ok || ok && mask != "101" {
			t.Errorf("%s [%v, %v]: %q %v, want ok %v", tc.base, tc.start, tc.end, mask, ok, tc.ok)
		}
	}
	if _, ok := windowLevelMaskFor(context.Background(), "b", from, to); ok {
		t.Error("a request without the window's probe took a mask")
	}
	failed := &rootLevelMask{base: "b", from: from, to: to, done: make(chan struct{})}
	close(failed.done)
	if _, ok := windowLevelMaskFor(context.WithValue(context.Background(), rootLevelMaskKey{}, failed), "b", from, to); ok {
		t.Error("a failed probe answered a mask")
	}
	waiting := &rootLevelMask{base: "b", from: from, to: to, done: make(chan struct{})}
	cancelled, cancel := context.WithCancel(context.WithValue(context.Background(), rootLevelMaskKey{}, waiting))
	cancel()
	if _, ok := windowLevelMaskFor(cancelled, "b", from, to); ok {
		t.Error("a cancelled request waited for a mask")
	}
}
