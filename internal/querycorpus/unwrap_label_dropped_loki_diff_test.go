package querycorpus_test

import (
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of a range function over an unwrapped stream label (`| unwrap pod`, the label a stream
// carries, no parser reads it): Loki removes the label from the series of an unwrap, so two streams that differ only in
// it are one series whose samples are merged (semantics/unwrap-stream-label-dropped-from-series). Real Loki (the
// engine oracle, test/oracle/loki) and real VictoriaLogs (the serve oracle, test/oracle/vl) over the same data,
// through the proxy's real handlers, with the lowering on and off, and each range request again on a proxy that
// answered the window five steps earlier, and as an exact repeat.
//
//   - Data (unwrapDroppedFixture): streams {app=us, host, pod=<a number>} that differ in host; a pair
//     {app=uscol, pod=5} and {app=uscol, pod=11} that differ only in the unwrapped label, each silent in other minutes
//     and at its own rate, so a window holds the lines of one stream or both and the avg, max and quantile of the merged
//     series move with it; one stream {app=usbad, pod=<a name>} whose label is no number.
//   - Queries: sum, rate, avg, max, quantile and first over time, and a ranking of the sum.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error (the usbad query, whose conversion fails). The lowering on and off must send as many VictoriaLogs requests, a
// moved window must read no more than a cold one. The answers are recorded (unwrapDroppedAnswersPath;
// LVP_RUN_ORACLES=1 records them again).

const unwrapDroppedAnswersPath = "testdata/unwrap-label-dropped-loki-diff.jsonl.gz"

var unwrapDroppedQueries = []string{
	`sum_over_time({app="us"} | unwrap pod [5m])`,
	`rate({app="us"} | unwrap pod [5m])`,
	`avg_over_time({app="us"} | unwrap pod [5m])`,
	`max_over_time({app="us"} | unwrap pod [5m])`,
	`quantile_over_time(0.9, {app="us"} | unwrap pod [5m])`,
	`first_over_time({app="us"} | unwrap pod [5m])`,
	`sort_desc(sum_over_time({app="us"} | unwrap pod [5m]))`,
	`stddev(sum_over_time({app="us"} | unwrap pod [5m]))`,
	`stdvar(max_over_time({app="us"} | unwrap pod [5m]))`,
	`sum_over_time({app="uscol"} | unwrap pod [5m])`,
	`rate({app="uscol"} | unwrap pod [5m])`,
	`avg_over_time({app="uscol"} | unwrap pod [5m])`,
	`max_over_time({app="uscol"} | unwrap pod [5m])`,
	`quantile_over_time(0.9, {app="uscol"} | unwrap pod [5m])`,
	`sum_over_time({app="usbad"} | unwrap pod [5m])`,
}

func unwrapDroppedFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	// add writes a stream, a line every `every`, silent during the minutes of each period (a window then holds the
	// lines of one stream, the other or both, so the avg, max and quantile of merged streams move with the window).
	add := func(labels map[string]string, every time.Duration, quiet func(minute int) bool) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, labels)
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*every + time.Duration(stream)*300*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			if quiet != nil && quiet(int(at.Sub(from)/time.Minute)) {
				continue
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: "tick " + strconv.Itoa(i),
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	// Loki drops the unwrapped label from a series' identity, so the streams differ in another label (host): they
	// would otherwise be one series there.
	for i, pod := range []string{"3", "17", "42", "105"} {
		add(map[string]string{"app": "us", "host": "h" + strconv.Itoa(i), "pod": pod, "service_name": "us"}, 3*time.Second, nil)
	}
	// one stream only: Loki names the series that fails first, and with two it picks one at random
	// two streams that differ only in the unwrapped label: one series once it is dropped
	// (the first is silent in minutes 10-19 of every 30, the other in minutes 0-4 of every 15, at other rates)
	add(map[string]string{"app": "uscol", "pod": "5", "service_name": "uscol"}, 3*time.Second, func(m int) bool { return m%30 >= 10 && m%30 < 20 })
	add(map[string]string{"app": "uscol", "pod": "11", "service_name": "uscol"}, 7*time.Second, func(m int) bool { return m%15 < 5 })
	add(map[string]string{"app": "usbad", "host": "h0", "pod": "web-1", "service_name": "usbad"}, 3*time.Second, nil)
	return fix
}

func unwrapDroppedRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := unwrapDroppedFixture()
	var out []metricQuery
	for _, q := range unwrapDroppedQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		base := reqs[:len(reqs):len(reqs)]
		for _, r := range base {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		for _, r := range base {
			if r.instant {
				continue
			}
			again := r
			again.kind += " repeat"
			again.prior = movedFrom(t, r.form, 0)
			reqs = append(reqs, again)
			r.kind += " moved"
			r.prior = movedFrom(t, r.form, 5)
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
	}
	return out
}

// TestUnwrapDroppedMatchesLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off and moved, answers as Loki does, and the lowering asks VictoriaLogs for what the translator does.
//
// conformance: semantics/unwrap-stream-label-dropped-from-series
func TestUnwrapDroppedMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := unwrapDroppedRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, unwrapDroppedAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, unwrapDroppedAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 || errors == 0 {
		t.Fatalf("%d error answers and %d answers with values compared: both kinds are needed", errors, values)
	}
	answers := readMetricAnswersFrom(t, unwrapDroppedAnswersPath)
	calls := 0
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			sent := map[string]int{}
			cost := map[string]int{}
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				// the lowering on and off send as many requests (the same text, the same reads)
				kind := mr.kind
				if mr.loweringOff {
					kind = kind[:len(kind)-len(" lowering off")]
					if sent[kind] != len(run.sent) {
						t.Errorf("%s %s %s: the lowering on sent %d VictoriaLogs requests, off %d", prof.name, kind, mq.q, sent[kind], len(run.sent))
					}
				} else {
					sent[kind] = len(run.sent)
				}
				calls += len(run.sent)
				// a moved sliding window (step < range, the settled steps) reads only the delta; the tumbling windows (step =
				// range, step > range) are held to the same by TestTumblingRankedRootsReadOnlyTheDelta: the recorded VictoriaLogs
				// answers here are in the canonical form of the file (the data before the status), which the stats extent cache
				// does not take apart, so these replays read a tumbling window whole. No requestd one step, and the reads of the earlier window are not asked again
				if mr.kind == "step<range moved" && !mr.loweringOff && mr.prior != nil && loki200(answers[mq.q].Loki[mr.kind]) {
					priorEnd, err := time.Parse(time.RFC3339Nano, mr.prior.Get("end"))
					if err != nil {
						t.Fatalf("prior end %q: %v", mr.prior.Get("end"), err)
					}
					step, _ := time.ParseDuration(mr.form.Get("step") + "s")
					floor := priorEnd.Add(-5*time.Minute - 2*step)
					for _, sentURL := range run.sent {
						u, err := url.Parse(sentURL)
						if err != nil {
							t.Fatalf("sent %q: %v", sentURL, err)
						}
						if v := u.Query().Get("start"); v != "" {
							at, ok := parseSentTime(v)
							if !ok || at.Before(floor) {
								t.Errorf("%s %s %s: a moved window asked VictoriaLogs from %s (%q), before %s: it reads more than the delta", prof.name, mr.kind, mq.q, at.UTC().Format(time.RFC3339), v, floor.UTC().Format(time.RFC3339))
							}
						}
					}
				}
				if !mr.loweringOff && loki200(answers[mq.q].Loki[mr.kind]) {
					cost[mr.kind] = len(run.sent)
				}
			}
			// a moved window reads no more than the cold one (an exact repeat is logged: the proxy-evaluated roots
			// ask VictoriaLogs again for it with the lowering on and off alike, equal runs above)
			for kind, n := range cost {
				if base, ok := strings.CutSuffix(kind, " moved"); ok && n > cost[base] {
					t.Errorf("%s %s %s: a moved window sent %d VictoriaLogs requests, the cold one %d", prof.name, base, mq.q, n, cost[base])
				}
			}
			if true {
				t.Logf("%s %s: VictoriaLogs requests per request kind: %v", prof.name, mq.q, cost)
			}
		}
	}
	t.Logf("%d VictoriaLogs requests over the runs", calls)
}

// parseSentTime reads the start of a VictoriaLogs request: RFC 3339, or unix seconds or nanoseconds.
func parseSentTime(v string) (time.Time, bool) {
	if at, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return at, true
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	if n > 1e12 {
		return time.Unix(0, n), true
	}
	return time.Unix(n, 0), true
}
