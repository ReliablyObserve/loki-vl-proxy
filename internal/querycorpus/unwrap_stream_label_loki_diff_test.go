package querycorpus_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of an unwrap of a stream label (`| unwrap pod`, the label a stream carries, no parser reads
// it) under the roots the proxy evaluates (stddev, stdvar, a ranking), a vector aggregation and bare. A stream label
// is extracted as text ahead of the conversion check, so the check reads it in place and makes no text copy first
// (semantics/unwrap-stored-integer-field-gate); the lowered text equals the one the proxy sends on the other routes
// (FuzzProxyEvaluatedLowering found the one that did not). Real Loki (the engine oracle, test/oracle/loki) and real
// VictoriaLogs (the serve oracle, test/oracle/vl) over the same data, through the proxy's real handlers, with the
// lowering on and off, and each range request again on a proxy that answered the window five steps earlier.
//
//   - Data (unwrapStreamLabelFixture): one line every three seconds over the hour and 20 minutes before it on four
//     streams {app=us, host, pod=<a number>}; one stream {app=usbad, host, pod=<a name>} whose label is no number.
//   - Not here: the bare `sum_over_time({app="us"} | unwrap pod [5m])`: Loki drops the unwrapped label from a
//     series' identity, the proxy keeps `pod` on it, as it does with the lowering off (a difference of main).
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error (the usbad queries, whose conversion fails). The VictoriaLogs requests of the lowering on and off must be
// the same ones: the fix changes the text of a check, not what is read. The answers are recorded
// (unwrapStreamLabelAnswersPath; LVP_RUN_ORACLES=1 records them again).

const unwrapStreamLabelAnswersPath = "testdata/unwrap-stream-label-loki-diff.jsonl.gz"

var unwrapStreamLabelQueries = []string{
	// the input FuzzProxyEvaluatedLowering found, and its neighbours
	`stddev by () (avg without (pod) (rate({app="us"} | unwrap pod[5m])))`,
	`stdvar(sum by (app) (rate({app="us"} | unwrap pod [5m])))`,
	`stddev(sum_over_time({app="us"} | unwrap pod [5m]))`,
	`stddev by () (avg without (pod) (rate({app="us"} | logfmt | unwrap pod[5m])))`,
	`topk(2, sum by (pod) (sum_over_time({app="us"} | unwrap pod [5m])))`,
	`avg without (pod) (rate({app="us"} | unwrap pod [5m]))`,
	`sum by (app) (sum_over_time({app="us"} | unwrap pod [5m]))`,
	`max_over_time({app="us"} | unwrap pod [1m]) by (app)`,
	// a label that is no number: Loki's conversion error, to the byte
	`stddev by () (avg without (pod) (rate({app="usbad"} | unwrap pod[5m])))`,
	`sum_over_time({app="usbad"} | unwrap pod [5m])`,
}

func unwrapStreamLabelFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	add := func(labels map[string]string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, labels)
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*3*time.Second + time.Duration(stream)*300*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: "tick " + strconv.Itoa(i),
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	// Loki drops the unwrapped label from a series' identity, so the streams differ in another label (host): they
	// would otherwise be one series there.
	for i, pod := range []string{"3", "17", "42", "105"} {
		add(map[string]string{"app": "us", "host": "h" + strconv.Itoa(i), "pod": pod, "service_name": "us"})
	}
	// one stream only: Loki names the series that fails first, and with two it picks one at random
	add(map[string]string{"app": "usbad", "host": "h0", "pod": "web-1", "service_name": "usbad"})
	return fix
}

func unwrapStreamLabelRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := unwrapStreamLabelFixture()
	var out []metricQuery
	for _, q := range unwrapStreamLabelQueries {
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

// TestUnwrapStreamLabelMatchesLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off and moved, answers as Loki does, and the lowering asks VictoriaLogs for what the translator does.
//
// conformance: semantics/unwrap-stored-integer-field-gate
func TestUnwrapStreamLabelMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := unwrapStreamLabelRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, unwrapStreamLabelAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, unwrapStreamLabelAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 || errors == 0 {
		t.Fatalf("%d error answers and %d answers with values compared: both kinds are needed", errors, values)
	}
	answers := readMetricAnswersFrom(t, unwrapStreamLabelAnswersPath)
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
				// the lowering on and off send as many requests (the fix moves the text of a check, not a read)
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
			if mq.q == unwrapStreamLabelQueries[0] {
				t.Logf("%s %s: VictoriaLogs requests per request kind: %v", prof.name, mq.q, cost)
			}
		}
	}
	t.Logf("%d VictoriaLogs requests over the runs", calls)
}

// loki200 says Loki answered the request with data (an error answer is not cached, so it has no repeat to count).
func loki200(a metricLokiAnswer) bool { return a.Status == 200 }
