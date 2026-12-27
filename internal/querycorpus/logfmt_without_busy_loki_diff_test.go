package querycorpus_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of a `without` aggregation over a bare `| logfmt` range function on windows of more distinct
// lines than the identity route's line ceiling (semantics/logfmt-identity-without-busy-service). Loki groups such a
// clause by the stream labels and every key the parser extracts, so a key of its own on every line makes a series per
// line. Real Loki (the engine oracle, test/oracle/loki) and real VictoriaLogs (the serve oracle, test/oracle/vl) over
// the same data, through the proxy's real query and query_range handlers, with the query plan's lowering on and off,
// and each range request again on a proxy that answered the window five steps earlier.
//
//   - Data (logfmtWithoutBusyFixture), over the hour and 20 minutes before metricEnd:
//   - lb: two pods of one app writing the same logfmt line at the same count, a line every two seconds, each line
//     with a key of its own (more distinct lines than the ceiling); without the pod the two pods' lines name one
//     series, whose values are the sum of both;
//   - lj: two pods writing JSON lines with no `=` (no key Loki's logfmt reader extracts): the stream labels alone;
//   - lm: JSON lines like lj, one line in 400 holding `=` inside a value: Loki's reader names keys from it.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//   - Series limits: 100,000 (Loki's max_query_series and the proxy's), so the answer is the series themselves; the
//     differential's 500 on the rows named so: the sum and the max, where Loki answers its series limit, and the
//     count without the per-line key, whose groups are under it where its operand's series are not; 2,000 on the
//     row named so, between the sum's series and its operand's, where Loki answers the sum.
//   - Each request of a row over a minute's range is asked again under a buffered bound of 768 KiB, which lb's line
//     read passes and its answer does not: the line read is named as it arrives, and the answer stays Loki's.
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (logfmtWithoutBusyAnswersPath; LVP_RUN_ORACLES=1 records them again).

const logfmtWithoutBusyAnswersPath = "testdata/logfmt-without-busy-loki-diff.jsonl.gz"

// logfmtWithoutBusySeriesLimit is the series limit of the rows that answer their series.
const logfmtWithoutBusySeriesLimit = 100000

// logfmtWithoutBusyFoldLimit is above the series of the sum over an hour of lb (a line every two seconds, the two pods'
// lines one series) and below the series of its operand (the two pods apart): Loki holds its limit on the sum's
// series, so the answer is the sum's.
const logfmtWithoutBusyFoldLimit = 2000

// logfmtWithoutBusySmallBuffer is a buffered bound the lb rows' line read passes (about 900 KB over the hour) and
// their answers do not (up to about 680 KB): the line read is named as it arrives (each request again under it).
const logfmtWithoutBusySmallBuffer = 768 << 10

var logfmtWithoutBusyQueries = []struct {
	q     string
	limit int
}{
	{`sum without (pod) (bytes_rate({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`sum without (pod) (count_over_time({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`sum without (pod) (rate({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`max without (pod) (bytes_over_time({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`count without (pod, tx) (count_over_time({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`min without (pod) (rate({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`avg without (pod, tx) (bytes_rate({app="lb"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`sum without (pod) (bytes_over_time({app="lb"} | logfmt [1m]))`, 500},
	{`sum without (pod) (rate({app="lb"} | logfmt [2m]))`, logfmtWithoutBusyFoldLimit},
	{`count without (pod, tx) (bytes_over_time({app="lb"} | logfmt [1m]))`, 500},
	{`max without (pod) (count_over_time({app="lb"} | logfmt [1m]))`, 500},
	{`sum without (pod) (rate({app="lj"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
	{`sum without (pod) (bytes_rate({app="lm"} | logfmt [1m]))`, logfmtWithoutBusySeriesLimit},
}

// logfmtWithoutBusyFixture is the differential's data (see above).
func logfmtWithoutBusyFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	add := func(labels map[string]string, every time.Duration, line func(i int) string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, labels)
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*every + time.Duration(stream)*300*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: line(i),
				Metadata: map[string]string{"detected_level": labels["level"]}})
		}
	}
	for _, pod := range []string{"p1", "p2"} {
		add(map[string]string{"app": "lb", "pod": pod, "level": "info", "service_name": "lb"}, 2*time.Second, func(i int) string {
			return "level=info msg=\"payment processed\" tx=tx_" + strconv.Itoa(i) + " amount=" + strconv.Itoa(i%97) + ".5 path=/pay"
		})
	}
	for _, pod := range []string{"p1", "p2"} {
		add(map[string]string{"app": "lj", "pod": pod, "level": "info", "service_name": "lj"}, 2*time.Second, func(i int) string {
			return `{"id":"` + pod + `-` + strconv.Itoa(i) + `","path":"/j","status":200}`
		})
	}
	add(map[string]string{"app": "lm", "pod": "p1", "level": "warn", "service_name": "lm"}, time.Second, func(i int) string {
		if i%400 == 7 {
			return `{"id":"` + strconv.Itoa(i) + `","url":"/q?a=b c=d","status":200}`
		}
		return `{"id":"` + strconv.Itoa(i) + `","url":"/q","status":200}`
	})
	return fix
}

// logfmtWithoutBusyRows are the differential's rows: each query over the fixture, its four requests with the lowering
// on, then with it off, then its range requests moved five steps on from a window the proxy answered first.
func logfmtWithoutBusyRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := logfmtWithoutBusyFixture()
	var out []metricQuery
	for _, row := range logfmtWithoutBusyQueries {
		p, err := planOfText(row.q)
		if err != nil {
			t.Fatalf("%s: %v", row.q, err)
		}
		reqs := metricRequests(row.q, time.Minute)
		for i := range reqs {
			reqs[i].seriesLimit = row.limit
		}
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
			r.kind += " moved"
			r.prior = movedFrom(t, r.form, 5)
			reqs = append(reqs, r)
		}
		if (strings.Contains(row.q, `{app="lb"}`) || strings.Contains(row.q, `{app="lm"}`)) && strings.Contains(row.q, "[1m]") {
			for _, r := range base {
				r.kind += " small buffer"
				r.bufLimit = logfmtWithoutBusySmallBuffer
				reqs = append(reqs, r)
			}
			// A streamed answer keeps no settled steps: a sum's moved window reads only the buckets its prior's kept
			// buckets do not hold (identity_fold_hours).
			for _, r := range base {
				if r.instant || r.loweringOff {
					continue
				}
				r.kind += " small buffer moved"
				r.bufLimit = logfmtWithoutBusySmallBuffer
				r.prior = movedFrom(t, r.form, 5)
				reqs = append(reqs, r)
			}
		}
		out = append(out, metricQuery{q: row.q, id: queryID("logql", row.q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: row.limit})
	}
	return out
}

// TestLogfmtWithoutBusyMatchesLoki replays the recorded answers through the handlers: every request, with the lowering
// on and off and moved, answers as Loki does (its series by label set and their points, then in Loki's order), an
// error to the last byte of its body.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtWithoutBusyMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := logfmtWithoutBusyRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, logfmtWithoutBusyAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, logfmtWithoutBusyAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 || errors == 0 {
		t.Fatal("want answers with values and error answers compared")
	}
	answers := readMetricAnswersFrom(t, logfmtWithoutBusyAnswersPath)
	inOrder, sameTimeOrder, perLine, smallRuns, movedStreamed, movedKept := 0, 0, 0, 0, 0, 0
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				loki := answers[mq.q].Loki[mr.kind]
				if loki.Status != 200 || run.status != 200 {
					continue
				}
				switch exact, same, diff := compareResultOrder(loki.Body, []byte(run.body), false); {
				case exact:
					inOrder++
				case same:
					sameTimeOrder++
				default:
					t.Errorf("%s %s %s: %s", prof.name, mr.kind, mq.q, diff)
				}
				if strings.Contains(run.body, `"tx":"tx_`) {
					perLine++
				}
				if mr.bufLimit > 0 {
					smallRuns++
				}
				if mr.bufLimit > 0 && mr.prior != nil && run.priorStatus == 200 && strings.HasPrefix(mq.q, "sum without") {
					movedStreamed++
					if run.reuse > 0 {
						movedKept++
					}
				}
			}
		}
	}
	t.Logf("%d answers with values in Loki's order, %d of them in another order of the points of one time only; %d name a key of its own per line; %d under the small buffer", inOrder+sameTimeOrder, sameTimeOrder, perLine, smallRuns)
	if perLine == 0 || smallRuns == 0 {
		t.Fatal("no answer names a key of its own per line, or none was compared under the small buffer")
	}
	t.Logf("%d streamed sums moved after a prior answered 200, %d of them read from the prior's kept buckets", movedStreamed, movedKept)
	if movedStreamed == 0 || movedKept != movedStreamed {
		t.Fatal("a streamed sum's moved window did not read from the buckets its prior kept")
	}
}
