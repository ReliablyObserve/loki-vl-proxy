package querycorpus_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of vector aggregations with a `without` clause over a bare `| logfmt` range function. Loki
// groups such a clause by every label of the operand's series but the excluded ones: the stream labels and every key
// the parser extracts (a key named like a stream label as <key>_extracted, a key without a value dropped). Real Loki
// (the engine oracle, test/oracle/loki, with max_query_series at the replay's 500) and real VictoriaLogs (the serve
// oracle, test/oracle/vl) over the same data, through the proxy's real query and query_range handlers, with the query
// plan's lowering on and off, and each range request again on a proxy that answered the window five steps earlier.
//
//   - Data (logfmtWithoutFixture), one line every three seconds over the hour and 20 minutes before it: four streams
//     {app, pod, level} whose lines turn through a key without a value (`a=`), a bare word, an empty quoted value and
//     a plain key, each beside level, path and status (lw); one stream with a key of its own on every line, more
//     distinct lines over the hour than the series limit (lwk).
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (logfmtWithoutAnswersPath; LVP_RUN_ORACLES=1 records them again).

const logfmtWithoutAnswersPath = "testdata/logfmt-without-loki-diff.jsonl.gz"

var logfmtWithoutQueries = []string{
	`sum without (pod) (count_over_time({app="lw"} | logfmt [1m]))`,
	`sum without (pod) (rate({app="lw"} | logfmt [1m]))`,
	`sum without (pod, level) (count_over_time({app="lw"} | logfmt [1m]))`,
	`count without (pod) (bytes_over_time({app="lw"} | logfmt [1m]))`,
	`max without (path) (count_over_time({app="lw"} | logfmt [1m]))`,
	`avg without (pod) (bytes_rate({app="lw"} | logfmt [1m]))`,
	`min without () (count_over_time({app="lw"} | logfmt [1m]))`,
	`sum by (path) (sum without (pod) (count_over_time({app="lw"} | logfmt [1m])))`,
	`sum without (level_extracted, status) (count_over_time({app="lw"} | logfmt [1m]))`,
	// A key per line: the operand's series pass the limit over the hour, the aggregation's do not. Loki counts the
	// limit on the aggregation's series.
	`sum without (id) (count_over_time({app="lwk"} | logfmt [1m]))`,
	`sum without (pod) (count_over_time({app="lwk"} | logfmt [1m]))`,
}

// logfmtWithoutFixture is the differential's data (see above). The hour's step grids start at metricEnd less the hour.
func logfmtWithoutFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	add := func(labels map[string]string, line func(i int) string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, labels)
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*3*time.Second + time.Duration(stream)*300*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: line(i),
				Metadata: map[string]string{"detected_level": labels["level"]}})
		}
	}
	for k, level := range []string{"info", "warn", "info", "error"} {
		pod := "p" + strconv.Itoa(k+1)
		add(map[string]string{"app": "lw", "pod": pod, "level": level, "service_name": "lw"}, func(i int) string {
			return "level=" + level + " " + []string{
				"a= path=/x status=200",
				"deadbeef path=/x status=200",
				`msg="" path=/y status=500`,
				"method=GET path=/z status=200",
			}[(i+k)%4]
		})
	}
	add(map[string]string{"app": "lwk", "pod": "p1", "level": "info", "service_name": "lwk"}, func(i int) string {
		return "id=" + strconv.Itoa(i) + " path=/k"
	})
	return fix
}

// logfmtWithoutRows are the differential's rows: each query over the fixture, its four requests with the lowering
// on, then with it off, then its range requests moved five steps on from a window the proxy answered first.
func logfmtWithoutRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := logfmtWithoutFixture()
	var out []metricQuery
	for _, q := range logfmtWithoutQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, time.Minute)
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
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
	}
	return out
}

// TestLogfmtWithoutMatchesLoki replays the recorded answers through the handlers: every request, with the lowering
// on and off and moved, answers as Loki does (its series by label set and their points, then in Loki's order), an
// error to the last byte of its body.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped
func TestLogfmtWithoutMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := logfmtWithoutRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, logfmtWithoutAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, logfmtWithoutAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 {
		t.Fatal("no answer with values compared")
	}
	answers := readMetricAnswersFrom(t, logfmtWithoutAnswersPath)
	inOrder, sameTimeOrder, parsed := 0, 0, 0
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
				if strings.Contains(run.body, `"path"`) {
					parsed++
				}
			}
		}
	}
	t.Logf("%d answers with values in Loki's order, %d of them in another order of the points of one time only; %d name an extracted key", inOrder+sameTimeOrder, sameTimeOrder, parsed)
	if parsed == 0 {
		t.Fatal("no answer names a key the parser extracts")
	}
}
