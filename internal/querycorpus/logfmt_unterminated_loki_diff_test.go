package querycorpus_test

import (
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of a `sum by` over a bare `| logfmt` range function, over lines whose quoted value never
// closes. Loki's reader ends such a line's pairs at the quote, so the keys after it are no labels of its series;
// VictoriaLogs' unpack_logfmt reads on, so the handlers' stats read counted the line under the keys after the quote.
// Real Loki (the engine oracle, test/oracle/loki with max_query_series at the replay's 500) and real VictoriaLogs (the
// serve oracle, test/oracle/vl) over the same data, through the proxy's real query and query_range handlers, with the
// query plan's lowering on and off, and each range request again on a proxy that answered the window five steps
// earlier.
//
//   - Data (logfmtUnterminatedFixture), one line every three seconds over the hour and 20 minutes before it: four
//     streams {app, pod, level} of lines that turn through a plain line, a line whose quote never closes before path,
//     one whose quote ends in an escaped quote, and a line that closes its quote (lu); one stream of plain lines
//     alone (lc), the window the screen finds clean.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (logfmtUnterminatedAnswersPath; LVP_RUN_ORACLES=1 records them again).

// logfmtUnterminatedSumOfFloats are the queries whose sum adds floating-point rates of series that differ (bytes_rate
// over streams whose lines differ in length). Loki adds them in an order of its own (the same on every run, not the
// labels' order the proxy's fold adds in), and the last digit depends on the order: a held difference of one unit in
// the last place, compared as such (floatOrderMatches) and counted, never as a match to the digit.
var logfmtUnterminatedSumOfFloats = map[string]bool{
	`sum by (path, status) (bytes_rate({app="lu"} | logfmt [1m]))`: true,
}

// floatOrderMatches reports whether two answers are the same series with the same times and values to within a unit
// or two in the last place of each value.
func floatOrderMatches(lokiBody, proxyBody []byte) bool {
	want, err1 := decodeOrderedResult(lokiBody)
	got, err2 := decodeOrderedResult(proxyBody)
	if err1 != nil || err2 != nil || got.resultType != want.resultType || len(got.series) != len(want.series) {
		return false
	}
	for i, w := range want.series {
		g := got.series[i]
		if g.labels != w.labels || len(g.points) != len(w.points) {
			return false
		}
		for j, wp := range w.points {
			gp := g.points[j]
			x, err1 := strconv.ParseFloat(wp[1], 64)
			y, err2 := strconv.ParseFloat(gp[1], 64)
			if wp[0] != gp[0] || err1 != nil || err2 != nil || math.Abs(x-y) > 4*math.Abs(math.Nextafter(x, math.Inf(1))-x) {
				return false
			}
		}
	}
	return true
}

const logfmtUnterminatedAnswersPath = "testdata/logfmt-unterminated-loki-diff.jsonl.gz"

var logfmtUnterminatedQueries = []string{
	`bytes_rate({app="lu"} | logfmt [1m])`,
	`sum by (level, path) (count_over_time({app="lu"} | logfmt [1m]))`,
	`sum by (path) (rate({app="lu"} | logfmt [1m]))`,
	`sum by (level, path) (bytes_over_time({app="lu"} | logfmt [1m]))`,
	`sum by (path, status) (bytes_rate({app="lu"} | logfmt [1m]))`,
	`sum by (path, status) (count_over_time({app="lu"} | logfmt [1m]))`,
	`sum by (status) (count_over_time({app=~"lu|lc"} | logfmt [1m]))`,
	`max(sum by (level, path) (count_over_time({app="lu"} | logfmt [1m])))`,
	`sum by (level, path) (count_over_time({app="lc"} | logfmt [1m]))`,
	`sum by (path) (rate({app="lc"} | logfmt [1m]))`,
}

// logfmtUnterminatedFixture is the differential's data (see above). The hour's step grids start at metricEnd less the hour.
func logfmtUnterminatedFixture() metricFixture {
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
		add(map[string]string{"app": "lu", "pod": pod, "level": level, "service_name": "lu"}, func(i int) string {
			return []string{
				"level=" + level + " path=/x status=200",
				"level=" + level + ` msg="unterminated path=/b status=500`,
				"level=" + level + ` x="a\"b path=/h status=200`,
				"level=" + level + ` msg="closed" path=/z status=500`,
			}[(i+k)%4]
		})
	}
	add(map[string]string{"app": "lc", "pod": "p1", "level": "info", "service_name": "lc"}, func(i int) string {
		return "level=info path=" + []string{"/a", "/b", "/c"}[i%3] + ` msg="quoted value" status=200`
	})
	return fix
}

// logfmtUnterminatedRows are the differential's rows: each query over the fixture, its four requests with the lowering
// on, then with it off, then its range requests moved five steps on from a window the proxy answered first.
func logfmtUnterminatedRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := logfmtUnterminatedFixture()
	var out []metricQuery
	for _, q := range logfmtUnterminatedQueries {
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

// TestLogfmtUnterminatedMatchesLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off and moved, answers as Loki does (its series by label set and their points, then in Loki's
// order), an error to the last byte of its body.
//
// conformance: semantics/logfmt-unterminated-quote-ends-line
func TestLogfmtUnterminatedMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := logfmtUnterminatedRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, logfmtUnterminatedAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, logfmtUnterminatedAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 {
		t.Fatal("no answer with values compared")
	}
	answers := readMetricAnswersFrom(t, logfmtUnterminatedAnswersPath)
	inOrder, sameTimeOrder, unterminated, lastDigit := 0, 0, 0, 0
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
				case !same && logfmtUnterminatedSumOfFloats[mq.q] && floatOrderMatches(loki.Body, []byte(run.body)):
					lastDigit++
				case exact:
					inOrder++
				case same:
					sameTimeOrder++
				default:
					t.Errorf("%s %s %s: %s", prof.name, mr.kind, mq.q, diff)
				}
				if strings.Contains(mq.q, `app="lu"`) && strings.Contains(run.body, `"path"`) {
					unterminated++
				}
			}
		}
	}
	t.Logf("%d answers with values in Loki's order, %d of them in another order of the points of one time only; %d more differ in the last digit of a sum of floating-point rates (held); %d over the lines whose quote never closes name path", inOrder+sameTimeOrder, sameTimeOrder, lastDigit, unterminated)
	if unterminated == 0 {
		t.Fatal("no answer over the unterminated lines names a path")
	}
}
