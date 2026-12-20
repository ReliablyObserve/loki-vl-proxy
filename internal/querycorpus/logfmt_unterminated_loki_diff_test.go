package querycorpus_test

import (
	"os"
	"slices"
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
//   - ten streams of one line every ten seconds, each line a quote that never closes (ks): the ten rates of 0.1 add
//     to 1 in Loki.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (logfmtUnterminatedAnswersPath; LVP_RUN_ORACLES=1 records them again).

const logfmtUnterminatedAnswersPath = "testdata/logfmt-unterminated-loki-diff.jsonl.gz"

var logfmtUnterminatedQueries = []string{
	`sum without (pod, app, level, service_name, detected_level) (rate({app="ks"} | logfmt [1m]))`,
	`sum by (path) (bytes_rate({app="ks"} | logfmt [1m]))`,
	`sum by (path) (rate({app="ks"} | logfmt [30s]))`,
	`sum(sum by (path) (rate({app="ks"} | logfmt [1m])))`,
	`sum by (path) (rate({app="ks"} | logfmt [1m])) + sum by (path) (rate({app="ks"} | logfmt [1m]))`,
	// Ten streams whose lines all lose their keys after the quote, each at 0.1 a second: Loki adds the ten streams'
	// counts and divides the sum by the range once (one a second), where the sum of the ten quotients is
	// 0.9999999999999999.
	`sum by (path) (rate({app="ks"} | logfmt [1m]))`,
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
	for k := 0; k < 10; k++ {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, map[string]string{"app": "ks", "pod": "q" + strconv.Itoa(k), "level": "info", "service_name": "ks"})
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*10*time.Second + time.Duration(stream)*300*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: `level=info msg="unterminated path=/k status=200`,
				Metadata: map[string]string{"detected_level": "info"}})
		}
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
		// The second operand of a binary row reads the steps the first stored beside the request only when that store
		// has finished: each request runs both ways, finished (stores on the request path) and not (stores held), and
		// a range request also cold with the extent cache on, where the first operand has steps to store.
		for i := range reqs {
			reqs[i].storesOnRequestPath = true
			reqs[i].alsoStoreOrders = true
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
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
	}
	return out
}

// inStoreOrder is queries with every request run the n-th way of storeOrder.
func inStoreOrder(queries []metricQuery, n int) []metricQuery {
	out := slices.Clone(queries)
	for i := range out {
		out[i].reqs = slices.Clone(out[i].reqs)
		for j := range out[i].reqs {
			out[i].reqs[j] = storeOrder(out[i].reqs[j], n)
		}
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
	inOrder, sameTimeOrder, unterminated := 0, 0, 0
	for n := range storeOrders {
		queries := inStoreOrder(queries, n)
		errors, values := checkErrorDifferential(t, logfmtUnterminatedAnswersPath, queries, nil)
		t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
		if values == 0 {
			t.Fatal("no answer with values compared")
		}
		answers := readMetricAnswersFrom(t, logfmtUnterminatedAnswersPath)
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
					if strings.Contains(mq.q, `app="lu"`) && strings.Contains(run.body, `"path"`) {
						unterminated++
					}
				}
			}
		}
	}
	t.Logf("%d answers with values in Loki's order, %d of them in another order of the points of one time only; %d over the lines whose quote never closes name path", inOrder+sameTimeOrder, sameTimeOrder, unterminated)
	if unterminated == 0 {
		t.Fatal("no answer over the unterminated lines names a path")
	}
}
