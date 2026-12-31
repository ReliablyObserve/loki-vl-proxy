package querycorpus_test

import (
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The Loki differential of a vector aggregation over a `without` aggregation of a bare `| logfmt` range function on
// windows of more distinct lines than the identity route's line ceiling (semantics/logfmt-identity-without-busy-nested-range). Loki
// folds every level in turn: the inner `without` groups the series by the stream labels and every key the parser
// extracts less the excluded ones, and the outer level groups those series again with its own clause and operator. Real
// Loki (the engine oracle, test/oracle/loki) and real VictoriaLogs (the serve oracle, test/oracle/vl) over the same
// data, through the proxy's real query and query_range handlers, with the query plan's lowering on and off, and each
// range request again on a proxy that answered the window five steps earlier.
//
//   - Data (nestedBusyWithoutFixture), over the hour and 20 minutes before metricEnd: three pods of one app (gs)
//     writing the same logfmt line at the same count, a line every two seconds, each line with a key of its own (tx,
//     more distinct lines than the ceiling) beside path, amount and user keys that repeat; every 61st line is an odd
//     spelling instead (a repeated key, a value holding `=`, a tab, a quoted key, a key named like the proxy's own
//     fields, a dotted key, an empty value), which leaves some series with no path.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range).
//   - Series limits: 100,000 (Loki's max_query_series and the proxy's), so the answer is the series themselves; 500 on
//     the rows named so, between the outer level's series and the inner level's, so the answer shows which level Loki
//     holds its limit on.
//   - Each range request is asked again under a buffered bound of 768 KiB, which the leaf's line read passes.
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (nestedBusyWithoutAnswersPath; LVP_RUN_ORACLES=1 records them again).

const nestedBusyWithoutAnswersPath = "testdata/nested-busy-without-loki-diff.jsonl.gz"

// nestedBusyWithoutSeriesLimit is the series limit of most rows, above every answer's series.
const nestedBusyWithoutSeriesLimit = 100000

// nestedBusyWithoutSmallBuffer is a buffered bound the leaf's line read passes (each range request again under it).
const nestedBusyWithoutSmallBuffer = 768 << 10

var nestedBusyWithoutQueries = []struct {
	q     string
	limit int
}{
	{`max by (path) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`min by (path) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`avg by (path) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`count by (path) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`sum by (path) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`max without (user) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`max by (path) (max without (pod, tx) (rate({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`max(sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`sum by (path, user) (count without (pod, tx) (bytes_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`max by (path) (sum without (pod) (count_over_time({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	// A rate under a sum is asked as its count and divided once: the levels above fold the rates.
	{`max by (path) (sum without (pod, tx) (rate({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	{`count by (path) (sum without (pod, tx) (bytes_rate({app="gs"} | logfmt [1m])))`, nestedBusyWithoutSeriesLimit},
	// The inner level has more series than the limit, the outer level fewer.
	{`max by (path) (sum without (pod) (bytes_over_time({app="gs"} | logfmt [1m])))`, 500},
	{`sum by (path) (sum without (pod, tx) (rate({app="gs"} | logfmt [1m])))`, 500},
	// The answer's own series pass the limit: Loki's series limit error.
	{`sum by (path, user) (sum without (pod, tx) (count_over_time({app="gs"} | logfmt [1m])))`, 10},
}

// nestedBusyWithoutOddLines are the odd spellings every 61st line of the fixture takes in turn.
var nestedBusyWithoutOddLines = []string{
	`level=info msg=ok path=/a path=/b tx=tx_%d`,
	`level=info msg=ok path=/a=b tx=tx_%d`,
	"level=info msg=ok\tpath=/a tx=tx_%d",
	`level=info "msg"=ok path=/a tx=tx_%d`,
	`level=info msg=ok __lvp_p_path=/a tx=tx_%d`,
	`level=info msg=ok tx.id=tx_%d path=/a`,
	`level=info msg=ok path= tx=tx_%d`,
}

// nestedBusyWithoutFixture is the differential's data (see above).
func nestedBusyWithoutFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	for k, pod := range []string{"p1", "p2", "p3"} {
		labels := map[string]string{"app": "gs", "pod": pod, "level": "info", "service_name": "gs"}
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, labels)
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*2*time.Second + time.Duration(k+1)*300*time.Millisecond + 7*time.Microsecond)
			if at.After(metricEnd) {
				break
			}
			n := strconv.Itoa(i)
			line := "level=info msg=\"payment processed\" tx=tx_" + n + " amount=" + strconv.Itoa(i%97) + ".5 path=/p" +
				strconv.Itoa(i%3) + " user=u" + strconv.Itoa(i%5)
			if i%61 == 30 {
				line = strings.Replace(nestedBusyWithoutOddLines[(i/61)%len(nestedBusyWithoutOddLines)], "%d", n, 1)
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: line,
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	// A line twenty seconds before the end writes a key in two spellings Loki names alike (the dirty-row screen's
	// hazard): it lies only in the steps a moved window misses, so the missing range evaluated apart meets it alone. Its
	// path is its own, so the other paths' averages keep the operands they had.
	fix.Entries = append(fix.Entries, metricEntry{Stream: 1, TS: metricEnd.Add(-20*time.Second + 11*time.Microsecond).UnixNano(),
		Line: `level=info msg=ok path=/hz path.x=1 path_x=2 user=u1 tx=tx_gap`, Metadata: map[string]string{"detected_level": "info"}})
	return fix
}

// offGrid is form with its bounds moved by d, off the step's grid (Loki's defaults do not align them).
func offGrid(form url.Values, d time.Duration) url.Values {
	out := url.Values{}
	for k, v := range form {
		out[k] = append([]string(nil), v...)
	}
	for _, k := range []string{"start", "end"} {
		if at, err := time.Parse(time.RFC3339Nano, form.Get(k)); err == nil {
			out.Set(k, at.Add(d).Format(time.RFC3339Nano))
		}
	}
	return out
}

// nestedBusyWithoutRows are the differential's rows: each query over the fixture, its four requests with the lowering
// on, then with it off, then its range requests moved five steps on from a window the proxy answered first.
func nestedBusyWithoutRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := nestedBusyWithoutFixture()
	var out []metricQuery
	for _, row := range nestedBusyWithoutQueries {
		q := row.q
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, time.Minute)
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
			moved := r
			moved.kind += " moved"
			moved.prior = movedFrom(t, r.form, 5)
			// The same moved window with the bounds off the step's grid, as a client sends them.
			off := r
			off.kind += " moved off grid"
			off.form = offGrid(r.form, -7*time.Second)
			// Bounds off the grid are moved to it by the proxy (-align-queries-with-step, the deployed default and on in
			// both Loki profiles of the A/B stack), as Loki evaluates them.
			off.align = true
			off.prior = movedFrom(t, off.form, 5)
			// The same window asked again: the settled steps and the answer cache answer it, no read of VictoriaLogs.
			again := r
			again.kind += " repeat"
			again.prior = r.form
			// A dashboard near the present whose window moved back by five steps (the A/B stack's warm runs): the
			// steps miss the old edge before the prior's start and the last steps, which are not settled yet.
			// The clock stands a minute after the prior's end.
			step := r.route.Step
			back := r
			back.kind += " moved back near now"
			back.prior = movedFrom(t, r.form, -5)
			back.clockAfter = 5*step + time.Minute
			// The same nine minutes later: the window's last minutes hold no line (the stack's seed ends before the
			// present), so the unsettled tail's missing range is answered with fewer lines or none.
			past := r
			past.kind += " moved back past the data"
			past.form = offGrid(r.form, 9*time.Minute)
			past.route.End = r.route.End.Add(9 * time.Minute)
			past.prior = movedFrom(t, past.form, -5)
			past.clockAfter = 9*time.Minute + 5*step + time.Minute
			// The A/B stack's warm runs: a fresh proxy answers the panel four times, its window moved back one step
			// each time, near the present; the first lists the tenant's stream label names.
			chain := r
			chain.kind += " moved back three times"
			chain.earlier = []url.Values{movedFrom(t, r.form, -3), movedFrom(t, r.form, -2)}
			chain.prior = movedFrom(t, r.form, -1)
			chain.clockAfter = 3*step + time.Minute
			// The same four answers a day later: every step is settled, so each moved window misses only the old edge.
			aged := chain
			aged.kind = r.kind + " moved back three times, settled"
			aged.clockAfter = 0
			// A settled window moved back by half an hour: the missing range at the old edge is a busy window of its own,
			// past the line ceiling, and on the rows under a series limit of 500 it holds more inner series than the limit
			// (as a minute's move of the A/B stack's busy service does). The steps' read folds it with the route's
			// evaluators, as the whole window, so it merges with the kept steps.
			wide := r
			wide.kind += " moved back past the ceiling, settled"
			wideSteps := int((30*time.Minute + step - 1) / step)
			wide.earlier = []url.Values{movedFrom(t, r.form, -2*wideSteps)}
			wide.prior = movedFrom(t, r.form, -wideSteps)
			reqs = append(reqs, moved, off, again, back, past, chain, aged, wide)
		}
		for _, r := range base {
			if r.instant {
				continue
			}
			r.kind += " small buffer"
			r.bufLimit = nestedBusyWithoutSmallBuffer
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true,
			maxSeries: row.limit})
	}
	return out
}

// TestNestedBusyWithoutMatchesLoki replays the recorded answers through the handlers: every request, with the lowering
// on and off and moved, answers as Loki does (its series by label set and their points, then in Loki's order), an
// error to the last byte of its body.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestNestedBusyWithoutMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := nestedBusyWithoutRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, nestedBusyWithoutAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, nestedBusyWithoutAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 || errors == 0 {
		t.Fatal("no answer with values compared, or no error answer (the row past the series limit)")
	}
	answers := readMetricAnswersFrom(t, nestedBusyWithoutAnswersPath)
	inOrder, sameTimeOrder, byPath, small, reused, repeats := 0, 0, 0, 0, 0, 0
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				loki := answers[mq.q].Loki[mr.kind]
				if run.status != 200 && mr.prior != nil && run.stepsReused > 0 {
					// A window past the series limit answers the limit's error, which keeps no steps: none is reused.
					t.Errorf("%s %s %s: a %d answer reused kept steps", prof.name, mr.kind, mq.q, run.status)
				}
				if loki.Status != 200 || run.status != 200 {
					continue
				}
				// A nested fold whose steps merge across the route's evaluators (lower.NestedWithoutStepsExact) answers a
				// moved window from its kept steps and the missing range evaluated apart, and a repeat without a read.
				if lower.NestedWithoutStepsExact(mq.plan) && !mr.loweringOff && mr.bufLimit == 0 {
					switch {
					case strings.HasSuffix(mr.kind, " repeat") && len(run.sent) > 0:
						t.Errorf("%s %s %s: the repeated window read VictoriaLogs again (%d requests)", prof.name, mr.kind, mq.q, len(run.sent))
					case strings.HasSuffix(mr.kind, " repeat"):
						repeats++
					case strings.Contains(mr.kind, " moved") && run.stepsReused == 0:
						t.Errorf("%s %s %s: the moved window did not reuse the kept steps", prof.name, mr.kind, mq.q)
					case strings.Contains(mr.kind, " moved"):
						reused++
					}
				}
				switch exact, same, diff := compareResultOrder(loki.Body, []byte(run.body), false); {
				case exact:
					inOrder++
				case same:
					sameTimeOrder++
				default:
					t.Errorf("%s %s %s: %s", prof.name, mr.kind, mq.q, diff)
				}
				if strings.Contains(run.body, `"path":"/p1"`) {
					byPath++
				}
				if mr.bufLimit > 0 {
					small++
				}
			}
		}
	}
	t.Logf("%d answers with values in Loki's order, %d of them in another order of the points of one time only; %d name a path; %d under the small buffer", inOrder+sameTimeOrder, sameTimeOrder, byPath, small)
	if byPath == 0 || small == 0 {
		t.Fatal("no answer names the path the outer level groups by, or none was compared under the small buffer")
	}
	t.Logf("%d moved windows answered from their kept steps, %d repeats with no read", reused, repeats)
	if reused == 0 || repeats == 0 {
		t.Fatal("no moved window reused its kept steps, or no repeat was answered without a read")
	}
}
