package querycorpus_test

import (
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// The Loki differential of a log range function over one logfmt parser with its flags (--strict, --keep-empty) past
// the line read's bound, and of the series limit Loki counts over the steps it evaluates. Real Loki (the engine
// oracle, test/oracle/loki, with max_query_series at the replay's 500, and its errors as its HTTP error writer puts
// them on the wire) and real VictoriaLogs (the serve oracle, test/oracle/vl, v1.56.0 and v1.49.0) over the same data,
// through the proxy's real query and query_range handlers, with the query plan's lowering on and off.
//
//   - Data (logfmtFlagsFixture), one line every three seconds over the hour and 20 minutes before it, each stream more
//     distinct lines than the series limit: a key of its own on every line (lfk); the same with one line --strict
//     rejects in the step at which a 60 s grid's series pass the limit (lfs8: Loki fails with the pipeline error
//     there, a 12 s grid passes the limit first, a 180 s grid never reads the line); the same with two rejected lines
//     in two steps (lfs2: Loki names the earlier step's); text without pairs, a distinct line each (lfp: one series
//     bare or --strict, a series per line with --keep-empty).
//     A stream of fewer distinct lines than the limit (lfm: twelve lines in turn, `e=` without a value, and one line
//     --strict rejects) is answered by the line read, whose buckets a moved window reads again from the caches.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range and step > range:
//     the 180 s grid's [1m] windows read 420 of the 1,220 lines the hour's windows hold, under the limit), each with
//     the lowering on and off, and each range request again on a proxy that answered the window five steps earlier
//     first (a moved window, read with the extent cache on as deployed). The data starts 20 minutes before the hour,
//     so the earlier window reads lines too.
//   - The flagged leaf also runs under aggregations, rankings and label_replace (logfmtFlagsQueries' second part).
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (logfmtFlagsAnswersPath; LVP_RUN_ORACLES=1 records them again).

const logfmtFlagsAnswersPath = "testdata/logfmt-identity-flags-loki-diff.jsonl.gz"

var logfmtFlagsQueries = []string{
	`count_over_time({app="lfk"} | logfmt [1m])`,
	`count_over_time({app="lfk"} | logfmt --keep-empty [1m])`,
	`count_over_time({app="lfk"} | logfmt --strict [1m])`,
	`count_over_time({app="lfs8"} | logfmt [1m])`,
	`count_over_time({app="lfs8"} | logfmt --strict [1m])`,
	`rate({app="lfs2"} | logfmt --strict --keep-empty [1m])`,
	`count_over_time({app="lfp"} | logfmt --keep-empty [1m])`,
	`count_over_time({app="lfp"} | logfmt --strict [1m])`,
	`bytes_over_time({app="lfp"} | logfmt --strict [1m])`,
	`count_over_time({app="lfm"} | logfmt [1m])`,
	`count_over_time({app="lfm"} | logfmt --keep-empty [1m])`,
	`count_over_time({app="lfm"} | logfmt --strict [1m])`,
	`count_over_time({app="lfm"} | logfmt --strict --keep-empty [1m])`,
	// Under aggregations, rankings and label_replace: Loki fails or keeps the flagged stage's labels through them,
	// but under a sum without labels, whose parser hints skip the parser.
	`sum by (app) (count_over_time({app="lfs8"} | logfmt --strict [1m]))`,
	`sum(count_over_time({app="lfs8"} | logfmt --strict [1m]))`,
	`count by (app) (rate({app="lfs2"} | logfmt --strict --keep-empty [1m]))`,
	`sort(count_over_time({app="lfm"} | logfmt --strict [1m]))`,
	`topk(20, count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`, // k over the series: no pick among ties (Loki's is random)
	`sum by (e) (count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`,
	`sum without (app) (count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`,
	`label_replace(count_over_time({app="lfm"} | logfmt --strict [1m]), "dst", "$1", "n", "(.*)")`,
	`label_replace(count_over_time({app="lfm"} | logfmt --keep-empty [1m]), "dst", "$1", "n", "(.*)")`,
	`sort_desc(bytes_over_time({app="lfp"} | logfmt --keep-empty [1m]))`,
	`max by (app) (count_over_time({app="lfp"} | logfmt --strict [1m]))`,
}

// logfmtFlagsFixture is the differential's data (see above). The hour's step grids start at metricEnd less the hour.
func logfmtFlagsFixture() metricFixture {
	start := metricEnd.Add(-metricWindow)
	from := start.Add(-20 * time.Minute)
	var fix metricFixture
	add := func(app string, line func(i int, at time.Time) string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, map[string]string{"app": app, "service_name": app})
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*3*time.Second + 1500*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: line(i, at),
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	key := func(i int, _ time.Time) string { return "id=" + strconv.Itoa(i) + " x=1" }
	rejectAt := func(marks ...time.Duration) func(int, time.Time) string {
		return func(i int, at time.Time) string {
			for _, m := range marks {
				if d := at.Sub(start.Add(m)); d >= 0 && d < 3*time.Second {
					return "id=" + strconv.Itoa(i) + ` x="unterminated`
				}
			}
			return key(i, at)
		}
	}
	add("lfk", key)
	// The 60 s grid's union of 20 series a step passes 500 at its 26th step, (start+24m, start+25m].
	add("lfs8", rejectAt(24*time.Minute+30*time.Second))
	add("lfs2", rejectAt(17*time.Minute+10*time.Second, 6*time.Minute+40*time.Second))
	add("lfp", func(i int, _ time.Time) string { return "connection " + strconv.Itoa(i*7919%100003) + " closed" })
	add("lfm", func(i int, at time.Time) string {
		if d := at.Sub(start.Add(40 * time.Minute)); d >= 0 && d < 3*time.Second {
			return `n=1 q="unterminated`
		}
		return "n=" + strconv.Itoa(i%12) + " e="
	})
	return fix
}

// logfmtFlagsRows are the differential's rows: each query over the fixture, its four requests with the lowering on,
// then with it off, then its range requests moved five steps on from a window the proxy answered first.
func logfmtFlagsRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := logfmtFlagsFixture()
	var out []metricQuery
	for _, q := range logfmtFlagsQueries {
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

// logfmtFlagsKnown are the runs semantics/logfmt-keep-empty-empty-label-output-merge holds open: under `sum without`
// and label_replace Loki writes the `e=""` group and the group without e, which then share a label set, as one
// series holding both groups' points.
var logfmtFlagsKnown = func() map[string]map[string]string {
	const id = "semantics/logfmt-keep-empty-empty-label-output-merge"
	known := map[string]map[string]string{}
	for q, kinds := range map[string][]string{
		`sum without (app) (count_over_time({app="lfm"} | logfmt --keep-empty [1m]))`:                      {"step=range", "step<range"},
		`label_replace(count_over_time({app="lfm"} | logfmt --keep-empty [1m]), "dst", "$1", "n", "(.*)")`: {"instant", "step=range", "step<range", "step>range"},
	} {
		known[q] = map[string]string{}
		for _, kind := range kinds {
			for _, variant := range []string{"", " lowering off", " moved"} {
				if kind == "instant" && variant == " moved" {
					continue
				}
				known[q][kind+variant] = id
			}
		}
	}
	return known
}()

// movedFrom is form's range request five (n) steps earlier: the window a dashboard showed before it moved to form's.
func movedFrom(t *testing.T, form url.Values, n int) url.Values {
	t.Helper()
	step, err := time.ParseDuration(form.Get("step") + "s")
	if err != nil {
		t.Fatalf("step %q: %v", form.Get("step"), err)
	}
	out := url.Values{}
	for k, v := range form {
		out[k] = append([]string(nil), v...)
	}
	for _, k := range []string{"start", "end"} {
		at, err := time.Parse(time.RFC3339Nano, form.Get(k))
		if err != nil {
			t.Fatalf("%s %q: %v", k, form.Get(k), err)
		}
		out.Set(k, at.Add(-time.Duration(n)*step).Format(time.RFC3339Nano))
	}
	return out
}

// TestLogfmtIdentityFlagsMatchLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off, answers as Loki does, an error to the last byte of its body.
//
// conformance: semantics/logfmt-flags-bare-metric-past-line-bound, semantics/logfmt-flags-bare-metric-identity, semantics/logfmt-strict-parser-error-not-raised, semantics/logfmt-keep-empty-empty-label-output-merge
func TestLogfmtIdentityFlagsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := logfmtFlagsRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, logfmtFlagsAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, logfmtFlagsAnswersPath, queries, logfmtFlagsKnown)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
	// A moved window is a moved window only when its prior was answered and stored: the prior must answer as Loki's
	// recorded window would let it (no missing answer), and a moved request after a prior that answered 200 must read
	// some of it again from the proxy's caches.
	answers := readMetricAnswersFrom(t, logfmtFlagsAnswersPath)
	moved, reused := 0, 0
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				if mr.prior == nil {
					continue
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				if run.priorStatus != 200 {
					continue
				}
				moved++
				if run.reuse > 0 {
					reused++
					continue
				}
				// The identity's line read keeps its settled steps; the evaluator under an aggregation, a ranking or
				// label_replace reads every window whole.
				if _, leaf := mq.plan.Root.(*queryplan.RangeAgg); leaf {
					t.Errorf("%s %s %s: the moved window read nothing again from the caches its prior filled", prof.name, mr.kind, mq.q)
				}
			}
		}
	}
	t.Logf("%d moved windows after a prior answered 200, %d of them read again from the caches (every one of a range function alone)", moved, reused)
	if moved == 0 {
		t.Fatal("no moved window followed a prior that answered 200")
	}
}
