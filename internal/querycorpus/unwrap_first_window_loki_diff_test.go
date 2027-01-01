package querycorpus_test

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the line an unwrap conversion error names (issue #2215). Loki evaluates a range query
// step by step and fails at the first evaluation time whose window holds a value the conversion rejects. The error
// names one failing line of that window, and Loki picks it at random when the window holds several. Real Loki
// (the engine oracle, test/oracle/loki, which asks every request again and records the first failing step and each
// series it names, as its HTTP error writer puts the answer on the wire) and real VictoriaLogs (the serve oracle,
// v1.57.0 and v1.49.0) answer the same data. The answers are replayed through the proxy's query and query_range
// handlers with the query plan's lowering on and off.
//
//   - Data: one stream per control, valid `amount=<n> id=<id> msg=paid` lines every 20 seconds from 22:40 to 00:00,
//     and lines with `amount=abc` where each control needs them. A line's id is a parsed label, so every failing line
//     is a series of its own.
//   - Requests: an instant query at 00:00, and the hour before it at steps of 60, 300 and 900 seconds. Each runs
//     with the lowering on and off.
//
// The controls:
//
//   - fw-one: one rejected line in the first window (22:55, 23:00], one exactly on its open left edge (22:55:00, in
//     no window of the requests), and one every six minutes after 23:01, so no window holds two. The instant window
//     (23:55, 00:00] holds one of them.
//   - fw-one with `offset 10m`: the first failing window is (22:50, 22:55], which holds the edge line alone.
//   - fw-pair: a rejected line at 22:58 and one at 23:02:05. They are the issue's pair, seen by Loki in that order.
//     The instant window holds none (200).
//   - fw-late: a clean first window, then a rejected line at 23:07:30 and one every six minutes from 23:13:10. The
//     900-second grid never reads 23:07:30 and fails at 23:15 on the next line.
//   - fw-many: five rejected lines in the first window, more than the conversion check's lookup reads, and one every
//     30 seconds after it. Loki names any of the five, so the proxy must name one of them, with the complete answer
//     Loki gives for it.
//   - fw-clean: no rejected value (200 with values).
//   - fw-one with `| __error__=""` or `| __error__!="SampleExtractionErr"` after the unwrap: the filter drops the
//     rejected samples (200 with values).
//
// Every run must give one of Loki's recorded answers: the data of a 200, or for an error, a series of Loki's first
// failing step with Loki's complete answer for it (status, Content-Type and every byte of the body). Where Loki's
// first failing window holds one rejected line, Loki names that line on every repeat, and the proxy must answer it.
// The answers are recorded in unwrapFirstWindowAnswersPath. LVP_RUN_ORACLES=1 records them again, with GOMODCACHE set
// to a fresh directory when the shared module cache holds other copies of VictoriaLogs.
//
// conformance: semantics/unwrap-conversion-error-first-failing-window, quality/pipeline-error-series-chosen-at-random
func TestUnwrapFirstFailingWindowMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every control on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := unwrapFirstWindowRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, unwrapFirstWindowAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, unwrapFirstWindowAnswersPath)
	errors, values := 0, 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		want := unwrapFirstWindowExpect[mq.q]
		for _, mr := range mq.reqs {
			loki := rec.Loki[mr.kind]
			// The data must be what the control says: an error or values, and, for a control whose first failing
			// window holds one rejected line, the same line on every one of Loki's repeats.
			if got := loki.Status == http.StatusBadRequest; got != want.fails(mr) {
				t.Fatalf("%s %s: Loki answers %d, the control expects an error %t", mq.q, mr.kind, loki.Status, want.fails(mr))
			}
			if loki.Status == http.StatusBadRequest {
				named := map[string]bool{}
				for _, a := range lokiAnswers(loki) {
					named[namedSeries(a.Error)] = true
				}
				if loki.FirstStep == nil || len(named) == 0 || want.single && (len(loki.FirstStep.Series) != 1 || len(named) != 1) {
					t.Fatalf("%s %s: Loki names %d series (first step %+v), the control expects one: %t", mq.q, mr.kind, len(named), loki.FirstStep, want.single)
				}
			}
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				d, how := compareMetricLoki(mq.q, loki, run)
				if loki.Status == http.StatusOK {
					values++
					for c, ex := range d.classes {
						t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
					}
					continue
				}
				errors++
				if !how.pipeline || !how.firstStep || !how.sameSeriesSame {
					t.Errorf("%s %s %s: answers %d %q %q, no answer of Loki for a series of its first failing step (Loki: %q)",
						prof.name, mr.kind, mq.q, run.status, run.header.Get("Content-Type"), run.body, loki.Error)
				}
			}
		}
	}
	t.Logf("%d error answers and %d answers with values compared", errors, values)
	if errors != 2*unwrapFirstWindowErrorRuns || values != 2*unwrapFirstWindowValueRuns {
		t.Fatalf("compared %d error answers and %d answers with values, want %d and %d", errors, values, 2*unwrapFirstWindowErrorRuns, 2*unwrapFirstWindowValueRuns)
	}
}

const unwrapFirstWindowAnswersPath = "testdata/unwrap-first-window-loki-diff.jsonl.gz"

// unwrapFirstWindowControl is what a control's data makes Loki answer: an error (but the instant request of a control
// whose instant window holds no rejected line, or none at all), and whether the first failing window of every error
// holds exactly one rejected line.
type unwrapFirstWindowControl struct {
	errors, instantClean, single bool
}

func (c unwrapFirstWindowControl) fails(mr metricRequest) bool {
	return c.errors && (!mr.instant || !c.instantClean)
}

var unwrapFirstWindowExpect = map[string]unwrapFirstWindowControl{
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount [5m]))`:                                    {errors: true, single: true},
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount [5m] offset 10m))`:                         {errors: true, single: true},
	`max(max_over_time({app="fw-pair"} | logfmt | unwrap amount [5m]))`:                                   {errors: true, instantClean: true, single: true},
	`max(max_over_time({app="fw-late"} | logfmt | unwrap amount [5m]))`:                                   {errors: true, single: true},
	`max(max_over_time({app="fw-many"} | logfmt | unwrap amount [5m]))`:                                   {errors: true},
	`max(max_over_time({app="fw-clean"} | logfmt | unwrap amount [5m]))`:                                  {},
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount | __error__="" [5m]))`:                     {},
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount | __error__!="SampleExtractionErr" [5m]))`: {},
}

// unwrapFirstWindowQueries is the order of the rows (map order would change the recording's bytes).
var unwrapFirstWindowQueries = []string{
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount [5m]))`,
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount [5m] offset 10m))`,
	`max(max_over_time({app="fw-pair"} | logfmt | unwrap amount [5m]))`,
	`max(max_over_time({app="fw-late"} | logfmt | unwrap amount [5m]))`,
	`max(max_over_time({app="fw-many"} | logfmt | unwrap amount [5m]))`,
	`max(max_over_time({app="fw-clean"} | logfmt | unwrap amount [5m]))`,
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount | __error__="" [5m]))`,
	`max(max_over_time({app="fw-one"} | logfmt | unwrap amount | __error__!="SampleExtractionErr" [5m]))`,
}

// The runs per profile: 8 requests per query, of which the error controls fail all but fw-pair's two instant requests.
const (
	unwrapFirstWindowErrorRuns = 5*8 - 2
	unwrapFirstWindowValueRuns = 3*8 + 2
)

// unwrapFirstWindowRows are the differential's rows: every query over the controls' data, with an instant request at
// metricEnd and the hour before it at three steps, each with the lowering on and off.
func unwrapFirstWindowRows(t *testing.T) []metricQuery {
	t.Helper()
	if len(unwrapFirstWindowQueries) != len(unwrapFirstWindowExpect) {
		t.Fatal("every query needs its control")
	}
	fix := unwrapFirstWindowFixture()
	var out []metricQuery
	for _, q := range unwrapFirstWindowQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var reqs []metricRequest
		for _, off := range []bool{false, true} {
			reqs = append(reqs, metricRequest{
				kind: fmt.Sprintf("instant lowering=%t", !off), instant: true, loweringOff: off,
				form: url.Values{"query": {q}, "time": {strconv.FormatInt(metricEnd.UnixNano(), 10)}},
			})
			for _, step := range []int{60, 300, 900} {
				reqs = append(reqs, metricRequest{
					kind: fmt.Sprintf("step=%ds lowering=%t", step, !off), loweringOff: off,
					form: url.Values{"query": {q}, "start": {metricEnd.Add(-metricWindow).Format(time.RFC3339)},
						"end": {metricEnd.Format(time.RFC3339)}, "step": {strconv.Itoa(step)}},
				})
			}
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true})
	}
	return out
}

// unwrapFirstWindowFixture is the controls' data (see TestUnwrapFirstFailingWindowMatchesLoki).
func unwrapFirstWindowFixture() metricFixture {
	apps := []string{"fw-one", "fw-pair", "fw-late", "fw-many", "fw-clean"}
	var f metricFixture
	for _, app := range apps {
		f.Streams = append(f.Streams, map[string]string{"app": app, "service_name": app})
	}
	at := func(clock string) time.Time {
		ts, err := time.Parse("2006-01-02T15:04:05.000Z", clock)
		if err != nil {
			panic(err)
		}
		return ts
	}
	add := func(stream int, ts time.Time, amount, id string) {
		f.Entries = append(f.Entries, metricEntry{Stream: stream, TS: ts.UnixNano(),
			Line: "amount=" + amount + " id=" + id + " msg=paid", Metadata: map[string]string{"detected_level": "info"}})
	}
	first := metricEnd.Add(-80 * time.Minute) // 22:40
	for s := range apps {
		for i := 0; ; i++ {
			ts := first.Add(time.Duration(i)*20*time.Second + time.Duration(250+s*10)*time.Millisecond)
			if !ts.Before(metricEnd) {
				break
			}
			add(s, ts, strconv.Itoa((i*37+s*11)%500+1), "v"+strconv.Itoa(s)+"-"+strconv.Itoa(i))
		}
	}
	// fw-one: the edge, the first window's line, then one every six minutes (the last at 23:55:10, in the instant's
	// window).
	add(0, at("2025-12-31T22:55:00.000Z"), "abc", "one-edge")
	add(0, at("2025-12-31T22:57:30.500Z"), "abc", "one-first")
	for k := 0; k < 10; k++ {
		add(0, at("2025-12-31T23:01:10.500Z").Add(time.Duration(k)*6*time.Minute), "abc", "one-later-"+strconv.Itoa(k))
	}
	// fw-pair: the issue's pair, the first window's line and one of a later step.
	add(1, at("2025-12-31T22:58:00.500Z"), "abc", "pair-first")
	add(1, at("2025-12-31T23:02:05.805Z"), "abc", "pair-later")
	// fw-late: a clean first window; the 900-second grid skips 23:07:30.
	add(2, at("2025-12-31T23:07:30.500Z"), "abc", "late-first")
	for k := 0; k < 8; k++ {
		add(2, at("2025-12-31T23:13:10.500Z").Add(time.Duration(k)*6*time.Minute), "abc", "late-next-"+strconv.Itoa(k))
	}
	// fw-many: five rejected lines in the first window, then one every 30 seconds.
	for k := 0; k < 5; k++ {
		add(3, at("2025-12-31T22:55:30.500Z").Add(time.Duration(k)*time.Minute), "abc", "many-first-"+strconv.Itoa(k))
	}
	for k := 0; k < 118; k++ {
		add(3, at("2025-12-31T23:00:30.700Z").Add(time.Duration(k)*30*time.Second), "abc", "many-next-"+strconv.Itoa(k))
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}
