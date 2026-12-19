package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of every series a pipeline error may name (semantics/unwrap-conversion-error-postfilter-forms,
// row q-9de25e32cebd). Loki names one series of its first failing step, picked at random among them, so the proxy's
// answer to the unrestricted request is compared with Loki's answer naming the same series: membership of the first
// failing step and same-series byte equality, apart from paired equality with Loki's primary answer. Each series that
// could be named is then proven on its own: the request restricted to the one line that holds it (a line filter on
// the line's full text) leaves that series the only failing one, so Loki names it and nothing else, and the proxy's
// answer to the restricted request must equal Loki's to the last byte.
//
//   - Data: the metric differential's own row (buildMetricFixture of the unrestricted query), for every row: the
//     restricted queries read the same lines.
//   - Queries: the unrestricted query, and one restricted query per selected line of the first window of any request
//     kind (the window that ends at the instant's time, or at a range request's start).
//   - Requests: the metric differential's four (instant, and an hour at step = range, step < range and step > range),
//     each with the lowering on and off.
//
// For each request kind, the series named by a restricted request that fails at the unrestricted request's first
// failing step are exactly the series Loki's identical unrestricted requests named there (the recorded first step), and
// each such restricted answer is byte-equal to Loki's recorded unrestricted answer naming that series. The answers are
// recorded (namedSeriesEachAnswersPath; LVP_RUN_ORACLES=1 records them again). With the lowering off, the request is
// the retired string translator's, which keeps main's answer: 200 with no series wherever Loki fails, the unrestricted
// request on every kind and the restricted runs of namedSeriesEachLoweringOffKnown. Those runs are held as main
// answers them; the test fails when one of them comes to match Loki, so the list only shrinks, and is gone when the
// translator is.

const namedSeriesEachAnswersPath = "testdata/unwrap-named-series-each-loki-diff.jsonl.gz"

const namedSeriesEachQuery = `sum_over_time({service_name="payment-service"} | logfmt | unwrap msg | __error__!="" [5m])`

// namedSeriesEachLoweringOffReason names why the known lowering-off runs differ from Loki.
const namedSeriesEachLoweringOffReason = "lowering off: translator path, retired by the switch"

// namedSeriesEachLoweringOffKnown are the restricted requests (by line, then request kind) the string translator
// (-query-plan-lowering=false) answers 200 with no series where Loki fails: every one Loki fails. The unrestricted
// request's lowering-off runs answer the same on every kind. Each run that comes to match Loki must leave the list.
var namedSeriesEachLoweringOffKnown = map[string][]string{
	`level=error msg="db timeout" status=500 duration=2s bytes=1KB user=bob`: {"step=range", "step<range", "step>range"},
	`level=info msg=ok status=200 duration=15ms path=/healthz method=GET`:    {"step=range", "step<range", "step>range"},
	`msg=abc msg=harvested`: {"instant", "step=range", "step<range", "step>range"},
}

// namedSeriesEachRestricted is the unrestricted query read over the lines that hold line alone.
func namedSeriesEachRestricted(line string) string {
	return "sum_over_time({service_name=\"payment-service\"} |= `" + line + "` | logfmt | unwrap msg | __error__!=\"\" [5m])"
}

// namedSeriesEachRows are the unrestricted row (first) and the restricted rows, every one over the unrestricted row's
// fixture, with their requests with the lowering on and off; and the restricted query of each line.
func namedSeriesEachRows(t *testing.T) ([]metricQuery, map[string]string) {
	t.Helper()
	p, err := planOfText(namedSeriesEachQuery)
	if err != nil {
		t.Fatal(err)
	}
	fix := buildMetricFixture(p)
	rng := firstRangeOf(p.Root)
	// The first window of each request kind: (end-range, end], end the instant's time or a range request's start.
	var windows [][2]int64
	for _, r := range metricRequests(namedSeriesEachQuery, rng) {
		at := r.form.Get("time")
		if !r.instant {
			at = r.form.Get("start")
		}
		end, err := time.Parse(time.RFC3339, at)
		if err != nil {
			sec, perr := strconv.ParseInt(at, 10, 64)
			if perr != nil {
				t.Fatalf("%s: %q is no time", r.kind, at)
			}
			end = time.Unix(sec, 0)
		}
		windows = append(windows, [2]int64{end.Add(-rng).UnixNano(), end.UnixNano()})
	}
	selected := func(e metricEntry) bool { return fix.Streams[e.Stream]["service_name"] == "payment-service" }
	lines := map[string]string{}
	for _, e := range fix.Entries {
		if !selected(e) {
			continue
		}
		for _, w := range windows {
			if e.TS > w[0] && e.TS <= w[1] {
				lines[e.Line] = namedSeriesEachRestricted(e.Line)
			}
		}
	}
	// A restriction reads its line alone: no other selected line holds its text.
	for line := range lines {
		if strings.Contains(line, "`") {
			t.Fatalf("%q: a line filter in backquotes cannot hold it", line)
		}
		for _, e := range fix.Entries {
			if selected(e) && e.Line != line && strings.Contains(e.Line, line) {
				t.Fatalf("%q also holds %q: the restriction would read both", e.Line, line)
			}
		}
	}
	queries := []string{namedSeriesEachQuery}
	for _, line := range sortedKeysOf(lines) {
		queries = append(queries, lines[line])
	}
	var out []metricQuery
	for _, q := range queries {
		qp, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, rng)
		for _, r := range reqs[:len(reqs):len(reqs)] {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: qp, fix: fix, reqs: reqs, httpReceipts: true})
	}
	return out, lines
}

// TestUnwrapNamedSeriesEachMatchesLoki replays the recorded answers through the handlers on both VictoriaLogs versions
// with the lowering on and off. The unrestricted request's 400 names a series of Loki's first failing step and is
// byte-equal to Loki's answer naming that same series (paired equality with Loki's primary answer is counted apart);
// every series Loki may name there is named, alone, by its restricted request, whose Loki answer is byte-equal to Loki's
// unrestricted answer naming it, and whose proxy answer is Loki's to the last byte.
//
// conformance: semantics/unwrap-conversion-error-postfilter-forms
func TestUnwrapNamedSeriesEachMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	rows, lines := namedSeriesEachRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, namedSeriesEachAnswersPath, rows)
	}
	answers := readMetricAnswersFrom(t, namedSeriesEachAnswersPath)

	// The unrestricted row is the metric differential's own: the same data and requests (with the lowering on).
	unr := rows[0]
	on := unr
	on.reqs = slices.DeleteFunc(slices.Clone(unr.reqs), func(r metricRequest) bool { return r.loweringOff })
	if rec := readMetricAnswers(t)[unr.q]; rec == nil || rec.Inputs != on.inputsHash() {
		t.Errorf("%s is not the metric differential's row over the same data and requests", unr.q)
	}

	// Every restricted request: the proxy's answer is Loki's, an error to the last byte; with the lowering off, the
	// known runs are held as they fail until the string translator is retired (checkErrorDifferential fails on a known
	// run that matches Loki: remove it then).
	known := map[string]map[string]string{}
	for line, kinds := range namedSeriesEachLoweringOffKnown {
		q, ok := lines[line]
		if !ok {
			t.Fatalf("the known lowering-off runs name %q, no restricted line", line)
		}
		known[q] = map[string]string{}
		for _, kind := range kinds {
			known[q][kind+" lowering off"] = namedSeriesEachLoweringOffReason
		}
	}
	errs, values := checkErrorDifferential(t, namedSeriesEachAnswersPath, rows[1:], known)
	t.Logf("restricted requests: %d error answers (to the byte) and %d answers with values compared", errs, values)
	// The known runs answer as main does: 200 with no series.
	for _, mq := range rows[1:] {
		for _, mr := range mq.reqs {
			if known[mq.q][mr.kind] == "" {
				continue
			}
			for _, prof := range diffProfiles() {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if !answersNoSeries(run) {
					t.Errorf("%s %s %s answers %d %.300q: the lowering-off path keeps main's answer, 200 with no series (%s)", prof.name, mr.kind, mq.q, run.status, run.body, namedSeriesEachLoweringOffReason)
				}
			}
		}
	}

	rec := answers[unr.q]
	if rec == nil || rec.Inputs != unr.inputsHash() {
		t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", unr.q)
	}
	// Per request kind, the series each restriction names at the unrestricted first failing step.
	restrictedNames := map[string]map[string]string{} // kind -> series -> line
	for _, mr := range unr.reqs {
		loki := rec.Loki[mr.kind]
		if !pipelineError(loki) || loki.FirstStep == nil || loki.HTTP == nil {
			t.Fatalf("%s: Loki's recorded answer is no pipeline error with its first failing step and wire answer: record them again", mr.kind)
		}
		names := map[string]string{}
		for _, line := range sortedKeysOf(lines) {
			rr := answers[lines[line]]
			if rr == nil {
				t.Fatalf("no recorded answers for the restriction to %q: record them again", line)
			}
			ra := rr.Loki[mr.kind]
			if !pipelineError(ra) || ra.FirstStep == nil || ra.FirstStep.Step != loki.FirstStep.Step {
				continue
			}
			s := namedSeries(ra.Error)
			// The restriction leaves one failing series at the first step: Loki names it on every identical request.
			if len(ra.FirstStep.Series) != 1 || ra.FirstStep.Series[0] != s || len(ra.Choices) != 0 {
				t.Errorf("%s restricted to %q: Loki names %d series at its first failing step (%v), %d other answers", mr.kind, line, len(ra.FirstStep.Series), ra.FirstStep.Series, len(ra.Choices))
			}
			if prev, ok := names[s]; ok {
				t.Errorf("%s: %q and %q both name %s", mr.kind, prev, line, s)
			}
			names[s] = line
			// Same series, same bytes: the restricted answer is Loki's unrestricted answer naming that series.
			a := answerNaming(loki, s)
			switch {
			case a == nil:
				t.Errorf("%s: Loki's unrestricted answers never name %s, which its restriction to %q names at the first failing step", mr.kind, s, line)
			case a.HTTP == nil || ra.HTTP == nil || *a.HTTP != *ra.HTTP:
				t.Errorf("%s: Loki's answer restricted to %q is not byte-equal to its unrestricted answer naming %s", mr.kind, line, s)
			}
		}
		want := slices.Clone(loki.FirstStep.Series)
		got := sortedKeysOf(names)
		sort.Strings(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s: the restrictions name %v at the first failing step %s, Loki's identical requests named %v", mr.kind, got, loki.FirstStep.Step, want)
		}
		restrictedNames[mr.kind] = names
	}

	// The unrestricted request, per profile and kind: membership and same-series byte equality are required; paired
	// equality with Loki's primary answer is counted apart (Loki's own choice is random).
	alts := readNamedSeriesEachAlternatives(t)
	alternatives := 0
	for _, prof := range diffProfiles() {
		for _, mr := range unr.reqs {
			loki := rec.Loki[mr.kind]
			run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
			if missing := answerRequests(run.missing); len(missing) > 0 {
				t.Fatalf("%s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, missing[0])
			}
			_, out := compareMetricLoki("", loki, run)
			paired := sameCompleteError(loki, run)
			series := namedSeries(run.body)
			restricted := ""
			if line, ok := restrictedNames[mr.kind][series]; ok {
				restricted = fmt.Sprintf(", proven alone by the restriction to %q", line)
			}
			t.Logf("%s %s: paired %v, first-step member %v, same-series byte-equal %v (%d series at the first failing step)%s",
				prof.name, mr.kind, paired, out.firstStep, out.sameSeriesSame, len(loki.FirstStep.Series), restricted)
			held := run.status == http.StatusBadRequest && out.pipeline && out.firstStep && out.sameSeriesSame && restricted != ""
			if mr.loweringOff {
				// The retired string translator's answer, main's: 200 with no series, held until the translator is gone.
				if held {
					t.Errorf("%s %s answers Loki's error: remove the unrestricted lowering-off runs from the known runs (%s)", prof.name, mr.kind, namedSeriesEachLoweringOffReason)
				}
				if !answersNoSeries(run) {
					t.Errorf("%s %s answers %d %.300q: the lowering-off path keeps main's answer, 200 with no series (%s)", prof.name, mr.kind, run.status, run.body, namedSeriesEachLoweringOffReason)
				}
				continue
			}
			if !held {
				t.Errorf("%s %s: answers %d %q: not a series of Loki's first failing step byte-equal to Loki's answer naming it", prof.name, mr.kind, run.status, run.body)
			}
			// VictoriaLogs answers one raw-row read with rows of its choosing (namedSeriesEachAlternativesPath): the
			// replay uses the recorded answer; with the other one seen live, the run must hold all the same.
			if alt, ok := alts.Versions[prof.version]; ok {
				vl := maps.Clone(rec.VL[prof.version])
				if a, sent := vl[alts.Request]; sent {
					if a.Body != alt.Recorded {
						t.Errorf("%s: the recorded answer of request %s is not the one %s holds", prof.version, alts.Request, namedSeriesEachAlternativesPath)
					}
					vl[alts.Request] = metricVLAnswer{Status: a.Status, Body: alt.Other}
					maps.Copy(vl, alt.AfterOther)
					other := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: vl})
					_, oo := compareMetricLoki("", loki, other)
					_, alone := restrictedNames[mr.kind][namedSeries(other.body)]
					if len(answerRequests(other.missing)) > 0 || other.status != http.StatusBadRequest || !oo.firstStep || !oo.sameSeriesSame || !alone {
						t.Errorf("%s %s: with VictoriaLogs' other answer to request %s, answers %d %.300q", prof.name, mr.kind, alts.Request, other.status, other.body)
					}
					alternatives++
				}
			}
		}
	}
	if alternatives == 0 {
		t.Errorf("no run sends request %s: %s is stale", alts.Request, namedSeriesEachAlternativesPath)
	}
	t.Logf("%d runs hold with VictoriaLogs' other answer to request %s", alternatives, alts.Request)
}

// namedSeriesEachAlternativesPath holds, per VictoriaLogs version, both raw answers seen to one raw-row read of the
// unrestricted request (a limit over the rows the counting gate flags, whose rows VictoriaLogs picks): the recorded
// one, which the replay uses, and another one a live run returned, with the answer to the request the proxy sends after
// that other answer.
const namedSeriesEachAlternativesPath = "testdata/unwrap-named-series-each-vl-alternatives.json"

type namedSeriesEachAlternatives struct {
	Request  string `json:"request"`
	Versions map[string]struct {
		Recorded   string                    `json:"recorded"`
		Other      string                    `json:"other"`
		AfterOther map[string]metricVLAnswer `json:"after_other"`
	} `json:"versions"`
}

func readNamedSeriesEachAlternatives(t *testing.T) namedSeriesEachAlternatives {
	t.Helper()
	b, err := os.ReadFile(namedSeriesEachAlternativesPath)
	if err != nil {
		t.Fatal(err)
	}
	var a namedSeriesEachAlternatives
	if err := json.Unmarshal(b, &a); err != nil {
		t.Fatal(err)
	}
	return a
}

// answersNoSeries reports a 200 whose result holds no series: main's answer on the lowering-off path.
func answersNoSeries(run metricHandlerRun) bool {
	if run.status != http.StatusOK {
		return false
	}
	var body struct {
		Data struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	return json.Unmarshal([]byte(run.body), &body) == nil && len(body.Data.Result) == 0
}
