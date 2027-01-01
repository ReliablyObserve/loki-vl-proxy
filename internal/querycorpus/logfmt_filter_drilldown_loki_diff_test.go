package querycorpus_test

import (
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the logfmt filter class (semantics/logfmt-filter-native-guards) asked as Grafana Logs
// Drilldown asks it, beside the same requests without its source tag. A Drilldown request of a logs volume over
// `| logfmt | K!=""`, `K="v"` or `K=~"re"` was answered by the bare native count, which reads the key with
// VictoriaLogs' unpack_logfmt: a quoted value that never closes (`caller="a.go:1 level=error`) gave the line the key
// and the level after the quote, a repeated key its last value. Loki's reader stops at the open quote and keeps the
// first value. The same request without the tag took the class's guarded route and answered Loki's series.
//
//   - Data (logfmtFilterDrilldownFixture): the case's seven lines, then lines generated around the key from the
//     neighbouring hazards (a quote that never closes before, at and after the key, a repeated key, an empty or
//     quoted value, an apostrophe, `=` in a value, a tab, a second level key after the first), one line every five
//     seconds over the hour and 20 minutes before it. Every line opens with `level=<L>`, so the level Loki's push
//     stores is L whatever follows (its logfmt reader returns the first level key at once; recorded for
//     `level=info level=error` and `level=warn msg="oops` in ../proxy/testdata/detected_level_golden.json).
//   - Queries: the case's three filters under count_over_time, the class's other functions (rate,
//     bytes_over_time, bytes_rate) under one filter each, and a regexp the class refuses (a space in it).
//   - A series limit row (logfmtFilterDrilldownLimitQuery): the class's merged answer at Loki's limit, Explore's
//     400 and Drilldown's partial answer.
//   - Requests: the hour at step = range, step < range and step > range, each with and without the Drilldown source
//     tag, with the query plan's lowering on and off; and at step = range and step < range (and the limit row) the
//     same hour read by a proxy that answered the hour five steps earlier first (a dashboard's refresh, with the
//     extent cache on).
//
// Real Loki (the engine oracle) and real VictoriaLogs v1.49.0 and v1.56.0 (the serve oracle) over the same data,
// through the proxy's real handlers. Every run must be Loki's answer. LVP_RUN_ORACLES=1 records the answers again.
//
// conformance: semantics/logfmt-filter-native-guards, parser-logfmt, loki_api_v1_query_range
func TestLogfmtFilterDrilldownMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const path = "testdata/logfmt-filter-drilldown-loki-diff.jsonl.gz"
	fix := logfmtFilterDrilldownFixture()
	var queries []metricQuery
	for _, q := range logfmtFilterDrilldownQueries {
		plan, err := planOfText(q)
		if err != nil {
			t.Fatal(err)
		}
		mq := metricQuery{q: q, id: queryID("logql", q), plan: plan, fix: fix}
		for _, grid := range []struct {
			name string
			step int
		}{{"step=range", 60}, {"step<range", 30}, {"step>range", 300}} {
			form := url.Values{"query": {q}, "step": {fmt.Sprint(grid.step)},
				"start": {metricEnd.Add(-metricWindow).Format(time.RFC3339)}, "end": {metricEnd.Format(time.RFC3339)}}
			for _, drilldown := range []bool{false, true} {
				for _, off := range []bool{false, true} {
					mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("%s drilldown=%t lowering=%t", grid.name, drilldown, !off),
						form: form, drilldown: drilldown, loweringOff: off})
				}
				if grid.step <= 60 {
					// A dashboard's refresh: the window five steps later, read by the proxy that answered the earlier
					// one, with the extent cache's buckets that left (the harness's probes are per request, so the
					// remembered unstored-level window is held by TestUnstoredLevelProbeMissMatchesLoki instead).
					mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("%s drilldown=%t moved", grid.name, drilldown),
						form: form, drilldown: drilldown, prior: movedFrom(t, form, 5)})
				}
			}
		}
		queries = append(queries, mq)
	}
	queries = append(queries, logfmtFilterDrilldownLimitQuery(t))
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, path, queries)
	}
	answers := readMetricAnswersFrom(t, path)
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("missing or stale recording for %s: LVP_RUN_ORACLES=1 records it", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				want, ok := rec.Loki[mr.kind]
				if !ok || want.Status != 200 && mq.maxSeries == 0 {
					t.Fatalf("%s %s: no successful Loki answer recorded", mq.q, mr.kind)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Errorf("%s %s %s: VictoriaLogs answer not recorded for %s", prof.name, mq.q, mr.kind, missing[0])
					continue
				}
				if diff := compareMetric(want, run); len(diff.classes) != 0 || diff.float {
					t.Errorf("%s %s %s: differs from Loki: %v\n proxy %d %s\n Loki  %d %s", prof.name, mq.q, mr.kind, diff, run.status, run.body, want.Status, want.Body)
				}
			}
		}
	}
}

// logfmtFilterDrilldownLimit is the query of the series limit row (logfmtFilterDrilldownLimitQuery).
const logfmtFilterDrilldownLimit = `sum by (detected_level) (count_over_time({app="lfd-limit"} | logfmt | caller!="" [1m]))`

// logfmtFilterDrilldownLimitQuery is the class's query at a series limit of 2 (Loki's max_query_series and the
// proxy's -max-stats-query-series) over four levels that first appear 15 minutes apart, so the series past the limit
// is new at one step and Loki's cut is deterministic: Explore's request gets Loki's 400, Drilldown's the partial
// answer with Loki's warning. The info lines alternate a clean line with one whose quote never closes before a
// second level key, and the warn lines repeat the key, so the class's merged answer (clean counts plus the row
// evaluator's buckets) is what the limit cuts.
func logfmtFilterDrilldownLimitQuery(t *testing.T) metricQuery {
	t.Helper()
	plan, err := planOfText(logfmtFilterDrilldownLimit)
	if err != nil {
		t.Fatal(err)
	}
	fix := metricFixture{Streams: []map[string]string{{"app": "lfd-limit"}}}
	start := metricEnd.Add(-metricWindow)
	for i, level := range []string{"info", "warn", "error", "debug"} {
		lines := []string{"level=" + level + " msg=ok caller=a.go:1"}
		switch level {
		case "info":
			lines = append(lines, `level=info msg=open caller="a.go:1 level=error`)
		case "warn":
			lines = append(lines, "level=warn msg=dup caller=a.go:1 caller=z.go:9")
		}
		for at, k := start.Add(time.Duration(i)*15*time.Minute+time.Second), 0; !at.After(metricEnd); at, k = at.Add(20*time.Second), k+1 {
			fix.Entries = append(fix.Entries, metricEntry{TS: at.UnixNano() + int64(i), Line: lines[k%len(lines)], LokiLevel: level})
		}
	}
	mq := metricQuery{q: logfmtFilterDrilldownLimit, id: queryID("logql", logfmtFilterDrilldownLimit), plan: plan, fix: fix, maxSeries: 2}
	form := url.Values{"query": {logfmtFilterDrilldownLimit}, "step": {"60"},
		"start": {start.Format(time.RFC3339)}, "end": {metricEnd.Format(time.RFC3339)}}
	for _, drilldown := range []bool{false, true} {
		for _, off := range []bool{false, true} {
			mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("limit=2 drilldown=%t lowering=%t", drilldown, !off),
				form: form, drilldown: drilldown, loweringOff: off, seriesLimit: 2})
		}
		// The refresh of a window past the limit: the moved answer is cut (or refused) as the cold one is.
		mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("limit=2 drilldown=%t moved", drilldown),
			form: form, drilldown: drilldown, seriesLimit: 2, prior: movedFrom(t, form, 5)})
	}
	return mq
}

var logfmtFilterDrilldownQueries = []string{
	`sum by (detected_level) (count_over_time({app="lfd"} | logfmt | caller!="" [1m]))`,
	`sum by (detected_level) (count_over_time({app="lfd"} | logfmt | caller="a.go:1" [1m]))`,
	`sum by (detected_level) (count_over_time({app="lfd"} | logfmt | caller=~"a.*" [1m]))`,
	`sum by (detected_level) (rate({app="lfd"} | logfmt | caller!="" [1m]))`,
	`sum by (detected_level) (bytes_over_time({app="lfd"} | logfmt | caller="a.go:1" [1m]))`,
	`sum by (detected_level) (bytes_rate({app="lfd"} | logfmt | caller=~"a.*" [1m]))`,
	// A regexp that reads a space: the class refuses it (logfmtRegexpUTF8Safe), and the request takes the parse-risk
	// probe's route, Drilldown's as Explore's.
	`sum by (detected_level) (count_over_time({app="lfd"} | logfmt | caller=~"a.go:1| x" [1m]))`,
}

// logfmtFilterDrilldownLines are the case's seven lines (test/casefixtures, logfmt-filter-guards) and lines generated
// around the key caller from the neighbouring hazards, each opening with its level. The generator is seeded, so the
// lines and their order are the same on every run.
func logfmtFilterDrilldownLines() (lines, levels []string) {
	add := func(level, rest string) {
		lines, levels = append(lines, "level="+level+" "+rest), append(levels, level)
	}
	add("info", `msg=ok caller=a.go:1`)
	add("warn", `msg=ok caller=b.go:2`)
	add("error", `msg=ok caller=c.go:3`)
	add("info", `msg=dup caller=a.go:1 caller=z.go:9`)
	add("info", `msg=empty caller=`)
	add("info", `msg=open caller="a.go:1 level=error`)
	add("info", `msg=nokey`)
	// Tokens before the key, the key's own spellings, and tokens after it (a quote that never closes reads them as its
	// value in VictoriaLogs and ends the pairs in Loki).
	before := []string{``, `msg=ok `, `msg="a b" `, `msg="open `, `msg='q' `, `msg=a=b `, "msg=ok\t", `level=error `, `caller=z.go:9 `, `caller= `}
	key := []string{`caller=a.go:1`, `caller=a.go:2`, `caller=b.go:3`, `caller="a.go:1"`, `caller="a b"`, `caller=`, `caller=""`,
		`caller="a.go:1`, `caller="a.go:1 level=error`, `caller='a.go:1'`, `caller=a=b`, `caller=a"b`, `caller="a\"b"`, `callers=a.go:1`, `caller.x=a`, ``}
	after := []string{``, ` msg=ok`, ` level=error`, ` caller=z.go:9`, ` caller=a.go:1`, ` msg="open`, "\tlevel=warn", ` x="a b" y=c`}
	r := rand.New(rand.NewPCG(2118, 1))
	seen := map[string]bool{}
	for _, l := range lines {
		seen[l] = true
	}
	for len(lines) < 120 {
		level := []string{"info", "warn", "error", "debug"}[r.IntN(4)]
		rest := strings.TrimSpace(before[r.IntN(len(before))] + key[r.IntN(len(key))] + after[r.IntN(len(after))])
		if line := "level=" + level + " " + rest; !seen[line] {
			seen[line] = true
			add(level, rest)
		}
	}
	return lines, levels
}

// logfmtFilterDrilldownFixture is one stream of the lines in turn, one every five seconds over the hour and the 20
// minutes before it, with the level Loki's push stores beside each.
func logfmtFilterDrilldownFixture() metricFixture {
	lines, levels := logfmtFilterDrilldownLines()
	fix := metricFixture{Streams: []map[string]string{{"app": "lfd"}}}
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	for i := 0; ; i++ {
		at := from.Add(time.Duration(i) * 5 * time.Second)
		if at.After(metricEnd) {
			break
		}
		fix.Entries = append(fix.Entries, metricEntry{TS: at.UnixNano(), Line: lines[i%len(lines)], LokiLevel: levels[i%len(lines)]})
	}
	return fix
}
