package querycorpus_test

import (
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// numericFilterErrorMetricPath records the Loki engine's and VictoriaLogs' answers to numericFilterErrorQueries.
const numericFilterErrorMetricPath = "testdata/numeric-filter-error-metric-loki.jsonl.gz"

// numericFilterErrorQueries are metric queries with a numeric, duration or size label filter after a json or logfmt
// parser on a plain key, over numericFilterErrorFixture: one line of app x and one of app y fail Loki's conversion, and
// app z holds a line Loki's json parser fails on before such a line. Loki fails them with 400 (LabelFilterErr, or
// JSONParserErr for z) unless a later stage drops the error, whatever wraps the range aggregation.
var numericFilterErrorQueries = []string{
	`count_over_time({app="x"} | json | status > 300 [5m])`,
	`count_over_time({app="x"} | json | status >= 300 [5m])`,
	`count_over_time({app="x"} | json | status < 300 [5m])`,
	`count_over_time({app="x"} | json | status <= 300 [5m])`,
	`count_over_time({app="x"} | json | status == 300 [5m])`,
	`count_over_time({app="x"} | json | status != 300 [5m])`,
	`count_over_time({app="x"} | json | b > 1KB [5m])`,
	`rate({app="x"} | json | status > 300 [5m])`,
	`sum(count_over_time({app="x"} | json | status > 300 [5m]))`,
	`sum by (cluster) (count_over_time({app="x"} | json | status > 300 [5m]))`,
	`count_over_time({app="x"} | json | status > 300 | __error__="" [5m])`,
	`sum by (cluster) (count_over_time({app="x"} | json | d <= 1s | __error__="" [5m]))`,
	`count_over_time({app="y"} | logfmt | status > 300 [5m])`,
	`sum by (cluster) (count_over_time({app="y"} | logfmt | b < 1KB [5m]))`,
	`count_over_time({app="z"} | json | status > 300 [5m])`,
	// An unwrapped range aggregation after the filter: the rows are read through the guarded form of the select
	// before the unwrap (the label the filter fails on is the unwrapped one, so Loki names SampleExtractionErr).
	`avg_over_time({app="x"} | json | status > 300 | unwrap status [5m])`,
	`count_over_time({app="x"} | json | status > 300 | drop __error__, __error_details__ [5m])`,
	`sum by (status_code) (count_over_time({app="x"} | json | status_code > 300 | drop __error__, __error_details__ [5m]))`,
	// Grafana's log volume: a sum adds up the series a drop of __error__ alone leaves split by __error_details__, so it
	// answers as the drop of both error labels (lower.errorDetailsSummedAway).
	`sum by (level, detected_level) (count_over_time({app="x"} | json | status > 300 | drop __error__ [5m]))`,
	`sum by (level, detected_level) (count_over_time({app="x"} | json | status > 300 | drop __error__, __error_details__ [5m]))`,
	`sum by (cluster) (rate({app="x"} | json | status > 300 | drop __error__ [5m]))`,
	`sum(bytes_over_time({app="x"} | json | status > 300 | drop __error__ [5m]))`,
	// The same volume without a numeric filter (the instant request's route of reference).
	`sum by (level, detected_level) (count_over_time({app="x"} | json | drop __error__, __error_details__ [5m]))`,
	`sum by (detected_level) (count_over_time({app="x"} | json | status > 300 | drop __error__ [5m]))`,
	// A duration under every operator, parser and wrapper (durationGuardedTrees): Loki fails "abc" with
	// `time: invalid duration "abc"`.
	`count_over_time({app="x"} | json | d > 1s [5m])`,
	`count_over_time({app="x"} | json | d >= 1s [5m])`,
	`count_over_time({app="x"} | json | d < 1s [5m])`,
	`count_over_time({app="x"} | json | d <= 1s [5m])`,
	`count_over_time({app="x"} | json | d == 1s [5m])`,
	`count_over_time({app="x"} | json | d != 1s [5m])`,
	`count_over_time({app="y"} | logfmt | d > 1s [5m])`,
	`count_over_time({app="z"} | json | d > 1s [5m])`,
	`quantile_over_time(0.95, {app="x"} | json | d > 1s | unwrap duration(d) [5m])`,
	`sum by (cluster) (rate({app="x"} | json | d >= 1s [5m]))`,
	`sum(bytes_over_time({app="x"} | json | d < 1s [5m]))`,
	`sort(sum by (cluster) (count_over_time({app="x"} | json | d > 1s [5m])))`,
	`label_replace(sum by (cluster) (count_over_time({app="x"} | json | d > 1s [5m])), "c", "$1", "cluster", "(.*)")`,
	`sum(count_over_time({app="x"} | json | d > 1s [5m])) / sum(count_over_time({app="x"} [5m]))`,
	`sum(count_over_time({app="x"} | json | d > 1s [5m] offset 1m))`,
	`count_over_time({app="x"} | json | d > 1s | __error__="" [5m])`,
	`count_over_time({app="x"} | json | d > 1s | drop __error__, __error_details__ [5m])`,
	`sum by (level, detected_level) (count_over_time({app="x"} | json | d > 1s | drop __error__ [5m]))`,
}

// numericFilterErrorOpenQueries are numeric label filters the plan does not yet hold to Loki's error: on a stream
// label (no parser), and behind a keep or a drop before the filter. They run over the generated fixture of their
// plan, and each is held to its recorded difference, so a change of either side is seen (semantics/
// label-filter-numeric-error-label lists them as remaining differences).
var numericFilterErrorOpenQueries = map[string]string{
	`count_over_time({app="x"} | app > 5 [5m])`:                                     "a stream label",
	`count_over_time({app="x"} | app >= 5 [5m])`:                                    "a stream label",
	`count_over_time({app="x"} | app == 5 [5m])`:                                    "a stream label",
	`count_over_time({app="x"} | app != 5 [5m])`:                                    "a stream label",
	`count_over_time({app="x"} | app > 5s [5m])`:                                    "a stream label",
	`count_over_time({app="x"} | app > 1KB [5m])`:                                   "a stream label",
	`rate({app="x"} | app > 5 [5m])`:                                                "a stream label",
	`sum(count_over_time({app="x"} | app > 5 [5m]))`:                                "a stream label",
	`sum by (app) (count_over_time({app="x"} | app > 5 [5m]))`:                      "a stream label",
	`topk(1, count_over_time({app="x"} | app > 5 [5m]))`:                            "a stream label",
	`count_over_time({app="x"} | app > 5 | drop __error__, __error_details__ [5m])`: "a stream label",
	`count_over_time({app="x"} | keep app | app > 5 [5m])`:                          "a keep before the filter",
	`count_over_time({app="x"} | drop level="error" | app > 5 [5m])`:                "a drop before the filter",
	// A fold or a rank over the range aggregation of a parsed series, and a vector aggregation over a quantile: the
	// instant and step-longer-than-range values differ from Loki's with no numeric filter too (each is held beside
	// its filtered form), which is no conversion error: the filtered form answers Loki's error where Loki does.
	`stddev(rate({app="x"} | json | status >= 300 [5m]))`:                                               "a fold over parsed series",
	`stddev(rate({app="x"} | json [5m]))`:                                                               "a fold over parsed series",
	`stdvar(count_over_time({app="x"} | json | status > 300 [5m]))`:                                     "a fold over parsed series",
	`stdvar(count_over_time({app="x"} | json [5m]))`:                                                    "a fold over parsed series",
	`topk(1, rate({app="x"} | json | status > 300 [5m]))`:                                               "the topk string path",
	`topk(1, rate({app="x"} | json [5m]))`:                                                              "the topk string path",
	`max by (cluster) (quantile_over_time(0.5, {app="x"} | json | status >= 300 | unwrap status [5m]))`: "a vector aggregation over a quantile",
	`max by (cluster) (quantile_over_time(0.5, {app="x"} | json | unwrap status [5m]))`:                 "a vector aggregation over a quantile",
	// A bytes unwrap at a step shorter than the range (the stats route) answers where Loki fails the value bytes()
	// does not convert, with no numeric filter too: an unwrap conversion difference, not a numeric filter's.
	`sum by (cluster) (max_over_time({app="x"} | json | status > 300 | unwrap bytes(b) [5m]))`: "a bytes unwrap on the stats route",
	// A drop of __error__ alone leaves __error_details__ on Loki's series: the series themselves, and a fold that tells
	// them apart, keep the unguarded text, which drops the line Loki keeps.
	`count_over_time({app="x"} | json | status > 300 | drop __error__ [5m])`:                      "a drop of __error__ alone, which keeps __error_details__ on Loki's series",
	`count by (cluster) (count_over_time({app="x"} | json | status > 300 | drop __error__ [5m]))`: "a drop of __error__ alone under a count of the series",
	`sum by (cluster) (max_over_time({app="x"} | json | unwrap bytes(b) [5m]))`:                   "a bytes unwrap on the stats route",
	// topk over a parsed label filter takes the string path, which answers other series than Loki.
	`topk(1, count_over_time({app="x"} | json | status > 300 [5m]))`: "the topk string path",
}

// numericFilterErrorFixture holds two streams of each app over the window: clean lines with a status, a duration and
// a size, one line of app x (json) and of app y (logfmt) whose values Loki fails to convert, and in app z a line that
// is no json before such a line. Exactly one failing line sits in any window, so Loki names one series.
func numericFilterErrorFixture(p *queryplan.Plan) metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"app": "x", "cluster": "c1", "service_name": "x"}, {"app": "x", "cluster": "c2", "service_name": "x"},
		{"app": "y", "cluster": "c1", "service_name": "y"}, {"app": "y", "cluster": "c2", "service_name": "y"},
		{"app": "z", "cluster": "c1", "service_name": "z"},
	}}
	type line struct {
		stream int
		text   string
	}
	var lines []line
	statuses := []string{"200", "301", "404", "500", "300", "503"}
	durations := []string{"250ms", "1s", "1.5s", "2m", "900ms", "3s"}
	sizes := []string{"512B", "1KB", "2KiB", "1.5MB", "999B", "10KB"}
	const n = 48
	for i := 0; i < n; i++ {
		st, d, b := statuses[i%len(statuses)], durations[i%len(durations)], sizes[i%len(sizes)]
		lines = append(lines,
			line{i % 2, `{"status":"` + st + `","d":"` + d + `","b":"` + b + `"}`},
			line{2 + i%2, "status=" + st + " d=" + d + " b=" + b},
			line{4, `{"status":"` + st + `","d":"` + d + `","b":"` + b + `"}`})
		if i == n/2 {
			lines = append(lines,
				line{0, `{"status":"abc","d":"abc","b":"abc"}`},
				line{3, "status=abc d=abc b=abc"},
				line{4, "not json at all"},
				line{4, `{"status":"abc","d":"abc","b":"abc"}`})
		}
	}
	f.Selected = len(lines)
	span := metricWindow + metricLookback(p.Root) + 10*time.Minute
	for i, l := range lines {
		md := map[string]string{"detected_level": metricStreamLevels[l.stream%len(metricStreamLevels)]}
		f.Entries = append(f.Entries, metricEntry{Stream: l.stream, TS: metricTime(i, len(lines), span), Line: l.text, Metadata: md})
	}
	return f
}

// A metric query with a numeric label filter after a json or logfmt parser on a value Loki fails to convert answers
// Loki's status and error, and its data once the error is dropped: instant and range, on VictoriaLogs v1.49 and v1.54.
// The filters the plan does not yet hold to Loki's error (numericFilterErrorOpenQueries) keep their recorded
// difference. The Loki engine's answers and VictoriaLogs' are recorded (LVP_RUN_ORACLES=1 records them).
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterErrorMetricMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	var queries []metricQuery
	open := map[string]bool{}
	build := func(q string, fixture func(*queryplan.Plan) metricFixture) {
		expr, err := logql.Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		queryplan.Resolve(p)
		mq := metricQuery{q: q, id: queryID("logql", q), plan: p, routes: map[string]map[string]*lower.QueryRoute{}}
		mq.reqs = metricRequests(q, firstRangeOf(p.Root))
		mq.fix = fixture(p)
		queries = append(queries, mq)
	}
	for _, q := range numericFilterErrorQueries {
		build(q, numericFilterErrorFixture)
	}
	openList := make([]string, 0, len(numericFilterErrorOpenQueries))
	for q := range numericFilterErrorOpenQueries {
		openList = append(openList, q)
	}
	sort.Strings(openList)
	for _, q := range openList {
		open[q] = true
		if strings.Contains(q, "| json") {
			build(q, numericFilterErrorFixture) // a parsed field: the fixture with one failing line per window
		} else {
			build(q, buildMetricFixture)
		}
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, numericFilterErrorMetricPath, queries)
	}
	answers := readMetricAnswersFrom(t, numericFilterErrorMetricPath)
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("%s: the recorded answers are stale: record them with LVP_RUN_ORACLES=1", mq.q)
		}
		differs, failed := false, false
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: no recorded VictoriaLogs answer for %s", prof.name, mr.kind, mq.q, missing[0])
				}
				failed = failed || loki.Status == 400
				for class, example := range compareMetric(loki, run).classes {
					differs = true
					if !open[mq.q] {
						t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, class, example)
					}
				}
			}
		}
		if !open[mq.q] && !failed && !strings.Contains(mq.q, "__error__") {
			t.Errorf("%s: Loki answers no request with 400: the fixture must make a window fail", mq.q)
		}
		if open[mq.q] && !differs {
			t.Errorf("%s (%s) answers as Loki does on every request: move it to numericFilterErrorQueries", mq.q, numericFilterErrorOpenQueries[mq.q])
		}
	}
}
