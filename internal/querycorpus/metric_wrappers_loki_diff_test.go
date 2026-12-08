package querycorpus_test

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// The Loki differential of metric wrappers: real Loki (the engine oracle, test/oracle/loki) and real VictoriaLogs (the
// serve oracle, test/oracle/vl, v1.54.0 and v1.49.0) over the same data, through the proxy's real query and query_range
// handlers, as the metric differential runs them (plan_loki_vl_metric_diff_test.go).
//
// Every metric expression is a metric for Loki, whatever wraps it: a vector aggregation over a label_replace call, a
// ranking or a binary operation over such an aggregation, a label_replace around it, and a ranking over a range
// aggregation whose pipeline keeps labels. Loki answers each as an instant query and as a range query. The generator
// wraps each leaf (metricWrapperLeaves: a range aggregation with and without a parser, a keep, a drop, a line_format,
// an unpack, an offset, a grouped extraction and a leaf whose lines the parser rejects in part of the hour) in each
// wrapper (metricWrapperShapes). Every run must answer Loki's status; an error Loki's text; an answer Loki's series and
// values (compareMetric). A run that differs is listed in metricWrapperKnown with the registry case that holds the
// difference open; a listed run that matches fails too, so the list only shrinks.
//
// The proxy runs with -max-stats-query-series 500 and Loki with max_query_series 500 (metricQuery.maxSeries): the
// high-cardinality leaf answers 600 series under the label_replace, which the outer aggregation folds into one.
//
//   - Data: metricWrapperFixture, the streams of the parser error differential (parserErrorFixture) and a stream of
//     600 distinct values of one JSON key (job=hc).
//   - Requests: metricRequests (an instant query and three query_range steps).
//
// The answers are recorded (metricWrapperAnswersPath; LVP_RUN_ORACLES=1 records them again, with LVP_RECORD_PACE=1s).
// LVP_WRAPPER_VERDICTS=<file> writes one line per run (profile, request kind, query, status, VictoriaLogs requests,
// verdict) for the pull request's Loki vs main vs PR table.

const metricWrapperAnswersPath = "testdata/metric-wrappers-loki-diff.jsonl.gz"

// metricWrapperLeaves are the range aggregations the wrappers run over, %[1]s.
var metricWrapperLeaves = []string{
	`count_over_time({job="ok"}[1m])`,
	`rate({job="ok", enc="json"} | json [1m])`,
	`count_over_time({job="ok", enc="json"} | json | keep app, status [1m])`,
	`count_over_time({job="sp", enc="logfmt"} |= "msg=ok" | logfmt | drop n [1m])`,
	`count_over_time({job="ok"} | line_format "{{.app}}" [1m])`,
	`count_over_time({job="ok", enc="json"} | unpack [1m])`,
	`sum by (app) (count_over_time({job="ok"}[1m] offset 5m))`,
	`sum by (q) (count_over_time({job="ok", enc="json"} | json q="msg" [1h]))`,
	`count_over_time({job="sp", enc="json"} | json | keep app, status [1m])`,
}

// metricWrapperShapes are the wrappers, %[1]s the leaf.
var metricWrapperShapes = []string{
	// controls: the shapes main answers
	`%[1]s`,
	`sort(%[1]s)`,
	`sort_desc(%[1]s)`,
	`topk(2, %[1]s)`,
	`label_replace(%[1]s, "n", "$1", "app", "(.*)")`,
	`sort(label_replace(%[1]s, "n", "$1", "app", "(.*)"))`,
	// a vector aggregation over a label_replace call
	`sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)"))`,
	`count by (n) (label_replace(%[1]s, "n", "x", "", ""))`,
	`max(label_replace(%[1]s, "n", "$1", "app", "(.*)"))`,
	`min by (app) (label_replace(%[1]s, "n", "x", "", ""))`,
	`avg without (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)"))`,
	`sum(sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")))`,
	`sum by (n) (label_replace(label_replace(%[1]s, "m", "$1", "app", "(.*)"), "n", "$1", "m", "(.)(.*)"))`,
	// ... under a ranking, a stddev, a label_replace and a binary operation
	`sort(sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")))`,
	`sort_desc(count by (n) (label_replace(%[1]s, "n", "x", "", "")))`,
	`topk(1, sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")))`,
	`bottomk(1, max by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")))`,
	`stddev(sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")))`,
	`label_replace(sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")), "m", "$1", "n", "(.*)")`,
	`sum(label_replace(%[1]s, "n", "x", "", "")) * 2`,
	`sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")) > 0`,
	`sum by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)")) / on (n) count by (n) (label_replace(%[1]s, "n", "$1", "app", "(.*)"))`,
}

// metricWrapperHighCardinality are the queries over the high-cardinality stream: an outer aggregation folds the 600
// series of the label_replace operand into fewer than the series limit.
var metricWrapperHighCardinality = []string{
	`sum by (q) (count_over_time({job="hc"} | json q="q" [1h]))`,
	`count by (n) (label_replace(sum by (q) (count_over_time({job="hc"} | json q="q" [1h])), "n", "x", "", ""))`,
	`count(label_replace(sum by (q) (count_over_time({job="hc"} | json q="q" [1h])), "n", "x", "", ""))`,
	`sort(count by (n) (label_replace(sum by (q) (count_over_time({job="hc"} | json q="q" [1h])), "n", "x", "", "")))`,
}

// metricWrapperExtras are the other metric expressions whose translation is no VictoriaLogs stats query: constants on
// query_range, label_replace calls around a constant and around a ranking of a stddev, a stddev over a label_replace
// call; and the routes the resolver decides from the tree (queryplan resolve_route.go): a ranking or stddev of a
// stddev, and sort and sort_desc as binary operands.
var metricWrapperExtras = []string{
	`vector(1)`,
	`1`,
	`vector(2) * 3`,
	`label_replace(vector(1), "n", "x", "", "")`,
	`sum(label_replace(vector(1), "n", "x", "", ""))`,
	`label_replace(topk(2, stddev by (app) (count_over_time({job="ok"}[1m]))), "n", "$1", "app", "(.*)")`,
	`label_replace(sort_desc(stddev by (app) (count_over_time({job="ok"}[1m]))), "n", "$1", "app", "(.*)")`,
	`stddev by (n) (label_replace(count_over_time({job="ok"}[1m]), "n", "$1", "app", "(.*)"))`,
	`sum by (n) (label_replace(count_over_time({job="ok"}[1m]), "n", "$1", "app", "(.*)")) or vector(0)`,
	// the binary operation of the shapes without the label_replace calls, with the offset leaf
	`sum by (app) (count_over_time({job="ok"}[1m] offset 5m)) / on (app) count by (app) (count_over_time({job="ok"}[1m] offset 5m))`,
	// a ranking, stddev or stdvar of a stddev or stdvar (queryplan RuleDeviationOperand)
	`topk(2, stddev by (app) (count_over_time({job="ok"}[1m])))`,
	`sort_desc(stddev by (app) (count_over_time({job="ok"}[1m])))`,
	`bottomk(1, stdvar by (app) (count_over_time({job="ok"}[1m])))`,
	`sum(topk(2, stddev by (app) (count_over_time({job="ok"}[1m]))))`,
	`stddev(stddev by (app) (count_over_time({job="ok"}[1m])))`,
	// sort and sort_desc as binary operands, which the binary route prints with a blank before the parenthesis
	// (queryplan RouteRank)
	`sort_desc(sum by (app) (count_over_time({job="ok"}[1m]))) * 2`,
	`2 * sort(sum by (app) (count_over_time({job="ok"}[1m])))`,
	`sort(sum by (app) (count_over_time({job="ok"}[1m]))) > 0`,
	`sort_desc(sum by (app) (count_over_time({job="ok"}[1m]))) / on (app) sort(count by (app) (count_over_time({job="ok"}[1m])))`,
}

// The open differences the matrix meets outside the wrappers it proves, each held by its own case. They are the same on
// main: the leaf or the operation answers them alone too.
const (
	// parsedIdentity: a ranking or a label_replace directly over a range aggregation after | json keeps the stream's
	// series where Loki keeps the parsed labels (or, after a keep, only the kept ones).
	parsedIdentity = "semantics/ranked-parser-metric-identity-residual"
	// parsedDetectedLevel: the detected_level of a series after | unpack or | logfmt is not the one Loki stored; an
	// aggregation over a label_replace call whose answer would keep it behind | json, | logfmt or | unpack is not served
	// (queryplan parsedLevelKept: Loki's 500 for a query the proxy does not serve, as on main).
	parsedDetectedLevel = "semantics/detected-level-labels-after-parser"
	// binaryOffsetGrid: a binary operation of offset operands at a step over the range moves one point of the grid; a
	// fold over a label_replace call as its operand is not served there (internal/proxy offGridBinaryOperand: Loki's 500
	// for a query the proxy does not serve, as on main).
	binaryOffsetGrid = "semantics/binary-offset-step-over-range-grid"
)

// metricWrapperKnown are the runs that differ from Loki, by query and request kind, with the registry case holding
// the difference open (the same runs on VictoriaLogs v1.49.0 and v1.54.0).
var metricWrapperKnown = func() map[string]map[string]string {
	known := map[string]map[string]string{}
	for _, row := range []struct {
		q, id string
		kinds []string
	}{
		// binaryOffsetGrid
		{"sum by (app) (count_over_time({job=\"ok\"}[1m] offset 5m)) / on (app) count by (app) (count_over_time({job=\"ok\"}[1m] offset 5m))", binaryOffsetGrid, []string{"step>range"}},
		{"sum by (n) (label_replace(sum by (app) (count_over_time({job=\"ok\"}[1m] offset 5m)), \"n\", \"$1\", \"app\", \"(.*)\")) / on (n) count by (n) (label_replace(sum by (app) (count_over_time({job=\"ok\"}[1m] offset 5m)), \"n\", \"$1\", \"app\", \"(.*)\"))", binaryOffsetGrid, []string{"step>range"}},
		// parsedDetectedLevel
		{"avg without (n) (label_replace(count_over_time({job=\"ok\", enc=\"json\"} | unpack [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"avg without (n) (label_replace(rate({job=\"ok\", enc=\"json\"} | json [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"avg without (n) (label_replace(count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m])", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"label_replace(count_over_time({job=\"ok\", enc=\"json\"} | unpack [1m]), \"n\", \"$1\", \"app\", \"(.*)\")", parsedDetectedLevel, []string{"step<range", "step>range"}},
		{"label_replace(count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m]), \"n\", \"$1\", \"app\", \"(.*)\")", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"sort(count_over_time({job=\"ok\", enc=\"json\"} | unpack [1m]))", parsedDetectedLevel, []string{"step<range", "step>range"}},
		{"sort(count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m]))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"sort(label_replace(count_over_time({job=\"ok\", enc=\"json\"} | unpack [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedDetectedLevel, []string{"step<range", "step>range"}},
		{"sort(label_replace(count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"sort_desc(count_over_time({job=\"ok\", enc=\"json\"} | unpack [1m]))", parsedDetectedLevel, []string{"step<range", "step>range"}},
		{"sort_desc(count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m]))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		{"topk(2, count_over_time({job=\"sp\", enc=\"logfmt\"} |= \"msg=ok\" | logfmt | drop n [1m]))", parsedDetectedLevel, []string{"instant", "step=range", "step<range", "step>range"}},
		// parsedIdentity
		{"sort(label_replace(count_over_time({job=\"ok\", enc=\"json\"} | json | keep app, status [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedIdentity, []string{"step=range", "step<range", "step>range"}},
		{"sort(label_replace(count_over_time({job=\"sp\", enc=\"json\"} | json | keep app, status [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedIdentity, []string{"instant"}},
		{"sort(label_replace(rate({job=\"ok\", enc=\"json\"} | json [1m]), \"n\", \"$1\", \"app\", \"(.*)\"))", parsedIdentity, []string{"step=range", "step<range", "step>range"}},
		{"sort(rate({job=\"ok\", enc=\"json\"} | json [1m]))", parsedIdentity, []string{"step=range", "step<range", "step>range"}},
		{"sort_desc(rate({job=\"ok\", enc=\"json\"} | json [1m]))", parsedIdentity, []string{"step=range", "step<range", "step>range"}},
		{"topk(2, count_over_time({job=\"ok\", enc=\"json\"} | json | keep app, status [1m]))", parsedIdentity, []string{"step=range", "step<range", "step>range"}},
		{"topk(2, rate({job=\"ok\", enc=\"json\"} | json [1m]))", parsedIdentity, []string{"step=range", "step<range", "step>range"}},
	} {
		known[row.q] = map[string]string{}
		for _, kind := range row.kinds {
			known[row.q][kind] = row.id
		}
	}
	return known
}()

// metricWrapperQueries are the differential's queries over metricWrapperFixture.
func metricWrapperQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := metricWrapperFixture()
	var out []metricQuery
	seen := map[string]bool{}
	add := func(q string) {
		if seen[q] {
			return
		}
		seen[q] = true
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		if _, scalar := p.Root.(*queryplan.Scalar); scalar {
			// An instant number is a scalar stamped by Loki's query frontend in milliseconds, which the engine oracle
			// does not run (internal/proxy TestInstantConstantsCarrySecondsTimestamps holds it): its range requests only.
			reqs = reqs[1:]
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, maxSeries: 500})
	}
	for _, leaf := range metricWrapperLeaves {
		for _, w := range metricWrapperShapes {
			add(fmt.Sprintf(w, leaf))
		}
	}
	for _, q := range append(append([]string(nil), metricWrapperHighCardinality...), metricWrapperExtras...) {
		add(q)
	}
	return out
}

// metricWrapperFixture is parserErrorFixture with a stream of 600 lines, each a distinct value of the JSON key q.
func metricWrapperFixture() metricFixture {
	f := parserErrorFixture()
	stream := len(f.Streams)
	f.Streams = append(f.Streams, map[string]string{"job": "hc", "enc": "json", "app": "api", "pod": "m", "service_name": "api"})
	first := metricEnd.Add(-metricWindow)
	for i := 0; i < 600; i++ {
		at := first.Add(time.Duration(i)*6*time.Second + 2*time.Second + 500*time.Microsecond)
		f.Entries = append(f.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: `{"q":"query-` + strconv.Itoa(i) + `","msg":"ok"}`, Metadata: map[string]string{"detected_level": "info"}})
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// TestMetricWrappersMatchLoki replays the recorded answers through the handlers and holds every run to Loki's
// status, error text, series and values, or to its listed difference.
//
// conformance: semantics/label-replace-aggregation-over-transform, semantics/sort-over-keep-read-as-log-query, semantics/label-replace-around-vector, semantics/binary-offset-step-over-range-grid, semantics/ranking-over-stddev-stdvar, semantics/operand-printed-sort-spelling-not-routed
func TestMetricWrappersMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := metricWrapperQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, metricWrapperAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, metricWrapperAnswersPath)
	type row struct{ match, runs int }
	table := map[string]*row{}
	seenKnown := map[string]bool{}
	ties := 0
	var verdicts strings.Builder
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				diff := metricWrapperDiffText(compareMetric(loki, run))
				ranked := strings.Contains(mq.q, "topk") || strings.Contains(mq.q, "bottomk")
				if diff != "" && ranked && rankedTieOnly(loki, run) {
					// Loki breaks a tie at the k-th place by the order of a Go map: any tied series is its answer.
					diff, ties = "", ties+1
				}
				if loki.Status != 200 {
					// Loki names one failing series of its choice in a pipeline error: held to its form (parserErrorDiff).
					diff = parserErrorDiff(loki, run, false)
				}
				key := prof.name + " " + mr.kind
				if table[key] == nil {
					table[key] = &row{}
				}
				table[key].runs++
				known := metricWrapperKnown[mq.q][mr.kind]
				seenKnown[mq.q+"\x00"+mr.kind] = true
				verdict := "match"
				switch {
				case diff == "" && known != "":
					t.Errorf("%s %s %s matches Loki: remove it from metricWrapperKnown (%s)", prof.name, mr.kind, mq.q, known)
				case diff == "":
					table[key].match++
				case known == "":
					verdict = "DIFF " + diff
					t.Errorf("%s %s %s: %s", prof.name, mr.kind, mq.q, diff)
				default:
					verdict = "known " + known
				}
				fmt.Fprintf(&verdicts, "%s\t%s\t%s\tloki=%d\tproxy=%d\tvl_calls=%d\t%s\n", prof.version, mr.kind, mq.q, loki.Status, run.status, len(answerRequests(run.sent)), verdict)
			}
		}
	}
	for q, kinds := range metricWrapperKnown {
		for kind := range kinds {
			if !seenKnown[q+"\x00"+kind] {
				t.Errorf("metricWrapperKnown lists %s %s, which the differential does not run", kind, q)
			}
		}
	}
	if path := os.Getenv("LVP_WRAPPER_VERDICTS"); path != "" {
		if err := os.WriteFile(path, []byte(verdicts.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	keys := make([]string, 0, len(table))
	for k := range table {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "\n  %-36s %4d of %4d match Loki", k, table[k].match, table[k].runs)
	}
	t.Logf("metric wrappers against Loki (%d queries, %d runs matched by a tie at the k-th place):%s", len(queries), ties, b.String())
}

// metricWrapperDiffText is a run's difference classes with an example each, "" when the run matches Loki.
func metricWrapperDiffText(d metricDiff) string {
	if len(d.classes) == 0 {
		return ""
	}
	classes := make([]string, 0, len(d.classes))
	for c, example := range d.classes {
		classes = append(classes, c+" ("+example+")")
	}
	sort.Strings(classes)
	return strings.Join(classes, "; ")
}
