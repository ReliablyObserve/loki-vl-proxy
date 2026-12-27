package querycorpus_test

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The Loki differential of a nest of levels the proxy evaluates itself (semantics/stddev-stdvar-nested-or-binary): a
// stddev or stdvar under another vector aggregation or a ranking, a ranking under a stddev or stdvar, and either under
// label_replace calls or a binary operation. Real Loki (the engine oracle, test/oracle/loki) and real VictoriaLogs (the
// serve oracle, test/oracle/vl, v1.56.0 and v1.49.0) over the same data, through the proxy's real query and
// query_range handlers, as the metric differential runs them (plan_loki_vl_metric_diff_test.go).
//
//   - Data (nestedFixture): three apps of two, three and one pods, each pod on a line rate of its own (so the groups'
//     deviations differ and no ranking cuts a tie), and a stretch without lines on one pod of the three-pod app (a
//     group's members change from one step to the next).
//   - Requests (metricRequests): an instant query, and query_range with the step equal to the range, a fifth of it
//     and three times it.
//   - Shapes: every nest the route serves (lower.NestedEvaluated), over count_over_time (on a five-minute and, with a
//     line filter, a ten-minute range) and bytes_over_time; and the controls the evaluated route takes as one
//     evaluation (a lone stddev, a stddev over a sum), which the route must leave alone. The nests Loki
//     answers otherwise from one request to the next (a tie at a ranking's cut under a stddev by labels, fractional
//     operands) are held by TestNestedEvaluatedRandomChoicesAreLokis, the series limit by
//     TestNestedEvaluatedSeriesLimitMatchesLoki.
//
// The answers are recorded (nestedAnswersPath; LVP_RUN_ORACLES=1 records them again). Every run must match Loki.

const nestedAnswersPath = "testdata/nested-evaluated-loki-diff.jsonl.gz"

// nestedShapes are the query shapes, %s the function (stddev or stdvar), X the operand.
var nestedShapes = []string{
	`sum(%s by (app) (X))`,
	`avg(%s by (app) (X))`,
	`count(%s by (app) (X))`,
	`max by (app) (%s without (pod) (X))`,
	`min(%s by (app) (X))`,
	`stddev(%s by (app) (X))`,
	`topk(2, %s by (app) (X))`,
	`bottomk(1, %s by (app) (X))`,
	`sort_desc(%s by (app) (X))`,
	`sort(%s by (app) (X))`,
	`sum(topk(2, %s by (app) (X)))`,
	`sum(sort_desc(%s by (app) (X)))`,
	`%s(topk(3, X))`,
	`label_replace(%s by (app) (X), "a", "$1", "app", "(.*)")`,
	`label_replace(sum(%s by (app) (X)), "a", "x", "", "")`,
	`sum by (app) (%s by (app, pod) (X))`,
	// A nest under a binary operation, served as the operand's own request.
	`sum(%s by (app) (X)) / 2`,
	// Controls the evaluated route takes as one evaluation.
	`%s by (app) (X)`,
	`%s(sum by (app) (X))`,
}

// nestedNotRoot is how many shapes at the end of nestedShapes are not a nest at the root.
const nestedNotRoot = 3

// nestedOperands are the operands X.
var nestedOperands = []string{
	`count_over_time({env="nest"}[5m])`,
	`count_over_time({env="nest"} |= "tick" [10m])`,
	`bytes_over_time({env="nest"}[5m])`,
}

// Nests over an unwrapped stream label, which Loki takes out of the series: the ranked and folded level below reads
// one series per stream without it (semantics/unwrap-stream-label-dropped-from-series), over unwrapDroppedFixture.
var (
	nestedUnwrapOperands = []string{
		`sum_over_time({app=~"us|uscol"} | unwrap pod [5m])`,
		`max_over_time({app=~"us|uscol"} | unwrap pod [5m])`,
	}
	nestedUnwrapShapes = []string{
		`sum(stddev by (app) (X))`,
		`topk(2, stdvar by (app) (X))`,
		`stddev(topk(3, X))`,
		`sum(sort_desc(stddev by (app) (X)))`,
		`max(stddev without (host) (X))`,
		`label_replace(stddev by (app) (X), "a", "$1", "app", "(.*)")`,
	}
)

// nestedQueries are the differential's queries over nestedFixture and the unwraps over theirs.
func nestedQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := nestedFixture()
	var out []metricQuery
	for _, x := range nestedOperands {
		for _, fn := range []string{"stddev", "stdvar"} {
			for i, shape := range nestedShapes {
				q := strings.ReplaceAll(fmt.Sprintf(shape, fn), "X", x)
				p, err := planOfText(q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				if _, nest := lower.NestedEvaluated(p.Root); nest != (i < len(nestedShapes)-nestedNotRoot) {
					t.Fatalf("%s: lower.NestedEvaluated = %v", q, nest)
				}
				out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
			}
		}
	}
	unwrapped := unwrapDroppedFixture()
	for _, x := range nestedUnwrapOperands {
		for _, shape := range nestedUnwrapShapes {
			q := strings.ReplaceAll(shape, "X", x)
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			if _, nest := lower.NestedEvaluated(p.Root); !nest {
				t.Fatalf("%s: not a nest the route serves", q)
			}
			out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: unwrapped, reqs: metricRequests(q, firstRangeOf(p.Root))})
		}
	}
	return out
}

// nestedFixture is the data of every query: six streams of env=nest.
func nestedFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"env": "nest", "app": "api", "pod": "a", "service_name": "api"},
		{"env": "nest", "app": "api", "pod": "b", "service_name": "api"},
		{"env": "nest", "app": "web", "pod": "c", "service_name": "web"},
		{"env": "nest", "app": "web", "pod": "d", "service_name": "web"},
		{"env": "nest", "app": "web", "pod": "e", "service_name": "web"},
		{"env": "nest", "app": "db", "pod": "f", "service_name": "db"},
	}}
	// A line every period of its stream: the counts per window differ between the pods of an app.
	periods := []time.Duration{17 * time.Second, 41 * time.Second, 13 * time.Second, 29 * time.Second, 71 * time.Second, 37 * time.Second}
	first := metricEnd.Add(-(metricWindow + 20*time.Minute))
	gapFrom, gapTo := metricEnd.Add(-33*time.Minute), metricEnd.Add(-21*time.Minute)
	for s := range f.Streams {
		for i := 0; ; i++ {
			// Each stream on a phase of its own, half a millisecond past a millisecond (every bound and step is whole
			// milliseconds, so no line sits on a window edge).
			at := first.Add(time.Duration(i)*periods[s] + time.Duration(s)*3*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			if s == 3 && !at.Before(gapFrom) && at.Before(gapTo) {
				continue
			}
			line := "tick " + strings.Repeat("x", (i*31+s*7)%23)
			metadata := map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line, Metadata: metadata})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// TestNestedEvaluatedLevelsMatchLoki replays the recorded answers through the handlers and holds every run to Loki's
// answer: the proxy serves each nest level by level (lower.NestedEvaluated, with the query-plan lowering on, its
// default), a nest under a binary operation as that operand's request, and the controls on the evaluated route.
//
// conformance: semantics/stddev-stdvar-nested-or-binary
func TestNestedEvaluatedLevelsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := nestedQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, nestedAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, nestedAnswersPath)
	runs, match := 0, 0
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
				runs++
				d := compareMetric(loki, run)
				if len(d.classes) == 0 {
					match++
					continue
				}
				for c, ex := range d.classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
				}
			}
		}
	}
	t.Logf("nested evaluated levels against Loki: %d of %d runs match", match, runs)
}
