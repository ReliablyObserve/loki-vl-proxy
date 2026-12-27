package querycorpus_test

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The series limit of a nest of evaluated levels (semantics/stddev-stdvar-nested-or-binary, limits/series-limit-error):
// real Loki and the proxy at the same limit over three apps of six pods, with the series of the deepest
// level, of a level between, or of the final answer over it. Loki's engine counts max_query_series on the final answer
// alone (at any step, or over the steps of a range); every run must match it: the answer, or the status, the
// Content-Type and every byte of the error's body.

const (
	nestedLimitAnswersPath = "testdata/nested-evaluated-series-limit-loki-diff.jsonl.gz"
	nestedSeriesLimit      = 2
)

// nestedLimitShapes are the shapes, X the operand, by the level whose series pass the limit.
var nestedLimitShapes = []struct{ over, query string }{
	{"deepest", `sum(stddev by (app) (X))`},
	{"deepest", `count(stdvar by (app, pod) (X))`},
	{"deepest", `topk(2, stddev by (app) (X))`},
	{"deepest", `bottomk(1, stdvar by (app) (X))`},
	{"deepest", `sum(topk(2, stddev by (app) (X)))`},
	{"deepest", `label_replace(sum(stddev by (app) (X)), "a", "x", "", "")`},
	{"between", `sum(max by (app) (stddev by (app, pod) (X)))`},
	{"between", `sum(sort(stddev by (app) (X)))`},
	{"between", `count(topk(3, stddev by (app) (X)))`},
	{"between", `stddev(topk(3, X))`},
	{"between", `stddev(max by (app) (stdvar by (app, pod) (X)))`},
	{"final", `sort(stddev by (app) (X))`},
	{"final", `topk(3, stddev by (app) (X))`},
	{"final", `sum by (app) (stddev by (app, pod) (X))`},
	{"final", `label_replace(stddev by (app) (X), "a", "$1", "app", "(.*)")`},
	{"final", `label_replace(topk(3, stddev by (app) (X)), "a", "$1", "app", "(.*)")`},
	// Under a binary operation, and as the operand of one an aggregation reduces.
	{"deepest", `sum(stddev by (app) (X)) / 2`},
	{"final", `sum by (app) (stddev by (app, pod) (X)) / 2`},
	{"between", `count(sum by (app) (stddev by (app, pod) (X)) >= 0)`},
	// Controls the evaluated route takes as one evaluation.
	{"final", `stddev by (app) (X)`},
	{"deepest", `stddev(sum by (app) (X))`},
}

// nestedLimitOperands are deepest levels other routes read, each asked with the first shape of every level.
var nestedLimitOperands = []string{
	`rate({env="nest"}[5m])`,
	`bytes_over_time({env="nest"}[5m])`,
	`count_over_time({env="nest"} | logfmt [5m])`,
	`count_over_time({env="nest"} | logfmt | n > 1 [5m])`,
	`sum_over_time({env="nest"} | logfmt | unwrap n [5m])`,
	`max_over_time({env="nest"} | logfmt n="n" | unwrap n [5m])`,
	`quantile_over_time(0.5, {env="nest"} | logfmt | unwrap n [5m])`,
	`count_over_time({env="nest"} | pattern "n=<n> user=<user>" [5m])`,
	`sum by (app, pod) (count_over_time({env="nest"}[5m]))`,
	`sum by (app, pod, user) (count_over_time({env="nest"} | logfmt [5m]))`,
}

type nestedLimitRow struct{ over, query string }

func nestedLimitRows() []nestedLimitRow {
	var out []nestedLimitRow
	for _, s := range nestedLimitShapes {
		out = append(out, nestedLimitRow{s.over, strings.ReplaceAll(s.query, "X", nestedOperands[0])})
	}
	for _, x := range nestedLimitOperands {
		seen := map[string]bool{}
		for _, over := range []string{"deepest", "between", "final"} {
			for _, s := range nestedLimitShapes {
				if s.over == over && !seen[over] {
					seen[over] = true
					out = append(out, nestedLimitRow{over, strings.ReplaceAll(s.query, "X", x)})
				}
			}
		}
	}
	return out
}

// nestedLimitFixture is nestedFixture with lines a parser reads: a number and one of three users.
func nestedLimitFixture() metricFixture {
	f := nestedFixture()
	for i := range f.Entries {
		f.Entries[i].Line = "n=" + strconv.Itoa(i%5) + " user=u" + strconv.Itoa(i%3)
	}
	return f
}

func nestedLimitQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := nestedLimitFixture()
	var out []metricQuery
	for _, s := range nestedLimitRows() {
		q := s.query
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		for i := range reqs {
			reqs[i].seriesLimit = nestedSeriesLimit
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: nestedSeriesLimit})
	}
	return out
}

// TestNestedEvaluatedSeriesLimitMatchesLoki replays the recorded answers through the handlers at the same limit.
//
// conformance: semantics/stddev-stdvar-nested-or-binary, limits/series-limit-error
func TestNestedEvaluatedSeriesLimitMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := nestedLimitQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, nestedLimitAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, nestedLimitAnswersPath)
	refused, rows := map[string]int{}, nestedLimitRows()
	for i, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		over := rows[i].over
		for _, mr := range mq.reqs {
			loki := rec.Loki[mr.kind]
			// The rule itself: Loki refuses only an answer whose final series pass the limit.
			switch {
			case loki.Status == 200:
			case loki.Status == 400 && loki.HTTP != nil && strings.HasPrefix(loki.HTTP.Body, "maximum number of series (2) reached for a single query;"):
				refused[over]++
			default:
				t.Fatalf("%s %s: Loki answers %d %q", mr.kind, mq.q, loki.Status, loki.Error)
			}
			if over == "final" && loki.Status != 400 {
				t.Errorf("%s %s: Loki answers %d over the limit", mr.kind, mq.q, loki.Status)
			}
			for _, prof := range diffProfiles() {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				if own := run.header.Get("X-Loki-VL-Own-Limit"); own != "" {
					t.Errorf("%s %s %s: X-Loki-VL-Own-Limit %q on Loki's own limit", prof.name, mr.kind, mq.q, own)
				}
				for c, ex := range compareMetric(loki, run).classes {
					t.Errorf("%s %s %s (%s over): %s: %s", prof.name, mr.kind, mq.q, over, c, ex)
				}
			}
		}
	}
	t.Logf("requests Loki refuses, by the level over the limit: %v", refused)
}
