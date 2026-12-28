package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"os"
	"slices"
	"strings"
	"testing"
)

// The Loki differential of a ranking or a label_replace over a sum over time at the root of a parser
// (semantics/unwrap-bare-root-sum-series): the operand is evaluated as a query of its own, so it names Loki's series
// (one per stream and set of parsed labels, less the unwrapped one) and the ranking keeps Loki's. The data, the
// requests and the replay are those of the bare root bucket merge differential (bare_root_bucket_merge_loki_diff_test.go):
// real Loki (the engine oracle) and real VictoriaLogs (v1.49.0 and v1.54.0) over the same lines, through the proxy's
// real handlers. The answers are recorded (LVP_RUN_ORACLES=1 records them again).

const rootSumRankedAnswersPath = "testdata/root-sum-ranked-loki-diff.jsonl.gz"

var rootSumRankedShapes = []string{
	`topk(3, %s)`,
	`bottomk(2, %s)`,
	`sort_desc(%s)`,
	`sort(%s)`,
	`label_replace(%s, "route_copy", "$1", "route", "(.*)")`,
	`topk(2, label_replace(%s, "route_copy", "$1", "route", "(.*)"))`,
}

var rootSumRankedOperands = []string{
	`sum_over_time({job="br"} | json | unwrap duration_ms [5m])`,
	`sum_over_time({job="bl"} | logfmt | unwrap duration_ms [5m])`,
	`sum_over_time({job="bp"} | json | unwrap duration_ms [5m])`,
	`sum_over_time({job="br"} | json | status="500" | unwrap duration_ms [5m])`,
}

func rootSumRankedQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := bareRootFixture()
	var out []metricQuery
	for _, shape := range rootSumRankedShapes {
		for _, operand := range rootSumRankedOperands {
			q := fmt.Sprintf(shape, operand)
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
		}
	}
	return out
}

// TestRootSumRankedMatchesLoki replays the recorded answers through the handlers and holds every run to Loki's answer:
// the same series (their labels), the same points.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestRootSumRankedMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := rootSumRankedQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, rootSumRankedAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, rootSumRankedAnswersPath)
	nonEmpty := 0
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
				if res, err := decodeMetricBody(loki.Body); loki.Status == 200 && err == nil && len(res.series) > 0 {
					nonEmpty++
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				d := compareMetric(loki, run)
				for c, ex := range d.classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
				}
			}
		}
	}
	if nonEmpty < len(queries)*len(metricKinds())*len(diffProfiles())/2 {
		t.Errorf("only %d of the runs have a non-empty Loki answer", nonEmpty)
	}
}

const rootSumErrorSeriesEvidencePath = "testdata/root-sum-error-series-loki-nondeterminism.json"

// rootSumErrorSeriesObserved reads the answers Loki gave to a row whose named error series varies between runs on
// identical inputs: the key is the query, the request kind and the data hash.
func rootSumErrorSeriesObserved(t *testing.T) map[string][]string {
	t.Helper()
	raw, err := os.ReadFile(rootSumErrorSeriesEvidencePath)
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Queries []struct {
			Q        string `json:"q"`
			Inputs   string `json:"inputs"`
			Kind     string `json:"kind"`
			Observed []struct {
				Error string `json:"error"`
			} `json:"observed"`
		} `json:"queries"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, q := range file.Queries {
		key := q.Q + "\x00" + q.Kind + "\x00" + q.Inputs
		for _, o := range q.Observed {
			out[key] = append(out[key], o.Error)
		}
	}
	return out
}

func rootSumEarlierJSON(id string) bool {
	return id == "q-cc6eab765014" || id == "q-b795a1b5d886"
}

// A malformed JSON line with stored duration_ms=3 is visible on the three
// range grids, before the rejected "abc" conversion. Only the conversion
// falls inside the instant window. Keep the entire recorded series and error.
// conformance: semantics/unwrap-bare-root-sum-series, semantics/unwrap-conversion-error
func TestRootSumEarlierJSONMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	answers := readMetricAnswers(t)
	observed := rootSumErrorSeriesObserved(t)
	checked := 0
	for _, mq := range metricDiffQueries(t).queries {
		if !rootSumEarlierJSON(mq.id) {
			continue
		}
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("missing or stale recording for %s", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				want := rec.Loki[mr.kind]
				kind := "JSONParserErr"
				if mr.instant {
					kind = "SampleExtractionErr"
				}
				if want.Status != 400 || !strings.Contains(want.Error, "pipeline error: '"+kind+"'") {
					t.Fatalf("%s %s: unexpected Loki error %d %q", mq.id, mr.kind, want.Status, want.Error)
				}
				for _, off := range []bool{false, true} {
					mr.loweringOff = off
					run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s %s loweringOff=%t: missing VictoriaLogs answers %v", mq.id, prof.name, mr.kind, off, missing)
					}
					// Where Loki's named error series varies between runs, the proxy's answer is one Loki gave.
					seen := observed[mq.q+"\x00"+mr.kind+"\x00"+mq.inputsHash()]
					if len(seen) > 0 && !slices.Contains(seen, want.Error) {
						t.Fatalf("%s %s: the recorded Loki answer is not among the observed ones", mq.id, mr.kind)
					}
					if run.status != want.Status || (run.body != want.Error && !slices.Contains(seen, run.body)) {
						t.Errorf("%s %s %s loweringOff=%t: proxy %d %q, Loki %d %q", mq.id, prof.name, mr.kind, off, run.status, run.body, want.Status, want.Error)
					}
					checked++
				}
			}
		}
	}
	if checked != 32 {
		t.Fatalf("checked %d, want 32", checked)
	}
}
