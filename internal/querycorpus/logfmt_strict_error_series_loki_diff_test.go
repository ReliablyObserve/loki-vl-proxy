package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// logfmtStrictErrorSeriesPath holds, for each request of the rows below, every distinct answer Loki's engine wrote
// over logfmtStrictErrorSeriesRuns identical requests.
const logfmtStrictErrorSeriesPath = "testdata/logfmt-strict-error-series-loki.json"

const logfmtStrictErrorSeriesRuns = 40

// logfmtStrictErrorSeriesQueries are metric differential rows whose pipeline error names a series Loki chooses at
// random among those of its first failing step (quality/pipeline-error-series-chosen-at-random).
var logfmtStrictErrorSeriesQueries = []string{`count_over_time({job="kf"} | logfmt --strict [5m])`}

// lokiWroteAnswer reports whether run's answer is, to the byte (status, Content-Type, body), one of the answers Loki
// wrote for request kind of q over logfmtStrictErrorSeriesRuns identical requests (logfmtStrictErrorSeriesPath).
func lokiWroteAnswer(t *testing.T, q, kind string, run metricHandlerRun) bool {
	t.Helper()
	lokiAnswersOnce.Do(func() {
		b, err := os.ReadFile(logfmtStrictErrorSeriesPath)
		if err != nil {
			return
		}
		lokiAnswersErr = json.Unmarshal(b, &lokiAnswers)
	})
	if lokiAnswersErr != nil {
		t.Fatalf("%s: %v", logfmtStrictErrorSeriesPath, lokiAnswersErr)
	}
	got := oraclerun.EngineHTTPAnswer{Status: run.status, ContentType: run.header.Get("Content-Type"), Body: run.body}
	return slices.Contains(lokiAnswers[q][kind], got)
}

var (
	lokiAnswersOnce sync.Once
	lokiAnswers     map[string]map[string][]oraclerun.EngineHTTPAnswer
	lokiAnswersErr  error
)

// Where Loki's pipeline error names a series of its first failing step at random, the proxy's complete 400 answer
// must be one Loki writes for the same request: the recorded answers of logfmtStrictErrorSeriesRuns identical
// requests to Loki's engine over the metric differential's data, each request's distinct HTTP answers (status,
// Content-Type, every byte of the body). A proxy answer equal to one of them names a series Loki names for that
// request, so a series of Loki's first failing step, in Loki's bytes for that series. The test reports apart the
// answers equal to the metric differential's own recording (paired) and those equal to another answer Loki wrote.
// A 200 must be Loki's 200 (the metric differential compares its values).
//
// conformance: quality/pipeline-error-series-chosen-at-random, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtStrictErrorSeriesIsOneLokiNames(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	var queries []metricQuery
	for _, mq := range metricDiffQueries(t).queries {
		if slices.Contains(logfmtStrictErrorSeriesQueries, mq.q) {
			queries = append(queries, mq)
		}
	}
	if len(queries) != len(logfmtStrictErrorSeriesQueries) {
		t.Fatalf("%d of the %d rows are in the metric differential", len(queries), len(logfmtStrictErrorSeriesQueries))
	}
	// recorded[q][kind] are the distinct answers Loki wrote, in the order first written.
	recorded := map[string]map[string][]oraclerun.EngineHTTPAnswer{}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		sets := make([]oraclerun.EngineDataSet, len(queries))
		for i, mq := range queries {
			sets[i].Streams = mq.fix.lokiStreams()
			sets[i].MaxSeries = mq.maxSeries
			for _, r := range mq.reqs {
				for run := 0; run < logfmtStrictErrorSeriesRuns; run++ {
					sets[i].Requests = append(sets[i].Requests, oraclerun.EngineRequest{ID: fmt.Sprintf("%d/%s/%d", i, r.kind, run), Instant: r.instant, Form: r.form.Encode()})
				}
			}
		}
		answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), sets)
		if err != nil {
			t.Fatal(err)
		}
		for i, mq := range queries {
			recorded[mq.q] = map[string][]oraclerun.EngineHTTPAnswer{}
			for _, r := range mq.reqs {
				for run := 0; run < logfmtStrictErrorSeriesRuns; run++ {
					a := answers[fmt.Sprintf("%d/%s/%d", i, r.kind, run)]
					h := oraclerun.EngineHTTPAnswer{Status: a.Status}
					if a.HTTP != nil {
						h = *a.HTTP
					}
					if !slices.Contains(recorded[mq.q][r.kind], h) {
						recorded[mq.q][r.kind] = append(recorded[mq.q][r.kind], h)
					}
				}
			}
		}
		out, err := json.MarshalIndent(recorded, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(logfmtStrictErrorSeriesPath, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(logfmtStrictErrorSeriesPath)
	if err != nil {
		t.Fatalf("%v: record it with LVP_RUN_ORACLES=1", err)
	}
	if err := json.Unmarshal(b, &recorded); err != nil {
		t.Fatal(err)
	}
	metric := readMetricAnswersFrom(t, metricAnswersPath)
	paired, other, values := 0, 0, 0
	for _, mq := range queries {
		rec := metric[mq.q]
		if rec == nil {
			t.Fatalf("%s: the metric differential holds no answers", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				lokis := recorded[mq.q][mr.kind]
				if len(lokis) == 0 {
					t.Fatalf("%s %s: no recorded Loki answer: record them again with LVP_RUN_ORACLES=1", mr.kind, mq.q)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded", prof.name, mr.kind, mq.q, missing[0])
				}
				if lokis[0].Status == 200 {
					if run.status != 200 {
						t.Errorf("%s %s %s: answers %d, Loki 200", prof.name, mr.kind, mq.q, run.status)
					}
					values++
					continue
				}
				got := oraclerun.EngineHTTPAnswer{Status: run.status, ContentType: run.header.Get("Content-Type"), Body: run.body}
				at := slices.Index(lokis, got)
				if at < 0 {
					t.Errorf("%s %s %s: answers %d %q %q, which none of Loki's %d answers is", prof.name, mr.kind, mq.q, got.Status, got.ContentType, got.Body, len(lokis))
					continue
				}
				// The metric differential keeps Loki's error text (its HTTP body) for this row.
				if strings.TrimSpace(rec.Loki[mr.kind].Error) == strings.TrimSpace(got.Body) {
					paired++
				} else {
					other++
				}
				t.Logf("%s %s: Loki's answer %d of %d distinct", prof.name, mr.kind, at+1, len(lokis))
			}
		}
	}
	t.Logf("%d errors equal to the paired recording, %d equal to another answer Loki wrote for the request (a series of its first failing step, its bytes); %d answers with values", paired, other, values)
	if paired+other == 0 {
		t.Fatal("no error answer compared")
	}
}
