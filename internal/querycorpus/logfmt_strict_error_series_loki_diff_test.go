package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// logfmtStrictErrorSeriesPath holds, for each row below, every distinct answer Loki's engine wrote to each request
// kind over logfmtStrictErrorSeriesRuns identical requests, and the row's lines that Loki's pipeline fails on (the
// series of each such line, as Loki writes it in a pipeline error).
const logfmtStrictErrorSeriesPath = "testdata/logfmt-strict-error-series-loki.json"

const logfmtStrictErrorSeriesRuns = 40

// logfmtStrictErrorSeriesQueries are metric differential rows whose pipeline error names a series Loki chooses at
// random among those of its first failing step (quality/pipeline-error-series-chosen-at-random), with the range of
// their range function and their pipeline as a log query.
var logfmtStrictErrorSeriesQueries = map[string]struct {
	rng      time.Duration
	pipeline string
}{
	`count_over_time({job="kf"} | logfmt --strict [5m])`: {5 * time.Minute, `{job="kf"} | logfmt --strict`},
	// Sums by labels over the same range function (bench set logfmt-identity, LI5 and LI6): the flag screen names a
	// failing series of the first failing step.
	`sum by (level) (count_over_time({job="kf"} | logfmt --strict [5m]))`:     {5 * time.Minute, `{job="kf"} | logfmt --strict`},
	`sum by (zone_code) (count_over_time({job="kf"} | logfmt --strict [5m]))`: {5 * time.Minute, `{job="kf"} | logfmt --strict`},
}

// lokiErrorSeriesRecord is logfmtStrictErrorSeriesPath's content.
type lokiErrorSeriesRecord struct {
	// Answers are Loki's distinct HTTP answers by query and request kind, in the order first written.
	Answers map[string]map[string][]oraclerun.EngineHTTPAnswer `json:"answers"`
	// Failing are the lines Loki's pipeline fails on, by query: the line's time and its series.
	Failing map[string][]lokiFailingLine `json:"failing"`
}

type lokiFailingLine struct {
	TS     int64  `json:"ts"`
	Series string `json:"series"`
}

// lokiWroteAnswer reports whether run's answer is, to the byte (status, Content-Type, body), one of the answers Loki
// wrote for request kind of q over logfmtStrictErrorSeriesRuns identical requests (logfmtStrictErrorSeriesPath).
func lokiWroteAnswer(t *testing.T, q, kind string, run metricHandlerRun) bool {
	t.Helper()
	rec := readLokiErrorSeries(t)
	got := oraclerun.EngineHTTPAnswer{Status: run.status, ContentType: run.header.Get("Content-Type"), Body: run.body}
	return slices.Contains(rec.Answers[q][kind], got)
}

var (
	lokiErrorSeriesOnce sync.Once
	lokiErrorSeries     lokiErrorSeriesRecord
	lokiErrorSeriesErr  error
)

func readLokiErrorSeries(t *testing.T) lokiErrorSeriesRecord {
	t.Helper()
	lokiErrorSeriesOnce.Do(func() {
		b, err := os.ReadFile(logfmtStrictErrorSeriesPath)
		if err != nil {
			lokiErrorSeriesErr = err
			return
		}
		lokiErrorSeriesErr = json.Unmarshal(b, &lokiErrorSeries)
	})
	if lokiErrorSeriesErr != nil {
		t.Fatalf("%s: %v: record it with LVP_RUN_ORACLES=1", logfmtStrictErrorSeriesPath, lokiErrorSeriesErr)
	}
	return lokiErrorSeries
}

// lokiSeriesText writes labels as Loki writes a series in a pipeline error: names sorted, values quoted.
func lokiSeriesText(labels map[string]string) string {
	names := slices.Sorted(maps.Keys(labels))
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = n + "=" + strconv.Quote(labels[n])
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// firstFailingStep is the first step of a range request's grid whose window (t-rng, t] holds a failing line, and
// the series of the failing lines in that window; ok false when no step's window holds one.
func firstFailingStep(form url.Values, rng time.Duration, failing []lokiFailingLine) (time.Time, map[string]bool, bool) {
	start, err1 := time.Parse(time.RFC3339Nano, form.Get("start"))
	end, err2 := time.Parse(time.RFC3339Nano, form.Get("end"))
	step, err3 := parseStep(form.Get("step"))
	if err1 != nil || err2 != nil || err3 != nil || step <= 0 {
		return time.Time{}, nil, false
	}
	for ts := start; !ts.After(end); ts = ts.Add(step) {
		in := map[string]bool{}
		for _, l := range failing {
			if l.TS > ts.Add(-rng).UnixNano() && l.TS <= ts.UnixNano() {
				in[l.Series] = true
			}
		}
		if len(in) > 0 {
			return ts, in, true
		}
	}
	return time.Time{}, nil, false
}

func parseStep(v string) (time.Duration, error) {
	if strings.HasSuffix(v, "ms") {
		return time.ParseDuration(v)
	}
	f, err := strconv.ParseFloat(v, 64)
	return time.Duration(f * float64(time.Second)), err
}

// Where Loki's pipeline error names a series of its first failing step at random, every proxy error answer is held
// to three checks, reported apart, under each profile with the query plan's lowering on and off:
//   - paired equality: the answer equals, byte for byte, the metric differential's own recording of the request;
//   - first-step membership: the series the answer names is the series of a line Loki's pipeline fails on inside
//     the window of the first step of the request's grid that holds such a line (Loki's first failing step);
//   - same-series byte equality: the complete answer (status, Content-Type, every body byte) equals one Loki wrote
//     for that same request over logfmtStrictErrorSeriesRuns identical requests to its engine.
//
// A 200 must be Loki's 200 (the metric differential compares its values).
//
// conformance: quality/pipeline-error-series-chosen-at-random, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtStrictErrorSeriesIsOneLokiNames(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	var queries []metricQuery
	for _, mq := range metricDiffQueries(t).queries {
		if _, ok := logfmtStrictErrorSeriesQueries[mq.q]; ok {
			queries = append(queries, mq)
		}
	}
	if len(queries) != len(logfmtStrictErrorSeriesQueries) {
		t.Fatalf("%d of the %d rows are in the metric differential", len(queries), len(logfmtStrictErrorSeriesQueries))
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordLokiErrorSeries(t, queries)
	}
	rec := readLokiErrorSeries(t)
	metric := readMetricAnswersFrom(t, metricAnswersPath)
	var errors, paired, member, sameSeries, values int
	for _, mq := range queries {
		row := metric[mq.q]
		if row == nil {
			t.Fatalf("%s: the metric differential holds no answers", mq.q)
		}
		rng := logfmtStrictErrorSeriesQueries[mq.q].rng
		for _, prof := range diffProfiles() {
			for _, off := range []bool{false, true} {
				for _, mr := range mq.reqs {
					lokis := rec.Answers[mq.q][mr.kind]
					if len(lokis) == 0 {
						t.Fatalf("%s %s: no recorded Loki answer: record them again with LVP_RUN_ORACLES=1", mr.kind, mq.q)
					}
					mr.loweringOff = off
					run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: row.VL[prof.version]})
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s lowering off %v %s: VictoriaLogs request %s was not recorded", prof.name, mr.kind, off, mq.q, missing[0])
					}
					where := fmt.Sprintf("%s %s (lowering off: %v) %s", prof.name, mr.kind, off, mq.q)
					if lokis[0].Status == 200 {
						if run.status != 200 {
							t.Errorf("%s: answers %d, Loki 200", where, run.status)
						}
						values++
						continue
					}
					errors++
					got := oraclerun.EngineHTTPAnswer{Status: run.status, ContentType: run.header.Get("Content-Type"), Body: run.body}
					if strings.TrimSpace(row.Loki[mr.kind].Error) == strings.TrimSpace(got.Body) {
						paired++
					}
					named := pipelineErrorSeries.FindStringSubmatch(got.Body)
					stepAt, firstStep, ok := firstFailingStep(mr.form, rng, rec.Failing[mq.q])
					switch {
					case named == nil:
						t.Errorf("%s: answers %d %q, which names no series", where, got.Status, got.Body)
					case !ok:
						t.Errorf("%s: no step of the grid holds a line Loki's pipeline fails on", where)
					case !firstStep[named[1]]:
						t.Errorf("%s: names %s, not a series failing in the first failing step (%s, %d series)", where, named[1], stepAt.UTC().Format(time.RFC3339), len(firstStep))
					default:
						member++
					}
					if slices.Contains(lokis, got) {
						sameSeries++
					} else {
						t.Errorf("%s: answers %d %q %q, which none of Loki's %d answers is", where, got.Status, got.ContentType, got.Body, len(lokis))
					}
				}
			}
		}
	}
	t.Logf("%d error answers: paired equality %d, first-step membership %d, same-series byte equality %d; %d answers with values", errors, paired, member, sameSeries, values)
	if errors == 0 {
		t.Fatal("no error answer compared")
	}
}

// recordLokiErrorSeries runs Loki's engine over logfmtStrictErrorSeriesRuns identical requests of each kind of each
// row, and Loki's pipeline over each line of the row's data, into logfmtStrictErrorSeriesPath.
func recordLokiErrorSeries(t *testing.T, queries []metricQuery) {
	t.Helper()
	oracle := filepath.Join("..", "..", "test", "oracle", "loki")
	rec := lokiErrorSeriesRecord{Answers: map[string]map[string][]oraclerun.EngineHTTPAnswer{}, Failing: map[string][]lokiFailingLine{}}
	sets := make([]oraclerun.EngineDataSet, len(queries))
	var cases []oraclerun.ProcessCase
	var caseQuery []int
	var caseTS []int64
	for i, mq := range queries {
		sets[i].Streams = mq.fix.lokiStreams()
		sets[i].MaxSeries = mq.maxSeries
		for _, r := range mq.reqs {
			for run := 0; run < logfmtStrictErrorSeriesRuns; run++ {
				sets[i].Requests = append(sets[i].Requests, oraclerun.EngineRequest{ID: fmt.Sprintf("%d/%s/%d", i, r.kind, run), Instant: r.instant, Form: r.form.Encode()})
			}
		}
		for _, e := range mq.fix.Entries {
			cases = append(cases, oraclerun.ProcessCase{Query: logfmtStrictErrorSeriesQueries[mq.q].pipeline, Labels: mq.fix.Streams[e.Stream], Line: e.Line, Metadata: e.Metadata})
			caseQuery, caseTS = append(caseQuery, i), append(caseTS, e.TS)
		}
	}
	answers, err := oraclerun.LokiEngine(oracle, sets)
	if err != nil {
		t.Fatal(err)
	}
	for i, mq := range queries {
		rec.Answers[mq.q] = map[string][]oraclerun.EngineHTTPAnswer{}
		for _, r := range mq.reqs {
			for run := 0; run < logfmtStrictErrorSeriesRuns; run++ {
				a := answers[fmt.Sprintf("%d/%s/%d", i, r.kind, run)]
				h := oraclerun.EngineHTTPAnswer{Status: a.Status}
				if a.HTTP != nil {
					h = *a.HTTP
				}
				if !slices.Contains(rec.Answers[mq.q][r.kind], h) {
					rec.Answers[mq.q][r.kind] = append(rec.Answers[mq.q][r.kind], h)
				}
			}
		}
	}
	processed, err := oraclerun.LokiProcess(oracle, cases)
	if err != nil {
		t.Fatal(err)
	}
	for k, a := range processed {
		if a.Error != "" {
			t.Fatalf("Loki's pipeline rejects %s: %s", queries[caseQuery[k]].q, a.Error)
		}
		if !a.Selected || !a.Keep || a.Labels["__error__"] == "" {
			continue
		}
		q := queries[caseQuery[k]].q
		rec.Failing[q] = append(rec.Failing[q], lokiFailingLine{TS: caseTS[k], Series: lokiSeriesText(a.Labels)})
	}
	out, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logfmtStrictErrorSeriesPath, append(out, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
