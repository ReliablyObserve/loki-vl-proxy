package querycorpus_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of an unwrap conversion error under a parser's series identity (issue #2210): a vector
// aggregation over avg, stddev, stdvar, first or last over time of a label a bare json or logfmt parser extracts,
// over data that holds a value the conversion rejects. Real Loki (the engine oracle, test/oracle/loki, which also
// records the error as Loki's HTTP error writer puts it on the wire) and real VictoriaLogs (the serve oracle,
// test/oracle/vl, v1.56.0 and v1.49.0) over the same data, through the proxy's real query and query_range handlers,
// with the query plan's lowering on and off.
//
//   - Data: the metric differential's generator (buildMetricFixture): the catalogue lines of the selector, plus per
//     unwrapped label one json and one logfmt line per value, the last one a value the conversion rejects (abc).
//   - Queries: the two corpus rows of the issue (avg by and max by over stdvar_over_time) and the shapes around them:
//     every function the series identity takes, both parsers, the duration and bytes conversions, an `| __error__=""`
//     after the unwrap and a line filter that drops the rejected lines (no error: values), a max
//     over max_over_time (no identity), and a binary operation of two such aggregations.
//   - Requests: the metric differential's four (instant, and an hour at step = range, step < range and step > range),
//     each with the lowering on and off (on only for onlyLowered).
//
// On a range longer than the step the lowering writes the series identity ahead of the unwrap gate (the window
// evaluator's read, folded in VictoriaLogs): its set_stream_fields blanks _stream_id, so a flagged row read through
// it could not be read again as stored, and the conversion error was lost (200 where Loki answers 400). The check
// now reads the flagged rows without the identity (lower.UnwrapLookupBase). Every run must be Loki's answer: the
// data of a 200, and the status, Content-Type and every byte of the body of an error.
// The answers are recorded (identityAheadErrorAnswersPath; LVP_RUN_ORACLES=1 records them again, with GOMODCACHE set
// to a fresh directory when the shared module cache holds other copies of VictoriaLogs).

const identityAheadErrorAnswersPath = "testdata/unwrap-identity-ahead-error-loki-diff.jsonl.gz"

var identityAheadErrorQueries = []string{
	// The corpus rows of issue #2210.
	`avg by (app) (stdvar_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m]))`,
	`max by (app) (stdvar_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m]))`,
	`sum(stddev_over_time({app="api-gateway"} | json | unwrap duration_ms [5m]))`,
	`avg(avg_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m]))`,
	`min by (app) (first_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m]))`,
	`max(last_over_time({app="api-gateway"} | json | unwrap duration_ms [5m]))`,
	`sum by (app) (stdvar_over_time({app="api-gateway"} | logfmt | unwrap duration(latency) [5m]))`,
	`avg(avg_over_time({app="api-gateway"} | json | unwrap bytes(size) [5m]))`,
	// No error: the samples Loki fails on are dropped, or the lines that hold them never selected.
	`sum by (app) (stdvar_over_time({app="api-gateway"} | logfmt | unwrap duration_ms | __error__="" [5m]))`,
	`sum by (app) (stdvar_over_time({app="api-gateway"} != "abc" | logfmt | unwrap duration_ms [5m]))`,
	// A max over max_over_time folds rows: no series identity at all.
	`max(max_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m]))`,
	// The operands of a binary operation.
	`sum by (app) (stdvar_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m])) + sum by (app) (avg_over_time({app="api-gateway"} | logfmt | unwrap duration_ms [5m]))`,
}

// onlyLowered are the queries run with the lowering on only. With it off the string translator reads the stream as
// the series where Loki's series are the stream and every parsed label, so a stdvar after a line or error filter
// answers the deviation of a stream's lines, not of each line's own series (0): the translator's known difference,
// owned and held by semantics/unwrap-per-series-identity-raw-rows, not this case's. They answer no error.
var onlyLowered = map[string]bool{
	`sum by (app) (stdvar_over_time({app="api-gateway"} | logfmt | unwrap duration_ms | __error__="" [5m]))`: true,
	`sum by (app) (stdvar_over_time({app="api-gateway"} != "abc" | logfmt | unwrap duration_ms [5m]))`:       true,
}

// identityAheadErrorRows are the differential's rows: each query over the generator's data, its four requests with
// the lowering on, then the same four with it off (but onlyLowered).
func identityAheadErrorRows(t *testing.T) []metricQuery {
	t.Helper()
	return errorDifferentialRows(t, identityAheadErrorQueries, onlyLowered, nil)
}

// errorDifferentialRows are the rows of an error differential: each query over the generator's data, its four
// requests with the lowering on, then the same four with it off (but the queries of lowered). The generator writes the
// unwrapped label as the key of its lines; a query listed in keys (query -> {label, key}) has them written under key.
func errorDifferentialRows(t *testing.T, queries []string, lowered map[string]bool, keys map[string][2]string) []metricQuery {
	t.Helper()
	var out []metricQuery
	for _, q := range queries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		for _, r := range reqs[:len(reqs):len(reqs)] {
			if lowered[q] {
				break
			}
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		fix := buildMetricFixture(p)
		if k, ok := keys[q]; ok {
			for i, e := range fix.Entries {
				switch {
				case strings.HasPrefix(e.Line, k[0]+"="):
					fix.Entries[i].Line = k[1] + strings.TrimPrefix(e.Line, k[0])
				case strings.HasPrefix(e.Line, `{"`+k[0]+`":`):
					fix.Entries[i].Line = `{"` + k[1] + `":` + strings.TrimPrefix(e.Line, `{"`+k[0]+`":`)
				}
			}
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true})
	}
	return out
}

// TestUnwrapErrorUnderIdentityAheadMatchesLoki replays the recorded answers through the handlers: every request,
// with the lowering on and off, answers as Loki does, an error to the last byte of its body.
//
// conformance: semantics/stdvar-lowering-loses-unwrap-error, semantics/unwrap-per-series-identity-raw-rows
func TestUnwrapErrorUnderIdentityAheadMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := identityAheadErrorRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, identityAheadErrorAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, identityAheadErrorAnswersPath, queries, nil)
	// The data holds a rejected value under every query but the two that drop it: both kinds of answer are compared.
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
	// The issue's rows are the metric differential's own: the same data and requests (with the lowering on).
	corpus := readMetricAnswers(t)
	for _, mq := range queries[:2] {
		on := mq
		on.reqs = slices.DeleteFunc(slices.Clone(mq.reqs), func(r metricRequest) bool { return r.loweringOff })
		if rec := corpus[mq.q]; rec == nil || rec.Inputs != on.inputsHash() {
			t.Errorf("%s is not the metric differential's row over the same data and requests", mq.q)
		}
	}
}

// checkErrorDifferential replays the recorded answers of queries (read from path) through the handlers and holds every
// run to Loki's: the data of a 200, the status, Content-Type and every byte of the body of an error. It returns the
// numbers of error answers and of answers with values compared.//
// known lists the runs that differ from Loki, query -> request kind -> the registry case that holds the difference
// open: such a run is not compared, and one that matches fails, so the list only shrinks.
func checkErrorDifferential(t *testing.T, path string, queries []metricQuery, known map[string]map[string]string) (errors, values int) {
	t.Helper()
	return checkErrorDifferentialAgainst(t, path, queries, known, nil)
}

// checkErrorDifferentialAgainst is checkErrorDifferential where reference names, for a query, another recorded query
// over the same data whose Loki answers each run is held to (the proxy still runs the query itself).
func checkErrorDifferentialAgainst(t *testing.T, path string, queries []metricQuery, known map[string]map[string]string, reference map[string]string) (errors, values int) {
	t.Helper()
	answers := readMetricAnswersFrom(t, path)
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		ref := rec
		if r := reference[mq.q]; r != "" {
			if ref = answers[r]; ref == nil {
				t.Fatalf("no recorded answers of %s, the reference of %s: record them again with LVP_RUN_ORACLES=1", r, mq.q)
			}
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := ref.Loki[mr.kind]
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				classes := compareMetric(loki, run).classes
				// An error is Loki's to the byte: the status, the Content-Type and the body its HTTP error writer puts
				// on the wire.
				w := loki.HTTP
				if loki.Status != 200 && w == nil {
					t.Fatalf("%s %s: Loki's error has no HTTP answer: record them again with LVP_RUN_ORACLES=1", mr.kind, mq.q)
				}
				same := len(classes) == 0 && (loki.Status == 200 ||
					run.status == w.Status && run.header.Get("Content-Type") == w.ContentType && run.body == w.Body)
				if id := known[mq.q][mr.kind]; id != "" {
					if same {
						t.Errorf("%s %s %s matches Loki: remove it from the known runs (%s)", prof.name, mr.kind, mq.q, id)
					}
					continue
				}
				for c, ex := range classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
				}
				if loki.Status == 200 {
					values++
					continue
				}
				errors++
				if len(classes) == 0 && !same {
					t.Errorf("%s %s %s: answers %d %q %q, Loki %d %q %q", prof.name, mr.kind, mq.q,
						run.status, run.header.Get("Content-Type"), run.body, w.Status, w.ContentType, w.Body)
				}
			}
		}
	}
	return errors, values
}
