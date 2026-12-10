package querycorpus_test

import (
	"fmt"
	"maps"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the JSON parser errors a metric fails on after the parser, over lines of the kinds a
// mixed production stream holds: JSON objects next to logfmt, access-log and database lines, every stream's lines
// spread over the whole window, so every window of every request holds lines `| json` rejects. Real Loki (the
// engine oracle) and real VictoriaLogs (v1.49.0 and v1.54.0) over the same data, through the proxy's handlers.
//
// What it pins (Loki's answers, recorded in parserErrorFailFastAnswersPath):
//
//   - A line `| json` rejects fails a metric that reaches the sample with __error__, whatever line_format or
//     label_format ends the pipeline, and whatever function wraps it (stddev of a count). A sum without grouping
//     needs no label, so Loki does not parse and answers; a label filter, a drop or an __error__ filter keeps its
//     answer, as before.
//   - An unwrap over the same lines is answered: the rejected line has no unwrapped label, so Loki drops its
//     sample (U1, U10 of the raw-row census). The failure is the line's own label, not the line's parse error.
//   - Under a buffered-body limit too small for the read (the census' 64 MiB), the proxy answers Loki's error, not
//     its own limit error: the check decides on the first failing line, before the read ends.

const parserErrorFailFastAnswersPath = "testdata/parser-error-failfast-loki-diff.jsonl.gz"

// parserErrorFailFastQueries are the differential's queries, all over {env="production"} with [1m] ranges.
var parserErrorFailFastQueries = []string{
	// C8, C11 and V6 of the census: Loki fails.
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`,
	`sum by (x) (bytes_over_time({env="production"} | json | label_format x="{{.app}}" [1m]))`,
	`stddev(count_over_time({env="production"} | json [1m]))`,
	// Spellings and wrappers of the same failure.
	`sum by (app) (rate({env="production"} | json | line_format "{{.method}} {{.path}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | label_format x="{{.app}}" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x=app [1m]))`,
	`sum by (x, y) (count_over_time({env="production"} | json | label_format x="{{.app}}", y="{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method | upper}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{ printf \"%s-%s\" .method .path }}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{ if .method }}x{{ else }}y{{ end }}" [1m]))`,
	`topk(2, sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m])))`,
	`sort(sum by (app) (rate({env="production"} | json | line_format "{{.method}}" [1m])))`,
	`stddev(sum by (app) (count_over_time({env="production"} | json [1m])))`,
	`stdvar(rate({env="production"} | json | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m])) / 2`,
	`rate({env="production"} | json | label_format x="{{.app}}" [1m])`,
	// The series a label_format writes, under the wrappers Loki keeps the error through.
	`topk(2, sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m])))`,
	`sort(sum by (x) (rate({env="production"} | json | label_format x=app [1m])))`,
	`label_replace(rate({env="production"} | json | label_format x="{{.app}}" [1m]), "y", "$1", "x", "(.*)")`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m])) / 2`,
	`max by (x) (sum by (x, app) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m])))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m] offset 5m))`,
	// A label_format that reads no label adds no hint: Loki parses nothing under a sum without grouping.
	`sum(count_over_time({env="production"} | json | label_format x="const" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | label_format x="const" [1m]))`,
	// Loki answers: no label needed, or a stage keeps or filters the failing lines.
	`sum(count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`,
	`sum(bytes_over_time({env="production"} | json | label_format x="{{.app}}" [1m]))`,
	`stddev(sum(count_over_time({env="production"} | json | line_format "{{.method}}" [1m])))`,
	`sum by (app) (count_over_time({env="production"} | json | method="GET" | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | method="GET" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | __error__="" | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | drop __error__, __error_details__ | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | drop __error__, __error_details__ [1m]))`,
	`sum by (app) (count_over_time({env="production"} | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | logfmt | line_format "{{.level}}" | drop __error__, __error_details__ [1m]))`,
	// Lines cut after the keys the grouping and the templates read, and before the last of them (stream
	// edge-service): the parser fails with the labels it extracted before the failure, so the hints Loki derives from
	// the grouping, the filters and the label_format templates can change the answer.
	`sum by (method) (count_over_time({env="edge"} | json | line_format "{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x=path [1m]))`,
	`sum by (app) (count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum by (x) (count_over_time({env="edge"} | json | label_format x=method [1m]))`,
	`sum by (x) (count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum by (path) (count_over_time({env="edge"} | json | label_format x="{{.method}}" [1m]))`,
	`sum(count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum(count_over_time({env="edge"} | json | label_format x="{{.method}}" [1m]))`,
	`sum(count_over_time({env="edge"} | json | label_format x=path, y=method [1m]))`,
	`sum(count_over_time({env="edge"} | json | line_format "{{.path}}" [1m]))`,
	`sum by (app) (count_over_time({env="edge"} | json | line_format "{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | method="GET" | line_format "{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}" | drop __error__, __error_details__ [1m]))`,
	`stddev(count_over_time({env="edge"} | json [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}", y="{{.method}}" [1m]))`,
	`count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m])`,
	// An unwrap over the same lines: Loki drops the rejected lines' samples and answers (U1, U10, I1, G1 of the census).
	`first_over_time({env="production"} | json | unwrap duration_ms [1m])`,
	`avg_over_time({env="production"} | json | unwrap duration_ms [1m])`,
	`avg_over_time({env="production"} | json | unwrap duration_ms [1m]) by (app)`,
	`quantile_over_time(0.95, {env="production"} | json | unwrap duration_ms [1m]) by (app)`,
	`sum by (app) (rate_counter({env="production"} | json | unwrap duration_ms [1m]))`,
	`sum by (app) (sum_over_time({env="production"} | json | status >= 500 | unwrap duration_ms [1m]))`,
}

// parserErrorFailFastOpenQueries are recorded differences that stay open (semantics/parser-error-label-filter-after-format):
// Loki answers 400 for a label filter on a label a label_format wrote when the stages before it fail on a line, and the
// proxy answers 200, for an equality and for an inequality alike. The test holds both sides as recorded, so the day the
// proxy answers Loki's 400 the row fails and moves to parserErrorFailFastQueries.
var parserErrorFailFastOpenQueries = []string{
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x!="worker-service" [1m]))`,
}

// parserErrorFailFastBufLimited are the queries the differential also runs under a buffered-body limit too small
// for the read: the census' 64 MiB limit, at the size of this fixture.
var parserErrorFailFastBufLimited = map[string]bool{
	`stddev(count_over_time({env="production"} | json [1m]))`:                                    true,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`: true,
	`avg_over_time({env="production"} | json | unwrap duration_ms [1m]) by (app)`:                false,
	`first_over_time({env="production"} | json | unwrap duration_ms [1m])`:                       false,
}

// parserErrorFailFastFixture is the data: one stream per kind of line, the lines of the repository's log
// generator (test/e2e-compat/log-generator.py), each stream's lines spread over the window and the range before it.
func parserErrorFailFastFixture() metricFixture {
	type kind struct {
		app  string
		line func(i int) string
	}
	kinds := []kind{
		{"api-gateway", func(i int) string {
			return `{"service":{"name":"api-gateway"},"method":"GET","path":"/api/v1/users","status":` + strconv.Itoa(200+i%3*150) +
				`,"duration_ms":` + strconv.Itoa(i%97+1) + `,"user_id":"usr_1","level":"info"}`
		}},
		{"worker-service", func(i int) string {
			if i%2 == 0 {
				return `level=info msg="job completed" queue=email job_id=job_ab12cd34 duration_ms=` + strconv.Itoa(i%97+1) + ` worker=w-1 retries=0`
			}
			return `level=info msg="job started" queue=email job_id=job_ab12cd34 worker=w-1`
		}},
		{"payment-service", func(i int) string {
			return `level=info msg="payment processed" tx_id=tx_abc amount=1.5 currency=USD provider=stripe latency_ms=` + strconv.Itoa(i%97+1) + ` user_id=usr_2`
		}},
		{"nginx-ingress", func(i int) string {
			return `10.0.0.1 - admin [01/Jan/2026:00:00:00 +0000] "GET /api/v1/orders HTTP/1.1" 200 5677 "-" "curl/8.4.0" 0.012`
		}},
		{"db-postgres", func(i int) string {
			return `2026-01-01 00:00:00 UTC [12345] app_prod LOG: duration: ` + strconv.Itoa(i%97+1) + `.5 ms  statement: SELECT 1`
		}},
	}
	kinds = append(kinds, kind{"edge-service", func(i int) string {
		// A line in four is cut after the keys a grouping or a template reads, and a line in four before the last
		// of them.
		switch i % 4 {
		case 0:
			return `{"app":"web","method":"GET","path":"/a"`
		case 1:
			return `{"app":"web","method":"GET"`
		}
		return `{"app":"web","method":"GET","path":"/a","duration_ms":` + strconv.Itoa(i%97+1) + `}`
	}})
	f := metricFixture{}
	first := metricEnd.Add(-metricWindow - 20*time.Minute)
	span := metricEnd.Sub(first)
	const perStream = 240
	for s, k := range kinds {
		env := "production"
		if k.app == "edge-service" {
			env = "edge" // its own environment: the other queries' selector does not read the truncated lines
		}
		f.Streams = append(f.Streams, map[string]string{"env": env, "app": k.app, "service_name": k.app, "cluster": "us-east-1"})
		for i := 0; i < perStream; i++ {
			at := first.Add(span*time.Duration(i)/perStream + time.Duration(s)*7*time.Millisecond + 500*time.Microsecond)
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: k.line(i)})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

func parserErrorFailFastMetricQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := parserErrorFailFastFixture()
	var out []metricQuery
	for _, q := range append(append([]string{}, parserErrorFailFastQueries...), parserErrorFailFastOpenQueries...) {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
	}
	return out
}

// TestParserErrorFailFastMatchesLoki replays the recorded answers through the handlers and holds every run to
// Loki's status and error text.
//
// conformance: semantics/json-parser-error-fail-fast
// conformance: semantics/parser-error-label-filter-after-format
func TestParserErrorFailFastMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := parserErrorFailFastMetricQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, parserErrorFailFastAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, parserErrorFailFastAnswersPath)
	lokiErrors, lokiAnswers := 0, 0
	open := map[string]bool{}
	for _, q := range parserErrorFailFastOpenQueries {
		open[q] = true
	}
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
				if open[mq.q] {
					// Open difference: Loki fails the request, the proxy answers. Held as recorded, neither side drifts.
					run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					if loki.Status != 400 || run.status != 200 {
						t.Errorf("%s %s %s: the open difference moved (Loki %d, proxy %d): the recorded one is Loki 400, proxy 200; if the proxy now answers 400, move the query to parserErrorFailFastQueries and close semantics/parser-error-label-filter-after-format", prof.name, mr.kind, mq.q, loki.Status, run.status)
					}
					continue
				}
				if loki.Status == 400 {
					lokiErrors++
				} else {
					lokiAnswers++
				}
				for _, limited := range []bool{false, true} {
					if limited {
						if !parserErrorFailFastBufLimited[mq.q] {
							continue
						}
						mr.bufLimit = 256 << 10 // below the fixture's rows (about 600 KiB): the read ends at its limit unless the check ends it first
					}
					run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					for retry := 0; retry < 3 && (len(answerRequests(run.missing)) > 0 || run.status == 500 && loki.Status != 500); retry++ {
						time.Sleep(time.Duration(1+retry*retry*4) * time.Second)
						run = runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					}
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
					}
					if limited && loki.Status == 200 {
						continue // under the tiny limit an answer is the proxy's own limit error: only Loki's failures are held
					}
					if diff := parserErrorDiff(loki, run, false); diff != "" {
						t.Errorf("%s %s limited=%v %s: %s", prof.name, mr.kind, limited, mq.q, diff)
					} else if diff := parserErrorSeriesLabelsDiff(loki, run); diff != "" {
						t.Errorf("%s %s limited=%v %s: %s", prof.name, mr.kind, limited, mq.q, diff)
					}
				}
			}
		}
	}
	if lokiErrors == 0 || lokiAnswers == 0 {
		t.Errorf("the differential needs both Loki's errors and answers: %d errors, %d answers", lokiErrors, lokiAnswers)
	}
	t.Logf("%d runs Loki fails, %d it answers, every one held to Loki's status and error text", lokiErrors, lokiAnswers)
}

// parserErrorSeriesLabelsDiff holds the series a pipeline error names to the labels Loki gives a failing sample, "" when
// they hold. Loki names one failing series of its first erroring step at random, so the two series may be different
// samples; the labels a sample carries are not random: the stream's, those the parser extracted, the error labels, and
// the labels a label_format after the parser writes (a rename moves its source, a template writes the label even when
// it renders empty). Series of the same stream are equal label for label; series of other streams carry the same label
// names. detected_level is left out where Loki's series carries none: the engine oracle runs no ingest-time level
// discovery, the stack's Loki does (the perf smoke's error_series check holds it there).
func parserErrorSeriesLabelsDiff(loki metricLokiAnswer, run metricHandlerRun) string {
	if loki.Status != 400 || run.status != 400 {
		return ""
	}
	_, wantSeries := maskPipelineErrorSeries(strings.TrimSpace(loki.Error))
	_, gotSeries := maskPipelineErrorSeries(strings.TrimSpace(proxyErrorText(run.body)))
	if wantSeries == "" || gotSeries == "" {
		return ""
	}
	want, err := parserErrorLabels(wantSeries)
	if err != nil {
		return "Loki's series does not read: " + err.Error()
	}
	got, err := parserErrorLabels(gotSeries)
	if err != nil {
		return "the proxy's series does not read: " + err.Error()
	}
	if _, ok := want["detected_level"]; !ok {
		delete(got, "detected_level")
	}
	names := func(m map[string]string) string {
		out := make([]string, 0, len(m))
		for name := range m {
			out = append(out, name)
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	}
	if names(got) != names(want) {
		return fmt.Sprintf("names a series with labels %s where Loki's failing samples carry %s: proxy %s, Loki %s", names(got), names(want), gotSeries, wantSeries)
	}
	if got["service_name"] == want["service_name"] && !maps.Equal(got, want) {
		return fmt.Sprintf("names another series of the same stream: proxy %s, Loki %s", gotSeries, wantSeries)
	}
	return ""
}
