package querycorpus_test

import (
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the log queries over `| logfmt` with a filter on a key a line writes twice
// (semantics/logfmt-duplicate-key-log-query, open). Logs Drilldown's logs panel of a service with a field filter
// sends `{...} | json | logfmt | drop __error__, __error_details__ | caller="a.go:1"`; Loki keeps
// `level=info msg=dup caller=a.go:1 caller=z.go:9` (its logfmt reader keeps a repeated key's first value), the proxy
// drops it, while the logs volume of the same page counts it as Loki does.
//
//   - Data: the case's seven lines (test/casefixtures, logfmt-filter-guards) in turn, one every five seconds over the
//     20 minutes before the end, each opening with its level.
//   - Queries: Drilldown's spelling and the plain `| logfmt` one, with a filter on the first and on the last value of
//     the repeated key, and the presence filter.
//   - Requests: Explore's logs request over the last 10 minutes (backward, limit 1000).
//
// Real Loki (the process oracle over every line of the window) and real VictoriaLogs v1.49.0 and v1.56.0 (the serve
// oracle) over the same data, through the proxy's real handlers. A run that differs from Loki must be listed in
// logfmtDuplicateKeyLogOpen, and a listed run that matches fails too, so the list only shrinks.
// LVP_RUN_ORACLES=1 records the answers again.
//
// conformance: semantics/logfmt-duplicate-key-log-query, parser-logfmt, loki_api_v1_query_range
func TestLogfmtDuplicateKeyLogQueriesAgainstLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const path = "testdata/logfmt-duplicate-key-log-loki-diff.jsonl.gz"
	fix := logfmtDuplicateKeyLogFixture()
	var queries []metricQuery
	for _, q := range logfmtDuplicateKeyLogQueries {
		plan, err := planOfText(q)
		if err != nil {
			t.Fatal(err)
		}
		form := url.Values{"query": {q}, "limit": {"1000"}, "direction": {"backward"},
			"start": {metricEnd.Add(-10 * time.Minute).Format(time.RFC3339Nano)}, "end": {metricEnd.Format(time.RFC3339Nano)}}
		queries = append(queries, metricQuery{q: q, id: queryID("logql", q), plan: plan, fix: fix,
			reqs: []metricRequest{{kind: "logs", form: form}}})
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		// A log request's answer is the process oracle's (recordLogAnswers): it has no random choices to record.
		recordMetricAnswersTo(t, path, path, queries, noLokiChoices)
	}
	answers := readMetricAnswersFrom(t, path)
	open := 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("missing or stale recording for %s: LVP_RUN_ORACLES=1 records it", mq.q)
		}
		want, ok := rec.Loki["logs"]
		if !ok || want.Status != 200 {
			t.Fatalf("%s: no successful Loki answer recorded", mq.q)
		}
		for _, prof := range diffProfiles() {
			run := runMetricHandler(t, prof, mq.reqs[0], &metricFront{version: prof.version, answers: rec.VL[prof.version]})
			if missing := answerRequests(run.missing); len(missing) > 0 {
				t.Errorf("%s %s: VictoriaLogs answer not recorded for %s", prof.name, mq.q, missing[0])
				continue
			}
			diff, _ := logDiffOf(want, run)
			listed := logfmtDuplicateKeyLogOpen[mq.q]
			switch {
			case listed && diff == "":
				t.Errorf("%s %s matches Loki: remove it from logfmtDuplicateKeyLogOpen and close semantics/logfmt-duplicate-key-log-query", prof.name, mq.q)
			case listed:
				open++
				t.Logf("%s %s: open (semantics/logfmt-duplicate-key-log-query): %s", prof.name, mq.q, diff)
			case diff != "":
				t.Errorf("%s %s: differs from Loki: %s\n proxy %d %.1200s\n Loki  %.1200s", prof.name, mq.q, diff, run.status, run.body, want.Body)
			}
		}
	}
	t.Logf("%d runs held by semantics/logfmt-duplicate-key-log-query", open)
}

// logfmtDuplicateKeyLogQueries are Drilldown's logs panel spelling and the plain `| logfmt` one.
var logfmtDuplicateKeyLogQueries = []string{
	`{app="ldk"} | json | logfmt | drop __error__, __error_details__ | caller="a.go:1"`,
	`{app="ldk"} | logfmt | caller="a.go:1"`,
	`{app="ldk"} | json | logfmt | drop __error__, __error_details__ | caller="z.go:9"`,
	`{app="ldk"} | logfmt | caller="z.go:9"`,
	`{app="ldk"} | logfmt | caller!=""`,
}

// logfmtDuplicateKeyLogOpen are the queries whose runs differ from Loki on every profile
// (semantics/logfmt-duplicate-key-log-query).
var logfmtDuplicateKeyLogOpen = map[string]bool{
	logfmtDuplicateKeyLogQueries[0]: true, // the repeated key's line is missing
	logfmtDuplicateKeyLogQueries[1]: true,
	logfmtDuplicateKeyLogQueries[2]: true, // the repeated key's line is kept under its last value
	logfmtDuplicateKeyLogQueries[3]: true,
	logfmtDuplicateKeyLogQueries[4]: true, // the open quote's line is kept, under the key and the level after the quote
}

// logfmtDuplicateKeyLogFixture is one stream of the case's seven lines in turn, one every five seconds over the 20
// minutes before the end, with the level Loki's push stores beside each (structured metadata, as the push keeps it).
func logfmtDuplicateKeyLogFixture() metricFixture {
	lines := []string{
		`level=info msg=ok caller=a.go:1`,
		`level=warn msg=ok caller=b.go:2`,
		`level=error msg=ok caller=c.go:3`,
		`level=info msg=dup caller=a.go:1 caller=z.go:9`,
		`level=info msg=empty caller=`,
		`level=info msg=open caller="a.go:1 level=error`,
		`level=info msg=nokey`,
	}
	levels := []string{"info", "warn", "error", "info", "info", "info", "info"}
	fix := metricFixture{Streams: []map[string]string{{"app": "ldk", "service_name": "ldk"}}}
	from := metricEnd.Add(-20 * time.Minute)
	for i := 0; ; i++ {
		at := from.Add(time.Duration(i)*5*time.Second + 250*time.Millisecond)
		if !at.Before(metricEnd) {
			break
		}
		fix.Entries = append(fix.Entries, metricEntry{TS: at.UnixNano(), Line: lines[i%len(lines)], Metadata: map[string]string{"detected_level": levels[i%len(lines)]}})
	}
	return fix
}
