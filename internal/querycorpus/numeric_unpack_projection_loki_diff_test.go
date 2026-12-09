package querycorpus_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// numericProjectionPath records the Loki engine's and VictoriaLogs' answers to numericProjectionQueries.
const numericProjectionPath = "testdata/numeric-unpack-projection-loki.jsonl.gz"

// numericProjectionQueries are metric queries whose counting read the proxy sends with a projected unpack
// (internal/proxy/numeric_unpack_projection.go), over numericProjectionFixture.
var numericProjectionQueries = []string{
	`sum by (cluster) (count_over_time({app="p"} | json | code >= 400 [5m]))`,
	`sum(count_over_time({app="p"} | json | code >= 400 [5m]))`,
	`sum by (method) (count_over_time({app="p"} | json | code >= 400 [5m]))`,
	`sum by (method) (rate({app="p"} | json | code >= 400 [5m]))`,
	`sum by (cluster) (count_over_time({app="q"} | logfmt | code >= 400 [5m]))`,
	`sum by (cluster) (count_over_time({app="p"} | json | size > 1KB [5m]))`,
}

// numericProjectionFixture holds json lines (app p) and logfmt lines (app q) of two streams each: one stream has a
// stream label named like the compared key (code), the other none. Beside clean lines with the key, lines miss it, hold
// it empty or with another value over the stream label of its name (Loki names the parsed value code_extracted and
// compares the label; the whole unpack wrote the line's value over it), hold a key the query never reads, a nested object, and a _time key
// (Loki keeps the entry at its own time; the whole unpack moved it). One json and one logfmt line in the middle hold a
// _time key and values Loki fails to convert, so the windows that hold them answer Loki's 400.
func numericProjectionFixture(*queryplan.Plan) metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"app": "p", "cluster": "c1", "code": "500", "service_name": "p"}, {"app": "p", "cluster": "c2", "service_name": "p"},
		{"app": "q", "cluster": "c1", "code": "500", "service_name": "q"}, {"app": "q", "cluster": "c2", "service_name": "q"},
	}}
	type line struct {
		stream int
		text   string
	}
	var lines []line
	codes := []string{"200", "404", "500", "302", "503", "418"}
	sizes := []string{"512B", "2KB", "1KiB", "3MB", "10B", "999B"}
	methods := []string{"GET", "POST"}
	const n = 36
	for i := 0; i < n; i++ {
		c, s, m := codes[i%len(codes)], sizes[i%len(sizes)], methods[i%len(methods)]
		lines = append(lines,
			line{1, `{"code":"` + c + `","size":"` + s + `","method":"` + m + `","extra":"x` + c + `"}`},
			line{3, "code=" + c + " size=" + s + " method=" + m + " extra=y"})
		switch i % 6 {
		case 0:
			// The key is empty over the stream label of its name.
			lines = append(lines, line{0, `{"code":"","size":"` + s + `","method":"` + m + `"}`}, line{2, "code= size=" + s + " method=" + m})
		case 1:
			// The key is missing: the stream label is read.
			lines = append(lines, line{0, `{"size":"` + s + `","method":"` + m + `"}`}, line{2, "size=" + s + " method=" + m})
		case 2:
			// A nested object and a key the query never reads.
			lines = append(lines, line{1, `{"code":"` + c + `","req":{"method":"PUT","path":"/a"},"size":"` + s + `","method":"` + m + `"}`})
		case 4:
			// The key holds another value than the stream label of its name: Loki compares the label.
			lines = append(lines, line{0, `{"code":"200","size":"` + s + `","method":"` + m + `"}`}, line{2, "code=200 size=" + s + " method=" + m})
		case 3:
			// A _time key: Loki keeps the entry at its own time.
			lines = append(lines, line{1, `{"_time":"2020-01-01T00:00:00Z","code":"` + c + `","size":"` + s + `","method":"` + m + `"}`})
		}
		if i == n/2 {
			// A _time key on lines whose values Loki fails to convert: the marked rows are looked up through the whole
			// unpack, which reads the key as the row's time; Loki answers its 400.
			lines = append(lines, line{1, `{"_time":"2020-01-01T00:00:00Z","code":"abc","size":"abc","method":"GET"}`},
				line{3, "_time=2020-01-01T00:00:00Z code=abc size=abc method=GET"})
		}
	}
	f.Selected = len(lines)
	span := metricWindow + 15*time.Minute
	for i, l := range lines {
		md := map[string]string{"detected_level": metricStreamLevels[l.stream%len(metricStreamLevels)]}
		f.Entries = append(f.Entries, metricEntry{Stream: l.stream, TS: metricTime(i, len(lines), span), Line: l.text, Metadata: md})
	}
	return f
}

// The range answers of a projected counting read are Loki's, on VictoriaLogs v1.49 and v1.54: on the lines the whole
// unpack read alike, and on those the projection changes, which move to Loki's answer (a key over a stream label of
// its name, empty or not, and a _time key). The instant requests read rows and keep main's difference for those two lines
// (they are recorded, not compared). The answers are recorded (LVP_RUN_ORACLES=1 records them).
//
// conformance: semantics/label-filter-numeric-error-label
// conformance: quality/numeric-filter-unpack-projection
func TestNumericUnpackProjectionMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	var queries []metricQuery
	for _, q := range numericProjectionQueries {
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
		mq.fix = numericProjectionFixture(p)
		queries = append(queries, mq)
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, numericProjectionPath, queries)
	}
	answers := readMetricAnswersFrom(t, numericProjectionPath)
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("%s: the recorded answers are stale: record them with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: no recorded VictoriaLogs answer for %s", prof.name, mr.kind, mq.q, missing[0])
				}
				if mr.instant {
					continue
				}
				projected := false
				for _, q := range sentStatsQueries(run.sent) {
					projected = projected || strings.Contains(q, " keep_original_fields ")
				}
				if !projected {
					t.Errorf("%s %s %s: no read was sent with the projected unpack", prof.name, mr.kind, mq.q)
				}
				for class, example := range compareMetric(rec.Loki[mr.kind], run).classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, class, example)
				}
			}
		}
	}
}
