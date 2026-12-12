package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of first, last, avg, stddev, stdvar, max, min and sum over time at the root over a json or logfmt parser
// (the bucket merge of internal/proxy/bare_root_bucket_merge.go): real Loki (the engine oracle, test/oracle/loki) and
// real VictoriaLogs (the serve oracle, test/oracle/vl, v1.54.0 and v1.49.0) over the same data, through the proxy's
// real query and query_range handlers, as the metric differential runs them (plan_loki_vl_metric_diff_test.go).
//
//   - Data (bareRootFixture): json lines of duration_ms on three streams of job=br (a few series each: a route and a
//     status key), logfmt lines on two streams of job=bl, a request id on every line of job=bp (a series per line),
//     pairs of lines at the same time with different values on job=bt, keys named like stream labels, a nested
//     object, a dotted key on job=bc (Loki's label names), values the conversion rejects and
//     lines without the key on job=be, lines the parser rejects on job=bm (json) and job=bq (logfmt).
//   - Requests (metricRequests): an instant query, and query_range with the step equal to the range, a fifth of it
//     and three times it.
//   - Shapes (bareRootShapes): each function bare, with an offset, with a label filter, with a conversion.
//
// The answers are recorded (bareRootAnswersPath; LVP_RUN_ORACLES=1 records them again, with GOMODCACHE set to a
// fresh directory when the shared module cache holds other copies of VictoriaLogs). Every run must match Loki, or be
// listed in bareRootTies (the value Loki and VictoriaLogs each choose among lines of one series at one time), and a
// range run that the bucket merge serves must served by the bucket merge.

const bareRootAnswersPath = "testdata/bare-root-bucket-merge-loki-diff.jsonl.gz"

// bareRootShapes are the query shapes, %s the function.
var bareRootShapes = []string{
	`%s({job="br"} | json | unwrap duration_ms [5m])`,
	`%s({job="bl"} | logfmt | unwrap duration_ms [5m])`,
	`%s({job="bp"} | json | unwrap duration_ms [5m])`,
	`%s({job="bt"} | json | unwrap duration_ms [5m])`,
	`%s({job="bc"} | json | unwrap duration_ms [5m])`,
	`%s({job="br"} | json | unwrap duration_ms [5m] offset 10m)`,
	`%s({job="br"} | json | status="500" | unwrap duration_ms [5m])`,
	`%s({job="br"} | json | status!="500" | unwrap duration_ms [5m])`,
	`%s({job="br"} | json | status=~"5.." | unwrap duration_ms [5m])`,
	`%s({job="br"} | json | status>=404 | unwrap duration_ms [5m])`,
	`%s({job="bl"} | logfmt | status="500" | unwrap duration_ms [5m])`,
	`%s({job="br"} | status="500" | json | unwrap duration_ms [5m])`,
	`%s({job="bc"} | json | http_code="404" | unwrap duration_ms [5m])`,
	`%s({job="bd"} | json | unwrap duration(lat) [5m])`,
	`%s({job="be"} | json | unwrap duration_ms | __error__="" [5m])`,
	`%s({job="be"} | json | unwrap duration_ms [5m])`,
	`%s({job="bm"} | json | unwrap duration_ms [5m])`,
	`%s({job="bq"} | logfmt | unwrap duration_ms [5m])`,
}

// bareRootFunctions are the functions the bucket merge serves.
var bareRootFunctions = []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time", "sum_over_time"}

// bareRootTies are the shapes over lines of one series at the same time: Loki takes the first and the last of them in
// its own order, VictoriaLogs keeps the row it meets first, and neither order is one the proxy can read
// (semantics/unwrap-first-last-under-aggregation). Their first and last runs may write another value than Loki's, and
// must match it in everything else.
func bareRootTies(q string) bool {
	return strings.Contains(q, `{job="bt"}`) && (strings.HasPrefix(q, "first_over_time") || strings.HasPrefix(q, "last_over_time"))
}

// bareRootQueries are the differential's queries over bareRootFixture.
func bareRootQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := bareRootFixture()
	var out []metricQuery
	for _, fn := range bareRootFunctions {
		for _, shape := range bareRootShapes {
			q := fmt.Sprintf(shape, fn)
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
		}
	}
	return out
}

// bareRootFixture is the data of every query.
func bareRootFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"job": "br", "app": "api", "pod": "a", "service_name": "api"},
		{"job": "br", "app": "api", "pod": "b", "service_name": "api"},
		{"job": "br", "app": "web", "pod": "c", "service_name": "web"},
		{"job": "bl", "app": "api", "pod": "a", "service_name": "api"},
		{"job": "bl", "app": "web", "pod": "c", "service_name": "web"},
		{"job": "bp", "app": "api", "pod": "p", "service_name": "api"},
		{"job": "bt", "app": "api", "pod": "t", "service_name": "api"},
		{"job": "bc", "app": "api", "pod": "k", "service_name": "api"},
		{"job": "be", "app": "api", "pod": "e", "service_name": "api"},
		{"job": "bd", "app": "api", "pod": "d", "service_name": "api"},
		{"job": "bm", "app": "api", "pod": "m", "service_name": "api"},
		{"job": "bq", "app": "api", "pod": "q", "service_name": "api"},
	}}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 23 * time.Second
	routes := []string{"/x", "/y"}
	statuses := []string{"200", "500", "404"}
	for s, labels := range f.Streams {
		for i := 0; ; i++ {
			// Each stream on a phase of its own, half a millisecond past a millisecond: every bound and step is whole
			// milliseconds, so no line sits on a window edge.
			at := first.Add(time.Duration(i)*every + time.Duration(s)*3*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			if labels["job"] == "bp" && i%2 == 1 {
				continue // a thinner stream: every line is a series, so the answer is as large as the lines are many
			}
			pairs := 1
			if labels["job"] == "bt" {
				pairs = 2
			}
			for k := 0; k < pairs; k++ {
				v := strconv.Itoa((i*7919+s*104729+k*613)%5000 + k)
				route, status := routes[(i/3+s)%len(routes)], statuses[(i/2+s)%len(statuses)]
				var line string
				switch labels["job"] {
				case "br":
					line = fmt.Sprintf(`{"duration_ms":%s,"route":%q,"status":%q}`, v, route, status)
				case "bd":
					line = fmt.Sprintf(`{"lat":"%dms","route":%q}`, (i%4)*100+50, route)
				case "bl":
					line = fmt.Sprintf(`duration_ms=%s route=%s status=%s`, v, route, status)
				case "bp":
					line = fmt.Sprintf(`{"duration_ms":%s,"req":"r%d"}`, v, i)
				case "bt":
					line = fmt.Sprintf(`{"duration_ms":%s,"route":%q}`, v, route)
				case "bc":
					// Keys named like stream labels (app, pod), a nested object and a dotted key (an empty value is absent in VictoriaLogs storage, a difference every route shares).
					line = fmt.Sprintf(`{"duration_ms":%s,"app":"zz%d","pod":"q","http":{"code":%s}`+`,"a.b":"v%d"}`, v, i%2, status, i%3)
				default:
					switch i % 5 {
					case 3:
						line = `{"duration_ms":"abc","route":"/x"}`
					case 4:
						line = `{"route":"/y"}`
					default:
						line = fmt.Sprintf(`{"duration_ms":%s,"route":%q}`, v, route)
					}
				}
				f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line,
					Metadata: map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}})
			}
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// bucketMergeReads counts the stats requests of a run that group by the canonical series value: the bucket merge's.
func bucketMergeReads(sent []string) int {
	n := 0
	for _, k := range sent {
		if strings.HasPrefix(k, "/select/logsql/stats_query") && strings.Contains(k, "__lvp_sid") {
			n++
		}
	}
	return n
}

// bucketMergeCountedError reports a run the merge route answered with Loki's conversion error at its first read: the
// series-limit count reads through the conversion check's counting gate, and the lookup of the first evaluation window
// runs beside it; either decides the error before any stats read of the merge (rootConversionFirst). The count marks
// the run: it is sent before the lookup's answer can stop it (the lookup is a round trip, the count a send).
func bucketMergeCountedError(sent []string) bool {
	for _, k := range sent {
		if q, err := url.QueryUnescape(k); err == nil && strings.HasPrefix(q, "/select/logsql/query") && strings.Contains(q, `count() if (__lvp_bad:="1") as b`) {
			return true
		}
	}
	return false
}

// TestBareRootBucketMergeMatchesLoki replays the recorded answers through the handlers and holds every run to Loki's
// answer: the same series (their labels), the same points.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-sum-series
func TestBareRootBucketMergeMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := bareRootQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, bareRootAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, bareRootAnswersPath)
	type row struct{ match, runs, merged int }
	table := map[string]*row{}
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
				key := prof.name + " " + mr.kind
				if table[key] == nil {
					table[key] = &row{}
				}
				table[key].runs++
				if bucketMergeReads(run.sent) > 0 || loki.Status == 400 && run.status == 400 && bucketMergeCountedError(run.sent) {
					table[key].merged++
				}
				switch {
				case len(d.classes) == 0:
					table[key].match++
				case bareRootTies(mq.q) && tieValueOnly(d):
					table[key].match++
				default:
					for c, ex := range d.classes {
						t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
					}
				}
			}
		}
	}
	keys := make([]string, 0, len(table))
	for k := range table {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "\n  %-36s %3d of %3d match Loki, %3d served by the bucket merge", k, table[k].match, table[k].runs, table[k].merged)
	}
	t.Logf("first, last, avg, stddev, stdvar, max, min and sum over time at the root against Loki (%d non-empty Loki answers):%s", nonEmpty, b.String())
	// The merge must serve what it is built for (all but the label-filter runs of each kind), and must leave a
	// step above the range to the raw evaluator: a fallback that still matches Loki must not pass for the new route.
	served := (len(bareRootShapes) - 1) * len(bareRootFunctions) // all but the filter before the parser
	for _, k := range keys {
		want := served
		if strings.HasSuffix(k, "step>range") {
			want = 0
		}
		if table[k].merged != want {
			t.Errorf("%s: %d runs served by the bucket merge, want %d", k, table[k].merged, want)
		}
	}
	if nonEmpty < len(queries)*len(metricKinds())*len(diffProfiles())/2 {
		t.Errorf("only %d of the runs have a non-empty Loki answer", nonEmpty)
	}
}
