package querycorpus_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The Loki differential of a vector aggregation over a range function after a json extraction list of plain keys on a
// range longer than the step (semantics/unwrap-listed-json-key-long-window). Loki's series are the stream and the
// listed labels less the unwrapped one, and the plan names that identity for a json list as it does for a logfmt list
// (lower.ListedUnwrapIdentity): the window evaluator reads each series' step buckets and folds the aggregation over
// them, and no request reads the selector's rows. Real Loki (the engine oracle, test/oracle/loki) and real
// VictoriaLogs (the serve oracle, test/oracle/vl) over the same data, through the proxy's real query and query_range
// handlers.
//
//   - Data (jsonListLongWindowFixture), over the hour and ten minutes before metricEnd: three pods of app jl in two
//     namespaces writing a json line every two seconds, each with a number of its own (amount), an id of its own and a
//     route on most lines; app jm whose lines leave the amount out now and then, app jb whose amount is a word now and
//     then, and app jn that writes a line that is no json now and then.
//   - Requests: the metric differential's four (instant, and the hour at step = range, step < range, step > range),
//     and each range request again under a buffered bound of 256 KiB, which a read of the rows passes.
//
// Every run must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an
// error. The answers are recorded (jsonListLongWindowAnswersPath; LVP_RUN_ORACLES=1 records them again).

const jsonListLongWindowAnswersPath = "testdata/json-list-long-window-loki-diff.jsonl.gz"

// jsonListLongWindowSmallBuffer is a buffered bound a read of the selector's rows passes and the step buckets do not.
const jsonListLongWindowSmallBuffer = 256 << 10

var jsonListLongWindowQueries = []string{
	`sum by (ns) (max_over_time({app="jl"} | json amount | unwrap amount [5m]))`,
	// The key spelled as its own expression: the same list.
	`sum by (ns) (max_over_time({app="jl"} | json amount="amount" | unwrap amount [5m]))`,
	`sum(max_over_time({app="jl"} | json amount | unwrap amount [5m]))`,
	`avg by (ns) (avg_over_time({app="jl"} | json amount, route | unwrap amount [5m]))`,
	`max by (ns) (min_over_time({app="jl"} | json amount | unwrap amount [5m]))`,
	`sum(stddev_over_time({app="jl"} | json amount | unwrap amount [5m]))`,
	// A clause by a listed label names its empty value apart (semantics/extraction-list-empty-label): by a stream label.
	`min by (ns) (max_over_time({app="jl"} | json amount, route | unwrap amount [5m]))`,
	`sum by (ns) (last_over_time({app="jl"} | json amount | unwrap amount [5m]))`,
	// Lines without the key, with a word for a number, and lines that are no json.
	`sum by (ns) (max_over_time({app="jm"} | json amount | unwrap amount [5m]))`,
	`sum by (ns) (max_over_time({app="jb"} | json amount | unwrap amount [5m]))`,
	`sum by (ns) (max_over_time({app="jn"} | json amount | unwrap amount [5m]))`,
}

// jsonListLongWindowFixture is the differential's data (see above).
func jsonListLongWindowFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-10 * time.Minute)
	var fix metricFixture
	streams := []map[string]string{
		{"app": "jl", "ns": "x", "pod": "a", "service_name": "jl"},
		{"app": "jl", "ns": "x", "pod": "b", "service_name": "jl"},
		{"app": "jl", "ns": "y", "pod": "c", "service_name": "jl"},
		{"app": "jm", "ns": "x", "pod": "d", "service_name": "jm"},
		{"app": "jb", "ns": "y", "pod": "e", "service_name": "jb"},
		{"app": "jn", "ns": "x", "pod": "f", "service_name": "jn"},
	}
	routes := []string{"/a", "/b", "/c"}
	for s, labels := range streams {
		fix.Streams = append(fix.Streams, labels)
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*2*time.Second + time.Duration(s+1)*270*time.Millisecond + 3*time.Microsecond)
			if at.After(metricEnd) {
				break
			}
			amount := strconv.Itoa((i*7919+s*104729)%900+1) + ".25"
			line := `{"msg":"paid","id":"r` + strconv.Itoa(s) + "-" + strconv.Itoa(i) + `"`
			switch app := labels["app"]; {
			case app == "jm" && i%11 == 4:
				// No amount.
			case app == "jb" && i%17 == 9:
				line += `,"amount":"many"`
			default:
				line += `,"amount":` + amount
			}
			if i%7 != 0 {
				line += `,"route":"` + routes[(i/5+s)%3] + `"`
			}
			line += "}"
			if labels["app"] == "jn" && i%19 == 6 {
				line = "paid id=r" + strconv.Itoa(i) + " amount=" + amount
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line,
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	return fix
}

// jsonListLongWindowRows are the differential's rows: each query over the fixture, its four requests, then its range
// requests again under the small buffer.
func jsonListLongWindowRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := jsonListLongWindowFixture()
	var out []metricQuery
	for _, q := range jsonListLongWindowQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, 5*time.Minute)
		for _, r := range reqs[:len(reqs):len(reqs)] {
			if r.instant {
				continue
			}
			r.kind += " small buffer"
			r.bufLimit = jsonListLongWindowSmallBuffer
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true})
	}
	return out
}

// TestJSONListLongWindowMatchesLoki replays the recorded answers through the handlers: every request answers as Loki
// does, an error to the last byte of its body, and a range longer than the step over a json list's identity reads its
// step buckets, not the rows (no /select/logsql/query), under the small buffer too.
//
// conformance: semantics/unwrap-listed-json-key-long-window
func TestJSONListLongWindowMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := jsonListLongWindowRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, jsonListLongWindowAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, jsonListLongWindowAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 {
		t.Fatal("no answer with values compared")
	}
	answers := readMetricAnswersFrom(t, jsonListLongWindowAnswersPath)
	bucketed, small := 0, 0
	for _, mq := range queries {
		if !lower.ListedUnwrapIdentity(mq.plan) {
			t.Fatalf("%s: the plan names no extraction list's identity", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				// The lines of jm, jb and jn hold values the unwrap cannot convert: their error check may read a line.
				if !strings.HasPrefix(mr.kind, "step<range") || !strings.Contains(mq.q, `app="jl"`) {
					continue
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if run.status != 200 {
					continue
				}
				for _, k := range run.sent {
					if path, _, _ := strings.Cut(k, "?"); path == "/select/logsql/query" {
						t.Errorf("%s %s %s: read the selector's rows (%.200s)", prof.name, mr.kind, mq.q, k)
					}
				}
				bucketed++
				if mr.bufLimit > 0 {
					small++
				}
			}
		}
	}
	t.Logf("%d answers of a range longer than the step read from step buckets, %d of them under the small buffer", bucketed, small)
	if bucketed == 0 || small == 0 {
		t.Fatal("no range longer than the step was answered from step buckets, or none under the small buffer")
	}
}
