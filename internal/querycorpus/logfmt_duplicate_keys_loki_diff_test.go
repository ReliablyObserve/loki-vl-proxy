package querycorpus_test

import (
	"os"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The duplicate-key differential: a sum by labels directly over a range function of one bare `| logfmt` (Loki's
// parser hints ask the reader for the grouped labels) over lines that write a grouping label's key twice. Loki keeps
// the first non-empty value of a key a line writes twice, in any spelling its reader turns into the label's name
// (`zone_code=west zone.code=east` is zone_code="west", the other order "east"; `k=a k=b` is "a", `k= k=b` "b");
// VictoriaLogs' unpack keeps the last value of a key and reads each spelling apart.
//
//   - lfd: six lines in turn, four of them writing zone_code or k twice in some spelling, two that write each once.
//   - lfn: lines that write each key once: the duplicate-key count finds the window clean, the handlers answer.
//
// Replay every request with lowering on and off. No duplicate-key
// difference is allowed in either mode.
const logfmtDuplicateKeysAnswersPath = "testdata/logfmt-duplicate-keys-loki-diff.jsonl.gz"

var logfmtDuplicateKeysQueries = []string{
	`sum by (zone_code) (count_over_time({app="lfd"} | logfmt [1m]))`,
	`sum by (k) (count_over_time({app="lfd"} | logfmt [1m]))`,
	`sum by (zone_code, k) (rate({app="lfd"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfd"} | logfmt --strict [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfn"} | logfmt [1m]))`,
}

// logfmtDuplicateKeysFixture is the differential's data (see above), a line every three seconds from 20 minutes
// before the hour's grids start.
func logfmtDuplicateKeysFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	add := func(app string, lines []string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, map[string]string{"app": app, "service_name": app})
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*3*time.Second + 1500*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: lines[i%len(lines)],
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	add("lfd", []string{
		"zone_code=west zone.code=east n=1",
		"zone.code=east zone_code=west n=2",
		"k=a k=b",
		"k= k=b",
		"zone-code=x zone_code=z k=c",
		"zone_code=solo k=d",
	})
	add("lfn", []string{"zone_code=west n=1", "zone.code=east n=2", "zone-code=north"})
	return fix
}

func logfmtDuplicateKeysRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := logfmtDuplicateKeysFixture()
	var out []metricQuery
	for _, q := range logfmtDuplicateKeysQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, time.Minute)
		base := reqs[:len(reqs):len(reqs)]
		for _, r := range base {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
	}
	return out
}

// TestLogfmtDuplicateKeysMatchLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off, answers as Loki does, including each previously differing run.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtDuplicateKeysMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := logfmtDuplicateKeysRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, logfmtDuplicateKeysAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, logfmtDuplicateKeysAnswersPath, queries, nil)
	t.Logf("%d error answers and %d answers with values compared", errors, values)
	if values == 0 {
		t.Fatal("no answer with values compared")
	}
}
