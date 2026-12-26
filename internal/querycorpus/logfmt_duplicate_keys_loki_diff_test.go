package querycorpus_test

import (
	"fmt"
	"os"
	"slices"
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
//   - lfd: seven lines in turn, five of them writing zone_code or k twice in some spelling (one the second time bare), two that write each once.
//   - lfn: lines that write each key once: the duplicate-key count finds the window clean, the handlers answer.
//
// The requests are the metric differential's four, with the lowering on and off. The proxy answers these lines with
// VictoriaLogs' reading (an open case): the runs listed in logfmtDuplicateKeysKnown differ from Loki and must keep
// differing until a fix, every other run must be Loki's answer. The answers are recorded
// (logfmtDuplicateKeysAnswersPath; LVP_RUN_ORACLES=1 records them again).

const (
	logfmtDuplicateKeysAnswersPath = "testdata/logfmt-duplicate-keys-loki-diff.jsonl.gz"
	logfmtDuplicateKeysCase        = "semantics/logfmt-duplicate-key-first-wins"
)

// logfmtDuplicateKeysKnown are the queries whose runs answer otherwise than Loki (every request kind, with the lowering
// on and off), held open by logfmtDuplicateKeysCase. A run that comes to match Loki fails the test until its query
// leaves the list, so the list only shrinks.
var logfmtDuplicateKeysKnown = []string{}

var logfmtDuplicateKeysQueries = []string{
	`sum by (zone_code) (count_over_time({app="lfd"} | logfmt [1m]))`,
	`sum by (k) (count_over_time({app="lfd"} | logfmt [1m]))`,
	`sum by (zone_code, k) (rate({app="lfd"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfd"} | logfmt --strict [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfd"} | logfmt --keep-empty [1m]))`,
	`sum by (zone_code, k) (count_over_time({app="lfd"} | logfmt --strict --keep-empty [1m]))`,
	`sum by (k) (rate({app="lfd"} | logfmt --strict [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfn"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfn"} | logfmt --strict [1m]))`,
	// lfs: every line that writes a key twice is plain (no quote, no escape, ASCII keys): the stats read alone reads them
	// as Loki does. lfa: lines that are not plain (quotes, escapes, a key with a multibyte rune, an unterminated quote).
	`sum by (zone_code) (count_over_time({app="lfs"} | logfmt [1m]))`,
	`sum by (zone_code) (rate({app="lfs"} | logfmt [1m]))`,
	`sum by (zone_code, k) (count_over_time({app="lfs"} | logfmt [1m]))`,
	`sum by (k) (count_over_time({app="lfs"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfs"} | logfmt --strict [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfs"} | logfmt --keep-empty [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfa"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfa"} | logfmt --strict [1m]))`,
	`sum by (zone_code, k) (rate({app="lfa"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfq"} | logfmt [1m]))`,
}

// logfmtDuplicateKeysBigQueries are the queries over lines past every bound the line read keeps (a line each second,
// every one of its own text: more distinct lines than the identity route's ceiling and the series limit): lfb writes
// a label's key twice on every line, lfr on one line in two hundred (in either order).
var logfmtDuplicateKeysBigQueries = []string{
	`sum by (zone_code) (count_over_time({app="lfb"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfr"} | logfmt [1m]))`,
	`sum by (zone_code) (rate({app="lfb"} | logfmt [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfb"} | logfmt --strict [1m]))`,
	`sum by (zone_code) (count_over_time({app="lfr"} | logfmt --strict [1m]))`,
	`sum by (zone_code) (rate({app="lfr"} | logfmt --keep-empty [1m]))`,
}

// logfmtDuplicateKeysBigFixture is the data of logfmtDuplicateKeysBigQueries.
func logfmtDuplicateKeysBigFixture() metricFixture {
	from := metricEnd.Add(-metricWindow).Add(-20 * time.Minute)
	var fix metricFixture
	add := func(app string, line func(i int) string) {
		stream := len(fix.Streams)
		fix.Streams = append(fix.Streams, map[string]string{"app": app, "service_name": app})
		for i := 0; ; i++ {
			at := from.Add(time.Duration(i)*time.Second + 500*time.Millisecond)
			if at.After(metricEnd) {
				break
			}
			fix.Entries = append(fix.Entries, metricEntry{Stream: stream, TS: at.UnixNano(), Line: line(i),
				Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	add("lfb", func(i int) string {
		if i%2 == 0 {
			return fmt.Sprintf("id=%d zone_code=west zone.code=east", i)
		}
		return fmt.Sprintf("id=%d zone.code=east zone_code=west", i)
	})
	add("lfr", func(i int) string {
		switch i % 400 {
		case 0:
			return fmt.Sprintf("id=%d zone_code=west zone.code=east", i)
		case 200:
			return fmt.Sprintf("id=%d zone.code=east zone_code=west", i)
		}
		return fmt.Sprintf("id=%d zone.code=east", i)
	})
	return fix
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
		`zone.code="east" zone_code`, // a later bare key: Loki keeps the first value, the stats read the empty one
	})
	add("lfs", []string{
		"zone_code=west zone.code=east n=1",
		"zone.code=east zone_code=west n=2",
		"k=a k=b",
		"k= k=b",
		"zone-code=x zone_code=z k=c",
		"zone_code= zone.code=east",
		"zone.code=east zone_code=",
		"zone_code=solo k=d",
		"zone.code=a zone-code=b zone_code=c",
		"zone_code=  zone.code=east zone-code=north k=e",
	})
	add("lfa", []string{
		`zone_code="west" zone.code=east`,
		`zone.code="east" zone_code=west`,
		`zone_code="a\"b" zone.code=east`,
		"zone\u00e9code=mb zone_code=z",
		`zone_code="open zone.code=east`,
		"zone_code=west zone.code=east",
		"zone_code=solo k=d",
	})
	add("lfq", []string{
		`"zone.code"=q zone_code=w k=a k=b`,
		"zone_code=west zone.code=east",
		"zone_code=solo k=d",
	})
	add("lfn", []string{"zone_code=west n=1", "zone.code=east n=2", "zone-code=north"})
	return fix
}

func logfmtDuplicateKeysRows(t *testing.T) []metricQuery {
	t.Helper()
	fix, big := logfmtDuplicateKeysFixture(), logfmtDuplicateKeysBigFixture()
	var out []metricQuery
	for _, q := range append(slices.Clone(logfmtDuplicateKeysQueries), logfmtDuplicateKeysBigQueries...) {
		fix := fix
		if slices.Contains(logfmtDuplicateKeysBigQueries, q) {
			fix = big
		}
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
// lowering on and off, answers as Loki does, except the open runs of logfmtDuplicateKeysKnown, which must still
// differ.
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
	known := map[string]map[string]string{}
	for _, mq := range queries {
		if !slices.Contains(logfmtDuplicateKeysKnown, mq.q) {
			continue
		}
		known[mq.q] = map[string]string{}
		for _, mr := range mq.reqs {
			known[mq.q][mr.kind] = logfmtDuplicateKeysCase
		}
	}
	errors, values := checkErrorDifferential(t, logfmtDuplicateKeysAnswersPath, queries, known)
	t.Logf("%d error answers and %d answers with values compared", errors, values)
	if values == 0 {
		t.Fatal("no answer with values compared")
	}
}
