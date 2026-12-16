package querycorpus_test

import (
	"maps"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the listed logfmt projection (semantics/unwrap-extraction-list-route-open): a range
// function over a label one logfmt list writes and unwraps, which the proxy answers from the listed keys VictoriaLogs
// unpacks instead of every line. Real Loki (the engine oracle) and real VictoriaLogs (the serve oracle, v1.56.0 and
// v1.49.0) over the same data, through the proxy's real handlers, with the query plan's lowering on and off.
//
// The data is the metric differential's generator plus a hazard per line, where VictoriaLogs' logfmt reader and
// Loki's might read a listed key differently, or where the line still decides the answer: a key twice, the alias and
// its source key in both orders, an escaped quote before the key, a quoted value, an empty value, keys that differ
// by a dot, a dash or case, a bare key, a pair without a key, a tab, a trailing space, a value in exponent form, a
// line over two lines, a row whose structured metadata holds
// the listed label, and values quoted by ' and ` (VictoriaLogs unquotes them, Loki rejects them: an error).
//
// The answers are recorded (listedHazardAnswersPath; LVP_RUN_ORACLES=1 records them again).

const listedHazardAnswersPath = "testdata/listed-logfmt-projection-hazard-loki-diff.jsonl.gz"

// listedHazards are the hazard lines added to the selected stream; a "stored" line stores the listed labels as
// structured metadata. A "hzerr" line holds a value Loki rejects. A row without a stored level (the projection keeps
// its line) is not among them: Loki's ingest gives every entry its detected_level, which the engine oracle does not
// run; TestListedProjectionMatchesTheWholeRows (internal/proxy) holds such rows to the whole read.
var listedHazards = []string{
	`amount=5 amount=7 msg=dup`,
	`amount=5 x=1 amount=7 msg=dupgap`,
	`a=4 amount=6 msg=aliasfirst`,
	`amount=6 a=4 msg=sourcefirst`,
	`msg="say \"hi\" amount=1" amount=8`,
	`amount="9.5" msg=quoted`,
	`amount= msg=empty`,
	`amount.x=99 x-amount=98 Amount=97 A=96 msg=near`,
	`foo amount=10 msg=bare`,
	`=x amount=11 msg=nokey`,
	"b=1\tamount=12 msg=tab",
	`amount=14 msg=trail `,
	"amount=19 msg=multi\nnext=1",
	`amount=1e2 msg=exp`,
	`amount=-3.25 msg=neg`,
	`amount=15 msg=stored`,
	`amount='16' msg=hzerr`,
	"amount=`17` msg=hzerr",
}

var listedHazardQueries = []string{
	`first_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	`stddev_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	`max_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	`avg_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	`last_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	`stdvar_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	// A value Loki rejects: Loki's error, to the byte.
	`avg_over_time({app="api-gateway"} |= "hzerr" | logfmt a="amount" | unwrap a [5m])`,
	// An instant query over [5m] reads the whole rows (listedProjectionMinSpan); over [20m] it is projected too.
	`avg_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [20m])`,
	`max_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt a="amount" | unwrap a [20m])`,
	`avg_over_time({app="api-gateway"} |= "hzerr" | logfmt a="amount" | unwrap a [20m])`,
	// A plain key the list extracts (semantics/unwrap-listed-plain-key-long-window): the same projection of one key.
	`avg_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt amount | unwrap amount [5m])`,
	`stddev_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt amount | unwrap amount [5m])`,
	`last_over_time({app="api-gateway"} != "abc" != "hzerr" | logfmt amount | unwrap amount [20m])`,
	`avg_over_time({app="api-gateway"} |= "hzerr" | logfmt amount | unwrap amount [20m])`,
}

// TestListedProjectionHazardsMatchLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off, answers as Loki does over the hazard lines; the recorded VictoriaLogs answers hold both
// projected rows (no line) and rows the keep filter kept the line of, so the projection is what was read.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedProjectionHazardsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := errorDifferentialRows(t, listedHazardQueries, nil, nil)
	for qi := range queries {
		fix := &queries[qi].fix
		key := "amount"
		at := slices.IndexFunc(fix.Entries, func(e metricEntry) bool {
			return strings.HasPrefix(e.Line, key+"=") || strings.HasPrefix(e.Line, "a=")
		})
		if at < 0 {
			t.Fatalf("%s: the generator wrote no logfmt line", queries[qi].q)
		}
		for j, line := range listedHazards {
			src := fix.Entries[at+j%3]
			md := maps.Clone(src.Metadata)
			switch {
			case strings.Contains(line, "msg=stored"):
				md["amount"], md["a"] = "77", "78"
			}
			line = strings.ReplaceAll(line, "amount", key)
			// A microsecond apart, inside the millisecond of the line it follows (metricTime).
			fix.Entries = append(fix.Entries, metricEntry{Stream: src.Stream, TS: src.TS + int64(j+1)*1000, Line: line, Metadata: md})
		}
		sort.SliceStable(fix.Entries, func(a, b int) bool { return fix.Entries[a].TS < fix.Entries[b].TS })
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, listedHazardAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, listedHazardAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
	projected, kept, byID, withStream := 0, 0, 0, 0
	for _, rec := range readMetricAnswersFrom(t, listedHazardAnswersPath) {
		for _, answers := range rec.VL {
			for _, a := range answers {
				for _, row := range strings.Split(a.Body, "\n") {
					switch {
					case strings.Contains(row, `"__lvp_line"`):
						kept++
					case strings.Contains(row, `"__lvp_u_`):
						projected++
					default:
						continue
					}
					// listedProjectionStreams: a projected row keeps its _stream_id, and the listing gives its _stream.
					if strings.Contains(row, `"_stream":`) {
						withStream++
					} else if strings.Contains(row, `"_stream_id":`) {
						byID++
					}
				}
			}
		}
	}
	t.Logf("VictoriaLogs answered %d projected rows and %d rows with their line kept; %d by _stream_id, %d with their _stream",
		projected, kept, byID, withStream)
	if projected == 0 || kept == 0 {
		t.Fatalf("%d projected rows and %d kept lines: the projection was not read", projected, kept)
	}
	if byID == 0 || withStream != 0 {
		t.Fatalf("%d rows by _stream_id and %d with their _stream: the stream listing was not read", byID, withStream)
	}
}
