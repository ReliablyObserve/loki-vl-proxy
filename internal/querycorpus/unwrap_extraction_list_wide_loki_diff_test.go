package querycorpus_test

import (
	"maps"
	"os"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of a logfmt extraction list before an unwrap outside the single-alias root read
// (semantics/unwrap-extraction-list-grouped-and-wide): an alias or a list that leaves the unwrapped label out under a
// vector aggregation, and a list of two keys with an alias. Same data, oracles and requests as
// TestUnwrapErrorAfterExtractionListMatchesLoki (the metric differential's generator, whose last value of each
// unwrapped label is one the conversion rejects; Loki's engine and VictoriaLogs v1.56.0 and v1.49.0 through the real
// handlers, lowering on and off, instant and the three range kinds).
//
// The rows with both the alias and its source key on one line (groupedAliasFirst, groupedSourceFirst) hold which pair
// Loki keeps there; under a grouping Loki's parser hints read (the hints* rows) it reads only the keys the query needs
// and stops once it holds them.

const extractionListWideAnswersPath = "testdata/unwrap-extraction-list-wide-loki-diff.jsonl.gz"

const (
	groupedAlias       = `sum by (app) (avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]))`
	groupedOmitted     = `sum by (app) (max_over_time({app="api-gateway"} | logfmt msg | unwrap duration_ms [5m]))`
	twoKeyAlias        = `max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m])`
	groupedAliasFirst  = `sum by (app) (max_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms" | unwrap d [5m]))`
	groupedSourceFirst = `sum by (app) (min_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms" | unwrap d [5m]))`
	// A stored label the list leaves out, under a grouping: every entry's value is rejected. Loki names a failing series
	// of its first erroring step at random (quality/pipeline-error-series-chosen-at-random: two recordings of
	// `| logfmt msg | unwrap app` named series of other streams and msg values), so the data holds one stream and the
	// list a key no line holds: one series (one stream, one level), whose error Loki names to the byte.
	byMsgAliasFirst      = `sum by (msg) (max_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms", msg | unwrap d [5m]))`
	byMsgSourceFirst     = `sum by (msg) (min_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms", msg | unwrap d [5m]))`
	byMsgMsgFirst        = `max by (msg) (max_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms", msg | unwrap d [5m]))`
	byMsgSourceMsgFirst  = `min by (msg) (min_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms", msg | unwrap d [5m]))`
	rangeByMsgAliasFirst = `max_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg)`
	rangeByAppAliasFirst = `max_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms" | unwrap d [5m]) by (app)`
	storedOneStream      = `sum by (app) (max_over_time({app="api-gateway"} | logfmt route | unwrap app [5m]))`
	// Loki's parser hints (semantics/unwrap-extraction-list-range-grouping-hints): under a grouping by labels or by
	// none (the range function's own, or a sum's around sum_over_time or rate) the parser reads a key only when it is a
	// listed label or one the query needs, and stops once it holds every label the query needs.
	hintsRangeSource   = `max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]) by (app, cluster)`
	hintsSumSource     = `sum by (app) (sum_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]))`
	hintsRateSource    = `sum(rate({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]))`
	hintsWithoutSource = `sum without (cluster) (sum_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]))`
	hintsBySource      = `max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]) by (duration_ms)`
	hintsByMsgSource   = `max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg)`
	hintsPostSource    = `max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d | duration_ms="" [5m]) by (app)`
	hintsByNone        = `max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]) by ()`
	hintsByNoneFirst   = `max_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms" | unwrap d [5m]) by ()`
	hintsPlainFirst    = `avg_over_time({app="api-gateway"} |= "d=42" | logfmt d | unwrap d [5m]) by ()`
	hintsPlainLast     = `avg_over_time({app="api-gateway"} |= "d=42" | logfmt d | unwrap d [5m]) by (app)`
	hintsSumByMsgFirst = `sum by (msg) (sum_over_time({app="api-gateway"} |= "d=42" | logfmt d="duration_ms", msg | unwrap d [5m]))`
)

var extractionListWideQueries = []string{
	groupedAlias, groupedOmitted, twoKeyAlias,
	// The same families: a stored label the list leaves out (Loki's conversion error for its value), no rejected value
	// (values), other aggregations and groupings, both key orders of a two-key list.
	storedOneStream,
	`sum by (app) (avg_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms" | unwrap d [5m]))`,
	`max_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms", msg | unwrap d [5m])`,
	`sum(min_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]))`,
	`max by (app) (avg_over_time({app="api-gateway"} != "abc" != "x1" | logfmt msg, d="duration_ms" | unwrap d [5m]))`,
	`sum without (msg) (max_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms", msg | unwrap d [5m]))`,
	`sum by (app) (max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]))`,
	`avg by (app) (max_over_time({app="api-gateway"} | logfmt msg | unwrap latency [5m]))`,
	groupedAliasFirst, groupedSourceFirst,
	// A grouping by a label the list writes: Loki's parser reads the labels the query needs and may stop once it holds
	// them, so the key order on the line decides which pair it keeps.
	byMsgAliasFirst, byMsgSourceFirst, byMsgMsgFirst, byMsgSourceMsgFirst, rangeByMsgAliasFirst,
	`sum by (msg) (max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]))`,
	// A grouping of the range function's own.
	`max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]) by (app)`,
	rangeByAppAliasFirst,
	`max_over_time({app="api-gateway"} | logfmt msg | unwrap duration_ms [5m]) by (app)`,
	`max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (app)`,
	`max_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg)`,
	hintsRangeSource, hintsSumSource, hintsRateSource, hintsWithoutSource, hintsBySource, hintsByMsgSource,
	hintsPostSource, hintsByNone, hintsByNoneFirst, hintsPlainFirst, hintsPlainLast, hintsSumByMsgFirst,
	// An offset on the alias, an alias named like the unwrapped label beside a plain key, --strict on the alias (the
	// routes it had), a plain unwrapped key beside an alias (the routes it had).
	`max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m] offset 1m)`,
	`max_over_time({app="api-gateway"} | logfmt duration_ms="d", msg | unwrap duration_ms [5m])`,
	`max_over_time({app="api-gateway"} | logfmt --strict d="duration_ms" | unwrap d [5m])`,
	`max_over_time({app="api-gateway"} | logfmt duration_ms, m="msg" | unwrap duration_ms [5m])`,
	// The wrappers Loki keeps the error through, and their answers without one.
	`sort(sum by (app) (avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])))`,
	`topk(1, max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]))`,
	`sum by (app) (avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])) * 2`,
	`label_replace(sum by (app) (max_over_time({app="api-gateway"} | logfmt msg | unwrap duration_ms [5m])), "x", "$1", "app", "(.*)")`,
	`stddev(max_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms", msg | unwrap d [5m]))`,
	`count by (app) (max_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms", msg | unwrap d [5m]))`,
}

// extractionListWideLines are the queries whose data has each line `d=42 msg=harvested` replaced by a line that also
// holds the alias's source key: last-pair-wins reads 17 where the first pair read is 42, and the reverse.
var extractionListWideLines = map[string]string{
	groupedAliasFirst:    "d=42 msg=harvested duration_ms=17",
	groupedSourceFirst:   "duration_ms=17 d=42 msg=harvested",
	byMsgAliasFirst:      "d=42 msg=harvested duration_ms=17",
	byMsgSourceFirst:     "duration_ms=17 msg=harvested d=42",
	byMsgMsgFirst:        "msg=harvested d=42 duration_ms=17",
	byMsgSourceMsgFirst:  "msg=harvested duration_ms=17 d=42",
	rangeByMsgAliasFirst: "d=42 msg=harvested duration_ms=17",
	rangeByAppAliasFirst: "d=42 msg=harvested duration_ms=17",
	hintsByNoneFirst:     "d=42 msg=harvested d=17",
	hintsPlainFirst:      "d=42 msg=harvested d=17",
	hintsPlainLast:       "d=42 msg=harvested d=17",
	hintsSumByMsgFirst:   "d=42 msg=harvested d=17",
}

// extractionListWideKeys are the queries whose lines hold the key an alias reads (query -> {label, key}).
var extractionListWideKeys = map[string][2]string{
	groupedAlias: {"d", "duration_ms"},
	twoKeyAlias:  {"d", "duration_ms"},
	`sum(min_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m]))`:                 {"d", "duration_ms"},
	`sum by (app) (max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]))`:  {"d", "duration_ms"},
	`max_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m] offset 1m)`:            {"d", "duration_ms"},
	`max_over_time({app="api-gateway"} | logfmt --strict d="duration_ms" | unwrap d [5m])`:             {"d", "duration_ms"},
	`max_over_time({app="api-gateway"} | logfmt duration_ms="d", msg | unwrap duration_ms [5m])`:       {"duration_ms", "d"},
	`sort(sum by (app) (avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])))`: {"d", "duration_ms"},
	`topk(1, max_over_time({app="api-gateway"} | logfmt d="duration_ms", msg | unwrap d [5m]))`:        {"d", "duration_ms"},
	`sum by (app) (avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])) * 2`:   {"d", "duration_ms"},
	hintsRangeSource:   {"d", "duration_ms"},
	hintsSumSource:     {"d", "duration_ms"},
	hintsRateSource:    {"d", "duration_ms"},
	hintsWithoutSource: {"d", "duration_ms"},
	hintsBySource:      {"d", "duration_ms"},
	hintsByMsgSource:   {"d", "duration_ms"},
	hintsPostSource:    {"d", "duration_ms"},
}

// TestUnwrapExtractionListWideMatchesLoki replays the recorded answers through the handlers: every request, with the
// lowering on and off, answers as Loki does, an error to the last byte of its body.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide, semantics/unwrap-extraction-list-range-grouping-hints
func TestUnwrapExtractionListWideMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := errorDifferentialRows(t, extractionListWideQueries, nil, extractionListWideKeys)
	// The alias and its source key on one line, in the orders extractionListWideLines writes.
	for _, q := range queries {
		line, ok := extractionListWideLines[q.q]
		if !ok {
			continue
		}
		for i, entry := range q.fix.Entries {
			if entry.Line == "d=42 msg=harvested" {
				q.fix.Entries[i].Line = line
			}
		}
	}
	for _, q := range queries {
		if q.q != storedOneStream {
			continue
		}
		first, level := -1, ""
		for i, entry := range q.fix.Entries {
			if q.fix.Streams[entry.Stream]["app"] != "api-gateway" {
				continue
			}
			if first < 0 {
				first, level = entry.Stream, entry.Metadata["detected_level"]
			}
			q.fix.Entries[i].Stream = first
			if _, ok := entry.Metadata["detected_level"]; ok {
				q.fix.Entries[i].Metadata = maps.Clone(entry.Metadata)
				q.fix.Entries[i].Metadata["detected_level"] = level
			}
		}
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, extractionListWideAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, extractionListWideAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
}
