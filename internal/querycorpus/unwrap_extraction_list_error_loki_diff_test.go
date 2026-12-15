package querycorpus_test

import (
	"os"
	"slices"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of an unwrap conversion error after an extraction list (`| logfmt duration_ms`,
// `| logfmt d="duration_ms"`, `| json duration_ms`): a range function over a label the list extracts, over data that
// holds a value the conversion rejects. Real Loki (the engine oracle, test/oracle/loki, which records an error as its
// HTTP writer puts it on the wire) and real VictoriaLogs (the serve oracle, test/oracle/vl, v1.56.0 and v1.49.0) over
// the same data, through the proxy's real query and query_range handlers, with the query plan's lowering on and off.
//
//   - Data: the metric differential's generator (buildMetricFixture): the catalogue lines of the selector, plus per
//     unwrapped label one json and one logfmt line per value, the last one a value the conversion rejects (abc).
//   - Queries: a logfmt list of one key, an alias, two keys, a key the unwrap does not read, under no aggregation,
//     sum, min, avg and stdvar (the shapes the series identity reads), the duration and bytes conversions, rate and
//     quantile; an `| __error__=""` after the unwrap and a line filter that drop the rejected lines (no error: values).
//   - Requests: the metric differential's four (instant, and an hour at step = range, step < range and step > range).
//
// A conversion error is found from the rows the unwrap gate flags, read again as stored and replayed through the
// query's stages as Loki runs them. The replay of an extraction list reads the listed keys alone, each under the label
// it names, so a row Loki rejects answers Loki's error (semantics/unwrap-extraction-list-conversion-error). Every run
// must be Loki's answer: the data of a 200, and the status, Content-Type and every byte of the body of an error.
// The answers are recorded (extractionListErrorAnswersPath; LVP_RUN_ORACLES=1 records them again, with GOMODCACHE set
// to a fresh directory when the shared module cache holds other copies of VictoriaLogs).

const extractionListErrorAnswersPath = "testdata/unwrap-extraction-list-error-loki-diff.jsonl.gz"

var extractionListErrorQueries = []string{
	`max_over_time({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms [5m])`,
	`sum by (app) (max_over_time({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms [5m]))`,
	`max_over_time({app="api-gateway"} | logfmt duration_ms | __error__="" | unwrap duration_ms [5m])`,
	`min by (app) (min_over_time({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms [5m]))`,
	`avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])`,
	`sum(stdvar_over_time({app="api-gateway"} | logfmt duration_ms, msg | unwrap duration_ms [5m]))`,
	`avg by (app) (stddev_over_time({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms [5m]))`,
	`sum by (app) (avg_over_time({app="api-gateway"} | logfmt size | unwrap bytes(size) [5m]))`,
	`sum by (app) (rate({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms [5m]))`,
	`quantile_over_time(0.9, {app="api-gateway"} | logfmt duration_ms | unwrap duration_ms [5m])`,
	// A listed key the rejected lines do not hold: Loki's label for it is empty.
	`max_over_time({app="api-gateway"} | logfmt duration_ms, route | unwrap duration_ms [5m])`,
	`max_over_time({app="api-gateway"} | json duration_ms, route | unwrap duration_ms [5m])`,
	`sum by (app) (max_over_time({app="api-gateway"} | logfmt duration_ms, route | unwrap duration_ms [5m]))`,
	// No error: the samples Loki fails on are dropped, or the lines that hold them never selected.
	`sum by (app) (stdvar_over_time({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms | __error__="" [5m]))`,
	`sum by (app) (max_over_time({app="api-gateway"} != "abc" | logfmt duration_ms | unwrap duration_ms [5m]))`,
	// A json list.
	`max_over_time({app="api-gateway"} | json duration_ms | unwrap duration_ms [5m])`,
	`max_over_time({app="api-gateway"} | json d="duration_ms" | unwrap d [5m])`,
	// A list that does not name the unwrapped label: Loki has no sample for it.
	`max_over_time({app="api-gateway"} | logfmt msg | unwrap duration_ms [5m])`,
	// The alias of a logfmt list over data without a rejected value.
	`avg_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms" | unwrap d [5m])`,
}

// extractionListErrorLowered are the queries run with the lowering on only: with it off the string translator reads
// the stream as the series for the value rows (semantics/unwrap-per-series-identity-raw-rows).
var extractionListErrorLowered = map[string]bool{
	`sum by (app) (stdvar_over_time({app="api-gateway"} | logfmt duration_ms | unwrap duration_ms | __error__="" [5m]))`: true,
	`avg_over_time({app="api-gateway"} != "abc" != "x1" | logfmt d="duration_ms" | unwrap d [5m])`:                       true,
	`sum by (app) (max_over_time({app="api-gateway"} != "abc" | logfmt duration_ms | unwrap duration_ms [5m]))`:          true,
}

// extractionListErrorKeys are the queries whose lines hold the key an alias reads (the generator writes the unwrapped
// label as the key): the label d, read from the key duration_ms.
var extractionListErrorKeys = map[string][2]string{
	`avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])`: {"d", "duration_ms"},
}

// extractionListErrorKnown are the runs that differ from Loki, query -> request kind -> the case that holds it open.
var extractionListErrorKnown = func() map[string]map[string]string {
	const alias = "semantics/unwrap-extraction-list-alias-and-unnamed-label"
	known := map[string]map[string]string{}
	add := func(q, id string, kinds ...string) {
		known[q] = map[string]string{}
		for _, k := range kinds {
			known[q][k] = id
		}
	}
	all := []string{"instant", "step=range", "step<range", "step>range"}
	// The kinds every known run holds: an alias in a logfmt list is read from raw rows, which carry no conversion check.
	aliasKinds := slices.Concat(all, func() (out []string) {
		for _, k := range all {
			out = append(out, k+" lowering off")
		}
		return out
	}())
	add(`avg_over_time({app="api-gateway"} | logfmt d="duration_ms" | unwrap d [5m])`, alias, aliasKinds...)
	// A list that does not name the unwrapped label: the unwrap reads the label from the whole line, so a series is
	// answered where Loki has no sample (the list drops the label).
	add(`max_over_time({app="api-gateway"} | logfmt msg | unwrap duration_ms [5m])`, alias, aliasKinds...)
	return known
}()

// TestUnwrapErrorAfterExtractionListMatchesLoki replays the recorded answers through the handlers: every request,
// with the lowering on and off, answers as Loki does, an error to the last byte of its body.
//
// conformance: semantics/unwrap-extraction-list-conversion-error, semantics/unwrap-extraction-list-alias-and-unnamed-label, semantics/extraction-list-empty-label
func TestUnwrapErrorAfterExtractionListMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := errorDifferentialRows(t, extractionListErrorQueries, extractionListErrorLowered, extractionListErrorKeys)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, extractionListErrorAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, extractionListErrorAnswersPath, queries, extractionListErrorKnown)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if errors == 0 || values == 0 {
		t.Fatalf("%d error answers and %d answers with values compared, want both", errors, values)
	}
}
