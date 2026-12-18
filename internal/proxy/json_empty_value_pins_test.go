package proxy

import (
	"testing"
	"time"
)

// jsonEmptyPinsVLAnswers holds what VictoriaLogs answered the proxy for TestJSONEmptyValueKeyPins.
const jsonEmptyPinsVLAnswers = "testdata/json_empty_pins_vl_answers.json.gz"

// A `| json` key with an empty value is a known difference (semantics/json-empty-value-label-series, the known
// differences page): Loki keeps `{"owner":""}` as owner="" (the series {owner=""}, the label in a log answer, the line
// `| owner=""` keeps), while VictoriaLogs groups an empty value and a missing key alike in a stats answer and leaves
// both out of its rows, so the proxy answers the line as one without the key. The requests held at the case must
// still differ; a `| json` key the line does not hold gives no label on both sides, pinned here so a later change is
// deliberate. Range and instant, VictoriaLogs v1.49.0 and v1.56.0, against Loki's engine over the same lines.
//
// conformance: semantics/json-empty-value-label-series, loki_api_v1_query_range, loki_api_v1_query
func TestJSONEmptyValueKeyPins(t *testing.T) {
	metrics := metricRequests([]struct{ id, q string }{
		{"pin-json-absent", `sum by (platform) (count_over_time({app="j"} | json [5m]))`},
		{"pin-json-absent-filter", `sum by (platform) (count_over_time({app="j"} | json | platform="" [5m]))`},
	})
	for _, m := range []struct{ id, q string }{
		{"known-json-empty", `sum by (owner) (count_over_time({app="j"} | json [5m]))`},
		{"known-json-empty-filter", `sum by (owner) (count_over_time({app="j"} | json | owner="" [5m]))`},
	} {
		metrics = append(metrics,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true, known: "semantics/json-empty-value-label-series"},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true, known: "semantics/json-empty-value-label-series"},
		)
	}
	logs := []templatePipelineRequest{
		{id: "log-known-json-empty", query: `{app="j"} | json | owner=""`, limit: 100, known: "semantics/json-empty-value-label-series"},
		// The lines without a platform include `{"owner":""}`, whose empty owner is the known difference.
		{id: "log-pin-json-absent", query: `{app="j"} | json | platform=""`, limit: 100, known: "semantics/json-empty-value-label-series"},
	}
	compareRowsWithLoki(t, "json_empty_pins", jsonEmptyPinsVLAnswers, emptyFormatRows, append(metrics, logs...))
}
