package proxy

import "testing"

// logfmtEmptyPinsVLAnswers holds what VictoriaLogs answered the proxy for TestLogfmtEmptyValuePins.
const logfmtEmptyPinsVLAnswers = "testdata/logfmt_empty_pins_vl_answers.json.gz"

// An empty `| logfmt` value (`key=`) gives no label on Loki and on the proxy alike (the stage drops it), and a key the
// line does not hold gives none either: pinned so a later change is deliberate. Range and instant, VictoriaLogs
// v1.49.0 and v1.56.0, against Loki's engine over the same lines.
//
// conformance: semantics/label-format-empty-value-label, loki_api_v1_query_range, loki_api_v1_query
func TestLogfmtEmptyValuePins(t *testing.T) {
	metrics := metricRequests([]struct{ id, q string }{
		{"pin-logfmt-empty", `sum by (key) (count_over_time({app="l"} | logfmt [5m]))`},
		{"pin-logfmt-empty-filter", `sum by (key) (count_over_time({app="l"} | logfmt | key="" [5m]))`},
		{"pin-logfmt-other", `sum by (other) (count_over_time({app="l"} | logfmt [5m]))`},
	})
	logs := emptyLabelLogRequests("", []struct{ id, q string }{
		{"log-pin-logfmt-empty", `{app="l"} | logfmt`},
		{"log-pin-logfmt-empty-filter", `{app="l"} | logfmt | key=""`},
	})
	compareRowsWithLoki(t, "logfmt_empty_pins", logfmtEmptyPinsVLAnswers, emptyFormatRows, append(metrics, logs...))
}
