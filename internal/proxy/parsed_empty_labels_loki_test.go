package proxy

import (
	"testing"
	"time"
)

// emptyLabelRows are lines for the parsed empty label tests: a stream whose lines hold an owner key with an empty
// value, one with a value, none, an order id with and without a reason, and plain text (no line holds a level word); every shape repeats
// over ten minutes.
func emptyLabelRows(s0 time.Time) []pushdownRow {
	lines := []string{
		`"owner":"", x`,
		`"owner":"bob", x`,
		`owner none`,
		`orderId: 123e4567-e89b-12d3-a456-426614174000, reason: TIMEOUT`,
		`orderId: 123e4567-e89b-12d3-a456-426614174001`,
		`orderId: 123e4567-e89b-12d3-a456-426614174001, reason: RESET`,
		`no order here`,
		`"owner":"", y`,
	}
	var rows []pushdownRow
	for i := 0; i < 80; i++ {
		ts := s0.Add(time.Duration(i) * 7 * time.Second)
		rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "a", "service_name": "a"}, msg: lines[i%len(lines)]})
		if i%3 == 0 {
			rows = append(rows, pushdownRow{ts: ts.Add(time.Second), stream: map[string]string{"app": "a", "env": "dev", "service_name": "a"}, msg: lines[(i/3)%len(lines)]})
		}
	}
	return rows
}

// emptyLabelLogRequests are log query_range requests of q, backward with a limit of 100, with each encoding. In this
// configuration (no line field exposure) the categorized answer carries a regexp capture in the stream labels where
// Loki keeps it in the entry's parsed category, empty or not: held at its registry case.
func emptyLabelLogRequests(rows []struct{ id, q string }) []templatePipelineRequest {
	var out []templatePipelineRequest
	for _, m := range rows {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, limit: 100},
			templatePipelineRequest{id: m.id + "/categorized", query: m.q, limit: 100, categorized: true,
				known: "semantics/regexp-captures-in-categorized-stream-labels"},
		)
	}
	return out
}

// regexpEmptyGroupVLAnswers holds what VictoriaLogs answered the proxy for TestRegexpEmptyGroupLabelsMatchLoki.
const regexpEmptyGroupVLAnswers = "testdata/regexp_empty_group_vl_answers.json.gz"

// A `| regexp` named group that matched nothing, or took no part in the match (an optional group, a branch of an
// alternation not taken), is a label with an empty value on every line the regexp matched, as in Loki: the series
// {g=""} of a sum by (g), apart from the lines the regexp does not match (which keep their labels, the series {}), the
// label of the ungrouped range function's series, the stream labels of a log answer in both encodings, and the lines
// a label filter `g=""` or `g!=""` keeps. A group that never can be empty, a regexp that matches every line and one
// that matches the empty string under an anchor each take their own path (translate.CaptureSet). Range and instant,
// VictoriaLogs v1.49.0 and v1.56.0, against Loki's engine over the same lines.
//
// conformance: semantics/regexp-empty-group-label, loki_api_v1_query_range, loki_api_v1_query
func TestRegexpEmptyGroupLabelsMatchLoki(t *testing.T) {
	metrics := metricRequests([]struct{ id, q string }{
		{"empty-match", `sum by (g) (count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" [5m]))`},
		{"optional-never", `sum by (g) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" [5m]))`},
		{"optional-tail", `sum by (oid, kind) (count_over_time({app="a"} | regexp "orderId: (?P<oid>[0-9a-f-]{36})(, reason: (?P<kind>[A-Z_]+))?" [5m]))`},
		{"alternation", `sum by (g) (count_over_time({app="a"} | regexp "(?P<g>b+)|x" [5m]))`},
		{"anchored-nullable", `sum by (g) (count_over_time({app="a"} | regexp "(?P<g>x*)$" [5m]))`},
		{"never-empty", `sum by (g) (count_over_time({app="a"} | regexp "owner\":\"(?P<g>[^\"]+)\"" [5m]))`},
		{"ungrouped", `count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" [5m])`},
		{"rate", `sum by (g) (rate({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" [5m]))`},
		{"filter-empty", `sum by (g) (count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | g="" [5m]))`},
		{"filter-nonempty", `sum by (g) (count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | g!="" [5m]))`},
		{"by-env", `sum by (env, g) (count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" [5m]))`},
		{"topk", `topk(2, sum by (g) (count_over_time({app="a"} | regexp "(?P<g>x)?" [5m])))`},
	})
	logs := emptyLabelLogRequests([]struct{ id, q string }{
		{"log-empty-match", `{app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\""`},
		{"log-optional-never", `{app="a"} | regexp "(?P<g>zzz_never)?"`},
		{"log-filter-empty", `{app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | g=""`},
		{"log-optional-tail", `{app="a"} | regexp "orderId: (?P<oid>[0-9a-f-]{36})(, reason: (?P<kind>[A-Z_]+))?"`},
		{"log-anchored-nullable", `{app="a"} | regexp "(?P<g>x*)$"`},
	})
	compareRowsWithLoki(t, "regexp_empty_group", regexpEmptyGroupVLAnswers, emptyLabelRows, append(metrics, logs...))
}

// patternEmptyCaptureVLAnswers holds what VictoriaLogs answered the proxy for TestPatternEmptyCaptureLabelsMatchLoki.
const patternEmptyCaptureVLAnswers = "testdata/pattern_empty_capture_vl_answers.json.gz"

// A `| pattern` placeholder between two literals captures the empty string when nothing stands between them, as in
// Loki (`<_>"owner":"<g>"<_>` on `"owner":"", x` gives g=""; VictoriaLogs' extract pipe read the closing quote as the
// start of a quoted string); a leading literal must start the line; a placeholder whose literal is missing takes the
// rest of the line and the placeholders after it stay unset; a placeholder at the end takes the rest. The series of a
// sum by a placeholder, of the ungrouped range function, the lines a label filter keeps and the stream labels of a log
// answer, range and instant, VictoriaLogs v1.49.0 and v1.56.0, against Loki's engine over the same lines.
//
// conformance: semantics/pattern-empty-capture-label, loki_api_v1_query_range, loki_api_v1_query
func TestPatternEmptyCaptureLabelsMatchLoki(t *testing.T) {
	metrics := metricRequests([]struct{ id, q string }{
		{"empty-between-quotes", "sum by (g) (count_over_time({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` [5m]))"},
		{"ungrouped", "count_over_time({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` [5m])"},
		{"missing-tail-literal", "sum by (oid, g) (count_over_time({app=\"a\"} | pattern `orderId: <oid>, reason: <g>` [5m]))"},
		{"missing-tail-by-first", "sum by (oid) (count_over_time({app=\"a\"} | pattern `orderId: <oid>, reason: <g>` [5m]))"},
		// A grouping by the second tail's placeholder alone: the lines that matched no literal and those that matched
		// the first only are one series, {}, as in Loki (the group carries the second tail's marker, not the first's).
		{"missing-tail-by-second", "sum by (g) (count_over_time({app=\"a\"} | pattern `<_>: <oid>, reason: <g>` [5m]))"},
		{"leading-placeholder-rest", "sum by (a) (count_over_time({app=\"a\"} | pattern `<a> order here` [5m]))"},
		{"leading-literal", "sum by (a) (count_over_time({app=\"a\"} | pattern `no <a> here` [5m]))"},
		// `<a>:<b>` and `<a>order` capture text with a blank at an end (` 1`, `no `), which the instant raw-row route
		// trims (semantics/raw-row-parsed-value-trimmed): the log request below holds the first, the unit test both.
		{"empty-between-letters", "sum by (a) (count_over_time({app=\"a\"} | pattern `o<a>r` [5m]))"},
		{"filter-empty", "sum by (g) (count_over_time({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` | g=\"\" [5m]))"},
		{"topk-leading-literal", "topk(3, sum by (g) (count_over_time({app=\"a\"} | pattern `\"owner\":\"<g>\"<_>` [5m])))"},
		{"rate-by-env", "sum by (env, g) (rate({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` [5m]))"},
	})
	logs := emptyLabelLogRequests([]struct{ id, q string }{
		{"log-empty-between-quotes", "{app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>`"},
		{"log-missing-tail-literal", "{app=\"a\"} | pattern `orderId: <oid>, reason: <g>`"},
		{"log-two-placeholders", "{app=\"a\"} | pattern `<a>:<b>`"},
		{"log-filter-empty", "{app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` | g=\"\""},
	})
	compareRowsWithLoki(t, "pattern_empty_capture", patternEmptyCaptureVLAnswers, emptyLabelRows, append(metrics, logs...))
}
