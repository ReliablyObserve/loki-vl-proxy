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

// emptyLabelLogRequests are log query_range requests of q, backward with a limit of 100, with each encoding; the
// categorized request is held at the registry case categorizedKnown when it is not empty.
func emptyLabelLogRequests(categorizedKnown string, rows []struct{ id, q string }) []templatePipelineRequest {
	var out []templatePipelineRequest
	for _, m := range rows {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, limit: 100},
			templatePipelineRequest{id: m.id + "/categorized", query: m.q, limit: 100, categorized: true, known: categorizedKnown},
		)
	}
	return out
}

// categorizedCaptures is the registry case the categorized log requests of a regexp or pattern stage are held at: in
// this configuration (no line field exposure) the categorized answer carries a capture in the stream labels where
// Loki keeps it in the entry's parsed category, empty or not.
const categorizedCaptures = "semantics/regexp-captures-in-categorized-stream-labels"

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
		// The empty label follows the rest of the pipeline: a later drop takes it out, a keep of other labels too, a
		// keep that names it keeps it, a rename moves it, and a `without` aggregation drops it (Loki's without builds
		// its series without the labels whose value is empty).
		{"drop", `sum by (g) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" | drop g [5m]))`},
		{"drop-ungrouped", `count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | drop g [5m])`},
		{"drop-matcher", `sum by (g) (count_over_time({app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | drop g="" [5m]))`},
		{"keep-other", `sum by (g) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" | keep app [5m]))`},
		{"keep-it", `sum by (g) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" | keep g [5m]))`},
		{"rename", `sum by (g, h) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" | label_format h=g [5m]))`},
		{"without-env", `sum without (env) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" [5m]))`},
		{"without-it", `sum without (g) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" [5m]))`},
	})
	logs := emptyLabelLogRequests(categorizedCaptures, []struct{ id, q string }{
		{"log-empty-match", `{app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\""`},
		{"log-optional-never", `{app="a"} | regexp "(?P<g>zzz_never)?"`},
		{"log-filter-empty", `{app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | g=""`},
		{"log-optional-tail", `{app="a"} | regexp "orderId: (?P<oid>[0-9a-f-]{36})(, reason: (?P<kind>[A-Z_]+))?"`},
		{"log-anchored-nullable", `{app="a"} | regexp "(?P<g>x*)$"`},
	})
	// A later drop: no capture is left, so the categorized answer carries none in the stream labels and answers as
	// Loki in both encodings. A later rename: the renamed capture is the empty label (regexpCaptureFields follows
	// the rename), in the stream labels of the categorized answer like the captures above.
	logs = append(logs, emptyLabelLogRequests("", []struct{ id, q string }{
		{"log-drop", `{app="a"} | regexp "(?P<g>zzz_never)?" | drop g`},
	})...)
	logs = append(logs, emptyLabelLogRequests(categorizedCaptures, []struct{ id, q string }{
		{"log-rename", `{app="a"} | regexp "(?P<g>zzz_never)?" | label_format h=g`},
	})...)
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
		{"drop", "sum by (g) (count_over_time({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` | drop g [5m]))"},
		{"rename-tail", "sum by (oid, h) (count_over_time({app=\"a\"} | pattern `orderId: <oid>, reason: <g>` | label_format h=g [5m]))"},
		// A literal after the last placeholder: the placeholder takes the text up to its first occurrence (the extract
		// pipe writes the literal), empty between the quotes of `"owner":""`; where the line lacks it, the rest of the
		// line, as in Loki.
		{"trailing-literal", "sum by (g) (count_over_time({app=\"a\"} | pattern `<_>\"owner\":\"<g>\"` [5m]))"},
		{"trailing-literal-missing", "sum by (oid, g) (count_over_time({app=\"a\"} | pattern `<_>: <oid>, reason: <g>!` [5m]))"},
	})
	logs := emptyLabelLogRequests(categorizedCaptures, []struct{ id, q string }{
		{"log-empty-between-quotes", "{app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>`"},
		{"log-missing-tail-literal", "{app=\"a\"} | pattern `orderId: <oid>, reason: <g>`"},
		{"log-two-placeholders", "{app=\"a\"} | pattern `<a>:<b>`"},
		{"log-filter-empty", "{app=\"a\"} | pattern `<_>\"owner\":\"<g>\"<_>` | g=\"\""},
		{"log-trailing-literal", "{app=\"a\"} | pattern `<_>\"owner\":\"<g>\"`"},
	})
	compareRowsWithLoki(t, "pattern_empty_capture", patternEmptyCaptureVLAnswers, emptyLabelRows, append(metrics, logs...))
}

// emptyFormatRows are JSON and logfmt lines for the label_format, json and logfmt empty value tests: a JSON stream
// whose owner key is empty, has a value or is absent (and a platform key present or not), and a logfmt stream whose
// key is empty (`key=`), absent or has a value.
func emptyFormatRows(s0 time.Time) []pushdownRow {
	jsonLines := []string{`{"owner":"","platform":"ios"}`, `{"owner":"bob","platform":"web"}`, `{"platform":"web"}`, `{"other":1}`, `{"owner":""}`}
	logfmtLines := []string{`key= other=1`, `other=2`, `key=v other=3`}
	var rows []pushdownRow
	for i := 0; i < 60; i++ {
		ts := s0.Add(time.Duration(i) * 9 * time.Second)
		rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "j", "service_name": "j"}, msg: jsonLines[i%len(jsonLines)]})
		rows = append(rows, pushdownRow{ts: ts.Add(time.Second), stream: map[string]string{"app": "l", "service_name": "l"}, msg: logfmtLines[i%len(logfmtLines)]})
	}
	return rows
}

// labelFormatEmptyVLAnswers holds what VictoriaLogs answered the proxy for TestLabelFormatEmptyValueLabelsMatchLoki.
const labelFormatEmptyVLAnswers = "testdata/label_format_empty_vl_answers.json.gz"

// A label_format template that renders nothing writes its label with an empty value, as in Loki: `sum by (x)
// (count_over_time({app="j"} | json | label_format x="{{.platform}}" [5m]))` answers {x=""} for the lines without a
// platform key, and `label_format x="{{.owner}}"` {x=""} for the lines whose owner is empty or absent, after json
// and logfmt, on the ordered JSON evaluator, the stats route and the log route; a rename writes its label only where
// the source is. Range and instant, VictoriaLogs v1.49.0 and v1.56.0, against Loki's engine over the same lines.
//
// conformance: semantics/label-format-empty-value-label, loki_api_v1_query_range, loki_api_v1_query
func TestLabelFormatEmptyValueLabelsMatchLoki(t *testing.T) {
	metrics := metricRequests([]struct{ id, q string }{
		{"json-absent-key", `sum by (x) (count_over_time({app="j"} | json | label_format x="{{.platform}}" [5m]))`},
		{"json-empty-value", `sum by (x) (count_over_time({app="j"} | json | label_format x="{{.owner}}" [5m]))`},
		{"json-two", `sum by (x, y) (count_over_time({app="j"} | json | label_format x="{{.platform}}", y="{{.owner}}" [5m]))`},
		{"json-filter-empty", `sum by (x) (count_over_time({app="j"} | json | label_format x="{{.platform}}" | x="" [5m]))`},
		{"logfmt-empty-value", `sum by (x) (count_over_time({app="l"} | logfmt | label_format x="{{.key}}" [5m]))`},
		{"no-parser-missing", `sum by (x) (count_over_time({app="l"} | label_format x="{{.missing}}" [5m]))`},
		{"rename-missing", `sum by (x) (count_over_time({app="l"} | logfmt | label_format x=key [5m]))`},
		{"drop-after", `sum by (x) (count_over_time({app="l"} | label_format x="{{.missing}}" | drop x [5m]))`},
		// The text of a line filter is no stage: nothing reads it as a label_format.
		{"filter-text", "sum by (z) (count_over_time({app=\"l\"} != \"x | format `y` as z q\" [5m]))"},
	})
	for _, m := range []struct{ id, q, known string }{
		{"logfmt-ungrouped", `count_over_time({app="l"} | logfmt | label_format x="{{.key}}" [5m])`, "semantics/ungrouped-metric-after-logfmt-label-format-drops-parsed-labels"},
	} {
		metrics = append(metrics,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true, known: m.known},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true, known: m.known},
		)
	}
	logs := emptyLabelLogRequests("", []struct{ id, q string }{
		{"log-logfmt-format", `{app="l"} | logfmt | label_format x="{{.key}}"`},
		{"log-logfmt-format-filter", `{app="l"} | logfmt | label_format x="{{.key}}" | x=""`},
		{"log-no-parser-format", `{app="l"} | label_format x="{{.missing}}"`},
	})
	compareRowsWithLoki(t, "label_format_empty", labelFormatEmptyVLAnswers, emptyFormatRows, append(metrics, logs...))
}
