package proxy

import "testing"

// logRequests are log rows of compareTemplateRowsWithLoki, each with limit 100 (plain and categorized), limit 7
// backward and limit 7 forward.
func logRequests(rows []struct{ id, q string }) []templatePipelineRequest {
	var out []templatePipelineRequest
	for _, l := range rows {
		out = append(out,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100},
			templatePipelineRequest{id: l.id + "/categorized", query: l.q, limit: 100, categorized: true},
			templatePipelineRequest{id: l.id + "/limit7", query: l.q, limit: 7},
			templatePipelineRequest{id: l.id + "/forward7", query: l.q, limit: 7, forward: true},
		)
	}
	return out
}

// templateParsersVLAnswers holds what VictoriaLogs answered the proxy for TestTemplateParsersMatchLoki.
const templateParsersVLAnswers = "testdata/template_parsers_vl_answers.json.gz"

// A regexp, pattern or unpack parser after a template that calls a function reads the template's output as Loki's
// parser does (U6): the named groups of a regexp (no match, an empty group, a name a stream label or a parsed label
// holds), a pattern's captures (a literal at the start, a literal the line does not hold, a trailing literal, an empty
// capture, <_>), an unpack's members and `_entry` (a line that is no object, an object without `_entry`), in log
// queries with each limit, direction and encoding and in range aggregations, VictoriaLogs v1.49.0 and v1.54.0,
// against Loki's engine over the same lines.
//
// conformance: semantics/template-function-parsers-and-unwrap, loki_api_v1_query_range, loki_api_v1_query
func TestTemplateParsersMatchLoki(t *testing.T) {
	lower := `{app="lf"} | line_format "{{ __line__ | lower }}"`
	requests := logRequests([]struct{ id, q string }{
		{"U6", lower + ` | regexp "(?P<verb>[a-z]+)"`},
		{"regexp-stream-name", `{app="lf"} | label_format y="{{ .env | upper }}" | regexp "(?P<env>[A-Z]+) (?P<path>/[a-z]+)"`},
		{"regexp-no-match", lower + ` | regexp "^(?P<x>zzz)"`},
		{"regexp-parsed-name", `{app="lf"} | label_format x="{{ .env | upper }}" | line_format "{{ __line__ | lower }}" | regexp "(?P<x>[a-z]+)"`},
		{"regexp-empty-group", lower + ` | regexp "(?P<a>[a-z]*)(?P<b>X?)"`},
		{"regexp-filter", lower + ` | regexp "(?P<verb>[a-z]+) (?P<path>[^ ]+)" | verb="get"`},
		{"pattern", lower + ` | pattern "<verb> <path> <status> <_>"`},
		{"pattern-partial", lower + ` | pattern "<verb> <path> <status> <dur> zzz <more>"`},
		{"pattern-prefix", lower + ` | pattern "get <path> <_>"`},
		{"pattern-trailing", lower + ` | pattern "<verb> <path> <status> <dur>ms"`},
		{"pattern-empty", `{app="lf"} | line_format "{{ .env | upper }}" | pattern "<a>DEV<b>"`},
		{"unpack", `{app="lf"} | line_format "{\"_entry\":\"{{ __line__ | trunc 8 }}\",\"k\":\"{{ .env | upper }}\",\"env\":\"e\"}" | unpack`},
		{"unpack-unpacked", `{app="lf"} | line_format "{\"a\":\"{{ .env | upper }}\"}" | unpack`},
		{"unpack-error", lower + ` | unpack`},
	})
	requests = append(requests, metricRequests([]struct{ id, q string }{
		{"regexp-metric", `sum by (verb) (count_over_time({app="lf"} | line_format "{{ __line__ | lower }}" | regexp "(?P<verb>[a-z]+)" [10m]))`},
		{"pattern-metric", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" | pattern "<verb> <_>" [5m])`},
		{"unpack-metric", `sum by (k) (rate({app="lf"} | line_format "{\"_entry\":\"x\",\"k\":\"{{ .env | upper }}\"}" | unpack [2m]))`},
	})...)
	compareTemplateRowsWithLoki(t, "template_parsers", templateParsersVLAnswers, requests)
}

// templateUnwrapVLAnswers holds what VictoriaLogs answered the proxy for TestTemplateUnwrapMatchesLoki.
const templateUnwrapVLAnswers = "testdata/template_unwrap_vl_answers.json.gz"

// A range function over a label unwrapped after a template that calls a function answers what Loki answers (U2): each
// function over the unwrapped values (sum, avg, min, max, first, last, stddev, stdvar, quantile, rate, rate_counter),
// a conversion (duration, bytes), a value the conversion rejects (Loki's SampleExtractionErr pipeline error, and the
// label filter after the unwrap that drops it), a label filter after the unwrap, a grouping of the range function and
// a vector aggregation over it, the unwrapped label left out of the series, range and instant, VictoriaLogs v1.49.0
// and v1.54.0, against Loki's engine over the same lines.
//
// conformance: semantics/template-function-parsers-and-unwrap, loki_api_v1_query_range, loki_api_v1_query
func TestTemplateUnwrapMatchesLoki(t *testing.T) {
	n := `{app="lf"} | label_format n="{{ len .env }}"`
	dur := `{app="lf"} | line_format "{{ __line__ | lower }}" | regexp "(?P<d>[0-9]+ms)$"`
	requests := metricRequests([]struct{ id, q string }{
		{"U2", `sum by (env) (sum_over_time(` + n + ` | unwrap n [10m]))`},
		{"unwrap-avg", `avg_over_time(` + n + ` | unwrap n [10m])`},
		{"unwrap-min-by", `min_over_time(` + n + ` | unwrap n [10m]) by (env)`},
		{"unwrap-max-without", `max_over_time(` + n + ` | unwrap n [10m]) without (app)`},
		{"unwrap-first", `first_over_time(` + dur + ` | unwrap duration(d) [2m])`},
		{"unwrap-last", `last_over_time(` + dur + ` | unwrap duration_seconds(d) [2m])`},
		{"unwrap-stddev", `stddev_over_time(` + dur + ` | unwrap duration(d) [5m])`},
		{"unwrap-stdvar", `stdvar_over_time(` + dur + ` | unwrap duration(d) [5m])`},
		{"unwrap-quantile", `quantile_over_time(0.9, ` + dur + ` | unwrap duration(d) [5m]) by (env)`},
		{"unwrap-rate", `rate(` + n + ` | unwrap n [1m])`},
		{"unwrap-rate-counter", `rate_counter(` + n + ` | unwrap n [1m])`},
		{"unwrap-bytes", `sum_over_time({app="lf"} | label_format b="{{ len .env }}KiB" | unwrap bytes(b) [10m])`},
		{"unwrap-post-filter", `sum_over_time(` + n + ` | unwrap n | env="dev" [10m])`},
		{"unwrap-error", `sum_over_time({app="lf"} | label_format n="{{ .env | upper }}" | unwrap n [10m])`},
		{"unwrap-error-dropped", `sum_over_time({app="lf"} | label_format n="{{ .env | upper }}" | unwrap n | __error__="" [10m])`},
		{"unwrap-missing", `sum_over_time(` + dur + ` | unwrap missing [10m])`},
		{"unwrap-topk", `topk(1, sum_over_time(` + n + ` | unwrap n [10m]))`},
	})
	compareTemplateRowsWithLoki(t, "template_unwrap", templateUnwrapVLAnswers, requests)
}
