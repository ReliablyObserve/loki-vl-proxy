package proxy

import (
	"testing"
	"time"
)

// templateLineFilterRequests are template pipelines whose stages after the split hold a pattern line filter (|>, !>)
// or a line filter with `or` alternatives: log queries with each limit, direction and encoding, and range and instant
// metric queries over them.
func templateLineFilterRequests() []templatePipelineRequest {
	const prefixUnpack = "semantics/template-prefix-unpack-error-labels"
	logs := []struct{ id, q string }{
		{"pattern-empty", `{app="lf"} | label_format a="{{ .env | substr 0 3 }}" | label_format a="{{ .env | trim }}" |> ""`},
		{"pattern-keep", `{app="lf"} | label_format x="{{ .env | upper }}" |> "<_> /api/<_>"`},
		{"pattern-drop", `{app="lf"} | label_format x="{{ .env | upper }}" !> "<_> 500 <_>"`},
		{"pattern-or", `{app="lf"} | label_format x="{{ .env | upper }}" |> "<_> /health <_>" or "<_>/red<_>"`},
		{"pattern-line", `{app="lf"} | line_format "{{ __line__ | trunc 9 }}" |> "GET /<_>"`},
		{"or-contains", `{app="lf"} | line_format "{{ __line__ | trunc 9 }}" |= "GET" or "POST"`},
		{"or-excludes", `{app="lf"} | label_format x="{{ .env | upper }}" != "GET" or "200"`},
		{"or-regexp", `{app="lf"} | label_format x="{{ .env | upper }}" |~ "GET.*users" or "DELETE"`},
		{"or-not-regexp", `{app="lf"} | label_format x="{{ .env | upper }}" !~ "GET" or "PUT"`},
		// The shapes of semantics/template-log-internal-error over these lines: a parser, drop or a level filter
		// before or after the template, the template's output filtered by a pattern.
		{"case-unpack-after", `{app="lf"} | line_format "{{ .env | upper }}" |> "<_>V" | unpack`},
		{"case-pattern-before", "{app=\"lf\"} | label_format a=\"{{ .env | trunc 3 }}\" | pattern `<method> <path> <_>` |> \"<_>200<_>\""},
		{"case-drop-before", `{app="lf"} | drop a!="b" | label_format a="{{ .env | title }}" !> "<_>users<_>"`},
		{"case-pattern-then-or", `{app="lf"} | label_format a="{{ .env | repeat 2 }}" |> "GET<_>" |= "users" or "health"`},
		{"case-unpack-before", `{app="lf"} | unpack | label_format a="{{ .env | trim }}" !> "<_> /api/<_>"`},
		{"case-logfmt-before", `{app="lf"} | logfmt --strict --keep-empty a | label_format a="{{ .env | upper }}" !> "<_>ms"`},
		{"case-logfmt-after", `{app="lf"} | line_format "a={{ .env | b64enc }}" |> "a=<_>==" | logfmt --strict --keep-empty a`},
		// (The case's detected_level filter is a label Loki writes at ingest, which the engine's lines do not carry; a
		// stream label filter takes its place.)
		{"case-label-before", `{app="lf"} | line_format "{{ __line__ | upper }}" | env="dev" |> "GET<_>"`},
		// The same parser before the split with a json parser, and with a filter main's evaluator already ran.
		{"prefix-json-pattern", `{app="lf"} | json | label_format a="{{ .env | trim }}" !> "<_> /api/<_>"`},
		{"prefix-unpack-contains", `{app="lf"} | unpack | label_format a="{{ .env | trim }}" != "/api/"`},
		{"prefix-json-contains", `{app="lf"} | json | label_format a="{{ .env | trim }}" != "/api/"`},
		{"case-drop-after", `{app="lf"} | line_format "{{ __line__ | lower }}" |> "<_>ms" | drop env!="dev"`},
	}
	// An unpack before the split, on lines that are not JSON: Loki labels them with its JSONParserErr, the evaluator's
	// prefix does not (a difference this change does not touch).
	known := map[string]string{"case-unpack-before": prefixUnpack, "prefix-unpack-contains": prefixUnpack}
	var out []templatePipelineRequest
	for _, l := range logs {
		k := known[l.id]
		out = append(out,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100, known: k},
			templatePipelineRequest{id: l.id + "/categorized", query: l.q, limit: 100, categorized: true, known: k},
			templatePipelineRequest{id: l.id + "/forward7", query: l.q, limit: 7, forward: true, known: k},
		)
	}
	metrics := []struct{ id, q string }{
		{"pattern-sum", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" |> "<_> /api/<_>" [2m]))`},
		{"pattern-not", `count_over_time({app="lf"} | line_format "{{ __line__ | trunc 6 }}" !> "<_> /<_>" [5m])`},
		{"pattern-or-rate", `sum by (x) (rate({app="lf"} | label_format x="{{ .env | upper }}" |> "<_> 200 <_>" or "<_> 404 <_>" [2m]))`},
		{"or-sum", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" |= "GET" or "PUT" [2m]))`},
		{"or-not-rate", `sum by (x) (rate({app="lf"} | label_format x="{{ .env | upper }}" !~ "GET" or "PUT" [2m]))`},
		// The shapes of semantics/template-metric-internal-error over these lines.
		{"case-sum-drop", `sum by (level) (count_over_time({app="lf"} | line_format "{{ __line__ | upper }}" |> "<_>MS" | drop env!="dev" [2m]))`},
		{"case-sort-unpack", `sort(count_over_time({app="lf"} | line_format "{{ .env | upper }}" |> "<_>V" | unpack [2m]))`},
		{"case-max-logfmt", `max by (a) (count_over_time({app="lf"} | line_format "a={{ .env | b64enc }}" !> "a=<_>==" | logfmt --strict --keep-empty a [2m]))`},
		// A parser before the split in a metric, without an error filter.
		{"prefix-unpack-metric", `sum by (a) (count_over_time({app="lf"} | unpack | label_format a="{{ .env | trim }}" !> "<_> /api/<_>" [2m]))`},
		{"prefix-json-metric", `sum by (a) (count_over_time({app="lf"} | json | label_format a="{{ .env | trim }}" !> "<_> /api/<_>" [2m]))`},
		{"prefix-unpack-metric-contains", `sum by (a) (count_over_time({app="lf"} | unpack | label_format a="{{ .env | trim }}" != "/api/" [2m]))`},
		{"or-bytes", `sum by (x) (bytes_over_time({app="lf"} | label_format x="{{ .env | upper }}" |= "users" or "orders" [3m]))`},
	}
	// The metric over such a prefix answers 200 where Loki fails it with its JSONParserErr (400).
	knownMetric := map[string]string{"prefix-unpack-metric": prefixUnpack, "prefix-unpack-metric-contains": prefixUnpack}
	for _, m := range metrics {
		k := knownMetric[m.id]
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true, known: k},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true, known: k},
		)
	}
	return out
}

// Pattern line filters and line filters with `or` alternatives after the template stages answer what Loki answers
// (Loki's engine over the same lines, recorded with the engine oracle), through the proxy's routes against
// VictoriaLogs v1.49.0 and v1.56.0 (recorded through the serve oracle and replayed; LVP_RUN_ORACLES=1 records both
// again). Before the plan declared them, a pattern filter there answered 500 and an `or` ran its first alternative.
//
// conformance: semantics/template-log-internal-error, semantics/template-metric-internal-error, semantics/line-format-template-functions-on-victorialogs
func TestTemplateLineFiltersMatchLoki(t *testing.T) {
	compareTemplateRowsWithLoki(t, "template_line_filters", "testdata/template_line_filters_vl_answers.json.gz", templateLineFilterRequests())
}
