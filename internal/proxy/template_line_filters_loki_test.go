package proxy

import (
	"testing"
	"time"
)

// templateLineFilterRequests are template pipelines whose stages after the split hold a pattern line filter (|>, !>)
// or a line filter with `or` alternatives: log queries with each limit, direction and encoding, and range and instant
// metric queries over them.
func templateLineFilterRequests() []templatePipelineRequest {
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
	}
	var out []templatePipelineRequest
	for _, l := range logs {
		out = append(out,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100},
			templatePipelineRequest{id: l.id + "/categorized", query: l.q, limit: 100, categorized: true},
			templatePipelineRequest{id: l.id + "/forward7", query: l.q, limit: 7, forward: true},
		)
	}
	metrics := []struct{ id, q string }{
		{"pattern-sum", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" |> "<_> /api/<_>" [2m]))`},
		{"pattern-not", `count_over_time({app="lf"} | line_format "{{ __line__ | trunc 6 }}" !> "<_> /<_>" [5m])`},
		{"pattern-or-rate", `sum by (x) (rate({app="lf"} | label_format x="{{ .env | upper }}" |> "<_> 200 <_>" or "<_> 404 <_>" [2m]))`},
		{"or-sum", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" |= "GET" or "PUT" [2m]))`},
		{"or-not-rate", `sum by (x) (rate({app="lf"} | label_format x="{{ .env | upper }}" !~ "GET" or "PUT" [2m]))`},
		{"or-bytes", `sum by (x) (bytes_over_time({app="lf"} | label_format x="{{ .env | upper }}" |= "users" or "orders" [3m]))`},
	}
	for _, m := range metrics {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true},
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
