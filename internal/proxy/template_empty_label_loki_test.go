package proxy

import (
	"testing"
	"time"
)

// templateEmptyLabelRequests are metric queries over a label a function template writes empty (a label the lines do
// not hold, read through a function), alone and beside a non-empty value of it: grouped by it alone and with another
// label, without, under label_replace, count and topk over the group, a binary operation matching on it, and an empty
// value written over a stream label; the label_format forms that write without a function (a rename, a constant)
// beside them; and log queries of the same stages.
func templateEmptyLabelRequests() []templatePipelineRequest {
	const empty = `label_format m="{{ .missing | lower }}"`
	const mixed = `label_format m="{{ if eq .env \"dev\" }}{{ .missing | lower }}{{ else }}{{ .env | upper }}{{ end }}"`
	logs := []struct{ id, q string }{
		{"log-mixed", `{app="lf"} | ` + mixed},
		{"log-overwrite", `{app="lf"} | label_format env="{{ .missing | lower }}"`},
		{"log-constant", `{app="lf"} | label_format m=""`},
		{"log-rename", `{app="lf"} | label_format m=missing`},
	}
	var out []templatePipelineRequest
	for _, l := range logs {
		out = append(out,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100, known: constantEmptyKnown[l.id]},
			templatePipelineRequest{id: l.id + "/categorized", query: l.q, limit: 100, categorized: true, known: constantEmptyKnown[l.id]},
		)
	}
	metrics := []struct{ id, q string }{
		{"by-empty", `sum by (m) (count_over_time({app="lf"} | ` + empty + ` [10m]))`},
		{"by-mixed", `sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m]))`},
		{"by-mixed-env", `sum by (m, env) (count_over_time({app="lf"} | ` + mixed + ` [10m]))`},
		{"without-mixed", `sum without (env) (count_over_time({app="lf"} | ` + mixed + ` [10m]))`},
		{"bare-mixed", `count_over_time({app="lf"} | ` + mixed + ` [10m])`},
		{"label-replace", `label_replace(count_over_time({app="lf"} | ` + mixed + ` [10m]), "y", "$1", "m", "(.*)")`},
		{"label-replace-by", `label_replace(sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m])), "y", "$1", "m", "(.*)")`},
		{"count-by", `count by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m]))`},
		{"topk-by", `topk(1, sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m])))`},
		{"avg-rate-by", `avg by (m) (rate({app="lf"} | ` + mixed + ` [2m]))`},
		{"binary-on", `sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m])) / on (m) sum by (m) (count_over_time({app="lf"} | ` + empty + ` [10m]))`},
		{"binary-self", `sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m])) / sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m]))`},
		{"binary-bare-self", `count_over_time({app="lf"} | ` + mixed + ` [10m]) / count_over_time({app="lf"} | ` + mixed + ` [10m])`},
		{"binary-scalar-by", `sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m])) * 2`},
		{"binary-compare-by", `sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m])) > 1`},
		{"binary-ignoring", `sum by (m, env) (count_over_time({app="lf"} | ` + mixed + ` [10m])) / ignoring (env) sum by (m) (count_over_time({app="lf"} | ` + mixed + ` [10m]))`},
		{"overwrite-by", `sum by (env) (count_over_time({app="lf"} | label_format env="{{ .missing | lower }}" [10m]))`},
		{"overwrite-by-app", `sum by (env, app) (count_over_time({app="lf"} | label_format env="{{ .missing | lower }}" [10m]))`},
		{"overwrite-bare", `count_over_time({app="lf"} | label_format env="{{ .missing | lower }}" [10m])`},
		{"constant-by", `sum by (m) (count_over_time({app="lf"} | label_format m="" [10m]))`},
		{"constant-overwrite-by", `sum by (env) (count_over_time({app="lf"} | label_format env="" [10m]))`},
		{"rename-by", `sum by (m) (count_over_time({app="lf"} | label_format m=missing [10m]))`},
		{"json-empty-by", `sum by (k) (count_over_time({app="lf"} | line_format "{\"k\":\"{{ .missing | lower }}\"}" | json [10m]))`},
		{"logfmt-empty-by", `sum by (k) (count_over_time({app="lf"} | line_format "k={{ .missing | lower }}" | logfmt [10m]))`},
	}
	for _, m := range metrics {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true, known: constantEmptyKnown[m.id]},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true, known: constantEmptyKnown[m.id]},
		)
	}
	return out
}

// constantEmptyKnown are the requests of a constant empty label_format value (no template, a native route), which
// lose the label Loki keeps: VictoriaLogs stores no empty field (semantics/label-format-constant-empty-label, open).
var constantEmptyKnown = map[string]string{
	"log-constant":          "semantics/label-format-constant-empty-label",
	"constant-by":           "semantics/label-format-constant-empty-label",
	"constant-overwrite-by": "semantics/label-format-constant-empty-label",
}

// A label a function template writes empty answers as Loki's engine does over the same lines (recorded with the
// engine oracle), through the proxy's routes against VictoriaLogs v1.49.0 and v1.56.0 (recorded through the serve
// oracle and replayed; LVP_RUN_ORACLES=1 records both again).
//
// conformance: semantics/template-empty-label-grouping, semantics/label-format-constant-empty-label, loki_api_v1_query_range, loki_api_v1_query
func TestTemplateEmptyLabelsMatchLoki(t *testing.T) {
	compareTemplateRowsWithLoki(t, "template_empty_labels", "testdata/template_empty_labels_vl_answers.json.gz", templateEmptyLabelRequests())
}
