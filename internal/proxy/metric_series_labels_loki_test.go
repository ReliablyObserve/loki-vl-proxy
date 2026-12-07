package proxy

import (
	"testing"
	"time"
)

// metricRequests are metric rows of compareTemplateRowsWithLoki, each a range request (step 60 s) and an instant one.
func metricRequests(rows []struct{ id, q string }) []templatePipelineRequest {
	var out []templatePipelineRequest
	for _, m := range rows {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true},
		)
	}
	return out
}

// labelFormatSeriesVLAnswers holds what VictoriaLogs answered the proxy for TestLabelFormatSeriesLabelsMatchLoki.
const labelFormatSeriesVLAnswers = "testdata/label_format_series_vl_answers.json.gz"

// A label a label_format writes without a template function is a label of every metric series that keeps it, as in
// Loki: a literal, a field reference, a rename (the target replaces the source), an empty value (no label), the label
// dropped or kept again, under the aggregations that keep every label (none, without, topk, sort) and as the operand of
// a binary operation, whose join then finds the pairs Loki finds (B1f, B1p). Range and instant, VictoriaLogs v1.49.0
// and v1.54.0, against Loki's engine over the same lines.
//
// conformance: semantics/label-format-label-missing-from-metric-series, loki_api_v1_query_range, loki_api_v1_query
func TestLabelFormatSeriesLabelsMatchLoki(t *testing.T) {
	compareTemplateRowsWithLoki(t, "label_format_series", labelFormatSeriesVLAnswers, metricRequests([]struct{ id, q string }{
		{"literal", `count_over_time({app="lf"} | label_format x="lit" [10m])`},
		{"field", `count_over_time({app="lf"} | label_format x="{{ .env }}" [10m])`},
		{"rename", `count_over_time({app="lf"} | label_format x=env [10m])`},
		{"rename-metadata", `count_over_time({app="lfm"} | label_format x=trace [10m])`},
		{"two", `count_over_time({app="lf"} | label_format x="{{ .env }}-{{ .app }}", y="b" [5m])`},
		{"empty", `count_over_time({app="lf"} | label_format x="{{ .missing }}" [10m])`},
		{"overwrite-stream", `count_over_time({app="lf"} | label_format env="lit" [10m])`},
		{"then-drop", `count_over_time({app="lf"} | label_format x="lit" | drop x [10m])`},
		{"then-keep", `count_over_time({app="lf"} | label_format x="lit" | keep x [10m])`},
		{"filter", `count_over_time({app="lf"} | label_format x="{{ .env }}" | x="dev" [10m])`},
		{"rate", `rate({app="lf"} | label_format x="lit" [2m])`},
		{"bytes", `bytes_over_time({app="lf"} | label_format x="lit" [10m])`},
		{"without", `sum without (env) (count_over_time({app="lf"} | label_format x="{{ .env }}" [10m]))`},
		{"topk", `topk(1, count_over_time({app="lf"} | label_format x="lit" [10m]))`},
		{"sort", `sort(count_over_time({app="lf"} | label_format x="lit" [3m]))`},
		{"by-x", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env }}" [10m]))`},
		{"B1f", `sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env }}" [10m]) / count_over_time({app="lf"} [10m]))`},
		{"B1p", `sum by (env) (count_over_time({app="lf"} | label_format x="lit" [10m]) / count_over_time({app="lf"} [10m]))`},
		{"binary-literal", `count_over_time({app="lf"} | label_format x="lit" [5m]) / count_over_time({app="lf"} [5m])`},
		{"binary-ignoring", `count_over_time({app="lf"} | label_format x="lit" [5m]) / ignoring(x) count_over_time({app="lf"} [5m])`},
		{"binary-self", `count_over_time({app="lf"} | label_format x="lit" [5m]) / count_over_time({app="lf"} | label_format x="lit" [5m])`},
		{"json", `count_over_time({app="lf"} | label_format x="lit" | json [10m])`},
		{"unwrap-native", `sum_over_time({app="lf"} | regexp "(?P<d>[0-9]+)ms" | label_format x="lit" | unwrap d [10m])`},
		{"not-run", `count_over_time({app="lf"} | label_format x="lit" | json y="a" [10m])`},
	}))
}

// labelReplaceAggregationVLAnswers holds what VictoriaLogs answered the proxy for
// TestAggregationOverLabelReplaceMatchesLoki.
const labelReplaceAggregationVLAnswers = "testdata/label_replace_aggregation_vl_answers.json.gz"

// A vector aggregation over a label_replace groups the series the label_replace yields, as in Loki (B2, B2f, B2p):
// by the label it writes, by another label, without, a destination that is a label already there, a replacement that
// makes two series one, nested aggregations and label_replace calls, and Loki's 400 for a regexp that does not
// compile. The other wrappers of a metric over a template that calls a function: Loki's parse error for quantile and
// count_values, absent_over_time, stddev and a label_replace at the root. Range and instant, VictoriaLogs v1.49.0 and
// v1.54.0, against Loki's engine over the same lines.
//
// conformance: semantics/label-replace-aggregation-over-transform, semantics/template-function-parsers-and-unwrap, loki_api_v1_query_range, loki_api_v1_query
func TestAggregationOverLabelReplaceMatchesLoki(t *testing.T) {
	compareTemplateRowsWithLoki(t, "label_replace_aggregation", labelReplaceAggregationVLAnswers, metricRequests([]struct{ id, q string }{
		{"B2p", `sum by (env) (label_replace(count_over_time({app="lf"} [10m]), "y", "$1", "env", "(.*)"))`},
		{"B2f", `sum by (env) (label_replace(count_over_time({app="lf"} | label_format x="{{ .env }}" [10m]), "y", "$1", "env", "(.*)"))`},
		{"B2", `sum by (env) (label_replace(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]), "y", "$1", "env", "(.*)"))`},
		{"by-dst", `sum by (y) (label_replace(count_over_time({app=~"lf.*"} [10m]), "y", "$1", "env", "(d).*"))`},
		{"dst-is-grouped", `sum by (env) (label_replace(count_over_time({app=~"lf.*"} [10m]), "env", "one", "env", ".*"))`},
		{"collide", `max by (y) (label_replace(rate({app=~"lf.*"} [2m]), "y", "all", "", ""))`},
		{"ungrouped", `sum(label_replace(count_over_time({app="lf"} [10m]), "y", "$1", "env", "(.*)"))`},
		{"without", `avg without (app) (label_replace(count_over_time({app=~"lf.*"} [5m]), "y", "$1", "app", "lf(.*)"))`},
		{"count", `count by (y) (label_replace(bytes_over_time({app=~"lf.*"} [10m]), "y", "$1", "app", "(lf).*"))`},
		{"nested", `sum(min by (y) (label_replace(label_replace(count_over_time({app=~"lf.*"} [10m]), "z", "$1", "env", "(.*)"), "y", "$1", "z", "(.).*")))`},
		{"over-sum", `sum by (y) (label_replace(sum by (env) (count_over_time({app=~"lf.*"} [10m])), "y", "$1", "env", "(.)"))`},
		{"bad-regexp", `sum by (env) (label_replace(count_over_time({app="lf"} [10m]), "y", "$1", "env", "("))`},
		{"quantile", `quantile(0.5, count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`},
		{"count-values", `count_values("v", count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`},
		{"absent", `absent_over_time({app="lf"} | label_format x="{{ .env | upper }}" |= "zzz" [10m])`},
		{"stddev-template", `stddev by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`},
		{"label-replace-root", `label_replace(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]), "y", "$1", "x", "(.)")`},
	}))
}
