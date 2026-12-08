package proxy

import (
	"strconv"
	"testing"
	"time"
)

// templatePrefilterRows are request lines spelled in every case, among them runes that the case functions map to an
// ASCII letter from outside ASCII (ı and ſ to I and S under upper, the Kelvin sign K to k under lower), over ten
// minutes.
func templatePrefilterRows(s0 time.Time) []pushdownRow {
	lines := []string{
		"PATCH /API/USERS 204 1ms", "patch /api/users 204 2ms", "Patch /Apı/Uſers 204 3ms", "GET /api/users 200 4ms",
		"KELVIN K 5ms", "kelvin k 6ms", "DELETE /api/x 404 7ms", "patch /api/orders 204 8ms",
	}
	var rows []pushdownRow
	for i := 0; i < 96; i++ {
		env := []string{"dev", "prod"}[i%2]
		rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(i) * 6 * time.Second), stream: map[string]string{"app": "lfu", "env": env, "service_name": "lfu"},
			msg: lines[i%len(lines)] + " #" + strconv.Itoa(i)})
	}
	return rows
}

// templatePrefilterVLAnswers holds what VictoriaLogs answered the proxy for each request of
// TestTemplatePrefilterMatchesLoki, by version (recorded with LVP_RUN_ORACLES=1 from the serve oracle).
const templatePrefilterVLAnswers = "testdata/template_prefilter_vl_answers.json.gz"

// A line filter after a line_format of the line through a case function or a part of it is also asked of
// VictoriaLogs as the filter every line it keeps passes (templatePrefilters), and the answer stays Loki's: a line whose
// case-mapped spelling holds the text from runes outside ASCII (ı, ſ, the Kelvin sign) is kept, as Loki keeps it, with
// each limit and direction, and in range aggregations, range and instant, against VictoriaLogs v1.49.0 and v1.54.0. A
// byte count of a line_format of labels only is the series' count times its line's length (templateConstantLine).
//
// conformance: semantics/line-format-template-functions-on-victorialogs, loki_api_v1_query_range, loki_api_v1_query
func TestTemplatePrefilterMatchesLoki(t *testing.T) {
	logs := []struct{ id, q string }{
		{"upper", `{app="lfu"} | line_format "{{ __line__ | upper }}" |= "PATCH /API/USERS 204"`},
		{"ToUpper", `{app="lfu"} | line_format "{{ ToUpper __line__ }}" |= "/API/USERS" |= "204"`},
		{"lower", `{app="lfu"} | line_format "{{ __line__ | lower }}" |= "kelvin k"`},
		{"trunc-upper", `{app="lfu"} | line_format "{{ __line__ | trunc 5 | upper }}" |= "PATCH"`},
		{"substr", `{app="lfu"} | line_format "{{ substr 0 6 __line__ }}" |= "patch"`},
		{"substr-fails", `{app="lfu"} | line_format "{{ substr 300 400 __line__ }}" |= "USERS"`},
		{"upper-lowercase-text", `{app="lfu"} | line_format "{{ __line__ | upper }}" |= "patch"`},
		{"upper-then-filter", `{app="lfu"} | line_format "{{ __line__ | upper }}" |= "PATCH" | env="dev"`},
	}
	var requests []templatePipelineRequest
	for _, l := range logs {
		requests = append(requests,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100},
			templatePipelineRequest{id: l.id + "/limit3", query: l.q, limit: 3},
			templatePipelineRequest{id: l.id + "/forward3", query: l.q, limit: 3, forward: true},
		)
	}
	requests = append(requests, metricRequests([]struct{ id, q string }{
		{"count-upper", `sum by (env) (count_over_time({app="lfu"} | line_format "{{ __line__ | upper }}" |= "PATCH /API/USERS 204" [5m]))`},
		{"count-trunc", `sum(count_over_time({app="lfu"} | line_format "{{ __line__ | trunc 5 }}" |= "patch" [5m]))`},
		{"bytes-lower", `bytes_over_time({app="lfu"} | line_format "{{ __line__ | lower }}" |= "kelvin" [10m])`},
		{"bytes-label-line", `bytes_rate({app="lfu"} | line_format "{{ .env | trunc 2 | upper }}" [5m])`},
		{"bytes-label-line-sum", `sum(bytes_over_time({app="lfu"} | line_format "{{ .service_name }}-{{ .env | ToUpper }}" [5m]))`},
	})...)
	compareRowsWithLoki(t, "template_prefilter", templatePrefilterVLAnswers, templatePrefilterRows, requests)
}
