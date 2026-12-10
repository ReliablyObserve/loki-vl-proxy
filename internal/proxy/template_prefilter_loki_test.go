package proxy

import (
	"strconv"
	"testing"
	"time"
)

// templatePrefilterRows are request lines spelled in every case, among them runes that the case functions map to an
// ASCII letter from outside ASCII (ı and ſ to I and S under upper, the Kelvin sign K to k under lower), and short
// lines of one to ten bytes, some of runes of two bytes, over ten minutes.
func templatePrefilterRows(s0 time.Time) []pushdownRow {
	lines := []string{
		"PATCH /API/USERS 204 1ms", "patch /api/users 204 2ms", "Patch /Apı/Uſers 204 3ms", "GET /api/users 200 4ms",
		"KELVIN K 5ms", "kelvin k 6ms", "DELETE /api/x 404 7ms", "patch /api/orders 204 8ms",
	}
	// Short lines, in bytes and in runes: é is two bytes, ı two, so éı is two runes and four bytes.
	// The GET lines start with it, hold it later, in another case, cut short, or after a two-byte rune.
	short := []string{"a", "é", "éı", "ab", "abc", "abcd", "GET /x 200", "ıı", "x", " GET /y", "get /z", "GETX", "G", "GETé 1", "éGET 2", "GET"}
	var rows []pushdownRow
	for i := 0; i < 96; i++ {
		env := []string{"dev", "prod"}[i%2]
		rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(i) * 6 * time.Second), stream: map[string]string{"app": "lfu", "env": env, "service_name": "lfu"},
			msg: lines[i%len(lines)] + " #" + strconv.Itoa(i)})
		rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(i)*6*time.Second + 3*time.Second), stream: map[string]string{"app": "lfs", "env": env, "service_name": "lfs"},
			msg: short[i%len(short)]})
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
// byte count of a line_format of labels only is the series' count times its line's length (templateConstantLine), and
// one of {{ __line__ | trunc n }} n times the count less what the lines shorter than n bytes lack (templateTruncLine);
// a count of a trunc to n and a |= of n ASCII characters is a count of the lines that start (or end) with them
// (templateTruncFilter); a sum of counts over a lower-cased line and a pattern whose captures it does not group by is a
// sum of the prefix's counts (templateCountedStages), and so is one over a |= right after an upper or lower line_format whose text the case function
// keeps (templateExactCaseFilters). Log answers list their streams in Loki's order.
//
// conformance: semantics/line-format-template-functions-on-victorialogs, loki_api_v1_query_range, loki_api_v1_query
func TestTemplatePrefilterMatchesLoki(t *testing.T) {
	logs := []struct{ id, q string }{
		{"upper", `{app="lfu"} | line_format "{{ __line__ | upper }}" |= "PATCH /API/USERS 204"`},
		{"ToUpper", `{app="lfu"} | line_format "{{ ToUpper __line__ }}" |= "/API/USERS" |= "204"`},
		{"lower", `{app="lfu"} | line_format "{{ __line__ | lower }}" |= "kelvin k"`},
		{"trunc-upper", `{app="lfu"} | line_format "{{ __line__ | trunc 5 | upper }}" |= "PATCH"`},
		{"substr", `{app="lfu"} | line_format "{{ substr 0 6 __line__ }}" |= "patch"`},
		{"pattern-lower", `{app="lfu"} | line_format "{{ __line__ | lower }}" | pattern "<m> <p> <_>"`},
		{"trunc-exact", `{app="lfs"} | line_format "{{ __line__ | trunc 3 }}" |= "GET"`},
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
		{"trunc-bytes", `bytes_over_time({app=~"lf[su]"} | line_format "{{ __line__ | trunc 3 }}" [5m])`},
		{"trunc-bytes-end", `sum by (env) (bytes_rate({app="lfs"} | line_format "{{ trunc -2 __line__ }}" [5m]))`},
		{"trunc-bytes-labels", `sum(bytes_over_time({app="lfs"} | label_format x="{{ .env | upper }}" | line_format "{{ __line__ | trunc 3 }}" | x="DEV" [5m]))`},
		{"trunc-bytes-filter", `bytes_over_time({app="lfs"} |= "a" | line_format "{{ __line__ | trunc 2 }}" [2m] offset 1m)`},
		{"upper-volume", `sum by (env) (count_over_time({app="lfu"} | line_format "{{ __line__ | upper }}" |= "PATCH" | drop __error__ [5m]))`},
		{"lower-kelvin-rate", `sum(rate({app="lfu"} | line_format "{{ __line__ | lower }}" |= "kelvin k" [5m]))`},
		{"upper-mixed-case-count", `sum(count_over_time({app="lfu"} | line_format "{{ __line__ | upper }}" |= "Patch" [5m]))`},
		{"pattern-volume", `sum by (env) (count_over_time({app=~"lf[su]"} | line_format "{{ __line__ | lower }}" | pattern "<m> <_>" | drop __error__ [5m]))`},
		{"pattern-rate-labels", `sum(rate({app="lfu"} | line_format "{{ __line__ | upper }}" | pattern "<m> <p> <_>" | label_format x="{{ .env | upper }}" [5m]))`},
		{"pattern-by-capture", `sum by (m) (count_over_time({app="lfu"} | line_format "{{ __line__ | lower }}" | pattern "<m> <_>" [5m]))`},
		{"trunc-count", `sum(count_over_time({app="lfs"} | line_format "{{ __line__ | trunc 3 }}" |= "GET" [5m]))`},
		{"trunc-count-end", `count_over_time({app="lfs"} | line_format "{{ trunc -1 __line__ }}" |= "0" | label_format x="{{ .env | upper }}" [5m])`},
		{"trunc-count-runes", `sum by (env) (rate({app="lfs"} | line_format "{{ __line__ | trunc 4 }}" |= "GET" [5m]))`},
		{"trunc-bytes-zero", `bytes_over_time({app="lfs"} | line_format "{{ __line__ | trunc 0 }}" [5m])`},
	})...)
	compareRowsWithLoki(t, "template_prefilter", templatePrefilterVLAnswers, templatePrefilterRows, requests)
}
