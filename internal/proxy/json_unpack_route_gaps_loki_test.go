package proxy

import (
	"strings"
	"testing"
	"time"
)

// routeGapRows are lines for counts over a JSON parser or an unpack: JSON objects whose method differs in case only,
// one without a method, packed lines (an `_entry` string) with their other string members, a numeric member, a member
// named as a stream label, a repeated member and a member whose name Loki sanitizes, a packed line whose `_entry`
// holds an escape, and lines no JSON parser accepts: plain text and a broken object, all in the dev stream.
func routeGapRows(s0 time.Time) []pushdownRow {
	lines := []string{
		`{"method":"GET","path":"/api/users","status":200}`,
		`{"method":"get","path":"/health","status":200}`,
		`{"method":"Delete","path":"/api/y","status":404,"reason":"timeout"}`,
		`{"method":"PATCH","path":"/x","status":500}`,
		`{"path":"/nomethod","status":200}`,
		`{"_entry":"GET /api/packed timeout","method":"POST"}`,
		`{"_entry":"escaped \"q\" t\u0069meout","method":"PUT"}`,
		`plain GET line timeout`,
		`plain PATCH x`,
		`{"_entry":"numeric timeout","method":7,"env":"packed"}`,
		`{"_entry":"repeated","method":"FIRST","method":"LAST"}`,
		`{"_entry":"dotted timeout","http.method":"OPTIONS"}`,
		`{"method":"GET","path":"/broken"`,
	}
	var rows []pushdownRow
	for i := 0; i < 120; i++ {
		// The lines no JSON parser accepts are in one stream: Loki names the series of an instant query's failing line
		// from either stream when both hold one (its engine answered prod and dev on two runs over the same lines).
		env := "dev"
		if line := lines[i%len(lines)]; i%3 == 0 && strings.HasPrefix(line, "{") && strings.HasSuffix(line, "}") {
			env = "prod"
		}
		rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(i) * 5 * time.Second), stream: map[string]string{"app": "rg", "env": env, "service_name": "rg"}, msg: lines[i%len(lines)]})
	}
	return rows
}

// routeGapRequests is each query as a range at a one-minute step and as an instant query at the range's end.
func routeGapRequests(queries ...struct{ id, q string }) []templatePipelineRequest {
	var out []templatePipelineRequest
	for _, m := range queries {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true},
		)
	}
	return out
}

// compareRouteGapRows compares the requests with Loki's engine over routeGapRows through the proxy's routes, with the
// query plan's lowering on and off (each with its own recorded VictoriaLogs answers).
func compareRouteGapRows(t *testing.T, name string, requests []templatePipelineRequest) {
	t.Run("lowering", func(t *testing.T) {
		compareRowsWithLoki(t, name, "testdata/"+name+"_vl_answers.json.gz", routeGapRows, requests)
	})
	t.Run("no-lowering", func(t *testing.T) {
		compareRowsWithLoki(t, name, "testdata/"+name+"_unlowered_vl_answers.json.gz", routeGapRows, requests, func(c *Config) {
			c.DisableQueryPlanLowering = true
		})
	})
}

// A count over `| json`, an `or` of line filters and a filter on __error__ answers Loki's counts, range and instant,
// and fails as Loki does without the error filter (Loki's engine over the same
// lines, recorded with the engine oracle; VictoriaLogs v1.49.0 and v1.56.0 recorded through the serve oracle and replayed;
// LVP_RUN_ORACLES=1 records both again).
//
// conformance: semantics/json-or-filter-error-drop-metric, loki_api_v1_query_range, loki_api_v1_query
func TestJSONOrFilterErrorDropMetricMatchesLoki(t *testing.T) {
	compareRouteGapRows(t, "json_or_filter_error_drop", append(routeGapRequests(
		struct{ id, q string }{"or-dropped", `sum by (method) (count_over_time({app="rg"} | json |= "DELETE" or "PATCH" | __error__="" [2m]))`},
		struct{ id, q string }{"or-errors", `sum by (method) (count_over_time({app="rg"} | json |= "DELETE" or "PATCH" [2m]))`},
		struct{ id, q string }{"one-dropped", `sum by (method) (count_over_time({app="rg"} | json |= "PATCH" | __error__="" [2m]))`},
		struct{ id, q string }{"or-dropped-rate", `sum by (method) (rate({app="rg"} | json |= "DELETE" or "PATCH" | __error__="" [2m]))`},
		struct{ id, q string }{"excludes-or", `sum by (method) (count_over_time({app="rg"} | json != "GET" or "get" | __error__="" [2m]))`},
		struct{ id, q string }{"regexp-or", `sum by (method) (count_over_time({app="rg"} | json |~ "Del.te" or "PAT+CH" | __error__="" [2m]))`},
		struct{ id, q string }{"regexp-excludes-or", `sum by (method) (count_over_time({app="rg"} | json !~ "GET" or "POST" | __error__="" [2m]))`},
		struct{ id, q string }{"template-or", `sum by (m) (count_over_time({app="rg"} | json | label_format m="{{ .method | lower }}" |= "Delete" or "PATCH" | __error__="" [2m]))`},
		struct{ id, q string }{"logfmt-or", `sum by (path) (count_over_time({app="rg"} | logfmt |= "Delete" or "PATCH" [2m]))`},
	), templatePipelineRequest{id: "template-or-log", query: `{app="rg"} | json | label_format m="{{ .method | lower }}" |= "Delete" or "PATCH"`, limit: 100},
		templatePipelineRequest{id: "template-regexp-log", query: `{app="rg"} | json | label_format m="{{ .method | lower }}" |~ "Delete|PATCH"`, limit: 100}))
}
