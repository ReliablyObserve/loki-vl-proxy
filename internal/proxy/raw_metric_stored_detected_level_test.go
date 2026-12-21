package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A range metric the raw-row evaluator reads names each series with the detected_level stored with the line, as
// Loki keeps the value pushed with an entry: a parser that writes the line's own level key into the row (VictoriaLogs'
// unpack_json, unpack_logfmt, extract, extract_regexp) leaves it alone. Only a row without a stored value derives one
// from its level key, as before. Loki's answer for the logfmt and json rows is held by the recorded engine answers of
// the metric differential (TestPlanMatchesLokiOnMetricQueries, the fixture's stored level beside a line level).
//
// conformance: semantics/raw-metric-detected-level-stored-value, loki_api_v1_query_range
func TestBareParserMetric_DetectedLevelFromStoredValue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		parser string
		line   string
		// fields are the row's fields beside the line: what VictoriaLogs stored and what the parser wrote.
		fields map[string]string
		stream string
		want   string
	}{
		{"logfmt, stored beside a line level", `logfmt`, `level=warn msg=retry`,
			map[string]string{"detected_level": "error", "level": "warn", "msg": "retry"}, `{app="a"}`, "error"},
		{"json, stored beside a line level", `json`, `{"level":"warn","msg":"slow"}`,
			map[string]string{"detected_level": "info", "level": "warn", "msg": "slow"}, `{app="a"}`, "info"},
		{"regexp, stored beside a captured level", `regexp "level=(?P<level>\\w+)"`, `level=debug msg=x`,
			map[string]string{"detected_level": "error", "level": "debug"}, `{app="a"}`, "error"},
		{"pattern, stored beside a captured level", `pattern "level=<level> <_>"`, `level=debug msg=x`,
			map[string]string{"detected_level": "warn", "level": "debug"}, `{app="a"}`, "warn"},
		{"stored value spelled otherwise", `logfmt`, `level=warn msg=retry`,
			map[string]string{"detected_level": "ERROR", "level": "warn", "msg": "retry"}, `{app="a"}`, "error"},
		{"no stored value: the line level", `logfmt`, `level=warn msg=retry`,
			map[string]string{"level": "warn", "msg": "retry"}, `{app="a"}`, "warn"},
		{"a stream level label keeps its value", `logfmt`, `level=warn msg=retry`,
			map[string]string{"detected_level": "error", "level": "warn", "msg": "retry"}, `{app="a",detected_level="debug"}`, "debug"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := map[string]string{"_time": "1704067200000000000", "_stream": tc.stream, "_msg": tc.line}
			for k, v := range tc.fields {
				row[k] = v
			}
			b, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			body := append(b, '\n')
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(body)
			}))
			defer backend.Close()
			p := lineFieldsProxy(t, backend.URL, "buffered")
			baseQuery := `{app="a"} | ` + tc.parser + ` | drop __error__`
			series, err := p.fetchBareParserMetricSeries(t.Context(), `count_over_time(`+baseQuery+` [1m])`,
				bareParserMetricCompatSpec{funcName: "count_over_time", baseQuery: baseQuery, rangeWindow: time.Minute},
				"1704067140000000000", "1704067260000000000")
			if err != nil || len(series) != 1 {
				t.Fatalf("series %+v %v", series, err)
			}
			if got := series[0].metric[detectedLevelLabel]; got != tc.want {
				t.Errorf("detected_level = %q, want %q: %+v", got, tc.want, series[0].metric)
			}
		})
	}
}
