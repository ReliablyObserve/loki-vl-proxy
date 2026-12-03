//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestCompat_JSONParserErrorFailsFastLikeLoki holds the proxy to real Loki on the shapes whose pipeline ends in a
// line_format or label_format, and on a function over a count: a line `| json` rejects fails the metric with
// Loki's 400 and its pipeline error text, as it does for the bare parser; a sum without grouping needs no label
// under a line_format, and a label filter or an unwrap over the lines Loki drops keep their answers.
//
// conformance: semantics/json-parser-error-fail-fast, semantics/json-parser-error-under-wrappers, semantics/pipeline-error-text-parity
func TestCompat_JSONParserErrorFailsFastLikeLoki(t *testing.T) {
	service := fmt.Sprintf("parser-failfast-%d", time.Now().UnixNano())
	evaluation := time.Now().Add(-4 * time.Minute).Truncate(time.Minute)
	stamp := evaluation.Add(-30 * time.Second)
	for kind, line := range map[string]string{
		"valid":   `{"message":"valid","duration_ms":5}`,
		"invalid": `level=info msg=plain duration_ms=7`,
	} {
		labels := map[string]string{"service_name": service, "kind": kind}
		row, _ := json.Marshal(map[string]string{"service_name": service, "kind": kind, "_time": stamp.UTC().Format(time.RFC3339Nano), "_msg": line})
		status, body := hardeningRequest(t, http.MethodPost, vlURL+"/insert/jsonline?_stream_fields=service_name,kind", string(row)+"\n", map[string]string{"Content-Type": "application/stream+json"})
		if status != http.StatusOK {
			t.Fatalf("VL ingest: %d %s", status, body)
		}
		payload, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": labels, "values": [][]string{{strconv.FormatInt(stamp.UnixNano(), 10), line}}}}})
		status, body = hardeningRequest(t, http.MethodPost, lokiURL+"/loki/api/v1/push", string(payload), map[string]string{"Content-Type": "application/json"})
		if status != http.StatusNoContent {
			t.Fatalf("Loki ingest: %d %s", status, body)
		}
	}
	status, body := hardeningRequest(t, http.MethodPost, vlURL+"/internal/force_flush", "", nil)
	if status != http.StatusOK {
		t.Fatalf("VL flush: %d %s", status, body)
	}
	selector := `{service_name="` + service + `"}`
	waitForParserErrorCanaryMetrics(t, selector, evaluation)
	cases := []struct {
		name, query string
		status      int
	}{
		{"line_format_grouped", `sum by (kind) (count_over_time(` + selector + ` | json | line_format "{{.message}}" [5m]))`, 400},
		{"label_format_grouped", `sum by (x) (bytes_over_time(` + selector + ` | json | label_format x="{{.message}}" [5m]))`, 400},
		{"label_format_ungrouped_sum", `sum(bytes_over_time(` + selector + ` | json | label_format x="{{.message}}" [5m]))`, 400},
		{"line_format_function_template", `sum by (kind) (rate(` + selector + ` | json | line_format "{{.message | upper}}" [5m]))`, 400},
		{"stddev_of_count", `stddev(count_over_time(` + selector + ` | json [5m]))`, 400},
		{"line_format_ungrouped_sum", `sum(count_over_time(` + selector + ` | json | line_format "{{.message}}" [5m]))`, 200},
		{"error_filtered_before_line_format", `sum by (kind) (count_over_time(` + selector + ` | json | __error__="" | line_format "{{.message}}" [5m]))`, 200},
		{"label_filter_drops_failing_lines", `sum by (kind) (count_over_time(` + selector + ` | json | message="valid" | line_format "{{.message}}" [5m]))`, 200},
		{"unwrap_drops_failing_lines", `first_over_time(` + selector + ` | json | unwrap duration_ms [5m])`, 200},
	}
	for _, mode := range []string{"query", "query_range"} {
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				params := parserErrorQueryParams(tc.query, evaluation, mode)
				var got [2]int
				var bodies [2]string
				for i, base := range []string{lokiURL, proxyURL} {
					status, body := hardeningRequest(t, http.MethodGet, base+"/loki/api/v1/"+mode+"?"+params.Encode(), "", nil)
					got[i], bodies[i] = status, string(body)
				}
				if got[0] != tc.status {
					t.Fatalf("Loki answers %d, the case expects %d: %.300s", got[0], tc.status, bodies[0])
				}
				if got[1] != got[0] {
					t.Fatalf("proxy %d where Loki answers %d: proxy %.300s, Loki %.300s", got[1], got[0], bodies[1], bodies[0])
				}
				if got[0] == http.StatusBadRequest {
					for i, b := range bodies {
						if !strings.Contains(b, "pipeline error: 'JSONParserErr'") {
							t.Fatalf("side %d: not Loki's pipeline error: %.300s", i, b)
						}
					}
				}
			})
		}
	}
}
