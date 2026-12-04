//go:build e2e

package e2e_compat

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"
)

// Under the default label style the proxy reads a label named like a built-in OpenTelemetry attribute (host_id,
// k8s_pod_name, service_version) from its dotted field. A label filter after a json or logfmt parser on such a name
// was written as a filter on that stored field alone, so a line that holds the key while the entry stores no dotted
// field was dropped: the Logs Drilldown Fields breakdown over host_id answered no series where Loki answered one per
// host (semantics/otel-name-label-filter-after-parser). Over a logfmt stream and a JSON stream whose lines hold those
// keys and whose entries store no dotted field, each metric shape answers Loki's series and values at an instant and
// over a range, and each log query keeps Loki's lines.
//
// conformance: semantics/otel-name-label-filter-after-parser, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_OTelNamedLabelFilterAfterParserLikeLoki(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	run := time.Now().UnixNano()
	start := now.Add(-20 * time.Minute)
	push := func(app string, shapes []string) string {
		var lines []string
		for i := 0; i < 240; i++ {
			lines = append(lines, fmt.Sprintf(shapes[i%len(shapes)], i%3))
		}
		stream := streamDef{Labels: map[string]string{"app": app}, Lines: lines, Interval: 5 * time.Second}
		pushStream(t, start, stream)
		forceVLFlush(t)
		selector := fmt.Sprintf(`{app=%q}`, app)
		waitForFixtureOnBothBackends(t, fmt.Sprintf("app:=%q", app), selector, start.Add(-time.Second), stream.lineTime(start, len(lines)-1), len(lines))
		return selector
	}
	logfmt := push(fmt.Sprintf("otelparsedlogfmt%d", run), []string{
		`level=info host_id=h-%d k8s_pod_name=pod-0 msg=plain`,
		`level=warn host_id=h-1 k8s_pod_name=pod-%d msg=plain`,
		`level=info msg=nokey n=%d`,
	})
	jsonApp := push(fmt.Sprintf("otelparsedjson%d", run), []string{
		`{"level":"info","host_id":"h-%d","service_version":"v1","msg":"json"}`,
		`{"level":"error","service_version":"v%d","msg":"json"}`,
		`{"level":"info","msg":"nokey","n":%d}`,
	})

	for i, query := range []string{
		`sum by (host_id) (count_over_time(` + logfmt + ` | logfmt | drop __error__, __error_details__ | host_id!="" [1m]))`,
		`sum by (k8s_pod_name) (count_over_time(` + logfmt + ` | logfmt | drop __error__, __error_details__ | k8s_pod_name!="" [1m]))`,
		`sum(count_over_time(` + logfmt + ` | logfmt | host_id="h-1" [1m]))`,
		`sum by (detected_level) (count_over_time(` + logfmt + ` | logfmt | k8s_pod_name=~"pod-[12]" [1m]))`,
		`sum by (service_version) (count_over_time(` + jsonApp + ` | json | drop __error__ | service_version!="" [1m]))`,
		`sum(count_over_time(` + jsonApp + ` | json | host_id="h-0" [1m]))`,
	} {
		for _, endpoint := range []string{"query", "query_range"} {
			t.Run(endpoint+"/"+strconv.Itoa(i), func(t *testing.T) {
				unpackAgainstLoki(t, query, endpoint, now)
			})
		}
	}
	for i, query := range []string{
		logfmt + ` | logfmt | host_id="h-1"`,
		logfmt + ` | logfmt | k8s_pod_name!=""`,
		jsonApp + ` | json | service_version!=""`,
	} {
		t.Run("logs/"+strconv.Itoa(i), func(t *testing.T) {
			lokiStatus, want, lokiBody := labelFilterLines(t, lokiURL, query, start.Add(-time.Second), now.Add(time.Second))
			proxyStatus, got, proxyBody := labelFilterLines(t, proxyURL, query, start.Add(-time.Second), now.Add(time.Second))
			if lokiStatus != 200 || proxyStatus != 200 {
				t.Fatalf("status loki=%d proxy=%d\nloki:  %s\nproxy: %s", lokiStatus, proxyStatus, lokiBody, proxyBody)
			}
			if len(want) == 0 {
				t.Fatalf("Loki kept no line for %s", query)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s: proxy kept %d lines, Loki %d", query, len(got), len(want))
			}
		})
	}
}
