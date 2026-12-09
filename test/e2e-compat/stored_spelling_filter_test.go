//go:build e2e

package e2e_compat

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A VictoriaLogs field stored with dots (svc.tier) is the label svc_tier in answers. With no -field-mapping pair for
// it, a metric over a filter on svc_tier answered an empty 200 while the log list beside it showed lines, and a
// filter with no parser kept no line (semantics/underscore-label-filter-on-stored-dotted-field). The entries store
// the field dotted in VictoriaLogs and as structured metadata of the sanitized name in Loki; the proxy is asked with
// no listing of the fields first.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_UnderscoreFilterOnStoredDottedFieldLikeLoki(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	run := time.Now().UnixNano()
	start := now.Add(-20 * time.Minute)
	push := func(app string, line func(int) string) string {
		var selector string
		var total int
		var last time.Time
		for _, tier := range []string{"gold", "silver", "gold-edge", ""} {
			var lines []string
			for i := 0; i < 60; i++ {
				lines = append(lines, line(i))
			}
			stream := streamDef{Labels: map[string]string{"app": app}, Lines: lines, Interval: 15 * time.Second}
			at := start.Add(time.Duration(len(tier)) * time.Second)
			loki, vl := stream, stream
			if tier != "" {
				loki.StructuredMetadata = map[string]string{"svc_tier": tier}
				vl.StructuredMetadata = map[string]string{"svc.tier": tier}
			}
			vl.VLOnly = true
			pushStreamToLokiOnly(t, at, loki)
			pushStream(t, at, vl)
			total += len(lines)
			if l := vl.lineTime(at, len(lines)-1); l.After(last) {
				last = l
			}
		}
		forceVLFlush(t)
		selector = fmt.Sprintf(`{app=%q}`, app)
		waitForFixtureOnBothBackends(t, fmt.Sprintf("app:=%q", app), selector, start.Add(-time.Second), last, total)
		return selector
	}
	plain := push(fmt.Sprintf("spellplain%d", run), func(i int) string { return fmt.Sprintf("handled request %d", i) })
	jsonApp := push(fmt.Sprintf("spelljson%d", run), func(i int) string { return fmt.Sprintf(`{"msg":"handled","n":%d}`, i) })

	for i, query := range []string{
		`sum(count_over_time(` + plain + ` | svc_tier="gold" [1m]))`,
		`sum(count_over_time(` + plain + ` | svc_tier!="gold" [1m]))`,
		`sum(count_over_time(` + plain + ` | svc_tier!~"gold.*" [1m]))`,
		`sum by (detected_level) (count_over_time(` + jsonApp + ` | json | svc_tier=~"(?i).*GOLD.*" | drop __error__, __error_details__ [1m]))`,
		`sum(count_over_time(` + jsonApp + ` | json | svc_tier!="" | drop __error__, __error_details__ [1m]))`,
	} {
		for _, endpoint := range []string{"query", "query_range"} {
			t.Run(endpoint+"/"+strconv.Itoa(i), func(t *testing.T) {
				unpackAgainstLoki(t, query, endpoint, start.Add(10*time.Minute)) // inside the pushed lines
			})
		}
	}
	// Loki fails the query: the plain lines do not parse as json, and the filter keeps their error lines. The proxy
	// answers the same status and error; the failing series it names lacks detected_level="unknown" as it does on
	// every pipeline error (quality/pipeline-error-sample-diagnostics-unverified), so the text is not compared.
	for _, endpoint := range []string{"query", "query_range"} {
		t.Run("pipeline-error/"+endpoint, func(t *testing.T) {
			query := `sum(count_over_time(` + plain + ` | json | svc_tier="gold" [1m]))`
			params := url.Values{"query": {query}}
			if endpoint == "query" {
				params.Set("time", strconv.FormatInt(start.Add(10*time.Minute).UnixNano(), 10))
			} else {
				params.Set("start", strconv.FormatInt(start.UnixNano(), 10))
				params.Set("end", strconv.FormatInt(start.Add(10*time.Minute).UnixNano(), 10))
				params.Set("step", "60")
			}
			headers := map[string]string{"X-Scope-OrgID": "0"}
			lokiStatus, lokiBody, _ := doJSONGET(t, lokiURL+"/loki/api/v1/"+endpoint+"?"+params.Encode(), headers)
			proxyStatus, proxyBody, _ := doJSONGET(t, proxyURL+"/loki/api/v1/"+endpoint+"?"+params.Encode(), headers)
			const want = "pipeline error: 'JSONParserErr'"
			if lokiStatus != http.StatusBadRequest || proxyStatus != lokiStatus || !strings.Contains(lokiBody, want) || !strings.Contains(proxyBody, want) {
				t.Fatalf("loki %d, proxy %d\nloki:  %s\nproxy: %s", lokiStatus, proxyStatus, lokiBody, proxyBody)
			}
		})
	}
	for i, query := range []string{
		plain + ` | svc_tier="gold"`,
		plain + ` | svc_tier!="gold"`,
		plain + ` | svc_tier=""`,
		jsonApp + ` | json | svc_tier=~"gold.*"`,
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

// pushStreamToLokiOnly pushes the stream and its structured metadata to Loki alone.
func pushStreamToLokiOnly(t *testing.T, baseTime time.Time, sd streamDef) {
	t.Helper()
	values := make([]any, len(sd.Lines))
	for i, line := range sd.Lines {
		ts := strconv.FormatInt(sd.lineTime(baseTime, i).UnixNano(), 10)
		values[i] = []any{ts, line}
		if len(sd.StructuredMetadata) > 0 {
			values[i] = []any{ts, line, sd.StructuredMetadata}
		}
	}
	body, err := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": sd.Labels, "values": values}}})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(lokiURL+"/loki/api/v1/push", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("Loki push: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("Loki push: status %d", resp.StatusCode)
	}
}
