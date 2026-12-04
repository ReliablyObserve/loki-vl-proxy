//go:build e2e

package e2e_compat

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// rawLimitProxyURL is the proxy variant whose raw-row read limits are 256 KiB (loki-vl-proxy-raw-limit in
// docker-compose.yml).
var rawLimitProxyURL = envOr("PROXY_RAW_LIMIT_URL", "http://localhost:13113")

// TestCompat_NestedValueGuardStatsUnderRawLimitLikeLoki is the production failure on a small scale: an Explore logs
// volume of `| json | error_name="v"` over a window whose lines hold the name in agreeing `error` and `meta.error`
// objects, and whose raw rows pass the proxy's raw-read limit. The raw-row route answers Loki's ResourceExhausted
// there (the regexp filter below, which the guard does not take, shows it on the same window); the exact filter is
// answered from VictoriaLogs stats (the race's stats_first outcome) with Loki's series and values, at an instant and
// over a range.
//
// conformance: semantics/nested-value-guard, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_NestedValueGuardStatsUnderRawLimitLikeLoki(t *testing.T) {
	waitForReady(t, rawLimitProxyURL+"/ready", 30*time.Second)
	now := time.Now().UTC().Truncate(time.Second)
	app := fmt.Sprintf("nestedguardlimit%d", now.UnixNano())
	stack := strings.Repeat("at handler (server.js:10:20) ", 12)
	shapes := []string{
		`{"msg":"request failed %d","error":{"message":"upstream","name":"ErrX","stack":"` + stack + `"},"meta":{"error":{"name":"ErrX","status":502}}}`,
		`{"msg":"request failed %d","error":{"message":"upstream","name":"ErrX","stack":"` + stack + `"},"meta":{"error":{"name":"ErrX","status":503}}}`,
		`{"msg":"request failed %d","error":{"message":"upstream","name":"ErrX","stack":"` + stack + `"},"meta":{"error":{"name":"ErrX","status":504}}}`,
		`{"msg":"request failed %d","error":{"name":"Other"},"meta":{"error":{"name":"Other"}}}`,
		`{"msg":"request done %d","level":"info"}`,
	}
	var lines []string
	for i := 0; i < 2000; i++ {
		lines = append(lines, fmt.Sprintf(shapes[i%len(shapes)], i))
	}
	pushStream(t, now.Add(-40*time.Minute), streamDef{Labels: map[string]string{"app": app}, Lines: lines, Interval: time.Second})
	forceVLFlush(t)
	headers := map[string]string{"X-Scope-OrgID": "0"}
	deadline := time.Now().Add(240 * time.Second)
	for _, base := range []string{lokiURL, rawLimitProxyURL} {
		for {
			params := url.Values{"query": {fmt.Sprintf(`sum(count_over_time({app=%q}[60m]))`, app)}, "time": {strconv.FormatInt(time.Now().Unix(), 10)}}
			_, _, resp := doJSONGET(t, base+"/loki/api/v1/query?"+params.Encode(), headers)
			counted := false
			for _, v := range unpackSamples(resp) {
				counted = v == float64(len(lines))
			}
			if counted {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never counted the %d lines of %s", base, len(lines), app)
			}
			time.Sleep(2 * time.Second)
		}
	}
	s := fmt.Sprintf(`{app=%q}`, app)
	ask := func(base, query, endpoint string) (int, string, map[string]float64) {
		params := url.Values{"query": {query}}
		if endpoint == "query" {
			params.Set("time", strconv.FormatInt(now.UnixNano(), 10))
		} else {
			params.Set("start", strconv.FormatInt(now.Add(-45*time.Minute).Truncate(time.Minute).UnixNano(), 10))
			params.Set("end", strconv.FormatInt(now.Truncate(time.Minute).UnixNano(), 10))
			params.Set("step", "60")
		}
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/"+endpoint+"?"+params.Encode(), headers)
		return status, body, unpackSamples(payload)
	}
	// The raw-row route over the same window passes the limit: a regexp filter is not guarded.
	witness := `sum by (level, detected_level) (count_over_time(` + s + ` | json | error_name=~"ErrX" | drop __error__, __error_details__ [1m]))`
	if status, body, _ := ask(lokiURL, witness, "query_range"); status != http.StatusOK {
		t.Fatalf("Loki answers %d for the regexp twin: %s", status, body)
	}
	if status, body, _ := ask(rawLimitProxyURL, witness, "query_range"); status == http.StatusOK || !strings.Contains(body, "ResourceExhausted") {
		t.Fatalf("the raw-row route answers %d over the window, want the limit error: %.300s", status, body)
	}
	stats := `loki_vl_proxy_internal_operation_total{operation="nested_value_guard",outcome="stats_first"} `
	for _, c := range []struct{ query, endpoint string }{
		{`sum by (level, detected_level) (count_over_time(` + s + ` | json | error_name="ErrX" | drop __error__, __error_details__ [1m]))`, "query_range"},
		{`sum by (level, detected_level) (count_over_time(` + s + ` | json | error_name="ErrX" | drop __error__, __error_details__ [45m]))`, "query"},
	} {
		t.Run(c.endpoint, func(t *testing.T) {
			before := proxyMetricValue(t, rawLimitProxyURL, stats)
			lokiStatus, lokiBody, want := ask(lokiURL, c.query, c.endpoint)
			status, body, got := ask(rawLimitProxyURL, c.query, c.endpoint)
			if lokiStatus != http.StatusOK || status != http.StatusOK {
				t.Fatalf("HTTP status loki=%d proxy=%d\nloki:  %.300s\nproxy: %.300s", lokiStatus, status, lokiBody, body)
			}
			if len(want) == 0 {
				t.Fatalf("Loki answered no sample for %s", c.query)
			}
			if len(got) != len(want) {
				t.Fatalf("%d samples, Loki %d\nloki:  %.500s\nproxy: %.500s", len(got), len(want), lokiBody, body)
			}
			for k, v := range want {
				if g, ok := got[k]; !ok || g != v {
					t.Errorf("%s: proxy %v, Loki %v", k, g, v)
				}
			}
			if after := proxyMetricValue(t, rawLimitProxyURL, stats); after <= before {
				t.Errorf("the stats did not answer (nested_value_guard stats_first %d -> %d)", before, after)
			}
		})
	}
}

// Grafana Explore's logs volume of a `| json` query with an exact filter on error_name over lines that hold the name
// in a nested object: `{"error":{"name":"v"}}` is error_name for Loki, `{"meta":{"error":{"name":"v"}}}` is
// meta_error_name, another label. The proxy answers such a window from VictoriaLogs stats when the line's sources of
// the label agree, and from the raw rows when they may disagree (Loki reads the first source, VictoriaLogs the last).
// Over a stream whose sources agree, and over one with a key repeated at the same path in both orders, each query
// answers Loki's series and values at an instant and over a range.
//
// conformance: semantics/nested-value-guard, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_NestedValueGuardLikeLoki(t *testing.T) {
	agree := []string{
		`{"msg":"m %d","error":{"message":"m","name":"ErrX","stack":"at a (b.js:1:2)"},"meta":{"error":{"name":"ErrX","status":502}}}`,
		`{"msg":"m %d","error":{"name":"ErrX"}}`,
		`{"msg":"m %d","error":{"name":"Other"},"meta":{"error":{"name":"Other"}}}`,
		`{"msg":"say \"ErrX\" %d","error_name":"Other"}`,
		`{"msg":"m %d","error_name":"ErrX"}`,
	}
	disagree := append(append([]string(nil), agree...),
		`{"msg":"m %d","error":{"name":"Other"},"error":{"name":"ErrX"}}`,
		`{"msg":"m %d","error":{"name":"ErrX"},"error":{"name":"Other"}}`,
		`{"msg":"m %d","error":{"name":"Other"},"error_name":"ErrX"}`,
	)
	for _, fx := range []struct {
		name  string
		lines []string
	}{{"sources agree", agree}, {"sources disagree", disagree}} {
		app, now := unpackFixture(t, "nestedguard", fx.lines...)
		s := fmt.Sprintf(`{app=%q}`, app)
		for i, query := range []string{
			`sum by (level, detected_level) (count_over_time(` + s + ` | json | error_name="ErrX" | drop __error__, __error_details__ [1m]))`,
			`sum(count_over_time(` + s + ` | json | error_name="ErrX" [5m]))`,
			`sum by (level) (rate(` + s + ` | json | error_name="ErrX" | drop __error__, __error_details__ [1m]))`,
		} {
			for _, endpoint := range []string{"query", "query_range"} {
				t.Run(fx.name+"/"+endpoint+"/"+strconv.Itoa(i), func(t *testing.T) {
					unpackAgainstLoki(t, query, endpoint, now)
				})
			}
		}
	}
}
