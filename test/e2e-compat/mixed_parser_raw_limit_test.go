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

// TestCompat_MixedParserSumsUnderRawLimitLikeLoki is #1937's second shape on a small scale: a sum over `| json |
// logfmt` (Logs Drilldown's Fields tab for a service with JSON and logfmt lines) whose logfmt lines hold the grouping
// or filtered key, so the raw-row evaluator answers it, over a window whose raw rows pass the proxy's 256 KiB read
// limits. The raw rows are read in time chunks, and every query answers Loki's status, series and values over a range
// and at an instant.
// Before, the mixed-parser plan kept one read and answered `500 ResourceExhausted`.
//
// conformance: semantics/bounded-raw-row-evaluator, semantics/two-parsers-keep-one, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_MixedParserSumsUnderRawLimitLikeLoki(t *testing.T) {
	waitForReady(t, rawLimitProxyURL+"/ready", 30*time.Second)
	now := time.Now().UTC().Truncate(time.Second)
	app := fmt.Sprintf("mixedparserlimit%d", now.UnixNano())
	pad := strings.Repeat("x", 160)
	var lines []string
	for i := 0; i < 2400; i++ {
		pod, host := fmt.Sprintf("pod-%d", i%5), fmt.Sprintf("h%d", i%9)
		if i%2 == 0 {
			lines = append(lines, fmt.Sprintf(`{"level":"info","caller":"mix.go:%d","k8s_pod_name":%q,"host_id":%q,"pad":%q}`, i%40, pod, host, pad))
		} else {
			lines = append(lines, fmt.Sprintf(`level=warn caller=mix.go:%d k8s_pod_name=%s host_id=%s pad=%s`, i%40, pod, host, pad))
		}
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
	drop := ` | drop __error__, __error_details__`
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
	for _, c := range []struct{ name, query, endpoint string }{
		{"grouped", `sum by (k8s_pod_name) (count_over_time(` + s + ` | json | logfmt` + drop + ` [1m]))`, "query_range"},
		{"grouped-filter", `sum by (host_id) (count_over_time(` + s + ` | json | logfmt` + drop + ` | host_id!="" [1m]))`, "query_range"},
		{"logfmt-first", `sum by (host_id) (count_over_time(` + s + ` | logfmt | json` + drop + ` | host_id!="" [1m]))`, "query_range"},
		{"ungrouped-filter", `sum(count_over_time(` + s + ` | json | logfmt` + drop + ` | caller!="" [1m]))`, "query_range"},
		{"rate", `sum by (k8s_pod_name) (rate(` + s + ` | json | logfmt` + drop + ` [5m]))`, "query_range"},
		{"instant", `sum by (k8s_pod_name) (count_over_time(` + s + ` | json | logfmt` + drop + ` [45m]))`, "query"},
	} {
		t.Run(c.name, func(t *testing.T) {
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
		})
	}
}
