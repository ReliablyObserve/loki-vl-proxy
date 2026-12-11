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

// TestCompat_Issue1937ShapesLikeLoki holds every query shape of #1937 and its comments to Loki 3.7.10, on selectors
// whose raw rows pass the raw-limit proxy's 256 KiB read limits (the issue's 256 MiB decoded-body limit, scaled
// down): a logfmt selector with a key in a small share of its lines (shapes a, b, c, e, i, j, l: the parser filters,
// Grafana Explore's Logs volume `by (level, detected_level)` and `by (detected_level)`) and a selector of JSON and
// logfmt lines (shapes m, n, o, p, q and the ungrouped `sum by ()` over both parsers: Logs Drilldown's Fields tab).
// Each answers Loki's 200 with Loki's series and values, never `500 ResourceExhausted`. The proxy's and Loki's times
// are logged per shape; the shapes' timing is held by the A/B perf shapes.
//
// conformance: semantics/issue-1937-parser-filter-shapes, semantics/bounded-raw-row-evaluator, loki_api_v1_query_range, quality/presence-guard-regexp-parse-cost
func TestCompat_Issue1937ShapesLikeLoki(t *testing.T) {
	waitForReady(t, rawLimitProxyURL+"/ready", 30*time.Second)
	now := time.Now().UTC().Truncate(time.Second)
	run := now.UnixNano()
	x, y := fmt.Sprintf("issue1937x%d", run), fmt.Sprintf("issue1937y%d", run)
	pad := strings.Repeat("p", 160)
	var xLines, yLines []string
	for i := 0; i < 2400; i++ {
		id := fmt.Sprintf("0x%04x", i%97)
		if i%40 == 0 {
			id = "0xfeed01"
		}
		level := []string{"info", "warn", "error"}[i%3]
		xLines = append(xLines, fmt.Sprintf(`level=%s ID=%s worker=w-%d msg="call done" pad=%s`, level, id, i%7, pad))
		pod, host := fmt.Sprintf("pod-%d", i%5), fmt.Sprintf("h%d", i%9)
		if i%2 == 0 {
			yLines = append(yLines, fmt.Sprintf(`{"level":%q,"caller":"mix.go:%d","k8s_pod_name":%q,"host_id":%q,"pad":%q}`, level, i%40, pod, host, pad))
		} else {
			yLines = append(yLines, fmt.Sprintf(`level=%s caller=mix.go:%d k8s_pod_name=%s host_id=%s pad=%s`, level, i%40, pod, host, pad))
		}
	}
	start := now.Add(-40 * time.Minute)
	pushStream(t, start, streamDef{Labels: map[string]string{"app": x}, Lines: xLines, Interval: time.Second})
	pushStream(t, start, streamDef{Labels: map[string]string{"app": y}, Lines: yLines, Interval: time.Second})
	forceVLFlush(t)
	headers := map[string]string{"X-Scope-OrgID": "0"}
	deadline := time.Now().Add(240 * time.Second)
	for _, app := range []string{x, y} {
		for _, base := range []string{lokiURL, rawLimitProxyURL} {
			for {
				params := url.Values{"query": {fmt.Sprintf(`sum(count_over_time({app=%q}[60m]))`, app)}, "time": {strconv.FormatInt(time.Now().Unix(), 10)}}
				_, _, resp := doJSONGET(t, base+"/loki/api/v1/query?"+params.Encode(), headers)
				counted := false
				for _, v := range unpackSamples(resp) {
					counted = v == 2400
				}
				if counted {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s never counted the 2400 lines of %s", base, app)
				}
				time.Sleep(2 * time.Second)
			}
		}
	}
	X, Y := fmt.Sprintf(`{app=%q}`, x), fmt.Sprintf(`{app=%q}`, y)
	drop := ` | drop __error__, __error_details__`
	ask := func(base, query string) (int, string, map[string]float64, time.Duration) {
		params := url.Values{"query": {query}, "step": {"60"},
			"start": {strconv.FormatInt(now.Add(-45*time.Minute).Truncate(time.Minute).UnixNano(), 10)},
			"end":   {strconv.FormatInt(now.Truncate(time.Minute).UnixNano(), 10)}}
		began := time.Now()
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/query_range?"+params.Encode(), headers)
		return status, body, unpackSamples(payload), time.Since(began)
	}
	for _, c := range []struct{ name, query string }{
		{"a", `sum(count_over_time(` + X + ` | logfmt | ID="0xfeed01" [1m]))`},
		{"b", `sum(count_over_time(` + X + ` | logfmt | ID!="" [1m]))`},
		{"c", `sum(count_over_time(` + X + ` | logfmt` + drop + ` | ID="0xfeed01" [1m]))`},
		{"e", `sum by (level, detected_level) (count_over_time(` + X + ` | logfmt | ID="0xfeed01"` + drop + ` [1m]))`},
		{"i", `sum by (detected_level) (count_over_time(` + X + ` | logfmt | ID="0xfeed01" [1m]))`},
		{"i-ne", `sum by (detected_level) (count_over_time(` + X + ` | logfmt | ID!="" [1m]))`},
		{"i-re", `sum by (detected_level) (count_over_time(` + X + ` | logfmt | ID=~"0xfeed0.*" [1m]))`},
		{"j", `sum by (level) (count_over_time(` + X + ` | logfmt | ID="0xfeed01" [1m]))`},
		{"l", `sum by (detected_level) (count_over_time(` + X + ` |= "0xfeed01" [1m]))`},
		{"o", `sum by (host_id) (count_over_time(` + Y + ` | logfmt` + drop + ` | host_id!="" [1m]))`},
		{"p", `sum by (host_id) (count_over_time(` + Y + ` | json` + drop + ` | host_id!="" [1m]))`},
		{"q", `sum(count_over_time(` + Y + ` | json | logfmt` + drop + ` | caller!="" [1m]))`},
		{"q-by-none", `sum by () (count_over_time(` + Y + ` | json | logfmt` + drop + ` | caller!="" [1m]))`},
		{"n", `sum by (host_id) (count_over_time(` + Y + ` | json | logfmt` + drop + ` | host_id!="" [1m]))`},
		{"m", `sum by (k8s_pod_name) (count_over_time(` + Y + ` | json | logfmt` + drop + ` [1m]))`},
	} {
		t.Run(c.name, func(t *testing.T) {
			lokiStatus, lokiBody, want, lokiTook := ask(lokiURL, c.query)
			status, body, got, took := ask(rawLimitProxyURL, c.query)
			t.Logf("%s: proxy %s, Loki %s", c.name, took.Round(time.Millisecond), lokiTook.Round(time.Millisecond))
			if lokiStatus != http.StatusOK || status != http.StatusOK || strings.Contains(body, "ResourceExhausted") {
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
