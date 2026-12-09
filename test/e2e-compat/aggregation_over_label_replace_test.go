//go:build e2e

package e2e_compat

import (
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A vector aggregation over a label_replace call folds the series the call answers
// (semantics/label-replace-aggregation-over-transform): alone, nested, under a ranking, a label_replace and a binary
// operation, over a grouped extraction of a JSON key; and a constant under label_replace or on query_range
// (semantics/label-replace-around-vector). The proxy answered Loki's 400 for an instant log query on query and a streams
// answer on query_range: the string translator wrote the whole expression as a phrase filter.
//
// Every shape is asked of Loki and of the proxy on query_range and on query. Both must answer the same status and, when
// they answer, the same result type, the same label sets and, for each label set, the same samples. The fixture's apps
// log at 5, 10 and 15 seconds, so no two counts of a window tie.
// conformance: semantics/label-replace-aggregation-over-transform, semantics/label-replace-around-vector, semantics/ranking-over-stddev-stdvar, semantics/operand-printed-sort-spelling-not-routed, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_AggregationOverLabelReplace(t *testing.T) {
	fx := ensureLabelReplaceFixture(t)
	agg := fmt.Sprintf(`sum by (app) (count_over_time({probe=%q}[5m]))`, fx.probe)
	deviation := fmt.Sprintf(`stddev(count_over_time({probe=%q}[5m]))`, fx.probe)
	extraction := fmt.Sprintf(`sum by (m) (count_over_time({probe=%q} | json m="msg" [5m]))`, fx.probe)
	lr := func(inner, dst, repl, src, re string) string {
		return fmt.Sprintf(`label_replace(%s, %q, %q, %q, %q)`, inner, dst, repl, src, re)
	}
	shapes := []struct{ name, query string }{
		{"sum by the new label", `sum by (app_short) (` + lr(agg, "app_short", "$1", "app", "(.*)-.*") + `)`},
		{"count by a constant label over an extraction", `count by (n) (` + lr(extraction, "n", "x", "", "") + `)`},
		{"max", `max(` + lr(agg, "a", "$1", "app", "(.*)") + `)`},
		{"avg without the new label", `avg without (a) (` + lr(agg, "a", "$1", "app", "(.*)") + `)`},
		{"under sort", `sort(sum by (a) (` + lr(agg, "a", "$1", "app", "(.)") + `))`},
		{"under topk", `topk(1, count by (a) (` + lr(agg, "a", "$1", "app", "(.)") + `))`},
		{"under a label_replace", lr(`sum by (a) (`+lr(agg, "a", "$1", "app", "(.)")+`)`, "b", "x-$1", "a", "(.*)")},
		{"under a binary operation", `sum(` + lr(agg, "a", "x", "", "") + `) * 2`},
		{"label_replace around vector()", lr(`vector(1)`, "a", "x", "", "")},
		{"vector() on query_range", `vector(2)`},
		{"invalid regexp", `sum by (a) (` + lr(agg, "a", "$1", "app", "(") + `)`},
		// The routes the resolver decides from the tree (queryplan resolve_route.go): a ranking of a stddev, alone and
		// under a label_replace (semantics/ranking-over-stddev-stdvar); a sum over a label_replace of vector()
		// (semantics/label-replace-around-vector); sort and sort_desc as binary operands
		// (semantics/operand-printed-sort-spelling-not-routed).
		{"topk of a stddev", `topk(2, ` + deviation + `)`},
		{"label_replace around sort_desc of a stddev", lr(`sort_desc(`+deviation+`)`, "a", "x", "", "")},
		{"sum over label_replace of vector()", `sum(` + lr(`vector(1)`, "a", "x", "", "") + `)`},
		{"sort_desc as the left operand", `sort_desc(` + agg + `) * 2`},
		{"sort as the right operand", `2 * sort(` + agg + `)`},
	}
	// samples reads a decoded answer as {label set: {time: value}}.
	samples := func(payload map[string]interface{}) map[string]map[string]string {
		out := map[string]map[string]string{}
		data, _ := payload["data"].(map[string]interface{})
		result, _ := data["result"].([]interface{})
		for _, item := range result {
			series, _ := item.(map[string]interface{})
			metric, _ := series["metric"].(map[string]interface{})
			key := canonicalMetricKey(metric)
			points, _ := series["values"].([]interface{})
			if value, ok := series["value"].([]interface{}); ok {
				points = []interface{}{value}
			}
			if out[key] == nil {
				out[key] = map[string]string{}
			}
			for _, p := range points {
				pair, _ := p.([]interface{})
				if len(pair) == 2 {
					out[key][fmt.Sprint(pair[0])] = fmt.Sprint(pair[1])
				}
			}
		}
		return out
	}
	render := func(points map[string]string) string {
		out := make([]string, 0, len(points))
		for ts, v := range points {
			out = append(out, ts+"="+v)
		}
		sort.Strings(out)
		return strings.Join(out, " ")
	}
	// sameValue holds a sample to Loki's text, or to 1e-9 of it relative for a stddev or stdvar across series: Loki's
	// engine folds a group's series in no fixed order, so its last digit differs from one request to the next over the
	// same data (the Loki engine oracle, 240 requests over 40 data sets of 3 to 8 series, 2026-12-09: repeats of one
	// request answered 25.491283913439034 and 25.491283913439037). The label sets, the times and the points per series
	// stay exact.
	sameValue := func(got, want string) bool {
		if got == want {
			return true
		}
		g, errG := strconv.ParseFloat(got, 64)
		w, errW := strconv.ParseFloat(want, 64)
		return errG == nil && errW == nil && math.Abs(g-w) <= 1e-9*math.Max(math.Abs(g), math.Abs(w))
	}
	for _, shape := range shapes {
		for _, endpoint := range []string{"query_range", "query"} {
			t.Run(shape.name+"/"+endpoint, func(t *testing.T) {
				instant := endpoint == "query"
				at := time.Now().UTC().Truncate(time.Minute)
				params := url.Values{"query": {shape.query}}
				if instant {
					params.Set("time", fmt.Sprintf("%d", at.UnixNano()))
				} else {
					params.Set("start", fmt.Sprintf("%d", at.Add(-15*time.Minute).UnixNano()))
					params.Set("end", fmt.Sprintf("%d", at.UnixNano()))
					params.Set("step", "60")
				}
				headers := map[string]string{"X-Scope-OrgID": "0"}
				full := "/loki/api/v1/" + endpoint + "?" + params.Encode()
				lokiStatus, lokiBody, lokiPayload := doJSONGET(t, lokiURL+full, headers)
				proxyStatus, proxyBody, proxyPayload := doJSONGET(t, proxyURL+full, headers)
				if lokiStatus != proxyStatus {
					t.Fatalf("HTTP status loki=%d proxy=%d\nloki:  %s\nproxy: %s", lokiStatus, proxyStatus, lokiBody, proxyBody)
				}
				if lokiStatus != http.StatusOK {
					if strings.TrimSpace(lokiBody) != strings.TrimSpace(proxyBody) {
						t.Errorf("the proxy's error is not Loki's\nloki:  %s\nproxy: %s", lokiBody, proxyBody)
					}
					return
				}
				lokiData, _ := lokiPayload["data"].(map[string]interface{})
				proxyData, _ := proxyPayload["data"].(map[string]interface{})
				if lt, pt := lokiData["resultType"], proxyData["resultType"]; lt != pt {
					t.Fatalf("resultType loki=%v proxy=%v", lt, pt)
				}
				l, p := samples(lokiPayload), samples(proxyPayload)
				if len(l) == 0 {
					t.Fatalf("Loki answered no series for %s", shape.query)
				}
				for k, v := range l {
					same := len(p[k]) == len(v)
					for ts, want := range v {
						got, ok := p[k][ts]
						same = same && ok && sameValue(got, want)
					}
					if !same {
						t.Errorf("%s: loki %s\nproxy %s", k, render(v), render(p[k]))
					}
				}
				for k := range p {
					if _, ok := l[k]; !ok {
						t.Errorf("the proxy answers a series Loki does not: %s", k)
					}
				}
			})
		}
	}
}
