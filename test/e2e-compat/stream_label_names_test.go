//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// streamLabelNameFixture pushes one stream per run to Loki and VictoriaLogs alike, whose labels hold runs and edges of
// underscores (a__b, a_, __x, _x) next to the one Loki would rename in structured metadata (a_b is a different label).
// It returns the run's service name, the stream's label names and the query window around the line.
func streamLabelNameFixture(t *testing.T) (svc string, names []string, start, end time.Time) {
	t.Helper()
	svc = fmt.Sprintf("slname-%d", time.Now().UnixNano())
	names = []string{"a__b", "a_", "__x", "_x", "a_b", "Ab__C"}
	base := time.Now().Add(-time.Minute).Truncate(time.Second)
	labels := map[string]string{"service_name": svc}
	for _, n := range names {
		labels[n] = "v-" + n
	}
	fields := "service_name," + strings.Join(names, ",")
	for i := 0; i < 2; i++ {
		ts := base.Add(time.Duration(i+1) * time.Second)
		line := fmt.Sprintf("stream names line %d %s", i, svc)
		row := map[string]string{"_time": ts.UTC().Format(time.RFC3339Nano), "_msg": line}
		for k, v := range labels {
			row[k] = v
		}
		raw, _ := json.Marshal(row)
		status, body := hardeningRequest(t, http.MethodPost, vlURL+"/insert/jsonline?_stream_fields="+fields, string(raw)+"\n",
			map[string]string{"Content-Type": "application/stream+json"})
		if status != http.StatusOK {
			t.Fatalf("VictoriaLogs ingest: %d %s", status, body)
		}
		push, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{
			"stream": labels, "values": [][]string{{strconv.FormatInt(ts.UnixNano(), 10), line}},
		}}})
		status, body = hardeningRequest(t, http.MethodPost, lokiURL+"/loki/api/v1/push", string(push), map[string]string{"Content-Type": "application/json"})
		if status != http.StatusNoContent {
			t.Fatalf("Loki ingest: %d %s", status, body)
		}
	}
	forceVLFlush(t)
	return svc, names, base.Add(-time.Minute), base.Add(30 * time.Second)
}

// onlyNames keeps the names of the fixture in keys, sorted, so a label the proxy adds on its own (service_name,
// detected_level) does not hide a difference in the ones that matter.
func onlyNames(keys []string, names []string) []string {
	keep := map[string]bool{}
	for _, n := range names {
		keep[n] = true
		keep[strings.Trim(n, "_")] = true             // the trimmed spelling
		keep[strings.ReplaceAll(n, "__", "_")] = true // the collapsed spelling
	}
	var out []string
	for _, k := range keys {
		if keep[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func mapKeys(m map[string]interface{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// A stream label is answered under the name it was pushed with: a run of underscores, a trailing one and a
// double-underscore prefix stay, where the proxy renamed them as it renames structured metadata. Every answer that
// names a stream label is compared with Loki's own, on the same fixture pushed to both: the log streams, the series,
// the label list, the values of one label, and a metric grouped by labels. Both sides hold the fixture first.
//
// conformance: semantics/stream-label-names-renamed, loki_api_v1_query_range, loki_api_v1_series, loki_api_v1_labels, loki_api_v1_label_name_values
func TestCompat_StreamLabelNamesLikeLoki(t *testing.T) {
	headers := map[string]string{"X-Scope-OrgID": "0"}
	svc, names, start, end := streamLabelNameFixture(t)
	window := func(q url.Values) url.Values {
		q.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		q.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		return q
	}
	selector := fmt.Sprintf(`{service_name=%q}`, svc)

	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, ll := logStreamLines(mustQueryRange(t, lokiURL, window(url.Values{"query": {selector}, "limit": {"1000"}}), headers))
		_, pl := logStreamLines(mustQueryRange(t, proxyURL, window(url.Values{"query": {selector}, "limit": {"1000"}}), headers))
		if len(ll) == 2 && len(pl) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fixture not visible on both sides: Loki %v, proxy %v", ll, pl)
		}
		time.Sleep(time.Second)
	}

	get := func(base, path string, q url.Values) (int, map[string]interface{}) {
		status, _, payload := doJSONGET(t, base+path+"?"+q.Encode(), headers)
		return status, payload
	}
	same := func(label string, loki, proxy []string) {
		t.Helper()
		if strings.Join(loki, ",") != strings.Join(proxy, ",") {
			t.Errorf("%s:\n proxy %v\n Loki  %v", label, proxy, loki)
		}
	}

	// Log streams: the label names of the stream.
	streamNames := func(base string) []string {
		_, p := get(base, "/loki/api/v1/query_range", window(url.Values{"query": {selector}, "limit": {"10"}}))
		result := extractArray(extractMap(p, "data"), "result")
		if len(result) == 0 {
			return nil
		}
		stream, _ := result[0].(map[string]interface{})["stream"].(map[string]interface{})
		return onlyNames(mapKeys(stream), names)
	}
	loki := streamNames(lokiURL)
	if strings.Join(loki, ",") == "" {
		t.Fatalf("Loki answered no fixture label")
	}
	same("query_range stream labels", loki, streamNames(proxyURL))

	// Series.
	seriesNames := func(base string) []string {
		_, p := get(base, "/loki/api/v1/series", window(url.Values{"match[]": {selector}}))
		data := extractArray(p, "data")
		if len(data) == 0 {
			return nil
		}
		return onlyNames(mapKeys(data[0].(map[string]interface{})), names)
	}
	same("series", seriesNames(lokiURL), seriesNames(proxyURL))

	// Label list.
	labelNames := func(base string) []string {
		_, p := get(base, "/loki/api/v1/labels", window(url.Values{"query": {selector}}))
		var out []string
		for _, v := range extractArray(p, "data") {
			out = append(out, fmt.Sprint(v))
		}
		return onlyNames(out, names)
	}
	same("labels", labelNames(lokiURL), labelNames(proxyURL))

	// Values of each fixture label name, as Loki lists it and the proxy lists it.
	for _, n := range names {
		for _, name := range []string{n, strings.ReplaceAll(n, "__", "_"), strings.Trim(n, "_")} {
			values := func(base string) (int, []string) {
				status, p := get(base, "/loki/api/v1/label/"+url.PathEscape(name)+"/values", window(url.Values{"query": {selector}}))
				var out []string
				for _, v := range extractArray(p, "data") {
					out = append(out, fmt.Sprint(v))
				}
				sort.Strings(out)
				return status, out
			}
			ls, lv := values(lokiURL)
			ps, pv := values(proxyURL)
			if ls != ps || strings.Join(lv, ",") != strings.Join(pv, ",") {
				t.Errorf("label values of %s:\n proxy %d %v\n Loki  %d %v", name, ps, pv, ls, lv)
			}
		}
	}

	// A metric grouped by the labels: the series carry the label names as written.
	for _, by := range []string{"a__b", "a_", "__x", "_x", "a_b", "Ab__C", "a__b, a_b"} {
		query := fmt.Sprintf(`sum by (%s) (count_over_time(%s[1m]))`, by, selector)
		metricNames := func(base string) (int, []string) {
			status, p := get(base, "/loki/api/v1/query_range", window(url.Values{"query": {query}, "step": {"30"}}))
			result := extractArray(extractMap(p, "data"), "result")
			if len(result) == 0 {
				return status, nil
			}
			metric, _ := result[0].(map[string]interface{})["metric"].(map[string]interface{})
			return status, onlyNames(mapKeys(metric), names)
		}
		ls, lm := metricNames(lokiURL)
		ps, pm := metricNames(proxyURL)
		if ls != ps || strings.Join(lm, ",") != strings.Join(pm, ",") {
			t.Errorf("%s:\n proxy %d %v\n Loki  %d %v", query, ps, pm, ls, lm)
		}
	}
}
