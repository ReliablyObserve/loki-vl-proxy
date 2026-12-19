//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// streamNamesOf is the sorted names of a JSON object, restricted to the names the fixture is about.
func streamNamesOf(m map[string]any, about map[string]bool) []string {
	var out []string
	for k := range m {
		if about[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// TestFleet_StreamLabelNamesVerbatimAcrossReplicas: a stream label is answered under the name it was pushed with
// (a__b, a_, __x, _x, and a_b as a label of its own), on every replica and by every cache tier: replica a answers
// the series, the label list, the values of a label and a metric grouped by the labels from VictoriaLogs, equal to
// Loki's; b and c answer the same requests (from a's cached entries or their own reads) with the same names, so
// no cache entry made under the earlier renaming is served anywhere in the fleet. The test runs at the replication
// factor the fleet was started with (CI runs it at 1 and 2).
//
// conformance: semantics/stream-label-names-renamed, peer-cache-fleet-recovery, loki_api_v1_series, loki_api_v1_labels
func TestFleet_StreamLabelNamesVerbatimAcrossReplicas(t *testing.T) {
	rf := fleetReplicationFactor(t)
	t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) { streamLabelNamesVerbatimAcrossReplicas(t) })
}

func streamLabelNamesVerbatimAcrossReplicas(t *testing.T) {
	svc := fmt.Sprintf("slname-fleet-%d", time.Now().UnixNano())
	names := []string{"a__b", "a_", "__x", "_x", "a_b", "Ab__C"}
	about := map[string]bool{}
	for _, n := range names {
		about[n] = true
		about[strings.Trim(n, "_")] = true
		about[strings.ReplaceAll(n, "__", "_")] = true
	}
	s0 := time.Now().UTC().Truncate(time.Hour).Add(-9 * time.Hour)
	labels := map[string]string{"service_name": svc}
	for _, n := range names {
		labels[n] = "v-" + n
	}
	var vl strings.Builder
	var values [][]string
	for i := 0; i < 60; i++ {
		at := s0.Add(time.Duration(i)*time.Minute + 3*time.Second)
		line := fmt.Sprintf("stream names %d %s", i, svc)
		values = append(values, []string{strconv.FormatInt(at.UnixNano(), 10), line})
		row := map[string]string{"_time": at.Format(time.RFC3339Nano), "_msg": line}
		for k, v := range labels {
			row[k] = v
		}
		encoded, _ := json.Marshal(row)
		vl.Write(encoded)
		vl.WriteByte('\n')
	}
	post := func(target, contentType, body string) {
		t.Helper()
		resp, err := fleetHTTP.Post(target, contentType, strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", target, err)
		}
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			t.Fatalf("POST %s: status %d", target, resp.StatusCode)
		}
	}
	requireFleetUp(t)
	waitLokiReady(t)
	post(fleetVLURL+"/insert/jsonline?_stream_fields=service_name,"+strings.Join(names, ","), "application/stream+json", vl.String())
	payload, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": labels, "values": values}}})
	post(fleetLokiURL+"/loki/api/v1/push", "application/json", string(payload))
	post(fleetVLURL+"/internal/force_flush", "text/plain", "")
	post(fleetLokiURL+"/flush", "text/plain", "")

	selector := fmt.Sprintf(`{service_name=%q}`, svc)
	window := url.Values{"start": {strconv.FormatInt(s0.Add(-time.Minute).UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(time.Hour).UnixNano(), 10)}}
	with := func(extra url.Values) string {
		q := url.Values{}
		for k, v := range window {
			q[k] = v
		}
		for k, v := range extra {
			q[k] = v
		}
		return q.Encode()
	}
	type request struct{ label, path string }
	requests := []request{
		{"series", "/loki/api/v1/series?" + with(url.Values{"match[]": {selector}})},
		{"labels", "/loki/api/v1/labels?" + with(url.Values{"query": {selector}})},
		{"values of a__b", "/loki/api/v1/label/a__b/values?" + with(url.Values{"query": {selector}})},
		{"values of a_", "/loki/api/v1/label/a_/values?" + with(url.Values{"query": {selector}})},
		{"metric by the labels", "/loki/api/v1/query_range?" + with(url.Values{"query": {`sum by (a__b, a_, __x, _x, a_b, Ab__C) (count_over_time(` + selector + `[5m]))`}, "step": {"300"}})},
		{"log streams", "/loki/api/v1/query_range?" + with(url.Values{"query": {selector}, "limit": {"5"}})},
	}
	// names reads the fixture's label names an answer carries: of a series, a stream or a metric, of a label list or
	// of a value list (the values themselves, which name the label the request asked for).
	namesOf := func(label string, body []byte) string {
		t.Helper()
		var answer struct {
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(body, &answer); err != nil {
			t.Fatalf("%s: %v: %.200s", label, err, body)
		}
		var list []any
		if json.Unmarshal(answer.Data, &list) == nil {
			var out []string
			for _, item := range list {
				switch v := item.(type) {
				case string:
					if about[v] || strings.HasPrefix(v, "v-") {
						out = append(out, v)
					}
				case map[string]any:
					out = append(out, streamNamesOf(v, about)...)
				}
			}
			sort.Strings(out)
			return strings.Join(out, ",")
		}
		var matrix struct {
			Result []struct {
				Metric map[string]any `json:"metric"`
				Stream map[string]any `json:"stream"`
			} `json:"result"`
		}
		if err := json.Unmarshal(answer.Data, &matrix); err != nil || len(matrix.Result) == 0 {
			t.Fatalf("%s: no result: %.200s", label, body)
		}
		if m := matrix.Result[0].Metric; m != nil {
			return strings.Join(streamNamesOf(m, about), ",")
		}
		return strings.Join(streamNamesOf(matrix.Result[0].Stream, about), ",")
	}

	settleFleet(t, fleetReplicas())
	// Loki's answers, once its flush shows the fixture.
	loki := map[string]string{}
	for _, r := range requests {
		deadline := time.Now().Add(2 * time.Minute)
		for {
			body, err := fleetGetErr(fleetLokiURL, r.path)
			if err == nil {
				if got := namesOf(r.label, body); got != "" {
					loki[r.label] = got
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("Loki answered no fixture name for %s after 2m: %v", r.label, err)
			}
			time.Sleep(2 * time.Second)
		}
	}
	// Replica a asks VictoriaLogs, then b and c: each answer names the labels as Loki does.
	for idx := 0; idx < 3; idx++ {
		before := readCounters(t, proxyAddrs[idx])
		for _, r := range requests {
			got := namesOf(r.label, fleetGet(t, proxyAddrs[idx], r.path))
			if got != loki[r.label] {
				t.Errorf("replica %d, %s:\n proxy %s\n Loki  %s", idx, r.label, got, loki[r.label])
			}
		}
		d := readCounters(t, proxyAddrs[idx]).minus(before)
		t.Logf("replica %d: reply hits %v, memory %v, disk %v, peer %v, VictoriaLogs routes %v", idx, d.replyHits, d.tierL1Hits, d.tierL2Hits, d.tierL3Hits, d.vlRoutes)
		settleFleet(t, fleetReplicas())
	}
}
