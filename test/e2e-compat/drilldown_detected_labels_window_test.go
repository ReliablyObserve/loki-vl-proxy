//go:build e2e

package e2e_compat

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

// detectedLabelsWindowStream is one stream of the fixture and the minutes
// before now its lines are written at.
type detectedLabelsWindowStream struct {
	labels  map[string]string
	minutes []int
}

// ingestDetectedLabelsWindowStreams writes the same lines to Loki and
// VictoriaLogs, one stream each, every stream label a VictoriaLogs stream field.
func ingestDetectedLabelsWindowStreams(t *testing.T, now time.Time, streams []detectedLabelsWindowStream) {
	t.Helper()
	lokiStreams := make([]any, 0, len(streams))
	for si, s := range streams {
		fields := make([]string, 0, len(s.labels))
		for name := range s.labels {
			fields = append(fields, name)
		}
		sort.Strings(fields)
		values := make([][]string, 0, len(s.minutes))
		var vlLines []string
		for i, m := range s.minutes {
			at := now.Add(-time.Duration(m)*time.Minute + time.Duration(i)*time.Millisecond)
			line := fmt.Sprintf("detected-labels-window stream=%d line=%d", si, i)
			row := map[string]string{"_time": at.UTC().Format(time.RFC3339Nano), "_msg": line}
			for name, value := range s.labels {
				row[name] = value
			}
			encoded, _ := json.Marshal(row)
			vlLines = append(vlLines, string(encoded))
			values = append(values, []string{strconv.FormatInt(at.UnixNano(), 10), line})
		}
		status, body := hardeningRequest(t, "POST", vlURL+"/insert/jsonline?_stream_fields="+strings.Join(fields, ","),
			strings.Join(vlLines, "\n")+"\n", map[string]string{"Content-Type": "application/stream+json"})
		if status != 200 {
			t.Fatalf("VL ingest %d %s", status, body)
		}
		lokiStreams = append(lokiStreams, map[string]any{"stream": s.labels, "values": values})
	}
	payload, _ := json.Marshal(map[string]any{"streams": lokiStreams})
	status, body := hardeningRequest(t, "POST", lokiURL+"/loki/api/v1/push", string(payload), map[string]string{"Content-Type": "application/json"})
	if status != 204 {
		t.Fatalf("Loki ingest %d %s", status, body)
	}
}

// detectedLabelCardinalities answers detected_labels of base for query over
// [start, end] as label -> cardinality.
func detectedLabelCardinalities(t *testing.T, base, query string, start, end time.Time) (map[string]int, error) {
	t.Helper()
	params := url.Values{}
	params.Set("query", query)
	params.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	params.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	status, body := hardeningRequest(t, "GET", base+"/loki/api/v1/detected_labels?"+params.Encode(), "",
		map[string]string{"X-Query-Tags": "Source=grafana-lokiexplore-app"})
	if status != 200 {
		return nil, fmt.Errorf("status %d: %s", status, body)
	}
	var resp struct {
		DetectedLabels []struct {
			Label       string `json:"label"`
			Cardinality int    `json:"cardinality"`
		} `json:"detectedLabels"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode %q: %w", body, err)
	}
	out := map[string]int{}
	for _, l := range resp.DetectedLabels {
		out[l.Label] = l.Cardinality
	}
	return out, nil
}

// TestDrilldown_DetectedLabelsWholeWindowLikeLoki holds detected_labels to
// Loki's answer over a window whose newest minutes hold none of a service's
// lines, or only some of its streams: Logs Drilldown's Labels tab lists every
// stream label of the window with its cardinality over the window, as Loki
// does. Before, the proxy read the window's last 5 minutes only, so a quiet
// service showed level and service_name alone.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDrilldown_DetectedLabelsWholeWindowLikeLoki(t *testing.T) {
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	quiet := "dd-window-quiet-" + suffix
	active := "dd-window-active-" + suffix
	now := time.Now()
	ingestDetectedLabelsWindowStreams(t, now, []detectedLabelsWindowStream{
		// quiet: no line in the last 20 minutes.
		{labels: map[string]string{"service_name": quiet, "namespace": "ns-a", "pod": quiet + "-0"}, minutes: []int{40, 30, 25}},
		{labels: map[string]string{"service_name": quiet, "namespace": "ns-a", "pod": quiet + "-1"}, minutes: []int{38, 28}},
		{labels: map[string]string{"service_name": quiet, "namespace": "ns-a", "pod": quiet + "-2"}, minutes: []int{35, 22}},
		// active: one pod writes until now; one stopped 30 minutes ago and carries a label no other stream has.
		{labels: map[string]string{"service_name": active, "namespace": "ns-b", "pod": active + "-0"}, minutes: []int{40, 10, 1, 0}},
		{labels: map[string]string{"service_name": active, "namespace": "ns-b", "pod": active + "-1"}, minutes: []int{35, 2}},
		{labels: map[string]string{"service_name": active, "namespace": "ns-b", "pod": active + "-2", "zone": "z1"}, minutes: []int{45, 30}},
	})
	start, end := now.Add(-time.Hour), now.Add(time.Minute)
	for _, tc := range []struct {
		service string
		want    map[string]int
	}{
		{service: quiet, want: map[string]int{"service_name": 1, "namespace": 1, "pod": 3}},
		{service: active, want: map[string]int{"service_name": 1, "namespace": 1, "pod": 3, "zone": 1}},
	} {
		t.Run(strings.TrimSuffix(tc.service, "-"+suffix), func(t *testing.T) {
			query := fmt.Sprintf(`{service_name=%q}`, tc.service)
			// Both stores list a pushed stream a moment later. Wait until VictoriaLogs lists every fixture
			// stream of the service and Loki answers the fixture, and only then ask the proxy once: its first
			// answer is the one Drilldown shows.
			var loki map[string]int
			var lokiErr error
			deadline := time.Now().Add(120 * time.Second)
			for {
				streams := vlStreamCount(t, tc.service, start, end)
				loki, lokiErr = detectedLabelCardinalities(t, lokiURL, query, start, end)
				if streams == 3 && lokiErr == nil && sameStreamLabels(loki, tc.want) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("not ready: VictoriaLogs lists %d of 3 streams, Loki answers %v (%v), the fixture holds %v", streams, loki, lokiErr, tc.want)
				}
				time.Sleep(time.Second)
			}
			proxy, err := detectedLabelCardinalities(t, proxyURL, query, start, end)
			if err != nil {
				t.Fatalf("proxy detected_labels: %v", err)
			}
			if !sameStreamLabels(proxy, loki) {
				t.Fatalf("proxy answers %v, Loki %v", proxy, loki)
			}
		})
	}
}

// vlStreamCount is how many streams VictoriaLogs lists for service over [start, end].
func vlStreamCount(t *testing.T, service string, start, end time.Time) int {
	t.Helper()
	params := url.Values{}
	params.Set("query", fmt.Sprintf("service_name:=%q", service))
	params.Set("start", strconv.FormatInt(start.Unix(), 10))
	params.Set("end", strconv.FormatInt(end.Unix(), 10))
	status, body := hardeningRequest(t, "GET", vlURL+"/select/logsql/streams?"+params.Encode(), "", nil)
	if status != 200 {
		return -1
	}
	var resp struct {
		Values []json.RawMessage `json:"values"`
	}
	if json.Unmarshal(body, &resp) != nil {
		return -1
	}
	return len(resp.Values)
}

// sameStreamLabels compares the fixture's stream labels of two answers
// (service_name, namespace, pod, zone); level is derived from the lines.
func sameStreamLabels(a, b map[string]int) bool {
	for _, name := range []string{"service_name", "namespace", "pod", "zone"} {
		if a[name] != b[name] {
			return false
		}
	}
	return true
}
