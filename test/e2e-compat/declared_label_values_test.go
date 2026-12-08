//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// A label the operator declares with -extra-label-fields whose VictoriaLogs field is not a stream field lists its
// values on /loki/api/v1/label/{name}/values as Loki lists a stream label's (issue #1745): the same lines go to Loki
// with k8s_pod_name and log_type as stream labels and to VictoriaLogs with k8s.pod.name and log.type as plain fields
// (service.name the only stream field), and a proxy declaring those two fields answers Loki's values for the
// selector. Before the fix the proxy read only stream_field_values for them and answered an empty list.
//
// conformance: semantics/label-values-declared-non-stream-fields
func TestCompat_DeclaredNonStreamFieldLabelValuesLikeLoki(t *testing.T) {
	runDeclaredNonStreamFieldLabelValuesLikeLoki(t)
}

// TestVLCapability_DeclaredNonStreamFieldLabelValuesLikeLoki is TestCompat_DeclaredNonStreamFieldLabelValuesLikeLoki
// in the VictoriaLogs version matrix (compat-vl): before v1.50.0 the stream fields are not in the column index and the
// proxy reads field_values after an empty stream_field_values answer; from v1.50.0 it reads field_values once.
//
// conformance: semantics/label-values-declared-non-stream-fields, column-field-values
func TestVLCapability_DeclaredNonStreamFieldLabelValuesLikeLoki(t *testing.T) {
	runDeclaredNonStreamFieldLabelValuesLikeLoki(t)
}

func runDeclaredNonStreamFieldLabelValuesLikeLoki(t *testing.T) {
	n := time.Now().UnixNano()
	account := strconv.Itoa(int(n%1_000_000) + 17_450_000)
	svc := fmt.Sprintf("dnsf-%d", n)
	end := time.Now().Truncate(time.Second)
	start := end.Add(-10 * time.Minute)

	var lokiStreams []map[string]any
	var vlRows strings.Builder
	for i := 0; i < 4; i++ {
		pod, logType := fmt.Sprintf("pod-%d", i), []string{"access", "audit"}[i%2]
		var values [][]string
		for k := 0; k < 5; k++ {
			ts := end.Add(-5*time.Minute + time.Duration(i*5+k)*time.Second)
			line := fmt.Sprintf("level=info i=%d k=%d", i, k)
			values = append(values, []string{strconv.FormatInt(ts.UnixNano(), 10), line})
			b, _ := json.Marshal(map[string]string{"_time": ts.UTC().Format(time.RFC3339Nano), "_msg": line,
				"service.name": svc, "k8s.pod.name": pod, "log.type": logType})
			vlRows.Write(b)
			vlRows.WriteByte('\n')
		}
		lokiStreams = append(lokiStreams, map[string]any{
			"stream": map[string]string{"service_name": svc, "k8s_pod_name": pod, "log_type": logType}, "values": values})
	}
	body, _ := json.Marshal(map[string]any{"streams": lokiStreams})
	if status, out := hardeningRequest(t, "POST", lokiURL+"/loki/api/v1/push", string(body), map[string]string{"Content-Type": "application/json"}); status >= 300 {
		t.Fatalf("Loki push %d: %s", status, out)
	}
	target := vlURL + "/insert/jsonline?_stream_fields=service.name&_msg_field=_msg&_time_field=_time"
	if status, out := hardeningRequest(t, "POST", target, vlRows.String(), map[string]string{"AccountID": account, "ProjectID": "0", "Content-Type": "application/stream+json"}); status >= 300 {
		t.Fatalf("VictoriaLogs ingest %d: %s", status, out)
	}
	if status, out := hardeningRequest(t, "POST", vlURL+"/internal/force_flush", "", nil); status != 200 {
		t.Fatalf("flush %d: %s", status, out)
	}

	params := url.Values{"query": {fmt.Sprintf(`{service_name=%q}`, svc)},
		"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	labels := []string{"k8s_pod_name", "log_type"}
	values := func(t *testing.T, status int, body string) []string {
		t.Helper()
		var out struct {
			Status string   `json:"status"`
			Data   []string `json:"data"`
		}
		if status != 200 || json.Unmarshal([]byte(body), &out) != nil || out.Status != "success" {
			t.Fatalf("label values answer %d: %s", status, body)
		}
		slices.Sort(out.Data)
		return out.Data
	}

	want := map[string][]string{}
	deadline := time.Now().Add(60 * time.Second)
	for _, name := range labels {
		for {
			status, out := hardeningRequest(t, "GET", lokiURL+"/loki/api/v1/label/"+name+"/values?"+params.Encode(), "", nil)
			if want[name] = values(t, status, string(out)); len(want[name]) > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("Loki lists no %s values for the pushed streams: no comparison", name)
			}
			time.Sleep(time.Second)
		}
	}

	server := labelModeServer(t, func(cfg *proxy.Config) {
		cfg.TenantLabel = ""
		cfg.AuthEnabled = true
		cfg.LabelStyle = proxy.LabelStyleUnderscores
		cfg.MetadataFieldMode = proxy.MetadataFieldModeTranslated
		cfg.StreamFields = []string{"service.name"}
		cfg.ExtraLabelFields = []string{"k8s.pod.name", "log.type"}
		cfg.TenantMap = map[string]proxy.TenantMapping{"dnsf": {AccountID: account, ProjectID: "0"}}
	})
	// The rows are searchable once a line query on the proxy reads them.
	query := url.Values{"query": {params.Get("query")}, "start": params["start"], "end": params["end"], "limit": {"100"}}
	for deadline := time.Now().Add(30 * time.Second); ; {
		status, out := labelModeGet(t, server, "dnsf", "/loki/api/v1/query_range?"+query.Encode())
		if status == 200 && strings.Contains(out, "level=info i=3") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaLogs does not answer the ingested rows: %d %s", status, out)
		}
		time.Sleep(500 * time.Millisecond)
	}
	for _, name := range labels {
		status, out := labelModeGet(t, server, "dnsf", "/loki/api/v1/label/"+name+"/values?"+params.Encode())
		if got := values(t, status, out); !slices.Equal(got, want[name]) {
			t.Errorf("/label/%s/values: proxy %v, Loki %v", name, got, want[name])
		}
	}
}
