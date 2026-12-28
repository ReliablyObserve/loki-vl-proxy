//go:build orderlive

package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Use only a fresh local VictoriaLogs with the pinned recording's retention.
// Loki 3.7.10 received each stream in increasing writer order. VictoriaLogs
// receives it backwards. The expected data is taken from HTTP, not computed.
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricExtremaLive(t *testing.T) {
	backend := os.Getenv("ORDER_TEST_VL")
	if backend == "" {
		t.Fatal("set ORDER_TEST_VL to a fresh local test instance")
	}
	var input bytes.Buffer
	const end = 1798412400
	for _, size := range []int{64, 65, 98, 99, 128, 256, 1024} {
		app := fmt.Sprintf("over%d", size)
		for _, lag := range []int{180, 0} {
			n := size
			if lag != 0 {
				n = 30
			}
			for j := n - 1; j >= 0; j-- {
				tag := []string{"東京", "Łódź"}[j%2]
				msg := fmt.Sprintf(`{"ms":%d,"duration_ms":%d,"seq":"%d","tag":"%s"}`, j+1+lag, j+1+lag, 9007199254740993+int64(j), tag)
				row := map[string]string{"app": app, "job": app, "pod": "p", "service_name": app, "key": "fixed", "_msg": msg, "_time": time.Unix(int64(end-lag), 1).UTC().Format(time.RFC3339Nano)}
				if err := json.NewEncoder(&input).Encode(row); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	seedExtremaGuards(t, &input, end)
	resp, err := http.Post(backend+"/insert/jsonline?_stream_fields=app,job,pod,service_name", "application/json", &input)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
	flush, err := http.Post(backend+"/internal/force_flush", "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	flush.Body.Close()
	if flush.StatusCode != 200 {
		t.Fatal(flush.Status)
	}
	// A flushed block can precede the stream index. Wait for the
	// selector itself before comparing any answers, never retry a mismatch.
	ready := false
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		reply, e := http.PostForm(backend+"/select/logsql/query", url.Values{"query": {`{app="over64"} | stats count() as n`}, "start": {"1798412100"}, "end": {"1798412700"}})
		if e != nil {
			t.Fatal(e)
		}
		var count struct{ N string }
		e = json.NewDecoder(reply.Body).Decode(&count)
		reply.Body.Close()
		if e == nil && count.N == "94" {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatal("the test stream never became visible")
	}
	checkExtremaGuards(t, backend, end)
	raw, err := os.ReadFile("testdata/log_order_extrema_http.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Path   string
		Status int
		Data   any
	}
	if err := json.Unmarshal(raw, &cases); err != nil || len(cases) != 56 {
		t.Fatalf("oracle: %d %v", len(cases), err)
	}
	for _, aligned := range []bool{false, true} {
		for _, off := range []bool{false, true} {
			p := newGuardTestProxy(t, Config{BackendURL: backend, StreamFields: []string{"app"}, EmitStructuredMetadata: true, DisableQueryPlanLowering: off, AlignQueriesWithStep: aligned, LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, CompatCache: cache.New(time.Minute, 128)})
			p.backendHeavyQueryMinRange = 6 * time.Hour
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			for _, tc := range cases {
				r := httptest.NewRequest(http.MethodGet, tc.Path, nil)
				r.Header.Set("X-Scope-OrgID", "0")
				r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				var got struct {
					Status string
					Data   map[string]any
				}
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != tc.Status || got.Status != "success" {
					t.Fatalf("%s HTTP %d %s", tc.Path, w.Code, w.Body.String())
				}
				delete(got.Data, "stats")
				if !reflect.DeepEqual(got.Data, tc.Data) {
					t.Fatalf("aligned=%t off=%t %s got %v want %v", aligned, off, tc.Path, got.Data, tc.Data)
				}
			}
		}
	}
}

func extremaGuardApps() []string {
	return []string{"valid", "duplicate", "missing", "invalid", "repeated", "collision", "malformed", "forged", "nested", "trailing", "unicode", "escaped", "samevalue", "quotedseq", "repeatedtag", "similar"}
}

func seedExtremaGuards(t *testing.T, input *bytes.Buffer, end int64) {
	t.Helper()
	for _, app := range extremaGuardApps() {
		for i := 0; i < 129; i++ {
			msg := fmt.Sprintf(`{"seq":%d,"tag":"a","ms":9}`, i)
			row := map[string]string{"app": app, "_time": time.Unix(end, 1).UTC().Format(time.RFC3339Nano)}
			if i == 50 {
				switch app {
				case "quotedseq":
					msg = `{"seq":"50","tag":"東京","ms":9,"seq":"130"}`
				case "samevalue":
					msg = `{"ms":9,"seq":50,"tag":"a","ms":9}`
				case "repeatedtag":
					msg = `{"tag":"a","ms":9,"seq":50,"tag":"b"}`
				case "similar":
					msg = `{"seq":50,"tag":"ms","ms":9,"ms2":"seq","xseq":"tag","Ms":8}`
				case "duplicate":
					msg = `{"seq":49,"tag":"b","ms":9}`
				case "missing":
					msg = `{"tag":"a","ms":9}`
				case "invalid":
					msg = `{"seq":50,"tag":"a","ms":"bad"}`
				case "repeated":
					msg = `{"seq":50,"tag":"a","ms":8,"ms":9}`
				case "collision":
					row["ms"] = "1"
				case "forged":
					row["_lvp_valid"] = "{"
					msg = `{"seq":50,"tag":"a","ms":9,"extra":null}`
				case "nested":
					msg = `{"seq":50,"tag":"a","ms":9,"extra":{"k":5}}`
				case "trailing":
					msg = `{"seq":50,"tag":"a","ms":9}tail`
				case "unicode":
					msg = `{"seq":50,"tag":"東京🦊","ms":9}`
				case "escaped":
					msg = `{"seq":50,"tag":"a","ms":9,"\u006ds":8}`
				case "malformed":
					msg = `{"seq":50,"tag":"a","ms":9`
				}
			}
			row["_msg"] = msg
			if err := json.NewEncoder(input).Encode(row); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func checkExtremaGuards(t *testing.T, backend string, end int64) {
	t.Helper()
	now := time.Unix(end+5, 0)
	for _, group := range []string{"app", "tag"} {
		for _, app := range extremaGuardApps() {
			m := orderMetric{from: now, to: now, window: time.Hour, source: "app", value: app, group: group, field: "ms", fn: "first"}
			query := m.extremaQuery(fmt.Sprintf(`{app="%s"}`, app), "seq", 129, 64)
			resp, err := http.PostForm(backend+"/select/logsql/query", url.Values{"query": {query}, "start": {"1798412100"}, "end": {"1798412700"}})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || len(data) == 0 {
				t.Fatalf("%s %s %v %s", app, resp.Status, err, data)
			}
			if (m.decodeExtrema(data, 129, 64, 256) != nil) != (app == "valid" || app == "unicode" || app == "similar" || app == "repeatedtag" && group == "app") {
				t.Fatalf("unexpected verification for %s/%s: %s", group, app, data)
			}
		}
	}
}
