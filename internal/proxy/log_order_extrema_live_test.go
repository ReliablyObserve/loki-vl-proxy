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
	seedMovedTie(t, &input)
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
	waitExtremaStream(t, backend, "over64", end, "94")
	waitExtremaStream(t, backend, "shift65", 1798488000, "96")
	checkExtremaGuards(t, backend, end)
	checkExtremaRecount(t, backend, end)
	raw, err := os.ReadFile("testdata/log_order_extrema_http.json")
	if err != nil {
		t.Fatal(err)
	}
	type oracleRow struct {
		Profile string
		Path    string
		Status  int
		Data    any
	}
	var cases, moved []oracleRow
	if err := json.Unmarshal(raw, &cases); err != nil || len(cases) != 56 {
		t.Fatalf("oracle: %d %v", len(cases), err)
	}
	late, err := os.ReadFile("testdata/log_order_moved_http.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(late, &moved); err != nil || len(moved) != 32 {
		t.Fatalf("moved oracle: %d %v", len(moved), err)
	}
	for _, aligned := range []bool{false, true} {
		profile := "loki"
		if aligned {
			profile = "aligned"
		}
		selected := append([]oracleRow(nil), cases...)
		for _, tc := range moved {
			if tc.Profile == profile {
				selected = append(selected, tc)
			}
		}
		if len(selected) != 72 {
			t.Fatal("missing profile", profile)
		}
		for _, off := range []bool{false, true} {
			p := newGuardTestProxy(t, Config{BackendURL: backend, StreamFields: []string{"app"}, EmitStructuredMetadata: true, DisableQueryPlanLowering: off, AlignQueriesWithStep: aligned, LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, CompatCache: cache.New(time.Minute, 128)})
			p.backendHeavyQueryMinRange = 6 * time.Hour
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			for _, tc := range selected {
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
	return []string{"valid", "duplicate", "missing", "invalid", "repeated", "collision", "malformed", "forged", "nested", "trailing", "unicode", "escaped", "samevalue", "quotedseq", "repeatedtag", "similar", "farDuplicate", "internalNames", "encodings", "longNumber", "badQuote", "leadingZero", "badPrefix", "wrongCase", "repeatedMixed", "forgedAlternate"}
}

func extremaGuardSize(app string) int {
	if app == "farDuplicate" || app == "internalNames" {
		return 1024
	}
	return 129
}

func seedExtremaGuards(t *testing.T, input *bytes.Buffer, end int64) {
	t.Helper()
	for _, app := range extremaGuardApps() {
		for i := range extremaGuardSize(app) {
			msg := fmt.Sprintf(`{"seq":%d,"tag":"a","ms":9}`, i)
			row := map[string]string{"app": app, "_time": time.Unix(end, 1).UTC().Format(time.RFC3339Nano)}
			if app == "encodings" {
				// Alternate the encoding and member order. The first and last
				// positions use different encodings, both beyond float precision.
				n := 9007199254740993 + int64(i)
				msg = fmt.Sprintf(`{"tag":123,"ms":"%d","seq":%d}`, i+3, n)
				if i%2 == 1 || i == 128 {
					msg = fmt.Sprintf(`{"seq":"%d","extra":"漢字,東京","ms":%d,"tag":"123"}`, n, i+3)
				}
			}
			if i == 1023 {
				// The first row already used position zero with a different tag.
				if app == "farDuplicate" {
					msg = `{"seq":"0","tag":"東京","ms":9}`
				}
				row["_lvp_seen"] = "1"
				row["_lvp_bad"] = "1"
				row["_lvp_v"] = "777"
				row["g"] = "forged"
			}
			if i == 50 {
				switch app {
				case "longNumber":
					msg = `{"seq":50,"tag":"a","ms":"10000000000000000000"}`
				case "badQuote":
					msg = `{"seq":50","tag":"a","ms":9}`
				case "leadingZero":
					msg = `{"seq":"050","tag":"a","ms":9}`
				case "badPrefix":
					msg = `,"seq":50,"tag":"a","ms":9}`
				case "wrongCase":
					msg = `{"seq":50,"tag":"a","Ms":9}`
				case "repeatedMixed":
					msg = `{"seq":"50","tag":"a","ms":"9","seq":50}`
				case "forgedAlternate":
					row["_lvp_alt_ms"] = "9"
					row["p_ms"] = "9"
					msg = `{"seq":50,"tag":"a"}`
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
			size := extremaGuardSize(app)
			query := m.extremaQuery(fmt.Sprintf(`{app="%s"}`, app), "seq", size, 64)
			resp, err := http.PostForm(backend+"/select/logsql/query", url.Values{"query": {query}, "start": {"1798412100"}, "end": {"1798412700"}})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || len(data) == 0 {
				t.Fatalf("%s %s %v %s", app, resp.Status, err, data)
			}
			samples := m.decodeExtrema(data, size, 64, 256)
			if (samples != nil) != (app == "encodings" || app == "internalNames" || app == "valid" || app == "unicode" || app == "similar" || app == "repeatedtag" && group == "app") {
				t.Fatalf("unexpected verification for %s/%s: %s", group, app, data)
			}
			if app == "encodings" {
				checkEncodingWinners(t, m, data, size)
			}
			if app == "internalNames" {
				m.fn = "last"
				last := m.decodeExtrema(data, size, 64, 256)
				if last == nil || len(last.series) != 1 {
					t.Fatalf("unexpected last sample: %s", data)
				}
				for _, series := range last.series {
					if len(series.Samples) != 1 || series.Samples[0].value != 9 || group == "tag" && series.Metric[group] != "a" {
						t.Fatalf("forged projection: %s", data)
					}
				}
			}
		}
	}
}

// A newer singleton moves the 65-row tie behind the newest partition.
// Both Loki profiles were queried at the exact grid and one second later.
func seedMovedTie(t *testing.T, b *bytes.Buffer) {
	t.Helper()
	const app = "shift65"
	const origin = 1798488000
	for _, part := range []struct{ lag, n int }{{180, 30}, {0, 65}, {-240, 1}} {
		for j := part.n - 1; j >= 0; j-- {
			tag := []string{"東京", "Łódź"}[j%2]
			v := j + 1 + part.lag
			msg := fmt.Sprintf(`{"ms":%d,"duration_ms":%d,"seq":"%d","tag":"%s"}`, v, v, 9007199254740993+int64(j), tag)
			if part.lag < 0 {
				msg = `{"ms":71233,"seq":"1","tag":"東京"}`
			}
			row := map[string]string{"app": app, "job": app, "pod": "p", "service_name": app, "key": "fixed", "_msg": msg, "_time": time.Unix(int64(origin-part.lag), 1).UTC().Format(time.RFC3339Nano)}
			if err := json.NewEncoder(b).Encode(row); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func waitExtremaStream(t *testing.T, backend, app string, origin int, want string) {
	t.Helper()
	ready := false
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		reply, e := http.PostForm(backend+"/select/logsql/query", url.Values{"query": {fmt.Sprintf(`{app=%q} | stats count() as n`, app)}, "start": {fmt.Sprint(origin - 300)}, "end": {fmt.Sprint(origin + 300)}})
		if e != nil {
			t.Fatal(e)
		}
		var count struct{ N string }
		e = json.NewDecoder(reply.Body).Decode(&count)
		reply.Body.Close()
		if e == nil && count.N == want {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatalf("test stream %q never became visible", app)
	}
}

func checkEncodingWinners(t *testing.T, m orderMetric, data []byte, size int) {
	t.Helper()
	for fn, want := range map[string]float64{"first": 3, "last": 131} {
		m.fn = fn
		got := m.decodeExtrema(data, size, 64, 256)
		if got == nil || len(got.series) != 1 {
			t.Fatalf("mixed encodings %s by %s: %s", fn, m.group, data)
		}
		for _, s := range got.series {
			if len(s.Samples) != 1 || s.Samples[0].value != want || m.group == "tag" && s.Metric[m.group] != "123" {
				t.Fatalf("mixed encodings %s by %s: %+v", fn, m.group, s)
			}
		}
	}
}

// A shifted window can reuse only a size hint. The actual input and
// output counts still have to agree even if the body loses a whole row.
func checkExtremaRecount(t *testing.T, backend string, end int64) {
	t.Helper()
	now := time.Unix(end+5, 0)
	for _, group := range []string{"app", "tag"} {
		m := orderMetric{from: now, to: now, window: time.Hour, source: "app", value: "over1024", group: group, field: "ms", fn: "first"}
		for _, size := range []int{1053, 1054, 1055} {
			query := m.extremaQuery(`{app="over1024"}`, "seq", size, 64) + extremaTotal
			resp, err := http.PostForm(backend+"/select/logsql/query", url.Values{"query": {query}, "start": {"1798412100"}, "end": {"1798412700"}, "limit": {"65"}})
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || len(b) == 0 {
				t.Fatalf("recount %s %d: %v %s", group, size, err, b)
			}
			got := m.decodeExtremaWindow(b, size, 64, 256, nil, fmt.Sprint(size))
			if (got != nil) != (size == 1054) {
				t.Fatalf("recount %s %d: %s", group, size, b)
			}
			if size == 1054 {
				_, tail, ok := bytes.Cut(b, []byte("\n"))
				if !ok || len(tail) == 0 || m.decodeExtremaWindow(tail, size, 64, 256, nil, fmt.Sprint(size)) != nil {
					t.Fatal("truncated recount", group)
				}
			}
		}
	}
}
