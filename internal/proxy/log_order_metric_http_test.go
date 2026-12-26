package proxy

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Recorded via Loki 3.7.10 HTTP after one push and flush. One stream,
// five messages at the same nanosecond. Replay the VL rows backwards to
// distinguish writer order from display order. Keep the unaligned end:
// the HTTP range grid includes a step past the requested end.
//
// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricHTTP(t *testing.T) {
	raw, err := os.ReadFile("testdata/log_order_metric_http.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Path   string
		Status int
		Result []any
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases) != 20 {
		t.Fatalf("recordings: %d %v", len(cases), err)
	}
	archive, rows := orderMetricHTTPInputs(t)
	path := filepath.Join(t.TempDir(), "archive.jsonl")
	if err = os.WriteFile(path, archive, 0600); err != nil {
		t.Fatal(err)
	}
	for _, off := range []bool{false, true} {
		t.Run(fmt.Sprintf("lowering=%v", !off), func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reads.Add(1)
				if r.URL.Path != "/select/logsql/query" || r.FormValue("limit") != "6" {
					t.Errorf("unexpected read %s limit=%s", r.URL.Path, r.FormValue("limit"))
				}
				_, _ = w.Write([]byte(rows))
			}))
			t.Cleanup(server.Close)
			p := newGuardTestProxy(t, Config{
				CompatCache: cache.New(time.Minute, 128),
				BackendURL:  server.URL, StreamFields: []string{"app"}, EmitStructuredMetadata: true,
				DisableQueryPlanLowering: off, AlignQueriesWithStep: true,
				LogOrderHistory: true, LogOrderHistoryMaxPages: 6,
				LogOrderArchive: path, LogOrderArchiveSHA256: fmt.Sprintf("%x", sha256.Sum256(archive)),
			})
			p.backendHeavyQueryMinRange = 24 * time.Hour
			mux := http.NewServeMux()
			p.RegisterProxyRoutes(mux)
			for repeat := 0; repeat < 2; repeat++ {
				for i, tc := range cases {
					req := httptest.NewRequest(http.MethodGet, tc.Path, nil)
					req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
					req.Header.Set("X-Scope-OrgID", "1")
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					var got struct{ Data struct{ Result []any } }
					if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != tc.Status || !reflect.DeepEqual(got.Data.Result, tc.Result) {
						t.Fatalf("repeat %d %s: got %d %s, want %d %v", repeat, tc.Path, rec.Code, rec.Body.String(), tc.Status, tc.Result)
					}
					wantReads := len(cases)
					if repeat == 0 {
						wantReads = i + 1
					}
					if int(reads.Load()) != wantReads {
						t.Fatalf("repeat %d %s: %d reads, want %d", repeat, tc.Path, reads.Load(), wantReads)
					}
				}
			}
		})
	}
}

func orderMetricHTTPInputs(t *testing.T) ([]byte, string) {
	t.Helper()
	var entries []map[string]any
	var reverse []string
	for i, v := range []int{41, 64, 87, 13, 36} {
		msg := fmt.Sprintf(`{"ms":%d,"bucket":%d}`, v, i%3)
		entries = append(entries, map[string]any{"line": msg, "metadata": map[string]string{"key": "fixed", "detected_level": "unknown"}})
		reverse = append(reverse, fmt.Sprintf(`{"_time":"%s","_stream":"{app=\"tie1\"}","_stream_id":"stream-1","_msg":%q,"key":"fixed"}`, time.Unix(1798294867, 1).UTC().Format(time.RFC3339Nano), msg))
	}
	slices.Reverse(reverse)
	archive, err := json.Marshal(map[string]any{"tenant": "1", "timestamp": "1798294867000000001", "stream": map[string]string{"app": "tie1", "service_name": "tie1"}, "entries": entries})
	if err != nil {
		t.Fatal(err)
	}
	return append(archive, '\n'), strings.Join(reverse, "\n") + "\n"
}
