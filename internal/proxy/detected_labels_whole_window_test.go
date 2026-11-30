package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// detected_labels lists the labels of every stream in the requested window, as
// Loki does, even when the window's last minutes (where the values are sampled)
// hold no line of them: a service quiet for the last minutes keeps its labels,
// and a label only an earlier stream carries is listed with its values from the
// whole window. Labels the last minutes hold keep their sampled values.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsListsTheWholeWindowsLabels(t *testing.T) {
	const start, end = int64(1705314600), int64(1705318200) // 1h; the sample is its last 5 minutes
	for _, tc := range []struct {
		name string
		// recent are the labels the last 5 minutes hold (nil: the service is quiet there).
		recent []string
		want   map[string]int
	}{
		{name: "quiet service", recent: nil, want: map[string]int{"app": 1, "env": 1, "pod": 3}},
		{name: "a label only earlier streams carry", recent: []string{"app", "env"}, want: map[string]int{"app": 1, "env": 1, "pod": 3}},
		{name: "every label recent", recent: []string{"app", "env", "pod"}, want: map[string]int{"app": 1, "env": 1, "pod": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var nameReads atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				from, _ := parseLokiTimeToUnixNano(r.Form.Get("start"))
				sampleOnly := from >= (end-300)*int64(time.Second)
				names := []string{"app", "env", "pod"}
				if sampleOnly {
					names = tc.recent
				}
				has := func(name string) bool {
					for _, n := range names {
						if n == name {
							return true
						}
					}
					return false
				}
				switch {
				case strings.HasSuffix(r.URL.Path, "/stream_field_names"):
					if from == start*int64(time.Second) {
						nameReads.Add(1) // a read of the window's oldest part: the whole window's names
					}
					var vals []string
					for _, n := range names {
						vals = append(vals, fmt.Sprintf(`{"value":%q,"hits":3}`, n))
					}
					_, _ = fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(vals, ","))
				case strings.HasSuffix(r.URL.Path, "/field_values"):
					field := r.Form.Get("field")
					if !has(field) {
						_, _ = fmt.Fprint(w, `{"values":[]}`)
						return
					}
					switch {
					case field == "app":
						_, _ = fmt.Fprint(w, `{"values":[{"value":"api","hits":3}]}`)
					case field == "env":
						_, _ = fmt.Fprint(w, `{"values":[{"value":"prod","hits":3}]}`)
					case sampleOnly:
						_, _ = fmt.Fprint(w, `{"values":[{"value":"api-0","hits":3}]}`)
					default:
						_, _ = fmt.Fprint(w, `{"values":[{"value":"api-0","hits":3},{"value":"api-1","hits":2},{"value":"api-2","hits":1}]}`)
					}
				default:
					// The line scan of the level and service_name supplement: no line.
					w.WriteHeader(http.StatusOK)
				}
			}))
			t.Cleanup(srv.Close)
			c := cache.New(time.Minute, 100)
			t.Cleanup(c.Close)
			p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second})
			if err != nil {
				t.Fatalf("new proxy: %v", err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			p.setReleaseForTest("v1.50.0")
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			req := httptest.NewRequest(http.MethodGet, fmt.Sprintf(`/loki/api/v1/detected_labels?query={app="api"}&start=%d&end=%d`, start, end), nil)
			req.Header.Set("X-Scope-OrgID", "0")
			rec := httptest.NewRecorder()
			shippedChain(mux).ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("detected_labels: %d %s", rec.Code, rec.Body)
			}
			var body struct {
				DetectedLabels []struct {
					Label       string `json:"label"`
					Cardinality int    `json:"cardinality"`
				} `json:"detectedLabels"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			got := map[string]int{}
			for _, l := range body.DetectedLabels {
				if l.Label == "app" || l.Label == "env" || l.Label == "pod" {
					got[l.Label] = l.Cardinality
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				keys := make([]string, 0, len(body.DetectedLabels))
				for _, l := range body.DetectedLabels {
					keys = append(keys, l.Label)
				}
				sort.Strings(keys)
				t.Fatalf("labels %v (all %v), want %v", got, keys, tc.want)
			}
			if nameReads.Load() == 0 {
				t.Errorf("no stream_field_names read of the window's oldest part: the names are not the whole window's")
			}
		})
	}
}
