package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

type lokiRecordedRow struct {
	Endpoint string   `json:"endpoint"`
	Status   int      `json:"status"`
	Names    []string `json:"names"`
}

type lokiRecordedAnswers struct {
	Loki  string            `json:"loki"`
	Names []string          `json:"names"`
	Rows  []lokiRecordedRow `json:"rows"`
}

// The proxy answers the stream label names a live Loki 3.7.10 answered for one pushed stream of six labels (`a__b`,
// `a_`, `__x`, `_x`, `a_b`, `Ab__C`): log streams, a range metric and its groupings, series, the label list, the values
// of each label, detected labels and volume, under the three client profiles and with the query plan lowering on and
// off. The recorded answers (testdata/loki_stream_label_names_answers.json) are Loki's, taken once; the proxy runs
// over a VictoriaLogs stand-in that holds the same stream. The stand-in does not vary by VictoriaLogs version: the
// live compat test (test/e2e-compat TestCompat_StreamLabelNamesLikeLoki) runs the same requests against the version
// matrix of the stack.
//
// conformance: semantics/stream-label-names-renamed
func TestStreamLabelNamesMatchRecordedLokiAnswers(t *testing.T) {
	raw, err := os.ReadFile("testdata/loki_stream_label_names_answers.json")
	if err != nil {
		t.Fatal(err)
	}
	var rec lokiRecordedAnswers
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Loki != "3.7.10" || len(rec.Rows) == 0 {
		t.Fatalf("recording is not Loki 3.7.10 answers: %q, %d rows", rec.Loki, len(rec.Rows))
	}
	about := map[string]bool{}
	for _, n := range rec.Names {
		about[n] = true
	}
	namesIn := func(keys []string) []string {
		var out []string
		for _, k := range keys {
			if about[k] {
				out = append(out, k)
			}
		}
		sort.Strings(out)
		return out
	}
	profiles := map[string]http.Header{
		"explore":            {},
		"explore-categorize": {"X-Loki-Response-Encoding-Flags": {"categorize-labels"}},
		"drilldown":          {"X-Query-Tags": {"Source=grafana-lokiexplore-app"}, "User-Agent": {"Grafana/12 grafana-lokiexplore-app"}},
	}
	w := costWorkloadOf("replay", rec.Names)
	backend := streamNamesBackendFor(t, w.stream, w.names, nil)
	defer backend.Close()
	// The stand-in's rows and samples sit around this instant (the same window the other stream name tests use).
	window := url.Values{"start": {"1790935000000000000"}, "end": {"1790935400000000000"}}
	sel := `{app="shop"}`

	// request shapes by recorded endpoint: path, parameters and the names the answer carries.
	type shape struct {
		path   string
		params url.Values
		names  func(body []byte) []string
	}
	keysOf := func(m map[string]any) []string {
		var ks []string
		for k := range m {
			ks = append(ks, k)
		}
		return ks
	}
	firstOf := func(body []byte, field string) []string {
		var d struct {
			Data struct {
				Result []map[string]any `json:"result"`
			} `json:"data"`
		}
		if json.Unmarshal(body, &d) != nil || len(d.Data.Result) == 0 {
			return nil
		}
		m, _ := d.Data.Result[0][field].(map[string]any)
		return namesIn(keysOf(m))
	}
	strs := func(body []byte, f func(map[string]any) []string) []string {
		var d map[string]any
		if json.Unmarshal(body, &d) != nil {
			return nil
		}
		return f(d)
	}
	shapeOf := func(endpoint string) (shape, bool) {
		switch {
		case endpoint == "query_range logs":
			return shape{"/loki/api/v1/query_range", url.Values{"query": {sel}, "limit": {"5"}}, func(b []byte) []string { return firstOf(b, "stream") }}, true
		case endpoint == "query_range count_over_time":
			return shape{"/loki/api/v1/query_range", url.Values{"query": {"count_over_time(" + sel + "[1m])"}, "step": {"30"}}, func(b []byte) []string { return firstOf(b, "metric") }}, true
		case strings.HasPrefix(endpoint, "query_range sum by ("):
			by := strings.TrimSuffix(strings.TrimPrefix(endpoint, "query_range sum by ("), ")")
			return shape{"/loki/api/v1/query_range", url.Values{"query": {"sum by (" + by + ") (count_over_time(" + sel + "[1m]))"}, "step": {"30"}}, func(b []byte) []string { return firstOf(b, "metric") }}, true
		case endpoint == "series":
			return shape{"/loki/api/v1/series", url.Values{"match[]": {sel}}, func(b []byte) []string {
				return strs(b, func(d map[string]any) []string {
					data, _ := d["data"].([]any)
					if len(data) == 0 {
						return nil
					}
					m, _ := data[0].(map[string]any)
					return namesIn(keysOf(m))
				})
			}}, true
		case endpoint == "labels":
			return shape{"/loki/api/v1/labels", url.Values{"query": {sel}}, func(b []byte) []string {
				return strs(b, func(d map[string]any) []string {
					data, _ := d["data"].([]any)
					var ks []string
					for _, v := range data {
						ks = append(ks, fmt.Sprint(v))
					}
					return namesIn(ks)
				})
			}}, true
		case strings.HasPrefix(endpoint, "label values "):
			name := strings.TrimPrefix(endpoint, "label values ")
			return shape{"/loki/api/v1/label/" + url.PathEscape(name) + "/values", url.Values{"query": {sel}}, func(b []byte) []string {
				// the stand-in lists one value for every field; what the recording holds is that the label exists
				// under this name, so the answer is non-empty exactly when Loki's is.
				return strs(b, func(d map[string]any) []string {
					if data, _ := d["data"].([]any); len(data) > 0 {
						return []string{"has-values"}
					}
					return nil
				})
			}}, true
		case endpoint == "detected_labels":
			return shape{"/loki/api/v1/detected_labels", url.Values{"query": {sel}}, func(b []byte) []string {
				return strs(b, func(d map[string]any) []string {
					list, _ := d["detectedLabels"].([]any)
					var ks []string
					for _, v := range list {
						if m, ok := v.(map[string]any); ok {
							ks = append(ks, fmt.Sprint(m["label"]))
						}
					}
					return namesIn(ks)
				})
			}}, true
		case strings.HasPrefix(endpoint, "index/volume"):
			return shape{"/loki/api/v1/index/volume", url.Values{"query": {`{app="shop", a__b="v0", a_="v1", __x="v2"}`}}, func(b []byte) []string { return firstOf(b, "metric") }}, true
		}
		return shape{}, false
	}
	for _, lowering := range []bool{true, false} {
		for prof, hdr := range profiles {
			t.Run(fmt.Sprintf("%s/lowering=%v", prof, lowering), func(t *testing.T) {
				p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", DisableQueryPlanLowering: !lowering,
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
				if err != nil {
					t.Fatal(err)
				}
				mux := http.NewServeMux()
				p.RegisterRoutes(mux)
				// The label list a Grafana session reads first teaches the scope its stream fields.
				first := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?"+window.Encode(), nil)
				first.Header.Set("X-Scope-OrgID", "0")
				mux.ServeHTTP(httptest.NewRecorder(), first)
				for _, row := range rec.Rows {
					s, ok := shapeOf(row.Endpoint)
					if !ok {
						t.Fatalf("recorded endpoint %q has no request shape", row.Endpoint)
					}
					q := url.Values{}
					for k, v := range window {
						q[k] = v
					}
					for k, v := range s.params {
						q[k] = v
					}
					req := httptest.NewRequest(http.MethodGet, s.path+"?"+q.Encode(), nil)
					req.Header.Set("X-Scope-OrgID", "0")
					for k, v := range hdr {
						req.Header[k] = v
					}
					rr := httptest.NewRecorder()
					mux.ServeHTTP(rr, req)
					if rr.Code != row.Status {
						t.Errorf("%s: status %d, Loki recorded %d (%s)", row.Endpoint, rr.Code, row.Status, rr.Body.String())
						continue
					}
					got := s.names(rr.Body.Bytes())
					want := row.Names
					if strings.HasPrefix(row.Endpoint, "label values ") {
						if len(want) > 0 {
							want = []string{"has-values"}
						}
					}
					if strings.Join(got, ",") != strings.Join(want, ",") {
						t.Errorf("%s: names %v, Loki recorded %v", row.Endpoint, got, want)
					}
				}
			})
		}
	}
}
