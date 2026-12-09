package proxy

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// bothKeepDropRows are a line whose stream stores k8s.pod.name and a line that stores it outside its stream
// (structured metadata in a Loki answer).
const bothKeepDropRows = `{"_time":"2026-01-01T00:00:02Z","_stream":"{k8s.pod.name=\"pod-a\",service.name=\"svc\"}","_stream_id":"1","_msg":"in-stream","k8s.pod.name":"pod-a","service.name":"svc"}` + "\n" +
	`{"_time":"2026-01-01T00:00:01Z","_stream":"{service.name=\"svc\"}","_stream_id":"2","_msg":"outside","service.name":"svc","k8s.pod.name":"pod-m"}` + "\n"

// bothKeepDropNames are the names of k8s.pod.name an entry carries in any category, in the order pod, k8s_pod_name.
func bothKeepDropNames(labels ...map[string]string) []string {
	all := map[string]string{}
	for _, l := range labels {
		maps.Copy(all, l)
	}
	var out []string
	for _, name := range []string{"pod", "k8s_pod_name"} {
		if _, ok := all[name]; ok {
			out = append(out, name)
		}
	}
	return out
}

// In the both mode a keep or a drop that names one name of a mapped field acts on that name only, as in a Loki that
// stores both names: the field keeps its other names, stored in the stream or outside it. Every log route and tail
// hold it; the alias mode, whose field has one name, is unchanged.
//
// conformance: field-mapping-label-names, semantics/field-mapping-both-keep-drop-one-name
func TestFieldMappingLabelMode_BothKeepDropOneName(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" {
			_, _ = w.Write([]byte(bothKeepDropRows))
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	t.Cleanup(backend.Close)
	cases := []struct {
		stage                string
		stored, outsideStore []string // the names of the line whose stream stores the field, and of the other line
	}{
		{"", []string{"pod", "k8s_pod_name"}, []string{"pod", "k8s_pod_name"}},
		{"drop pod", []string{"k8s_pod_name"}, []string{"k8s_pod_name"}},
		{"drop k8s_pod_name", []string{"pod"}, []string{"pod"}},
		{"drop pod, k8s_pod_name", nil, nil},
		{"drop pod | keep k8s_pod_name", []string{"k8s_pod_name"}, []string{"k8s_pod_name"}},
		{`drop pod="pod-a"`, []string{"k8s_pod_name"}, []string{"pod", "k8s_pod_name"}},
		{"keep pod", []string{"pod"}, []string{"pod"}},
		{"keep k8s_pod_name", []string{"k8s_pod_name"}, []string{"k8s_pod_name"}},
		{"keep pod, k8s_pod_name", []string{"pod", "k8s_pod_name"}, []string{"pod", "k8s_pod_name"}},
	}
	for _, tc := range cases {
		query := `{service_name="svc"}`
		if tc.stage != "" {
			query += " | " + tc.stage
		}
		check := func(where string, stream bool, got []string) {
			t.Helper()
			want := tc.outsideStore
			if stream {
				want = tc.stored
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s %s: names %v, want %v", where, query, got, want)
			}
		}
		for _, route := range []string{"buffered", "streamed", "windowed"} {
			for _, categorized := range []bool{false, true} {
				p := newMappingProxy(t, backend.URL, nil, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
					FieldMappingLabelMode: FieldMappingLabelModeBoth, FieldMappings: collisionMappings(), EmitStructuredMetadata: true,
					StreamResponse: route == "streamed", QueryRangeWindowingEnabled: route == "windowed", QueryRangeSplitInterval: time.Hour})
				entries := bothKeepDropAnswer(t, p, query, categorized)
				if len(entries) < 2 {
					t.Fatalf("%s %s: %d entries", route, query, len(entries))
				}
				for _, e := range entries {
					where := route
					if categorized {
						where += " categorized"
					}
					check(where, e.line == "in-stream", bothKeepDropNames(e.stream, e.metadata, e.parsed))
				}
			}
		}
		p := newMappingProxy(t, backend.URL, nil, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
			FieldMappingLabelMode: FieldMappingLabelModeBoth, FieldMappings: collisionMappings(), EmitStructuredMetadata: true})
		entries, err := p.tailEntries(t.Context(), p.newTailPipeline(query, false), []byte(bothKeepDropRows))
		if err != nil || len(entries) != 2 {
			t.Fatalf("tail %s: %v %d", query, err, len(entries))
		}
		for _, e := range entries {
			inStream := strings.Contains(fmt.Sprint(e.value), "in-stream")
			if tc.stage == "" && !inStream {
				// A tail of a selector alone sends the stream labels only (no stage, no other class here).
				continue
			}
			check("tail", inStream, bothKeepDropNames(e.stream))
		}
	}
}

// bothKeepDropEntry is one log line of an answer: its line and its labels by category.
type bothKeepDropEntry struct {
	line                     string
	stream, parsed, metadata map[string]string
}

func bothKeepDropAnswer(t *testing.T, p *Proxy, query string, categorized bool) []bothKeepDropEntry {
	t.Helper()
	params := url.Values{"query": {query}, "start": {"1767222000000000000"}, "end": {"1767225601000000000"}, "limit": {"10"}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	if categorized {
		req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	}
	mux := http.NewServeMux()
	p.RegisterProxyRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	var out struct {
		Data struct {
			Result []struct {
				Stream map[string]string   `json:"stream"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: %v %s", query, err, rec.Body.String())
	}
	var entries []bothKeepDropEntry
	for _, r := range out.Data.Result {
		for _, v := range r.Values {
			e := bothKeepDropEntry{stream: r.Stream}
			_ = json.Unmarshal(v[1], &e.line)
			if len(v) > 2 {
				var meta struct {
					Parsed   map[string]string `json:"parsed"`
					Metadata map[string]string `json:"structuredMetadata"`
				}
				_ = json.Unmarshal(v[2], &meta)
				e.parsed, e.metadata = meta.Parsed, meta.Metadata
			}
			entries = append(entries, e)
		}
	}
	return entries
}

// BenchmarkFieldMappingKeepDropLogAnswer is a log answer of a keep or drop of one mapped name per mode.
func BenchmarkFieldMappingKeepDropLogAnswer(b *testing.B) {
	rows := strings.Repeat(bothKeepDropRows, 100)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" {
			_, _ = w.Write([]byte(rows))
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	b.Cleanup(backend.Close)
	for _, mode := range []FieldMappingLabelMode{FieldMappingLabelModeUnset, FieldMappingLabelModeAlias, FieldMappingLabelModeBoth} {
		for _, stage := range []string{"drop pod", "keep pod"} {
			name := string(mode)
			if name == "" {
				name = "unset"
			}
			b.Run(name+"/"+stage, func(b *testing.B) {
				p := newMappingProxy(b, backend.URL, nil, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
					FieldMappingLabelMode: mode, FieldMappings: collisionMappings(), EmitStructuredMetadata: true})
				mux := http.NewServeMux()
				p.RegisterProxyRoutes(mux)
				params := url.Values{"query": {`{service_name="svc"} | ` + stage}, "start": {"1767222000000000000"}, "end": {"1767225601000000000"}, "limit": {"1000"}}
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					// A new line filter per request keeps the answer out of the cache.
					params.Set("query", `{service_name="svc"} | `+stage+` != "zz`+strconv.Itoa(i)+`"`)
					req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						b.Fatalf("%d %s", rec.Code, rec.Body.String())
					}
				}
			})
		}
	}
}
