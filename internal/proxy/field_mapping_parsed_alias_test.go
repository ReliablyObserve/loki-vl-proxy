package proxy

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"
)

// parsedAliasRows are a line whose stream lacks the mapped fields and whose
// | json stage extracts keys named like their aliases (the parsed pod and
// namespace VictoriaLogs' unpack_json writes beside the line), and a line
// whose stream stores k8s.pod.name.
const parsedAliasRows = `{"_time":"2026-01-01T00:00:02Z","_stream":"{service.name=\"svc\"}","_stream_id":"2","_msg":"{\"level\":\"warn\",\"pod\":\"json-b\",\"namespace\":\"jns\"}","service.name":"svc","pod":"json-b","namespace":"jns","level":"warn"}` + "\n" +
	`{"_time":"2026-01-01T00:00:01Z","_stream":"{k8s.pod.name=\"pod-a\",service.name=\"svc\"}","_stream_id":"1","_msg":"{\"msg\":\"m\"}","k8s.pod.name":"pod-a","service.name":"svc","msg":"m"}` + "\n"

func parsedAliasVL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/query" {
			_, _ = w.Write([]byte(parsedAliasRows))
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// parsedAliasEntry is one log line of an answer: its stream labels, and its
// parsed labels and structured metadata when the answer is categorized.
type parsedAliasEntry struct {
	stream, parsed, metadata map[string]string
}

func parsedAliasAnswer(t *testing.T, p *Proxy, query string, categorized bool) []parsedAliasEntry {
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
	var entries []parsedAliasEntry
	for _, r := range out.Data.Result {
		for _, v := range r.Values {
			e := parsedAliasEntry{stream: r.Stream}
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

// A key a | json stage extracts under an alias's name, on a stream that lacks
// the alias's field, stays a parsed label of that name alone in the log answer
// in every mode, with and without categorize-labels, streamed or not, and on
// tail: Loki gives a parsed label one name. The both mode gives the other
// names of a mapped field to a stream that stores it, as before.
//
// conformance: field-mapping-label-names, semantics/field-mapping-label-modes, semantics/field-mapping-both-parsed-key-one-name
func TestFieldMappingLabelMode_ParsedAliasKeyInLogAnswer(t *testing.T) {
	backend := parsedAliasVL(t)
	never := []string{"k8s_pod_name", "k8s_namespace_name"}
	for _, mode := range []FieldMappingLabelMode{FieldMappingLabelModeUnset, FieldMappingLabelModeOriginal, FieldMappingLabelModeAlias, FieldMappingLabelModeBoth} {
		// The buffered, streamed and windowed log routes.
		for _, route := range []string{"buffered", "streamed", "windowed"} {
			streamed := route == "streamed"
			for _, categorized := range []bool{false, true} {
				p := newMappingProxy(t, backend, nil, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
					FieldMappingLabelMode: mode, FieldMappings: collisionMappings(), EmitStructuredMetadata: true, StreamResponse: streamed,
					QueryRangeWindowingEnabled: route == "windowed", QueryRangeSplitInterval: time.Hour})
				entries := parsedAliasAnswer(t, p, `{service_name="svc"} | json`, categorized)
				// The windowed route reads each window: the mock answers both rows to each.
				if len(entries) < 2 || route != "windowed" && len(entries) != 2 {
					t.Fatalf("%s %s categorized=%v: %d entries", mode, route, categorized, len(entries))
				}
				for _, e := range entries {
					all := maps.Clone(e.stream)
					maps.Copy(all, e.parsed)
					maps.Copy(all, e.metadata)
					if all["service_name"] != "svc" {
						t.Fatalf("%s: labels %v", mode, all)
					}
					parsedLine := all["namespace"] == "jns"
					if parsedLine {
						if all["pod"] != "json-b" {
							t.Errorf("%s streamed=%v categorized=%v: labels %v, want pod=json-b namespace=jns", mode, streamed, categorized, all)
						}
						if categorized && (e.parsed["pod"] != "json-b" || e.parsed["namespace"] != "jns") {
							t.Errorf("%s streamed=%v: parsed %v, want pod and namespace", mode, streamed, e.parsed)
						}
						for _, name := range never {
							if _, ok := all[name]; ok {
								t.Errorf("%s streamed=%v categorized=%v: parsed key gained %s: %v", mode, streamed, categorized, name, all)
							}
						}
						continue
					}
					// The stored stream field keeps its names.
					want := []string{"pod"}
					switch mode {
					case FieldMappingLabelModeUnset, FieldMappingLabelModeAlias:
					case FieldMappingLabelModeOriginal:
						want = []string{"k8s_pod_name"}
					case FieldMappingLabelModeBoth:
						want = []string{"pod", "k8s_pod_name"}
					}
					var got []string
					for _, name := range []string{"pod", "k8s_pod_name"} {
						if v, ok := e.stream[name]; ok {
							if v != "pod-a" {
								t.Errorf("%s: %s=%q, want pod-a", mode, name, v)
							}
							got = append(got, name)
						}
					}
					if !slices.Equal(got, want) {
						t.Errorf("%s streamed=%v categorized=%v: stored stream names %v, want %v (%v)", mode, streamed, categorized, got, want, e.stream)
					}
				}
			}
		}
	}
	// Tail: the same lines through the tail conversion.
	p := newMappingProxy(t, backend, nil, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		FieldMappingLabelMode: FieldMappingLabelModeBoth, FieldMappings: collisionMappings(), EmitStructuredMetadata: true})
	entries, err := p.tailEntries(t.Context(), p.newTailPipeline(`{service_name="svc"} | json`, false), []byte(parsedAliasRows))
	if err != nil || len(entries) != 2 {
		t.Fatalf("tail: %v %d", err, len(entries))
	}
	for _, e := range entries {
		if e.stream["namespace"] == "jns" {
			for _, name := range never {
				if _, ok := e.stream[name]; ok {
					t.Errorf("tail: parsed key gained %s: %v", name, e.stream)
				}
			}
		} else if e.stream["k8s_pod_name"] != "pod-a" || e.stream["pod"] != "pod-a" {
			t.Errorf("tail: stored stream labels %v, want pod and k8s_pod_name", e.stream)
		}
	}
}

// A keep stage of a log query in the both mode sees every name of a stored
// mapped field, as in a Loki that stores both names: a keep of one name keeps
// that name only. (A drop of one name still drops every name of the field:
// see semantics/field-mapping-both-parsed-key-one-name.)
//
// conformance: field-mapping-label-names, semantics/field-mapping-label-modes, semantics/field-mapping-both-parsed-key-one-name
func TestFieldMappingLabelMode_BothNamesBeforeStages(t *testing.T) {
	backend := parsedAliasVL(t)
	p := newMappingProxy(t, backend, nil, Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		FieldMappingLabelMode: FieldMappingLabelModeBoth, FieldMappings: collisionMappings(), EmitStructuredMetadata: true})
	for _, tc := range []struct {
		query string
		want  []string // the stored line's stream label names, without service_name
	}{
		{`{service_name="svc"} | json | keep pod, service_name`, []string{"pod"}},
		{`{service_name="svc"} | json | keep k8s_pod_name, service_name`, []string{"k8s_pod_name"}},
	} {
		for _, e := range parsedAliasAnswer(t, p, tc.query, false) {
			if e.stream["namespace"] == "jns" {
				for _, name := range []string{"k8s_pod_name", "k8s_namespace_name"} {
					if _, ok := e.stream[name]; ok {
						t.Errorf("%s: parsed line gained %s: %v", tc.query, name, e.stream)
					}
				}
				continue
			}
			var got []string
			for _, name := range []string{"k8s_pod_name", "pod"} {
				if _, ok := e.stream[name]; ok {
					got = append(got, name)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("%s: stored line names %v, want %v (%v)", tc.query, got, tc.want, e.stream)
			}
		}
	}
}
