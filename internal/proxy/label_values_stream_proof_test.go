package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// proofFakeVL answers the stream proof's calls: field_values from
// candidates, a probe from streams (the stream label values that hold rows)
// and stream_field_values from streams too.
type proofFakeVL struct {
	mu         sync.Mutex
	candidates []string
	streams    map[string]bool
	failPath   string
	calls      map[string]int
}

func (f *proofFakeVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[r.URL.Path]++
	if r.URL.Path == f.failPath {
		http.Error(w, "boom", http.StatusInternalServerError)
		return
	}
	query := r.Form.Get("query")
	switch r.URL.Path {
	case "/select/logsql/field_values":
		writeProofValues(w, f.candidates)
	case "/select/logsql/stream_field_values", "/select/logsql/field_names":
		var vs []string
		for v := range f.streams {
			vs = append(vs, v)
		}
		if r.URL.Path == "/select/logsql/field_names" {
			vs = []string{"env"}
		}
		writeProofValues(w, vs)
	case "/select/logsql/query":
		if strings.Contains(query, "count()") {
			_, _ = w.Write([]byte(`{"rows":"1"}` + "\n"))
			return
		}
		filter := query[strings.Index(query, "{")+1 : strings.Index(query, "}")]
		match := false
		if strings.HasPrefix(filter, `"env"!=""`) { // the completeness probe
			excluded := map[string]bool{}
			for _, part := range strings.Split(filter, ",")[1:] {
				v, _ := strconv.Unquote(strings.TrimPrefix(strings.TrimSpace(part), `"env"!=`))
				excluded[v] = true
			}
			for v := range f.streams {
				match = match || !excluded[v]
			}
		} else {
			v, _ := strconv.Unquote(strings.TrimPrefix(filter, `"env"=`))
			match = f.streams[v]
		}
		if match {
			_, _ = w.Write([]byte(`{"_time":"2026-11-29T00:00:00Z"}` + "\n"))
		}
	default:
		writeProofValues(w, nil)
	}
}

func writeProofValues(w http.ResponseWriter, values []string) {
	type item struct {
		Value string `json:"value"`
		Hits  int64  `json:"hits"`
	}
	out := struct {
		Values []item `json:"values"`
	}{Values: []item{}}
	for _, v := range values {
		out.Values = append(out.Values, item{v, 1})
	}
	_ = json.NewEncoder(w).Encode(out)
}

func (f *proofFakeVL) count(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[path]
}

func proofParams(query string) url.Values {
	end := time.Now().Add(-time.Hour).Truncate(time.Minute)
	return url.Values{"query": {query}, "start": {strconv.FormatInt(end.Add(-6*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_KeepsOnlyStreamValues(t *testing.T) {
	f := &proofFakeVL{candidates: []string{"", "prod", "dev", "metadata-only"}, streams: map[string]bool{"prod": true, "dev": true}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	p := newInventoryTestProxyAt(t, srv.URL, 4)
	values, ok := p.streamLabelValuesByProof(context.Background(), "env", proofParams("*"))
	if !ok || strings.Join(values, ",") != "dev,prod" {
		t.Fatalf("proof: %v %v, want dev,prod", values, ok)
	}
	// One candidate listing, a probe per candidate and the completeness probe; no stream listing.
	if f.count("/select/logsql/field_values") != 1 || f.count("/select/logsql/query") != 4 || f.count("/select/logsql/stream_field_values") != 0 {
		t.Fatalf("calls %v", f.calls)
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_FallsBack(t *testing.T) {
	wide := make([]string, streamLabelProofMaxValues+1)
	for i := range wide {
		wide[i] = "v" + strconv.Itoa(i)
	}
	cases := []struct {
		name       string
		candidates []string
		failPath   string
	}{
		{"a stream value the column hides", []string{"metadata-row"}, ""},
		{"too many candidates", wide, ""},
		{"candidate listing fails", []string{"prod"}, "/select/logsql/field_values"},
		{"probe fails", []string{"prod"}, "/select/logsql/query"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &proofFakeVL{candidates: c.candidates, streams: map[string]bool{"prod": true}, failPath: c.failPath}
			srv := httptest.NewServer(f)
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			if values, ok := p.streamLabelValuesByProof(context.Background(), "env", proofParams("*")); ok {
				t.Fatalf("proof answered %v", values)
			}
			// The label values path lists the stream values instead.
			got, err := p.fetchPreferredLabelValues(context.Background(), "env", proofParams("*"))
			if err != nil || strings.Join(got, ",") != "prod" {
				t.Fatalf("values %v %v", got, err)
			}
			if c.name == "too many candidates" && f.count("/select/logsql/field_values") != 1 {
				t.Fatalf("a wide name is remembered: %d candidate listings", f.count("/select/logsql/field_values"))
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_Applies(t *testing.T) {
	f := &proofFakeVL{streams: map[string]bool{"prod": true}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	p := newInventoryTestProxyAt(t, srv.URL, 4)
	ctx := context.Background()
	with := func(k, v string) url.Values {
		ps := proofParams(`{app="api"}`)
		ps.Set(k, v)
		return ps
	}
	if !p.streamLabelProofApplies(ctx, "env", proofParams(`{app="api"} level:error`)) {
		t.Fatal("a filter-only query is proved")
	}
	for name, ps := range map[string]url.Values{
		"limit": with("limit", "5"), "search": with("q", "pr"), "pipe": proofParams(`* | unpack_json`),
		"word filter": proofParams(`{app="api"} error`), "time filter": proofParams(`_time:5m`),
		"short window": func() url.Values {
			ps := proofParams("*")
			end, _ := strconv.ParseInt(ps.Get("end"), 10, 64)
			ps.Set("start", strconv.FormatInt(end-int64(time.Hour), 10))
			return ps
		}(),
	} {
		if p.streamLabelProofApplies(ctx, "env", ps) {
			t.Fatalf("%s: proof applied", name)
		}
	}
	if p.streamLabelProofApplies(withInventoryWarm(ctx), "env", proofParams("*")) {
		t.Fatal("a warm fill keeps its buckets")
	}
	// Once the listing's buckets are in memory, they answer.
	if _, err := p.fetchVLFieldValues(ctx, "/select/logsql/stream_field_values", withField(proofParams("*"), "env")); err != nil {
		t.Fatal(err)
	}
	if p.streamLabelProofApplies(ctx, "env", proofParams("*")) {
		t.Fatal("a cached window is answered from its buckets")
	}
	if off := newInventoryTestProxyAt(t, srv.URL, -1); off.streamLabelProofApplies(ctx, "env", proofParams("*")) {
		t.Fatal("inventory off: one stream listing")
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestLabelValuesUnscopedResolutionParams(t *testing.T) {
	p := newInventoryTestProxyAt(t, "http://127.0.0.1:1", 4)
	ctx := context.Background()
	if _, ok := p.unscopedResolutionParams(ctx, proofParams("*")); ok {
		t.Fatal("an unscoped listing resolves with its own names")
	}
	got, ok := p.unscopedResolutionParams(ctx, proofParams(`{app="api"}`))
	if !ok || got.Get("query") != "*" || got.Get("start") == "" {
		t.Fatalf("unscoped params %v %v", got, ok)
	}
	if _, ok := p.unscopedResolutionParams(withInventoryWarm(ctx), proofParams(`{app="api"}`)); ok {
		t.Fatal("a warm fill keeps its own names")
	}
}
