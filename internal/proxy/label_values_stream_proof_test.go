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
	"sync/atomic"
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
	if _, ok := p.streamLabelProofApplies(ctx, "env", proofParams(`{app="api"} level:error`)); !ok {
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
		if _, ok := p.streamLabelProofApplies(ctx, "env", ps); ok {
			t.Fatalf("%s: proof applied", name)
		}
	}
	if _, ok := p.streamLabelProofApplies(withInventoryWarm(ctx), "env", proofParams("*")); ok {
		t.Fatal("a warm fill keeps its buckets")
	}
	// Once the listing's buckets are in memory, they answer.
	if _, err := p.fetchVLFieldValues(ctx, "/select/logsql/stream_field_values", withField(proofParams("*"), "env")); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.streamLabelProofApplies(ctx, "env", proofParams("*")); ok {
		t.Fatal("a cached window is answered from its buckets")
	}
	off := newInventoryTestProxyAt(t, srv.URL, -1)
	if _, ok := off.streamLabelProofApplies(ctx, "env", proofParams("*")); ok {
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

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_RejectsIncompleteEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		code      int
		body      string
		exclusion bool
	}{
		{"partial exclusion", http.StatusPartialContent, "", true},
		{"partial empty", http.StatusPartialContent, "", false},
		{"partial row", http.StatusPartialContent, `{"_time":"2026-11-29T00:00:00Z"}`, false},
		{"truncated", http.StatusOK, `{"_time":`, false},
		{"missing timestamp", http.StatusOK, `{}`, false},
		{"non-timestamp", http.StatusOK, `{"_time":"oops"}`, false},
		{"multiple rows", http.StatusOK, "{\"_time\":\"2026-11-29T00:00:00Z\"}\n{}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &proofFakeVL{candidates: []string{"prod"}, streams: map[string]bool{"prod": true}}
			want := "prod"
			if tc.exclusion {
				f.streams["stage"] = true
				want = "prod,stage"
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/select/logsql/query" {
					_ = r.ParseForm()
					if strings.Contains(r.Form.Get("query"), `"env"!=""`) == tc.exclusion {
						w.WriteHeader(tc.code)
						_, _ = w.Write([]byte(tc.body))
						return
					}
				}
				f.ServeHTTP(w, r)
			}))
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			params := proofParams("*")
			values, err := p.readLabelValueFields(context.Background(), []string{"env"}, params)
			if err != nil || strings.Join(values, ",") != want || f.count("/select/logsql/stream_field_values") == 0 {
				t.Fatalf("unverified probe must fall back to the full stream listing, got %v, %v, calls %v", values, err, f.calls)
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestMetadataListingRejectsPartialResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		writeProofValues(w, []string{"partial"})
	}))
	defer srv.Close()
	p := newInventoryTestProxyAt(t, srv.URL, 4)
	for _, path := range []string{"field_names", "field_values", "stream_field_names", "stream_field_values"} {
		got, err := p.fetchVLListingOnce(context.Background(), "/select/logsql/"+path, proofParams("*"))
		if err == nil || len(got) != 0 {
			t.Errorf("%s accepted partial listing %v, err %v", path, got, err)
		}
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_PartialProbeCannotCacheAbsence(t *testing.T) {
	f := &proofFakeVL{candidates: []string{"prod"}, streams: map[string]bool{"prod": true}}
	var injected atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.URL.Path == "/select/logsql/query" && strings.Contains(r.Form.Get("query"), `"env"=`) {
			injected.Add(1)
			w.WriteHeader(http.StatusPartialContent)
			return
		}
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	_, mux := newBehaviorProxy(t, srv.URL, time.Hour)
	q := proofParams("*")
	q.Set("query", `{app="test"}`)
	path := "/loki/api/v1/label/env/values?" + q.Encode()
	var reads int
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		var response struct {
			Status string
			Data   []string
		}
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &response) != nil || response.Status != "success" || strings.Join(response.Data, ",") != "prod" {
			t.Fatalf("request %d returned %d %s", i, rec.Code, rec.Body.String())
		}
		n := f.count("/select/logsql/stream_field_values")
		if injected.Load() != 1 || n == 0 || i == 1 && n != reads {
			t.Fatalf("request %d: partial probes %d, full reads %d (previous %d)", i, injected.Load(), n, reads)
		}
		reads = n
	}
}

// conformance: semantics/label-browser-cold-first-listing, loki_api_v1_label_name_values
func TestStreamLabelProof_ExactCandidate(t *testing.T) {
	for _, tc := range []struct {
		name, query   string
		streams       map[string]bool
		want          string
		proved        bool
		lists, probes int
	}{
		{"present", `env:="prod"`, map[string]bool{"prod": true}, "prod", true, 0, 2},
		{"absent", `env:="prod"`, nil, "", true, 0, 2},
		{"hidden", `env:="prod"`, map[string]bool{"other": true}, "", false, 0, 2},
		{"extra", `env:="prod"`, map[string]bool{"prod": true, "other": true}, "", false, 0, 2},
		{"other field", `app:="prod"`, map[string]bool{"dev": true}, "dev", true, 1, 2},
		{"regexp", `env:~"prod"`, map[string]bool{"dev": true}, "dev", true, 1, 2},
		{"empty", `env:=""`, nil, "", true, 1, 2},
		{"or", `env:="prod" OR env:="dev"`, map[string]bool{"dev": true}, "dev", true, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &proofFakeVL{candidates: []string{"dev"}, streams: tc.streams}
			srv := httptest.NewServer(f)
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			got, ok := p.streamLabelValuesByProof(t.Context(), "env", proofParams(tc.query))
			if ok != tc.proved || strings.Join(got, ",") != tc.want || f.count("/select/logsql/field_values") != tc.lists || f.count("/select/logsql/query") != tc.probes {
				t.Fatalf("values %q proved %t calls %v", got, ok, f.calls)
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_ExactWindow(t *testing.T) {
	const exact = `env:="prod"`
	for _, tc := range []struct {
		query  string
		window time.Duration
		prove  bool
	}{
		{exact, time.Hour - time.Nanosecond, false},
		{exact, time.Hour, true},
		{exact, time.Hour + time.Millisecond, true},
		{exact, 3*time.Hour - time.Nanosecond, true},
		{exact, 3 * time.Hour, true},
		{`app:="prod"`, time.Hour, false},
		{`env:~"prod"`, time.Hour, false},
		{`!env:="prod"`, time.Hour, false},
		{`env:="`, time.Hour, false},
		{`env:=""`, time.Hour, false},
		{`env:="prod" OR env:="dev"`, 3*time.Hour - time.Nanosecond, false},
	} {
		t.Run(tc.query+"/"+tc.window.String(), func(t *testing.T) {
			f := &proofFakeVL{streams: map[string]bool{"prod": true}}
			srv := httptest.NewServer(f)
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			ps := proofParams(tc.query)
			end, err := strconv.ParseInt(ps.Get("end"), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			ps.Set("start", strconv.FormatInt(end-int64(tc.window), 10))
			got, ok := p.streamLabelValuesByProof(t.Context(), "env", ps)
			want, probes := "", 0
			if tc.prove {
				want, probes = "prod", 2
			}
			if ok != tc.prove || strings.Join(got, ",") != want || f.count("/select/logsql/field_values") != 0 || f.count("/select/logsql/query") != probes {
				t.Fatalf("values %q proved %t calls %v", got, ok, f.calls)
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_BoundedWitnesses(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		rare     bool
		fallback bool
	}{
		{"complete", 200, `{"w":"prod","n":"1"}`, false, false},
		{"missed rare value", 200, `{"w":"prod","n":"4097"}`, true, false},
		{"missing count", 200, `{"w":"prod"}`, false, true},
		{"excess count", 200, `{"w":"prod","n":"4098"}`, false, true},
		{"zero count", 200, `{"w":"prod","n":"0"}`, false, true},
		{"partial", 206, `{"w":"prod","n":"1"}`, false, true},
		{"malformed", 200, `{"w":`, false, true},
		{"empty sample", 200, "", false, true},
		{"wrong column", 200, `{"env":"prod"}`, false, true},
		{"oversize", 200, strings.Repeat("x", 32769), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &proofFakeVL{candidates: []string{"prod"}, streams: map[string]bool{"prod": true}}
			want := "prod"
			if tc.rare {
				f.candidates = append(f.candidates, "rare")
				f.streams["rare"] = true
				want = "prod,rare"
			}
			var samples atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				q := r.Form.Get("query")
				if strings.Contains(q, "extract_regexp") {
					if samples.Add(1) == 2 && tc.rare {
						if !strings.Contains(q, `"env"!="prod"`) {
							t.Errorf("does not exclude first group %q", q)
						}
						_, _ = w.Write([]byte(`{"w":"rare","n":"1"}`))
						return
					}
					if !strings.Contains(q, "| fields _stream | extract_regexp") || !strings.Contains(q, "| limit 4097") || !strings.Contains(q, "| limit 1025") {
						t.Errorf("unbounded sample %q", q)
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
					return
				}
				f.ServeHTTP(w, r)
			}))
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			p.metadataScanLimiter = newMetadataScanLimiter(8, 1, 0, 0.3, 1.5, nil)
			got, ok := p.streamLabelValuesByProof(withNamesOnlyListing(context.Background()), "env", proofParams("*"))
			wantSamples := int32(1)
			if tc.rare {
				wantSamples++
			}
			if samples.Load() != wantSamples || !ok || strings.Join(got, ",") != want || (f.count("/select/logsql/field_values") > 0) != tc.fallback {
				t.Fatalf("samples %d values %v ok %v calls %v", samples.Load(), got, ok, f.calls)
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestUnscopedStreamLabelSingleRead(t *testing.T) {
	checkStreamLabelSingleRead(t, "*")
}

// conformance: semantics/label-browser-cold-first-listing
func TestSelectedStreamLabelSingleRead(t *testing.T) {
	checkStreamLabelSingleRead(t, `{env="prod"}`)
}

func checkStreamLabelSingleRead(t *testing.T, query string) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = r.ParseForm()
		if r.URL.Path != "/select/logsql/query" || !strings.Contains(r.Form.Get("query"), query) || !strings.Contains(r.Form.Get("query"), "| fields _stream | extract_regexp") {
			t.Errorf("unexpected read %s", r.URL.Path)
			http.Error(w, "unexpected", 500)
			return
		}
		for i := witnessGroups - 1; i >= 0; i-- {
			_, _ = w.Write([]byte(`{"w":"p` + strconv.Itoa(i) + `","n":"3"}` + "\n"))
		}
	}))
	defer srv.Close()
	p := newInventoryTestProxyAt(t, srv.URL, 4)
	p.metadataScanLimiter = newMetadataScanLimiter(8, 1, 0, 0.3, 1.5, nil)
	got, err := p.fetchPreferredLabelValues(context.Background(), "pod", proofParams(query))
	if err != nil || len(got) != witnessGroups || calls.Load() != 1 {
		t.Fatalf("values %d calls %d error %v", len(got), calls.Load(), err)
	}
	seen := make(map[string]bool, len(got))
	for i, value := range got {
		if i > 0 && value <= got[i-1] {
			t.Fatalf("unordered or duplicate value at %d: %q", i, value)
		}
		seen[value] = true
	}
	for i := range witnessGroups {
		if !seen["p"+strconv.Itoa(i)] {
			t.Fatalf("lost pod %d", i)
		}
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_EmptySelector(t *testing.T) {
	const query = `app:="none"`
	for _, tc := range []struct {
		name, body string
		resolve    bool
	}{
		{"empty", "", false},
		{"column without stream label", `{"_time":"2026-11-29T00:00:00Z"}`, true},
		{"invalid witness", `{}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var checked, resolved atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/select/logsql/query" {
					resolved.Store(true)
					writeProofValues(w, []string{"app"})
					return
				}
				if strings.HasPrefix(r.FormValue("query"), query+"\n") {
					checked.Store(true)
					_, _ = w.Write([]byte(tc.body))
				}
			}))
			defer srv.Close()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			p.metadataScanLimiter = newMetadataScanLimiter(8, 1, 0, 0.3, 1.5, nil)
			got, err := p.fetchPreferredLabelValues(context.Background(), "app", proofParams(query))
			if !checked.Load() || resolved.Load() != tc.resolve || err != nil || len(got) != 0 {
				t.Fatalf("checked %v resolved %v values %v error %v", checked.Load(), resolved.Load(), got, err)
			}
		})
	}
}

// conformance: semantics/label-browser-cold-first-listing
func TestStreamLabelProof_CandidateBudget(t *testing.T) {
	values := make([]string, 65)
	if !fitsLabelProofBudget(values[:64]) || fitsLabelProofBudget(values) {
		t.Fatal("proofs must accept 64 candidates and fall back at 65")
	}
}
