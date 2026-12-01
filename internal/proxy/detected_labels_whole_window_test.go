package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// detected_labels lists the labels of every stream in the requested window and
// counts their values over the whole window, as Loki does: a service quiet for
// the window's last minutes keeps its labels, a label only an earlier stream
// carries is listed, and a label's cardinality counts every stream of the
// window, not only those of its last minutes.
//
// Each backend is read over the whole window: VictoriaLogs v1.50+ with one
// /streams listing capped at -detected-labels-max-streams, falling back to
// per-label reads (stream_field_names, field_values) when the listing reaches
// the cap or its body is above -backend-max-buffered-response-bytes; v1.49
// with one /streams listing uncapped by count.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsListsTheWholeWindowsLabels(t *testing.T) {
	const start, end = int64(1705314600), int64(1705318200) // 1h; the old sample was its last 5 minutes
	// Streams of the whole window; the last 5 minutes hold the first `recent` of them.
	all := []string{`{app="api",env="prod",pod="api-0"}`, `{app="api",env="prod",pod="api-1"}`, `{app="api",pod="api-2"}`}
	for _, tc := range []struct {
		name    string
		recent  int // streams with lines in the window's last 5 minutes
		release string
		// overflow makes the capped /streams listing answer the cap's count of streams.
		overflow bool
		// maxStreams is -detected-labels-max-streams (0: the default), maxBytes
		// -backend-max-buffered-response-bytes (0: the default).
		maxStreams, maxBytes int
		wantPaths            []string // the VictoriaLogs reads, in order, without the line scan
	}{
		{name: "v1.50 quiet service", recent: 0, release: "v1.50.0", wantPaths: []string{"streams limit=50000"}},
		{name: "v1.50 a label only earlier streams carry", recent: 1, release: "v1.50.0", wantPaths: []string{"streams limit=50000"}},
		{name: "v1.50 every stream recent", recent: 3, release: "v1.50.0", wantPaths: []string{"streams limit=50000"}},
		{name: "v1.50 the configured cap", recent: 1, release: "v1.50.0", maxStreams: 50, wantPaths: []string{"streams limit=50"}},
		{name: "v1.50 more streams than the listing cap", recent: 1, release: "v1.50.0", overflow: true, maxStreams: 50,
			wantPaths: []string{"streams limit=50", "field_values app", "field_values env", "field_values pod", "field_values service_name", "stream_field_names"}},
		{name: "v1.50 a listing above the buffered bytes", recent: 1, release: "v1.50.0", maxBytes: 64,
			wantPaths: []string{"streams limit=50000", "field_values app", "field_values env", "field_values pod", "field_values service_name", "stream_field_names"}},
		{name: "v1.49 quiet service", recent: 0, release: "v1.49.0", wantPaths: []string{"streams"}},
		{name: "v1.49 a label only earlier streams carry", recent: 1, release: "v1.49.0", wantPaths: []string{"streams"}},
		{name: "v1.49 the stream cap does not apply", recent: 1, release: "v1.49.0", maxStreams: 2, wantPaths: []string{"streams"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var paths []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				from, _ := parseLokiTimeToUnixNano(r.Form.Get("start"))
				if strings.HasPrefix(r.URL.Path, "/select/logsql/") && !strings.HasSuffix(r.URL.Path, "/query") {
					if from != start*int64(time.Second) {
						t.Errorf("%s read from %d, not the window's start", r.URL.Path, from)
					}
				}
				streams := all
				if from >= (end-300)*int64(time.Second) {
					streams = all[:tc.recent]
				}
				labelValues := map[string]map[string]bool{}
				for _, s := range streams {
					for k, v := range parseStreamLabels(s) {
						if labelValues[k] == nil {
							labelValues[k] = map[string]bool{}
						}
						labelValues[k][v] = true
					}
				}
				listing := func(values []string) {
					items := make([]string, 0, len(values))
					for _, v := range values {
						items = append(items, fmt.Sprintf(`{"value":%q,"hits":1}`, v))
					}
					_, _ = fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(items, ","))
				}
				name := strings.TrimPrefix(r.URL.Path, "/select/logsql/")
				switch name {
				case "streams":
					read := name
					if l := r.Form.Get("limit"); l != "" {
						read += " limit=" + l
					}
					mu.Lock()
					paths = append(paths, read)
					mu.Unlock()
					out := streams
					if tc.overflow {
						n, _ := strconv.Atoi(r.Form.Get("limit"))
						out = make([]string, n)
						for i := range out {
							out[i] = fmt.Sprintf(`{app="api",pod="api-%d"}`, i)
						}
					}
					listing(out)
				case "stream_field_names":
					mu.Lock()
					paths = append(paths, name)
					mu.Unlock()
					names := make([]string, 0, len(labelValues))
					for k := range labelValues {
						names = append(names, k)
					}
					sort.Strings(names)
					listing(names)
				case "field_values":
					mu.Lock()
					paths = append(paths, name+" "+r.Form.Get("field"))
					mu.Unlock()
					values := []string{}
					for v := range labelValues[r.Form.Get("field")] {
						values = append(values, v)
					}
					sort.Strings(values)
					listing(values)
				default:
					// The line scan of the level and service_name supplement: no line.
					w.WriteHeader(http.StatusOK)
				}
			}))
			t.Cleanup(srv.Close)
			c := cache.New(time.Minute, 100)
			t.Cleanup(c.Close)
			p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second,
				ExecutionLimits: ExecutionLimitsConfig{DetectedLabelsMaxStreams: tc.maxStreams, BackendMaxBufferedResponseBytes: tc.maxBytes}})
			if err != nil {
				t.Fatalf("new proxy: %v", err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			p.setReleaseForTest(tc.release)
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
			if want := map[string]int{"app": 1, "env": 1, "pod": 3}; fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("labels %v, want %v", got, want)
			}
			mu.Lock()
			gotPaths := append([]string(nil), paths...)
			mu.Unlock()
			if len(gotPaths) > 1 {
				sort.Strings(gotPaths[1:]) // the per-label reads run in parallel after the first
			}
			if fmt.Sprint(gotPaths) != fmt.Sprint(tc.wantPaths) {
				t.Errorf("VictoriaLogs reads %q, want %q", gotPaths, tc.wantPaths)
			}
		})
	}
}

// A listing that reached the cap is never the answer (it undercounts), and no
// uncapped listing follows it: when the per-label reads fail, detected_labels
// answers the error, so a request never holds more than the cap's stream label
// sets.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsCappedListingNeverUncapped(t *testing.T) {
	const cappedListingTestStreams = 50
	var mu sync.Mutex
	var reads []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		name := strings.TrimPrefix(r.URL.Path, "/select/logsql/")
		mu.Lock()
		reads = append(reads, name+" limit="+r.Form.Get("limit"))
		mu.Unlock()
		switch name {
		case "streams":
			n, _ := strconv.Atoi(r.Form.Get("limit"))
			if n == 0 {
				n = cappedListingTestStreams + 1
			}
			items := make([]string, n)
			for i := range items {
				items[i] = fmt.Sprintf(`{"value":"{app=\"api\",pod=\"api-%d\"}","hits":1}`, i)
			}
			_, _ = fmt.Fprintf(w, `{"values":[%s]}`, strings.Join(items, ","))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)
	c := cache.New(time.Minute, 100)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second,
		ExecutionLimits: ExecutionLimitsConfig{DetectedLabelsMaxStreams: cappedListingTestStreams}})
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.setReleaseForTest("v1.50.0")
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	req := httptest.NewRequest(http.MethodGet, `/loki/api/v1/detected_labels?query={app="api"}&start=1705314600&end=1705318200`, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	shippedChain(mux).ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("a capped listing whose per-label reads failed must answer the error, got %d %.200q", rec.Code, rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	for _, read := range reads {
		if read == "streams limit=" {
			t.Fatalf("an uncapped listing followed the capped one: %q", reads)
		}
	}
}

// On VictoriaLogs v1.49 the whole window's listing is not capped by count, so
// -backend-max-buffered-response-bytes bounds what is buffered: a listing above
// it is never decoded whole and no relaxed candidate's listing follows it; the
// same listing is read again as a stream, one stream at a time, and answers
// exactly what Loki and the buffered read answer (200, every value counted).
// The answer is cached as any other.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsV149ListingAboveBufferedBytes(t *testing.T) {
	var mu sync.Mutex
	listings := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/select/logsql/") {
		case "streams":
			mu.Lock()
			listings++
			mu.Unlock()
			_, _ = fmt.Fprint(w, `{"values":[{"value":"{app=\"api\",env=\"prod\",pod=\"api-0\"}","hits":1},{"value":"{app=\"api\",pod=\"api-1\"}","hits":1},{"value":"{app=\"api\",pod=\"api-2\"}","hits":1}]}`)
		default:
			// The line scan of the level and service_name supplement: no line.
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(srv.Close)
	c := cache.New(time.Minute, 100)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second,
		ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: 64}})
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.setReleaseForTest("v1.49.0")
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	for attempt := 1; attempt <= 2; attempt++ {
		req := httptest.NewRequest(http.MethodGet, `/loki/api/v1/detected_labels?query={app="api"}&start=1705314600&end=1705318200`, nil)
		req.Header.Set("X-Scope-OrgID", "0")
		rec := httptest.NewRecorder()
		shippedChain(mux).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("attempt %d: detected_labels: %d %.300s", attempt, rec.Code, rec.Body.String())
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
		if want := map[string]int{"app": 1, "env": 1, "pod": 3}; fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("attempt %d: labels %v, want %v", attempt, got, want)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if listings != 2 {
		t.Fatalf("%d /streams listings, want the buffered one over the bytes and its streamed read, then a cached repeat", listings)
	}
}

// On VictoriaLogs v1.50+ a listing above the buffered bytes is read per label
// first; when those reads fail, the listing is read again as a stream, never as
// an answer from a sample and never an uncapped listing.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsOversizeListingStreamsWhenPerLabelReadsFail(t *testing.T) {
	var mu sync.Mutex
	var listings []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if strings.TrimPrefix(r.URL.Path, "/select/logsql/") == "streams" {
			mu.Lock()
			listings = append(listings, "limit="+r.Form.Get("limit"))
			mu.Unlock()
			_, _ = fmt.Fprint(w, `{"values":[{"value":"{app=\"api\",pod=\"api-0\"}","hits":1},{"value":"{app=\"api\",pod=\"api-1\"}","hits":1}]}`)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	c := cache.New(time.Minute, 100)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 5 * time.Second,
		ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: 64}})
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.setReleaseForTest("v1.50.0")
	summaries, err := p.detectNativeLabels(context.Background(), `{app="api"}`, "1705314600", "1705318200")
	if err != nil {
		t.Fatalf("detectNativeLabels: %v", err)
	}
	if got := len(summaries["pod"].values); got != 2 {
		t.Fatalf("pod cardinality %d, want 2", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"limit=50000", "limit=50000"}; fmt.Sprint(listings) != fmt.Sprint(want) {
		t.Fatalf("listings %q, want the buffered one and its streamed read, both capped (%q)", listings, want)
	}
}
