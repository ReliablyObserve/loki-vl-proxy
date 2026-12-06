package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// countFakeVL answers the reads of the count path: stream_field_names with names, stats_query with counts (by
// alias), and /streams for the listing path.
type countFakeVL struct {
	mu     sync.Mutex
	names  []string
	counts map[string]int
	status int
	// lines answers the line scan (/select/logsql/query); scanStatus fails it.
	lines      []string
	scanStatus int
	paths      []string
	queries    []string
}

func (f *countFakeVL) server(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		f.mu.Lock()
		f.paths = append(f.paths, r.URL.Path)
		f.queries = append(f.queries, r.Form.Get("query"))
		names, counts, status := f.names, f.counts, f.status
		lines, scanStatus := f.lines, f.scanStatus
		f.mu.Unlock()
		switch r.URL.Path {
		case "/select/logsql/query":
			if scanStatus != 0 {
				w.WriteHeader(scanStatus)
				return
			}
			for _, l := range lines {
				_, _ = w.Write([]byte(l + "\n"))
			}
		case "/select/logsql/stream_field_names":
			values := []map[string]any{}
			for _, n := range names {
				values = append(values, map[string]any{"value": n, "hits": 1})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"values": values})
		case "/select/logsql/stats_query":
			if status != 0 {
				w.WriteHeader(status)
				_, _ = w.Write([]byte("cannot parse query arg: unexpected pipe"))
				return
			}
			result := []map[string]any{}
			for alias, n := range counts {
				result = append(result, map[string]any{"metric": map[string]string{"__name__": alias}, "value": []any{1, itoaString(n)}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
		case "/select/logsql/streams":
			_ = json.NewEncoder(w).Encode(map[string]any{"values": []map[string]any{
				{"value": `{app="api",env="prod",level="info"}`, "hits": 1},
				{"value": `{app="web",env="prod",level="warn"}`, "hits": 1},
			}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"values": []any{}})
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func itoaString(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func newCountProxy(t *testing.T, url, release string) *Proxy {
	t.Helper()
	p, err := New(Config{BackendURL: url, Cache: cache.New(time.Minute, 1000), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	p.storeBackendVersion("test", release)
	return p
}

// TestDetectedLabelsCountRead: on a release with the coalesce pipe, /detected_labels is answered from the cached
// stream label names and one stats call of count_uniq per label, written as the listing writes it (service_name
// first, then by name); a window without rows has no label; a set the count read does not cover (no level label,
// no service name source, two stored fields under one label name, a release before the coalesce pipe) takes the
// listing; a rejected count query falls back to the listing at the handler, and any other failure is the error.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsCountRead(t *testing.T) {
	ctx := context.Background()
	t.Run("one stats call", func(t *testing.T) {
		f := &countFakeVL{names: []string{"env", "app", "level", "pod"}, counts: map[string]int{"rows": 9, "c0": 2, "c1": 5, "c2": 3, "c3": 0, "service_name_count": 6}}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		got, ok, err := p.detectLabelCardinalities(ctx, `{env="prod"}`, "1", "2", 100)
		if err != nil || !ok {
			t.Fatalf("ok %v err %v", ok, err)
		}
		b, _ := json.Marshal(got)
		want := `[{"cardinality":6,"label":"service_name"},{"cardinality":5,"label":"app"},{"cardinality":2,"label":"env"},{"cardinality":3,"label":"level"}]`
		if string(b) != want {
			t.Fatalf("answer %s, want %s", b, want)
		}
		stats := 0
		for i, path := range f.paths {
			if path == "/select/logsql/stats_query" {
				stats++
				q := f.queries[i]
				for _, part := range []string{"coalesce(app)", "count_uniq(env) as c0", "count_uniq(lvp_detected_service_name) as service_name_count", "count() as rows"} {
					if !strings.Contains(q, part) {
						t.Errorf("stats query %q lacks %q", q, part)
					}
				}
			}
			if path == "/select/logsql/streams" {
				t.Errorf("the count read listed the streams")
			}
		}
		if stats != 1 {
			t.Fatalf("%d stats calls, want 1 (%v)", stats, f.paths)
		}
	})
	t.Run("no rows", func(t *testing.T) {
		f := &countFakeVL{names: []string{"app", "level"}, counts: map[string]int{"rows": 0}}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		got, ok, err := p.detectLabelCardinalities(ctx, `{env="prod"}`, "1", "2", 100)
		if err != nil || !ok || len(got) != 0 {
			t.Fatalf("%v %v %v", got, ok, err)
		}
	})
	t.Run("level and service_name from the line scan", func(t *testing.T) {
		// No level label and no service name source: the count read answers the stream labels, and the line scan the
		// listing path also runs supplies level and service_name.
		f := &countFakeVL{names: []string{"env"}, counts: map[string]int{"rows": 4, "c0": 2}, lines: []string{
			`{"_time":"2024-01-01T00:00:00Z","_msg":"a","_stream":"{env=\"prod\"}","env":"prod","level":"info","app":"api"}`,
			`{"_time":"2024-01-01T00:00:01Z","_msg":"b","_stream":"{env=\"prod\"}","env":"prod","level":"warn","app":"web"}`,
		}}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		got, ok, err := p.detectLabelCardinalities(ctx, `{env="prod"}`, "1", "2", 100)
		if err != nil || !ok {
			t.Fatalf("ok %v err %v", ok, err)
		}
		scans := 0
		for _, path := range f.paths {
			if path == "/select/logsql/query" {
				scans++
			}
		}
		b, _ := json.Marshal(got)
		if scans == 0 || !strings.Contains(string(b), `{"cardinality":2,"label":"env"}`) || !strings.Contains(string(b), `"label":"service_name"`) {
			t.Fatalf("answer %s after %d scans (%v)", b, scans, f.paths)
		}
	})
	t.Run("a failed line scan leaves the supplements out", func(t *testing.T) {
		f := &countFakeVL{names: []string{"env"}, counts: map[string]int{"rows": 4, "c0": 2}, scanStatus: http.StatusInternalServerError}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		got, ok, err := p.detectLabelCardinalities(ctx, `{env="prod"}`, "1", "2", 100)
		b, _ := json.Marshal(got)
		if err != nil || !ok || strings.Contains(string(b), `"label":"level"`) {
			t.Fatalf("%s ok %v err %v", b, ok, err)
		}
	})
	for _, c := range []struct {
		name    string
		names   []string
		release string
	}{
		{"no stream label names", nil, "v1.54.0"},
		{"release before the coalesce pipe", []string{"app", "level"}, "v1.50.0"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &countFakeVL{names: c.names, counts: map[string]int{"rows": 1}}
			p := newCountProxy(t, f.server(t).URL, c.release)
			if _, ok, err := p.detectLabelCardinalities(ctx, `{env="prod"}`, "1", "2", 100); ok || err != nil {
				t.Fatalf("ok %v err %v, want the listing", ok, err)
			}
			for _, path := range f.paths {
				if path == "/select/logsql/stats_query" {
					t.Fatalf("a set the count read does not cover sent a stats call")
				}
			}
		})
	}
	t.Run("two stored fields under one label", func(t *testing.T) {
		f := &countFakeVL{names: []string{"app", "level"}}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		p.labelTranslator.listing = map[string][]string{"app": {"svc"}, "level": {"svc"}}
		if _, ok := p.detectedLabelsCountPlan([]string{"app", "level"}); ok {
			t.Fatal("two fields listed under one label name took the count read")
		}
	})
	t.Run("rejected count query falls back at the handler", func(t *testing.T) {
		f := &countFakeVL{names: []string{"app", "level"}, status: http.StatusBadRequest}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		w := httptest.NewRecorder()
		p.handleDetectedLabels(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/detected_labels?query=%7Benv%3D%22prod%22%7D&start=1&end=2", nil))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"label":"app"`) {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
	})
	t.Run("a failed count read is the error", func(t *testing.T) {
		f := &countFakeVL{names: []string{"app", "level"}, status: http.StatusInternalServerError}
		p := newCountProxy(t, f.server(t).URL, "v1.54.0")
		w := httptest.NewRecorder()
		p.handleDetectedLabels(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/detected_labels?query=%7Benv%3D%22prod%22%7D&start=1&end=2", nil))
		if w.Code < 500 {
			t.Fatalf("a VictoriaLogs 500 answered %d %s", w.Code, w.Body.String())
		}
	})
	t.Run("bad count body", func(t *testing.T) {
		if _, err := parseDetectedLabelCounts([]byte(`{"data":{"result":[{"metric":{"__name__":"c0"},"value":[1,"x"]}]}}`)); err == nil {
			t.Fatal("a count that is no number parsed")
		}
		if _, err := parseDetectedLabelCounts([]byte(`not json`)); err == nil {
			t.Fatal("a body that is no JSON parsed")
		}
	})
}
