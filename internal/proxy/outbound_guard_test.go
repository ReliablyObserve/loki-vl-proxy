package proxy

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/casefixtures"
)

// Every function of the package that sends a query to VictoriaLogs records it for the corpus capture
// (querycorpus.RecordBackend), and each of them passes its params through guardOutboundQuery first: the hot
// backend's GET and POST, the live tail and the cold tier.
//
// conformance: semantics/reserved-field-name-case-outbound
func TestEveryBackendSenderGuardsItsQuery(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	senders := 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			body := string(src[fset.Position(fn.Body.Pos()).Offset:fset.Position(fn.Body.End()).Offset])
			if !strings.Contains(body, "querycorpus.RecordBackend(") {
				continue
			}
			senders++
			record := strings.Index(body, "querycorpus.RecordBackend(")
			if guard := strings.Index(body, "guardOutboundQuery("); guard < 0 || guard > record {
				t.Errorf("%s: %s sends a query to VictoriaLogs without guardOutboundQuery ahead of it", path, fn.Name.Name)
			}
		}
	}
	if senders < 5 {
		t.Fatalf("only %d senders found", senders)
	}
}

// A query is guarded on its way out and passed on unchanged otherwise: the same params, with no copy.
//
// conformance: semantics/reserved-field-name-case-outbound
func TestGuardOutboundQuery(t *testing.T) {
	plain := url.Values{"query": {`app:="a" _time:5m`}, "limit": {"10"}}
	if got := guardOutboundQuery(plain, true); got.Get("query") != plain.Get("query") {
		t.Errorf("changed a plain query: %v", got)
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = guardOutboundQuery(plain, true) }); allocs != 0 {
		t.Errorf("a plain query allocates %v times", allocs)
	}
	in := url.Values{"query": {`app:="a" "_TIME":="up"`}, "limit": {"10"}}
	got := guardOutboundQuery(in, true)
	if got.Get("query") != `app:="a" | copy _TIME as __lxrf_TIME | filter __lxrf_TIME:="up" | delete __lxrf_TIME` || got.Get("limit") != "10" {
		t.Errorf("guarded %v", got)
	}
	if in.Get("query") != `app:="a" "_TIME":="up"` {
		t.Error("the caller's params were changed")
	}
}

// A delete's tombstone filter, carried as extra_filters, is guarded with the query: one written with an inexact
// regexp (by a replica without the gate, or read back from disk or a peer) is sent in the exact form, the others and
// the caller's params are left as they are, and a read without one allocates nothing.
//
// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestGuardOutboundQueryExtraFilters(t *testing.T) {
	in := url.Values{"query": {`app:="a"`}, "extra_filters": {`NOT (app:="a" ~"error\\b")`, `NOT (app:="b" ~"x")`}}
	got := guardOutboundQuery(in, true)
	if want := []string{`NOT (app:="a" (NOT ~"\n" ~".*(?:error\\b)" OR ~"\n" ~"(?-s:(?:\\b|\\B).*error\\b)"))`, `NOT (app:="b" ~"x")`}; !slices.Equal(got["extra_filters"], want) {
		t.Errorf("extra_filters %q, want %q", got["extra_filters"], want)
	}
	if got.Get("query") != `app:="a"` || in["extra_filters"][0] != `NOT (app:="a" ~"error\\b")` {
		t.Errorf("query %q, the caller's %q", got.Get("query"), in["extra_filters"][0])
	}
	if off := guardOutboundQuery(in, false); off["extra_filters"][0] != in["extra_filters"][0] {
		t.Error("guarded with the gate on (v1.56.0 and later)")
	}
	plain := url.Values{"query": {`app:="a"`}, "extra_filters": {`NOT (app:="b" ~"x")`}}
	if allocs := testing.AllocsPerRun(100, func() { _ = guardOutboundQuery(plain, true) }); allocs != 0 {
		t.Errorf("a read with an ordinary tombstone allocates %v times", allocs)
	}
}

// Through the handlers: a log query and a metric query on a name in another case reach VictoriaLogs in the guarded
// form, whatever path wrote them (the query plan for the log query, the string translator for the metric).
//
// conformance: semantics/reserved-field-name-case-outbound
func TestOutboundGuardOnTheServedPath(t *testing.T) {
	for _, c := range []struct{ path, query string }{
		{"/loki/api/v1/query_range", `{app="a"} | _TIME="up"`},
		{"/loki/api/v1/query_range", `sum(sum_over_time({app="a"} | logfmt | unwrap _TIME [1m]))`},
		{"/loki/api/v1/query", `sum(count_over_time({app="a"} | json | _Stream_Id="x" [5m]))`},
	} {
		var mu sync.Mutex
		var sent []string
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			mu.Lock()
			sent = append(sent, r.Form.Get("query"))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/x-ndjson")
		}))
		p := newCompatTestProxy(t, backend.URL)
		target := c.path + "?" + url.Values{"query": {c.query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"60"}, "time": {"1700003600"}, "limit": {"10"}}.Encode()
		_ = doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "team-a"})
		backend.Close()
		if len(sent) == 0 {
			t.Errorf("%s: nothing sent", c.query)
		}
		for _, q := range sent {
			if strings.Contains(q, `"_TIME":`) || strings.Contains(q, ` _TIME:`) || strings.Contains(q, `"_Stream_Id":`) || strings.Contains(q, ` _Stream_Id:`) {
				t.Errorf("%s: VictoriaLogs got %s", c.query, q)
			}
		}
	}
}

// Through the handlers: a line filter whose regexp the matcher of a VictoriaLogs release before v1.56.0 reads unlike
// RE2 reaches such a release (and one the proxy does not know) in the exact form (logsql.GuardRegexpExact), and a
// release with the fix as written; a label filter and an ordinary regexp are sent as written everywhere.
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
func TestRegexpGuardOnTheServedPath(t *testing.T) {
	for _, c := range []struct {
		release, path, query, want, notWant string
	}{
		{"v1.49.0", "/loki/api/v1/query_range", `{app="a"} |~ "error\\b"`, `~".*(?:error\\b)"`, ""},
		{"v1.55.0", "/loki/api/v1/query_range", `{app="a"} |~ "error\\b"`, `~".*(?:error\\b)"`, ""},
		{"", "/loki/api/v1/query_range", `{app="a"} |~ "error\\b"`, `~".*(?:error\\b)"`, ""},
		{"v1.56.0", "/loki/api/v1/query_range", `{app="a"} |~ "error\\b"`, `~"error\\b"`, `.*(?:`},
		{"v1.54.0", "/loki/api/v1/query_range", `{a="b"} |~ "x^"`, `~".*(?:x^)"`, ""},
		{"v1.54.0", "/loki/api/v1/query_range", `{app="a"} |~ ".+timeout.+"`, `(~".+timeout.+" OR ~"^timeout" ~".+timeout.")`, ""},
		{"v1.49.0", "/loki/api/v1/query", `sum(count_over_time({app="a"} !~ "a\\b" [5m]))`, `NOT (NOT ~"\n" ~".*(?:a\\b)"`, ""},
		{"v1.49.0", "/loki/api/v1/query_range", `{app="a"} | logfmt | level=~"warn\\b.*"`, `level:~"^(?-s:warn\\b.*)$"`, `.*(?:`},
		{"v1.49.0", "/loki/api/v1/query_range", `{app="a"} |~ "err.r"`, `~"err.r"`, `.*(?:`},
	} {
		var mu sync.Mutex
		var sent []string
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			mu.Lock()
			sent = append(sent, r.Form.Get("query"))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/x-ndjson")
		}))
		p := newCompatTestProxy(t, backend.URL)
		p.setReleaseForTest(c.release)
		target := c.path + "?" + url.Values{"query": {c.query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"60"}, "time": {"1700003600"}, "limit": {"10"}}.Encode()
		_ = doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "team-a"})
		backend.Close()
		found := false
		for _, q := range sent {
			if strings.Contains(q, c.want) {
				found = true
			}
			if c.notWant != "" && strings.Contains(q, c.notWant) {
				t.Errorf("%s on %q: VictoriaLogs got %s", c.query, c.release, q)
			}
		}
		if !found {
			t.Errorf("%s on %q: no query sent holds %s; sent %q", c.query, c.release, c.want, sent)
		}
	}
}

// The guard on a query of every sender: a plain query and a regexp line filter of an ordinary shape pass unread past
// the byte screens, a regexp the old matcher reads unlike RE2 is parsed and printed once.
func BenchmarkGuardOutboundQuery(b *testing.B) {
	for _, c := range []struct{ name, query string }{
		{"plain", `app:="a" level:~"^(?-s:warn)$" | stats count()`},
		{"regexp-ordinary", `app:="a" ~"time.?out" | stats count()`},
		{"regexp-inexact", `app:="a" ~"error\\b" | stats count()`},
	} {
		params := url.Values{"query": {c.query}, "limit": {"10"}}
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = guardOutboundQuery(params, true)
			}
		})
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestServedRegexpRequestFitsNativeBudget(t *testing.T) {
	irregular, _, _ := casefixtures.MixedDotLines()
	for _, pattern := range []string{
		irregular, irregular + strings.Repeat("x", 307),
		strings.Repeat("x", 16329) + ".",
		"(?s)" + strings.Repeat("x", 16286) + strings.Repeat(".a", 20),
		strings.Repeat("x", 16180) + strings.Repeat("(?s:.)a(?-s:.)b", 10),
		strings.Repeat(".(?s:.)", 2300),
		strings.Repeat("..(?s:.)", 2000),
		"(?s)" + strings.Repeat(".a", 4000),
		strings.Repeat("..(?s:.)", 1999) + ".(?s:.)",
		strings.Repeat("(?s:.)..", 1999) + "(?s:.).",
		".." + strings.Repeat("(?s:.).", 2000),
		"(?s:..)" + strings.Repeat(".(?s:.)", 2000),
		strings.Repeat(".(?s:.)a", 2000),
		".(?s:.)Z" + strings.Repeat(".(?s:.)a", 1998) + ".(?s:.)Y",
	} {
		for _, release := range []string{"v1.49.0", "v1.56.0"} {
			var mu sync.Mutex
			var sent []url.Values
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				mu.Lock()
				sent = append(sent, r.Form)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/x-ndjson")
			}))
			p := newCompatTestProxy(t, backend.URL)
			p.setReleaseForTest(release)
			query := `{app="regexp-budget-control"} |~ "` + pattern + `"`
			target := "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700000060"}, "limit": {"1"}, "direction": {"forward"}}.Encode()
			_ = doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "team-a"})
			backend.Close()
			found := false
			for _, request := range sent {
				parts := append([]string{request.Get("query")}, request["extra_filters"]...)
				if !strings.Contains(strings.Join(parts, " "), "regexp-budget-control") {
					continue
				}
				for _, part := range parts {
					if strings.HasPrefix(pattern, irregular) {
						if strings.Contains(part, "extract_regexp") && strings.Contains(part, pattern) && strings.Contains(part, `| filter NOT _msg:=""`) {
							found = true
						}
					} else if strings.Contains(part, "~") {
						found = true
					}
					if len(part) > vlDefaultMaxQueryLen {
						t.Errorf("%s input %d sent %d bytes: %.55s ... %s", release, len(pattern), len(part), part, part[len(part)-42:])
					}
				}
			}
			if !found {
				t.Errorf("%s: no regexp sent with selector for %d bytes", release, len(pattern))
			}
		}
	}
}
