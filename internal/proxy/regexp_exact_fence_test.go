package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// The answers of a query whose regexp the outbound guard now sends in an exact form are fenced in every spelling, at
// every response key site; any other query keeps its key, and the screen of a query without such a regexp allocates
// nothing.
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
func TestRegexpExactResponseKeyFence(t *testing.T) {
	for _, q := range []string{
		`{app="a"} |~ "error\\b"`,
		"{app=\"a\"} |~ `error\\b`",
		`{app="a"} !~ "a\\b"`,
		"{app=\"a\"} |~ # c\n \"x^\"",
		`{app="a"} |~ ".+timeout.+"`,
		`{app="a"} |~ "\x2e+timeout.+"`,
		`sum(count_over_time({app="a"} |~ "(GET|POST).+api.+" [5m]))`,
		`{app="a"} |~ "zzz" or "id\\B"`,
		`{app="a"} |> "a <_>a <_>"`,
		`{app="a"} !> "<_> x <_>"`,
		`{_time=~"[ab].*x.*"} |= "a"`,
		`{app="a"} |~ ".{1,}timeout.{1,}"`,
		`{app="a"} |~ "err.r" |= "a+b"`,
		`{event_time=~"error\\b"}`,
		`{app="a"} | _time=~"error\\b"`,
		`{app="a"} | event_time!~"error\\b"`,
		`sum(count_over_time({app="a"} | (event_time=~"error\\b" or _time=~"id\\B") [5m]))`,
		`{app="a"} | logfmt | msg=~".+id.+"`,
		`{app="a"} | _time=~"(?s)x."`,
		`{app="a"} | _time!~"(?s)x."`,
		`{app="a"} | (_time=~"(?s)x." or (_stream!~"(?s)x." and level="error"))`,
		`{app=~".+api.+"}`,
	} {
		if regexpExactResponseKeyVersion(q) != regexpExactResponseVersion {
			t.Errorf("%s: not fenced", q)
		}
		for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange, responseKeyLogWindowShape} {
			if !strings.Contains(responseKeyFences(nil, q, site), regexpExactResponseVersion) {
				t.Errorf("%s: site %d carries no fence", q, site)
			}
		}
	}
	for _, q := range []string{
		`{app="a"}`,
		`{app=~"api.*"} |~ "error"`,
		`{app="a"} |~ "(?i)error\\b"`,
		`{app="a"} |= "error\\b"`,
		`sum(rate({app=~"a|b"}[5m]))`,
		`{app="a"} |> "<_> x"`,
		`{app="a"} |~ "a" or ip("1.2.3.4")`,
		`{event_time=~"api.*"}`,
		`{app="a"} | event_time=~"api.*"`,
	} {
		if got := regexpExactResponseKeyVersion(q); got != "" {
			t.Errorf("%s: fenced %q", q, got)
		}
	}
	for _, plain := range []string{
		`sum by (app) (rate({app=~"api.*", env="prod"} |~ "timeout" [5m]))`,
		`sum by (service_name) (count_over_time({service_name=~".+"} [5m]))`,
		`{service_name="api"} | json | level=~"err.+"`,
	} {
		if allocs := testing.AllocsPerRun(100, func() { _ = regexpExactResponseKeyVersion(plain) }); allocs != 0 {
			t.Errorf("%s allocates %v times", plain, allocs)
		}
	}
	plain := `{app="a"} |= "x"`
	if allocs := testing.AllocsPerRun(100, func() { _ = regexpExactResponseKeyVersion(plain) }); allocs != 0 {
		t.Errorf("a query without such a regexp allocates %v times", allocs)
	}
}

func BenchmarkRegexpExactResponseKeyFence(b *testing.B) {
	for _, q := range []string{
		`sum by (app) (rate({app=~"api.*", env="prod"} |~ "timeout" [5m]))`,
		`sum by (service_name) (count_over_time({service_name=~".+"} [5m]))`,
		`sum by (app) (rate({app=~"api.+", env="prod"} |~ "error\\b" [5m]))`,
	} {
		b.Run("", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = regexpExactResponseKeyVersion(q)
			}
		})
	}
}

// The read-key fence reads the request's query only when its raw URL query may spell a ~ or a >: it fences the
// same requests as reading the query does, a form is read only when the URL has no query, and a request without a
// mark is not parsed.
//
// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestReadKeyRegexpExactFenceScreensTheRawQuery(t *testing.T) {
	q := `{app="a"} |~ "error\\b"`
	pattern := `{app="a"} |> "<_> a <_> b <_>"`
	for _, c := range []struct {
		name, raw string
		form      url.Values
		want      string
	}{
		{"encoded", url.Values{"query": {q}}.Encode(), nil, regexpExactResponseVersion},
		{"raw tilde", "query=" + strings.NewReplacer("%7E", "~").Replace(url.QueryEscape(q)), nil, regexpExactResponseVersion},
		{"lower-case escape", "query=" + strings.ToLower(url.QueryEscape(q)), nil, regexpExactResponseVersion},
		{"pattern filter", url.Values{"query": {pattern}}.Encode(), nil, regexpExactResponseVersion},
		{"no mark", url.Values{"query": {`{app="a"} |= "error"`}}.Encode(), nil, ""},
		{"dot regexp", url.Values{"query": {`{app="a"} |~ "err.r"`}}.Encode(), nil, regexpExactResponseVersion},
		{"form only", "", url.Values{"query": {q}}, regexpExactResponseVersion},
		{"url query wins over the form", url.Values{"query": {`{app="a"}`}}.Encode(), url.Values{"query": {q}}, ""},
		{"empty url query reads the form", "query=&limit=5", url.Values{"query": {q}}, regexpExactResponseVersion},
		{"cut escape", "query=x%7", nil, ""},
	} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+c.raw, nil)
		r.Form = c.form
		if got := readKeyRegexpExactFence(r); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
		if c.form == nil {
			// The screen answers as reading the query does.
			if want := regexpExactResponseKeyVersion(r.URL.Query().Get("query")); readKeyRegexpExactFence(r) != want {
				t.Errorf("%s: the screen answers otherwise than the query", c.name)
			}
		}
	}
	if got := testing.AllocsPerRun(20, func() {
		_ = readKeyRegexpExactFence(httptest.NewRequest(http.MethodGet, "/x?query=%7Bapp%3D%22a%22%7D", nil))
	}) - testing.AllocsPerRun(20, func() { _ = httptest.NewRequest(http.MethodGet, "/x?query=%7Bapp%3D%22a%22%7D", nil) }); got > 0 {
		t.Errorf("a request without a mark costs %.0f allocations", got)
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestRegexpExactPOSTReadKeyUsesTheExecutedQuery(t *testing.T) {
	affected := `{app="a"} |~ "error\\b"`
	plain := `{app="a"}`
	for _, c := range []struct {
		name, body, raw string
	}{
		{"affected body", affected, plain},
		{"unaffected body", plain, affected},
		{"empty body", "", affected},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := &Proxy{}
			params := url.Values{"query": {c.body}, "start": {"1790871720000000000"}, "end": {"1790875320000000000"}}
			post := postReadCacheRequest("/?"+url.Values{"query": {c.raw}}.Encode(), params)
			got := p.canonicalReadCacheKey("detected_field_values", "tenant-a", post)
			get := httptest.NewRequest(http.MethodGet, "/?"+params.Encode(), nil)
			want := p.canonicalReadCacheKey("detected_field_values", "tenant-a", get)
			if got != want {
				t.Fatalf("POST key differs from the executed body query's GET key: got %q want %q", got, want)
			}
			if post.FormValue("query") != c.body {
				t.Fatalf("key construction changed the executed query: %q", post.FormValue("query"))
			}
		})
	}
}
