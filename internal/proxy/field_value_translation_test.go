package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

const envTranslation = `[{"vl_field":"deployment.environment","classes":[` +
	`{"canonical":"prod","aliases":["production","prd","live"]},` +
	`{"canonical":"stage","aliases":["staging","stg"]},` +
	`{"canonical":"dev","aliases":["development"]}]}]`

func testVLField(name string) string {
	switch name {
	case "env", "deployment_environment", "deployment.environment":
		return "deployment.environment"
	}
	return name
}

func mustParseTranslation(t testing.TB, text string) *fieldValueTranslation {
	t.Helper()
	tr, err := parseFieldValueTranslation(text)
	if err != nil || tr == nil {
		t.Fatalf("parseFieldValueTranslation: %v, %v", tr, err)
	}
	return tr
}

// conformance: field-value-translation
func TestParseFieldValueTranslation(t *testing.T) {
	tr := mustParseTranslation(t, envTranslation)
	aliases := tr.byField["deployment.environment"]
	for alias, want := range map[string]string{"production": "prod", "prd": "prod", "live": "prod", "staging": "stage", "stg": "stage", "development": "dev"} {
		if aliases[alias] != want {
			t.Errorf("alias %q = %q, want %q", alias, aliases[alias], want)
		}
	}
	if _, ok := aliases["prod"]; ok {
		t.Error("a canonical value is not an alias")
	}
	if len(tr.needles) != 6 {
		t.Errorf("needles = %v, want the 6 aliases", tr.needles)
	}
	for _, empty := range []string{"", "  ", "[]"} {
		if got, err := parseFieldValueTranslation(empty); got != nil || err != nil {
			t.Errorf("%q = %v, %v; want no table", empty, got, err)
		}
	}
	// An alias equal to its own canonical value changes nothing, and a field with only such classes has no table.
	if got, err := parseFieldValueTranslation(`[{"vl_field":"env","classes":[{"canonical":"prod","aliases":["prod"]}]}]`); got != nil || err != nil {
		t.Errorf("a no-op table = %v, %v; want none", got, err)
	}
}

// conformance: field-value-translation, quality/field-value-translation-aliases
func TestParseFieldValueTranslation_RejectsAmbiguousTables(t *testing.T) {
	long := strings.Repeat("x", maxFieldValueLength+1)
	for name, text := range map[string]string{
		"not json":             `{`,
		"no field":             `[{"classes":[{"canonical":"a","aliases":["b"]}]}]`,
		"field twice":          `[{"vl_field":"f","classes":[]},{"vl_field":"f","classes":[]}]`,
		"mode match":           `[{"vl_field":"f","mode":"match","classes":[{"canonical":"a","aliases":["b"]}]}]`,
		"empty canonical":      `[{"vl_field":"f","classes":[{"canonical":"","aliases":["b"]}]}]`,
		"empty alias":          `[{"vl_field":"f","classes":[{"canonical":"a","aliases":[""]}]}]`,
		"canonical twice":      `[{"vl_field":"f","classes":[{"canonical":"a","aliases":["b"]},{"canonical":"a","aliases":["c"]}]}]`,
		"alias in two classes": `[{"vl_field":"f","classes":[{"canonical":"a","aliases":["x"]},{"canonical":"b","aliases":["x"]}]}]`,
		"alias is a canonical": `[{"vl_field":"f","classes":[{"canonical":"a","aliases":["b"]},{"canonical":"b","aliases":["c"]}]}]`,
		"value too long":       `[{"vl_field":"f","classes":[{"canonical":"a","aliases":["` + long + `"]}]}]`,
		"too many fields":      "[" + strings.Repeat(`{"vl_field":"f","classes":[]},`, maxFieldValueFields) + `{"vl_field":"g","classes":[]}]`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFieldValueTranslation(text); err == nil {
				t.Fatal("want an error")
			} else if !strings.Contains(err.Error(), "-field-value-translation") {
				t.Fatalf("error %q does not name the flag", err)
			}
		})
	}
}

// conformance: field-value-translation, quality/field-value-translation-aliases
func TestFieldValueTranslation_Translate(t *testing.T) {
	tr := mustParseTranslation(t, envTranslation)
	for _, tc := range []struct {
		name, in, want string
	}{
		// A canonical value, or a value in no class, is left exactly as sent.
		{"canonical passes through", `{env="prod"}`, `{env="prod"}`},
		{"no class", `{env="qa"}`, `{env="qa"}`},
		{"other field", `{app="production"}`, `{app="production"}`},
		{"no alias in the query", `{app="x"} |= "error"`, `{app="x"} |= "error"`},

		// Stream selector matchers.
		{"eq", `{env="production"}`, `{env="prod"}`},
		{"neq", `{env!="staging"}`, `{env!="stage"}`},
		{"underscore name", `{deployment_environment="production"}`, `{deployment_environment="prod"}`},
		{"dotted name", `{deployment.environment="production"}`, `{deployment.environment="prod"}`},
		{"two matchers", `{app="x", env="production"}`, `{app="x", env="prod"}`},
		{"two translated", `{env="staging",deployment_environment!="live"}`, `{env="stage",deployment_environment!="prod"}`},
		{"spaces", `{ env = "production" }`, `{ env = "prod" }`},
		{"backticks", "{env=`production`}", `{env="prod"}`},
		{"escaped alias", `{env="produc\x74ion"}`, `{env="prod"}`},
		{"value in another matcher is kept", `{env="production", app="production"}`, `{env="prod", app="production"}`},

		// Regex matchers: a plain alternation of literals only.
		{"regex alternation", `{env=~"production|staging"}`, `{env=~"prod|stage"}`},
		{"regex mixed with canonical", `{env=~"production|prod"}`, `{env=~"prod|prod"}`},
		{"negated regex", `{env!~"staging|dev"}`, `{env!~"stage|dev"}`},
		{"regex with a metacharacter", `{env=~"production|prod.*"}`, `{env=~"production|prod.*"}`},
		{"regex wildcard", `{env=~".+"}`, `{env=~".+"}`},
		{"regex group", `{env=~"(production|staging)"}`, `{env=~"(prod|stage)"}`},
		{"regex non-capturing group", `{env=~"(?:production|staging)"}`, `{env=~"(?:prod|stage)"}`},
		{"regex group with a metacharacter", `{env=~"(production|prod.*)"}`, `{env=~"(production|prod.*)"}`},
		{"regex nested group", `{env=~"((production)|staging)"}`, `{env=~"((production)|staging)"}`},

		// Metric, binary and nested queries.
		{"range aggregation", `sum by (env) (count_over_time({env="production"}[5m]))`, `sum by (env) (count_over_time({env="prod"}[5m]))`},
		{"two selectors", `sum(rate({env="production"}[1m])) / sum(rate({env="staging"}[1m]))`, `sum(rate({env="prod"}[1m])) / sum(rate({env="stage"}[1m]))`},
		{"selector with a line filter", `{env="production"} |= "production"`, `{env="prod"} |= "production"`},

		// Label filters written before any label-changing stage.
		{"label filter", `{app="x"} | env="staging"`, `{app="x"} | env="stage"`},
		{"label filter neq", `{app="x"} | env!="production"`, `{app="x"} | env!="prod"`},
		{"label filter chain", `{app="x"} | env="staging" or env="production"`, `{app="x"} | env="stage" or env="prod"`},
		{"label filter and", `{app="x"} | app="y" and env="live"`, `{app="x"} | app="y" and env="prod"`},
		{"label filter after a line filter", `{app="x"} |= "a" | env="staging"`, `{app="x"} |= "a" | env="stage"`},
		{"label filter regex", `{app="x"} | env=~"production|staging"`, `{app="x"} | env=~"prod|stage"`},
		{"label filter behind json", `{app="x"} | json | env="staging"`, `{app="x"} | json | env="stage"`},
		{"label filter behind logfmt", `{app="x"} | logfmt | env="staging"`, `{app="x"} | logfmt | env="stage"`},
		{"label filter behind regexp, pattern and unpack", `{app="x"} | regexp "(?P<a>x)" | pattern "<b>" | unpack | env="live"`, `{app="x"} | regexp "(?P<a>x)" | pattern "<b>" | unpack | env="prod"`},
		{"label filter behind label_format", `{app="x"} | label_format env=other | env="staging"`, `{app="x"} | label_format env=other | env="staging"`},
		{"label filter behind drop", `{app="x"} | drop a | env="staging"`, `{app="x"} | drop a | env="stage"`},
		{"label filter behind keep", `{app="x"} | keep env | env="staging"`, `{app="x"} | keep env | env="stage"`},
		{"label_format of another name", `{app="x"} | label_format a=b | env="staging"`, `{app="x"} | label_format a=b | env="stage"`},
		{"label_format with a template", `{app="x"} | label_format env="{{.a}}" | env="staging"`, `{app="x"} | label_format env="{{.a}}" | env="staging"`},
		{"label_format blocks the underscore name", `{app="x"} | label_format env=other | deployment_environment="staging"`, `{app="x"} | label_format env=other | deployment_environment="staging"`},
		{"label_format list", `{app="x"} | label_format a=b, env=c | env="staging"`, `{app="x"} | label_format a=b, env=c | env="staging"`},
		{"filter before label_format", `{app="x"} | env="staging" | label_format env=c | env="live"`, `{app="x"} | env="stage" | label_format env=c | env="live"`},
		{"parenthesised filters", `{app="x"} | (env="staging" or env="live") and a="b"`, `{app="x"} | (env="stage" or env="prod") and a="b"`},
		{"nested parentheses", `{app="x"} | ((env="staging"))`, `{app="x"} | ((env="stage"))`},
		{"comma and juxtaposition", `{app="x"} | a="1", env="staging" b="2" env!="live"`, `{app="x"} | a="1", env="stage" b="2" env!="prod"`},
		{"number filters around", `{app="x"} | status>=500 and env="staging" and took<1.5s`, `{app="x"} | status>=500 and env="stage" and took<1.5s`},
		{"ip filter around", `{app="x"} | addr=ip("10.0.0.0/8") and env="staging"`, `{app="x"} | addr=ip("10.0.0.0/8") and env="stage"`},
		{"drop matcher", `{app="x"} | drop env="staging"`, `{app="x"} | drop env="stage"`},
		{"drop list with a matcher", `{app="x"} | drop a, env="staging", b`, `{app="x"} | drop a, env="stage", b`},
		{"drop regex matcher", `{app="x"} | drop env=~"staging|stg"`, `{app="x"} | drop env=~"stage|stage"`},
		{"keep matcher", `{app="x"} | keep env!="live"`, `{app="x"} | keep env!="prod"`},
		{"label_replace", `label_replace(sum by (env) (rate({env="production"}[1m])), "e", "$1", "env", "(.*)")`, `label_replace(sum by (env) (rate({env="prod"}[1m])), "e", "$1", "env", "(.*)")`},
		{"topk over a filter", `topk(3, sum by (app) (rate({env="staging"} | json | env="live" [5m])))`, `topk(3, sum by (app) (rate({env="stage"} | json | env="prod" [5m])))`},
		{"offset and grouping", `sum by (env) (count_over_time({env="staging"}[5m] offset 1h)) or sum(rate({env="live"}[1m]))`, `sum by (env) (count_over_time({env="stage"}[5m] offset 1h)) or sum(rate({env="prod"}[1m]))`},
		{"unwrap", `sum(avg_over_time({env="staging"} | json | unwrap took | env="live" [5m]))`, `sum(avg_over_time({env="stage"} | json | unwrap took | env="prod" [5m]))`},
		{"label filter behind line_format", `{app="x"} | line_format "{{.a}}" | env="staging"`, `{app="x"} | line_format "{{.a}}" | env="stage"`},
		{"json extraction is not a filter", `{app="x"} | json env="staging"`, `{app="x"} | json env="staging"`},
		{"label_format value is not a filter", `{app="x"} | label_format env="staging"`, `{app="x"} | label_format env="staging"`},

		{"numeric comparison", `{app="x"} | env=="staging"`, `{app="x"} | env=="staging"`},
		{"a selector inside a filter text", `{app="x"} | json | a="b" or {env="production"} | env="staging"`, `{app="x"} | json | a="b" or {env="prod"} | env="stage"`},

		// Strings are never read as selectors.
		{"selector text in a string", `{app="x"} |= "{env=\"production\"}"`, `{app="x"} |= "{env=\"production\"}"`},
		{"selector text in a raw string", "{app=\"x\"} |= `{env=\"production\"}`", "{app=\"x\"} |= `{env=\"production\"}`"},
		{"brace in a string", `{app="a{b", env="production"}`, `{app="a{b", env="prod"}`},
		{"alias in a line filter only", `{app="x"} |= "production" != "staging"`, `{app="x"} |= "production" != "staging"`},

		// Text that is not a plain selector is left alone.
		{"unterminated selector", `{env="production"`, `{env="production"`},
		{"unterminated string", `{env="production`, `{env="production`},
		{"matcher without a value", `{env=production}`, `{env=production}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, changed := tr.translate(tc.in, testVLField)
			if got != tc.want {
				t.Fatalf("translate(%s)\n got  %s\n want %s", tc.in, got, tc.want)
			}
			if changed != (tc.in != tc.want) {
				t.Fatalf("changed = %v for %s -> %s", changed, tc.in, got)
			}
			// The checked translation, the one the request path runs, agrees for a query the parser reads, and
			// leaves any other text as sent.
			checked, outcome := tr.translateChecked(tc.in, testVLField)
			if _, err := logql.Parse(tc.in); err != nil {
				if checked != tc.in || outcome != fieldValueUnchanged {
					t.Fatalf("a text the parser rejects changed: %q -> %q (%s)", tc.in, checked, outcome)
				}
				return
			}
			wantOutcome := fieldValueUnchanged
			if tc.in != tc.want {
				wantOutcome = fieldValueTranslated
			}
			if checked != tc.want || outcome != wantOutcome {
				t.Fatalf("translateChecked(%s)\n got  %s (%q)\n want %s (%q)", tc.in, checked, outcome, tc.want, wantOutcome)
			}
		})
	}
}

// A nil table translates nothing.
func TestFieldValueTranslation_NilTable(t *testing.T) {
	var tr *fieldValueTranslation
	if got, changed := tr.translate(`{env="production"}`, testVLField); changed || got != `{env="production"}` {
		t.Fatalf("got %q, %v", got, changed)
	}
}

func translationProxy(t *testing.T) *Proxy {
	t.Helper()
	translateOTel := true
	return newGuardTestProxy(t, Config{
		BackendURL: "http://127.0.0.1:1",
		FieldMappings: []FieldMapping{
			{VLField: "deployment.environment", LokiLabel: "env"},
			{VLField: "deployment.environment", LokiLabel: "deployment_environment"},
		},
		TranslateOTel:         &translateOTel,
		FieldValueTranslation: envTranslation,
	})
}

// serveTranslated runs the request middleware over a request and returns the query and match[] values the handler
// behind it reads.
func serveTranslated(t *testing.T, p *Proxy, query string, match ...string) (string, []string) {
	t.Helper()
	form := url.Values{}
	if query != "" {
		form.Set("query", query)
	}
	for _, m := range match {
		form.Add("match[]", m)
	}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
	var gotQuery string
	var gotMatch []string
	p.lowercaseQueryKeywords(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.FormValue("query")
		gotMatch = r.Form["match[]"]
		if q := r.URL.Query().Get("query"); q != gotQuery {
			t.Errorf("the URL query %q differs from the form query %q", q, gotQuery)
		}
	})(httptest.NewRecorder(), req)
	return gotQuery, gotMatch
}

// The request middleware translates the query and every match[] selector before a handler reads them, through the
// label translator: the Loki name env (a field mapping) and the underscore name both reach deployment.environment.
// conformance: field-value-translation
func TestFieldValueTranslation_RequestMiddleware(t *testing.T) {
	p := translationProxy(t)
	for _, tc := range []struct{ in, want string }{
		{`{env="production"}`, `{env="prod"}`},
		{`{deployment_environment="staging"} |= "x"`, `{deployment_environment="stage"} |= "x"`},
		{`sum(count_over_time({env=~"production|staging"}[5m]))`, `sum(count_over_time({env=~"prod|stage"}[5m]))`},
		{`{env="prod"}`, `{env="prod"}`},
		{`{app="production"}`, `{app="production"}`},
	} {
		if got, _ := serveTranslated(t, p, tc.in); got != tc.want {
			t.Errorf("query %s\n got  %s\n want %s", tc.in, got, tc.want)
		}
	}
	_, match := serveTranslated(t, p, "", `{env="production"}`, `{app="x"}`, `{app="x", env!="staging"}`)
	if want := []string{`{env="prod"}`, `{app="x"}`, `{app="x", env!="stage"}`}; strings.Join(match, "|") != strings.Join(want, "|") {
		t.Errorf("match[] = %v, want %v", match, want)
	}
}

// A query the validation rejects is never changed: the error answer names the text as sent, with Loki's position.
// conformance: field-value-translation
func TestFieldValueTranslation_RejectedQueryIsLeftAsSent(t *testing.T) {
	p := translationProxy(t)
	for _, in := range []string{
		`{env="production"} |= `,
		`{env="production"} | json |`,
		`sum(count_over_time({env="production"}[5m]) by`,
		`{env="production"`,
	} {
		if cachedQueryValidation(in).msg == "" {
			t.Fatalf("%s must be a query the validation rejects", in)
		}
		if got, _ := serveTranslated(t, p, in); got != in {
			t.Errorf("a rejected query changed:\n got  %s\n want %s", got, in)
		}
	}
}

// Without a table the middleware changes nothing.
func TestFieldValueTranslation_NoTableChangesNothing(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://127.0.0.1:1"})
	if got, _ := serveTranslated(t, p, `{env="production"}`); got != `{env="production"}` {
		t.Fatalf("got %s", got)
	}
}

// A New with an ambiguous table fails at startup, naming the flag.
func TestNew_RejectsAnInvalidFieldValueTranslation(t *testing.T) {
	_, err := New(Config{BackendURL: "http://127.0.0.1:1", FieldValueTranslation: `[{"vl_field":"f","classes":[{"canonical":"a","aliases":["x"]},{"canonical":"b","aliases":["x"]}]}]`})
	if err == nil || !strings.Contains(err.Error(), "-field-value-translation") {
		t.Fatalf("err = %v", err)
	}
}

// A query sent with the long spelling reaches VictoriaLogs with the canonical value, through the real routes: log
// query, metric query and series. A query with the canonical value reaches it byte for byte as it does without a table.
// conformance: field-value-translation, quality/field-value-translation-aliases
func TestFieldValueTranslation_VictoriaLogsReceivesTheCanonicalValue(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		seen = append(seen, r.URL.Path+"?"+r.Form.Get("query")+r.Form.Get("filter"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"values":[]}`)
	}))
	defer backend.Close()

	newMux := func(table string) *http.ServeMux {
		p, err := New(Config{
			BackendURL:            backend.URL,
			Cache:                 cache.New(time.Millisecond, 10),
			LogLevel:              "error",
			FieldMappings:         []FieldMapping{{VLField: "deployment.environment", LokiLabel: "env"}},
			FieldValueTranslation: table,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		return mux
	}
	end := time.Now().Truncate(time.Minute)
	start := end.Add(-time.Hour)
	call := func(mux *http.ServeMux, route string, params url.Values) {
		params.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		params.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, route+"?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", route, rec.Code, rec.Body.String())
		}
	}
	collect := func(mux *http.ServeMux, query string) []string {
		mu.Lock()
		seen = nil
		mu.Unlock()
		call(mux, "/loki/api/v1/query_range", url.Values{"query": {query}, "step": {"60"}, "limit": {"10"}})
		call(mux, "/loki/api/v1/series", url.Values{"match[]": {query[:strings.Index(query, "}")+1]}}) // series takes a selector only
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}

	withTable := newMux(envTranslation)
	without := newMux("")
	for _, query := range []string{`{env="production"}`, `{env="staging"} |= "x"`} {
		got := strings.Join(collect(withTable, query), "\n")
		if strings.Contains(got, "production") || strings.Contains(got, "staging") {
			t.Errorf("VictoriaLogs received the long spelling for %s:\n%s", query, got)
		}
		if !strings.Contains(got, "prod") && !strings.Contains(got, "stage") {
			t.Errorf("VictoriaLogs received no canonical value for %s:\n%s", query, got)
		}
	}
	// A canonical value changes nothing: the calls of a fresh proxy equal the ones made without a table. (The same
	// proxy would answer from the cache entry that the translated long spelling filled: the reuse this gives.)
	canonical := `{env="prod"}`
	if a, b := collect(newMux(envTranslation), canonical), collect(without, canonical); strings.Join(a, "\n") != strings.Join(b, "\n") {
		t.Errorf("a canonical value changed the calls:\n with table: %v\n without:    %v", a, b)
	}
}

// Inputs that stop a scan half way come back unchanged, and never panic.
func TestFieldValueTranslation_TruncatedAndOddText(t *testing.T) {
	tr := mustParseTranslation(t, envTranslation)
	for _, in := range []string{
		`{app="x"} | env=`,
		`{app="x"} | env="staging" and`,
		`{app="x"} | env="staging" or`,
		`{app="x"} | env="staging` + `"x`,
		`{app="x"} | env=~"prod.+|staging"`,
		`{app="x"} | env=="staging"`,
		`{app="x"} | env >= "staging"`,
		`{app="x"} | `,
		`{app="x"} |`,
		`{app="x"} | env`,
		`{env="staging" "x"}`,
		`{env=staging}`,
		`{env="\q staging"}`,
		`{="staging"}`,
		`{9env="staging"}`,
		`{env="staging",}`,
		"{env=`staging}",
	} {
		got, changed := tr.translate(in, testVLField)
		if changed && got == in {
			t.Errorf("%q reported changed with the same text", in)
		}
		if again, changed2 := tr.translate(got, testVLField); changed2 || again != got {
			t.Errorf("%q is not stable: %q -> %q", in, got, again)
		}
	}
}

// Every route that takes a query reaches VictoriaLogs with the canonical value only: the query, series, labels, label
// values, volume, index, detected fields, patterns and proxy-evaluated metric routes, with the alias in a selector,
// in a label filter behind a parser, in a drop matcher and in a metric expression. A route that makes no VictoriaLogs
// call is not counted as proof.
// conformance: field-value-translation, quality/field-value-translation-aliases
func TestFieldValueTranslation_EveryRouteReachesVictoriaLogsTranslated(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.ParseForm()
		mu.Lock()
		seen = append(seen, r.URL.Path+"?"+r.URL.RawQuery+" "+string(body))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"values":[]}`)
	}))
	defer backend.Close()
	p, err := New(Config{
		BackendURL: backend.URL,
		Cache:      cache.New(time.Millisecond, 10),
		LogLevel:   "error",
		FieldMappings: []FieldMapping{
			{VLField: "deployment.environment", LokiLabel: "env"},
			{VLField: "deployment.environment", LokiLabel: "deployment_environment"},
		},
		FieldValueTranslation: envTranslation,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)

	end := time.Now().Truncate(time.Minute)
	start := end.Add(-time.Hour)
	window := func(v url.Values) url.Values {
		v.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		v.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		return v
	}
	logQuery := `{env="production", app="a"} | json | env="staging" | drop env="live"`
	metric := `sum by (level) (count_over_time({env=~"production|staging"} | json | env!="live" [5m]))`
	routes := []struct {
		name, path string
		params     url.Values
	}{
		{"query_range log", "/loki/api/v1/query_range", window(url.Values{"query": {logQuery}, "limit": {"5"}})},
		{"query_range metric", "/loki/api/v1/query_range", window(url.Values{"query": {metric}, "step": {"60"}})},
		{"query instant", "/loki/api/v1/query", url.Values{"query": {metric}, "time": {strconv.FormatInt(end.UnixNano(), 10)}}},
		{"series", "/loki/api/v1/series", window(url.Values{"match[]": {`{env="production"}`}})},
		{"labels", "/loki/api/v1/labels", window(url.Values{"query": {`{env="production"}`}})},
		{"label values", "/loki/api/v1/label/app/values", window(url.Values{"query": {`{env="staging"}`}})},
		{"index stats", "/loki/api/v1/index/stats", window(url.Values{"query": {`{env="production"}`}})},
		{"index volume", "/loki/api/v1/index/volume", window(url.Values{"query": {`{env="production"}`}})},
		{"index volume_range", "/loki/api/v1/index/volume_range", window(url.Values{"query": {`{env="production"}`}, "step": {"60"}})},
		{"detected fields", "/loki/api/v1/detected_fields", window(url.Values{"query": {`{env="production"}`}})},
		{"detected labels", "/loki/api/v1/detected_labels", window(url.Values{"query": {`{env="production"}`}})},
		{"patterns", "/loki/api/v1/patterns", window(url.Values{"query": {`{env="production"}`}, "step": {"60"}})},
	}
	withCalls := 0
	for _, route := range routes {
		mu.Lock()
		seen = nil
		mu.Unlock()
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, route.path+"?"+route.params.Encode(), nil))
		mu.Lock()
		calls := append([]string(nil), seen...)
		mu.Unlock()
		all := strings.Join(calls, "\n")
		for _, long := range []string{"production", "staging", "live"} {
			if strings.Contains(all, long) {
				t.Errorf("%s: VictoriaLogs received the long spelling %q (status %d):\n%s", route.name, long, rec.Code, all)
			}
		}
		if strings.Contains(all, "prod") || strings.Contains(all, "stage") {
			withCalls++
		}
	}
	if withCalls < 8 {
		t.Fatalf("only %d of %d routes made a VictoriaLogs call with a canonical value", withCalls, len(routes))
	}
}

// The translation of a query is memoised, and the memo follows a reload of the field mappings: a name that no longer
// resolves to the configured field is no longer translated, and one that now does is. The memo stays bounded.
// conformance: field-value-translation
func TestFieldValueTranslation_MemoFollowsAMappingReload(t *testing.T) {
	p := translationProxy(t)
	query := `{env="production"}`
	for i := 0; i < 3; i++ { // the second and third are memo hits
		if got, _ := serveTranslated(t, p, query); got != `{env="prod"}` {
			t.Fatalf("round %d: got %s", i, got)
		}
	}
	p.ReloadFieldMappings([]FieldMapping{{VLField: "other.field", LokiLabel: "env"}})
	if got, _ := serveTranslated(t, p, query); got != query {
		t.Fatalf("after the reload env is not the configured field: got %s", got)
	}
	p.ReloadFieldMappings([]FieldMapping{{VLField: "deployment.environment", LokiLabel: "env"}})
	if got, _ := serveTranslated(t, p, query); got != `{env="prod"}` {
		t.Fatalf("after a second reload: got %s", got)
	}
	for i := 0; i < fieldValueMemoMaxSize+50; i++ {
		serveTranslated(t, p, fmt.Sprintf(`{env="production", app="a%d"}`, i))
	}
	if size := p.fieldValueMemoSize.Load(); size > fieldValueMemoMaxSize {
		t.Fatalf("the memo holds %d entries, at most %d", size, fieldValueMemoMaxSize)
	}
}
