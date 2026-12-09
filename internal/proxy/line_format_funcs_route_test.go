package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// lineFormatBackend is a VictoriaLogs that answers one row, and the queries it was asked. A `| format "<text>"` pipe
// it receives is run like VictoriaLogs runs it: the line becomes the text, `<app>` read as the field, and the stored
// line goes to _lvp_line when the query copied it.
type lineFormatBackend struct {
	*httptest.Server
	mu      sync.Mutex
	queries []string
}

func newLineFormatBackend(t *testing.T) *lineFormatBackend {
	t.Helper()
	b := &lineFormatBackend{}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		b.mu.Lock()
		b.queries = append(b.queries, q)
		b.mu.Unlock()
		msg, extra := "hello world", ""
		if i := strings.Index(q, `| format "`); i >= 0 {
			rest := q[i+len(`| format "`):]
			if j := strings.Index(rest, `"`); j >= 0 {
				msg = strings.ReplaceAll(rest[:j], "<app>", "web")
			}
			if strings.Contains(q, "_lvp_line") {
				extra = `,"_lvp_line":"hello world"`
			}
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		fmt.Fprintf(w, `{"_time":"2026-01-01T00:00:01.5Z","_msg":%q,"_stream":"{app=\"web\"}","app":"web"%s}`+"\n", msg, extra)
	}))
	t.Cleanup(b.Close)
	return b
}

func (b *lineFormatBackend) asked() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.queries...)
}

func lineFormatProxy(t *testing.T, backend *lineFormatBackend, lokiProfile bool) *Proxy {
	t.Helper()
	cfg := Config{BackendURL: backend.URL, Cache: cache.New(time.Minute, 100), CompatCache: cache.New(time.Minute, 100), LogLevel: "error"}
	if lokiProfile {
		cfg.LabelStyle, cfg.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
	return p
}

// lineFormatLines is the lines of a query_range answer.
func lineFormatLines(t *testing.T, res *httptest.ResponseRecorder) []string {
	t.Helper()
	var body struct {
		Data struct {
			Result []struct {
				Values [][]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatalf("%v: %s", err, res.Body)
	}
	var lines []string
	for _, s := range body.Data.Result {
		for _, v := range s.Values {
			lines = append(lines, v[1])
		}
	}
	return lines
}

func lineFormatQueryRange(p *Proxy, query string) *httptest.ResponseRecorder {
	q := url.Values{"query": {query}, "start": {"1767225600"}, "end": {"1767225602"}}
	return doCompatProxyRequest(p, "/loki/api/v1/query_range?"+q.Encode(), nil)
}

// A line_format at the end of a pipeline is rendered on the proxy from the stored line: __line__ and __timestamp__
// read it and its time, and VictoriaLogs never sees the template.
// conformance: semantics/line-format-template-functions
func TestLineFormatEntryFunctionsServeATrailingLineFormat(t *testing.T) {
	utcTemplates(t)
	backend := newLineFormatBackend(t)
	p := lineFormatProxy(t, backend, true)
	for query, want := range map[string]string{
		`{app="web"} | line_format "{{ __line__ }}"`:                        "hello world",
		`{app="web"} | line_format "[{{.app}}] {{__line__}}"`:               "[web] hello world",
		`{app="web"} | line_format "{{ __line__ | upper | trunc 5 }}"`:      "HELLO",
		`{app="web"} | line_format "{{ __timestamp__ | unixEpoch }}"`:       "1767225601",
		`{app="web"} | line_format "{{ __timestamp__ | unixEpochMillis }}"`: "1767225601500",
	} {
		res := lineFormatQueryRange(p, query)
		lines := lineFormatLines(t, res)
		if res.Code != http.StatusOK || len(lines) != 1 || lines[0] != want {
			t.Errorf("%s: %d %v, want %q (%s)", query, res.Code, lines, want, res.Body)
		}
	}
	for _, q := range backend.asked() {
		if strings.Contains(q, "format") {
			t.Errorf("VictoriaLogs was asked to run the template: %s", q)
		}
	}
}

// A template that calls a function and whose output a later stage reads (a line filter after it, several of them, a
// label_format value) is run by the proxy (the template pipeline evaluator): the answer holds the template's output,
// as Loki's does, and VictoriaLogs is never asked to run the template. A trailing line_format is rendered on the
// proxy in every profile, and a template of fields only is not affected. A shape the evaluator does not run (a
// json parser with expressions or a logfmt parser with flags after the template) answers Loki's fixed 500 instead of the
// template's text.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestLineFormatFunctionsAreRunWhereVictoriaLogsFormats(t *testing.T) {
	backend := newLineFormatBackend(t)
	for _, loki := range []bool{true, false} {
		p := lineFormatProxy(t, backend, loki)
		for query, want := range map[string]string{
			`{app="web"} | line_format "{{ __line__ | upper }}" |= "HELLO"`:              "HELLO WORLD",
			`{app="web"} | line_format "{{ .app }}" | line_format "{{ __line__ }}"`:      "web",
			`{app="web"} | line_format "{{ __timestamp__ | unixEpoch }}" |= "1"`:         "1767225601",
			`{app="web"} | line_format "{{ .app | upper }}" |= "WEB"`:                    "WEB",
			`{app="web"} | label_format a="{{ .app | upper }}"`:                          "hello world",
			`{app="web"} | label_format a="{{ __line__ }}" | line_format "{{ .a }}"`:     "hello world",
			`{app="web"} | Line_Format "{{ __line__ }}" |= "x"`:                          "",
			`{app="web"} | LINE_FORMAT "{{ __line__ }}" | LINE_FORMAT "{{ .app }}"`:      "web",
			`{app="web"} | LABEL_FORMAT a="{{ trunc 1 .app }}" | line_format "{{ .a }}"`: "w",
			`{app="web"} | line_format "{{ .app }}" |= "web"`:                            "web",
			`{app="web"} | line_format "{{ __line__ }}"`:                                 "hello world",
			`{app="web"} | line_format "{{ __line__ | trunc 5 }}"`:                       "hello",
			`{app="web"} | line_format "{{ __line__ | upper }}" | regexp "(?P<x>.)"`:     "HELLO WORLD",
			`{app="web"} | label_format a="{{ .app | upper }}" | regexp "(?P<x>.)"`:      "hello world",
			`{app="web"} | line_format "{{ __line__ | upper }}" | json x="a"`:            "HELLO WORLD",
			`{app="web"} | label_format a="{{ .app | upper }}" | json y="a"`:             "hello world",
			`{app="web"} | line_format "{{ __line__ | upper }}" | logfmt --strict`:       "HELLO WORLD",
		} {
			res := lineFormatQueryRange(p, query)
			lines := lineFormatLines(t, res)
			if want == "" && res.Code == http.StatusOK && len(lines) == 0 {
				continue
			}
			if res.Code != http.StatusOK || len(lines) != 1 || lines[0] != want {
				t.Errorf("loki profile %v, %s: %d %v, want %q (%s)", loki, query, res.Code, lines, want, res.Body)
			}
		}
	}
	for _, q := range backend.asked() {
		if strings.Contains(q, "format") && templateFunctionAsked(q) {
			t.Errorf("VictoriaLogs was asked to run a template function: %s", q)
		}
	}
}

// templateFunctionAsked is whether a query sent to VictoriaLogs names a template function of the tests.
func templateFunctionAsked(q string) bool {
	for _, name := range []string{"upper", "trunc", "__line__", "__timestamp__", "unixEpoch"} {
		if strings.Contains(q, name) {
			return true
		}
	}
	return false
}

// A template that calls now answers with the time of the request: no answer cache keeps it, so a repeat asks
// VictoriaLogs again and reads the clock again. A template that does not call it is cached as before.
// conformance: semantics/line-format-template-functions
func TestLineFormatNowIsNotCached(t *testing.T) {
	utcTemplates(t)
	saved := templateClock
	t.Cleanup(func() { templateClock = saved })
	backend := newLineFormatBackend(t)
	p := lineFormatProxy(t, backend, true)

	now := int64(1700000000)
	templateClock = func() time.Time { return time.Unix(now, 0).UTC() }
	query := `{app="web"} | line_format "{{ now | unixEpoch }}"`
	first := lineFormatLines(t, lineFormatQueryRange(p, query))
	now = 1700000090
	second := lineFormatLines(t, lineFormatQueryRange(p, query))
	if len(first) != 1 || len(second) != 1 || first[0] != "1700000000" || second[0] != "1700000090" {
		t.Errorf("now: %v then %v, want the clock of each request", first, second)
	}
	if n := len(backend.asked()); n != 2 {
		t.Errorf("a template that calls now asked VictoriaLogs %d times for 2 requests", n)
	}

	// The parser reads keywords in any case, so the check does too.
	now = 1700000000
	backendCalls := len(backend.asked())
	upper := `{app="web"} | LINE_FORMAT "{{ now | unixEpoch }}"`
	first = lineFormatLines(t, lineFormatQueryRange(p, upper))
	now = 1700000090
	second = lineFormatLines(t, lineFormatQueryRange(p, upper))
	if len(first) != 1 || len(second) != 1 || first[0] != "1700000000" || second[0] != "1700000090" || len(backend.asked())-backendCalls != 2 {
		t.Errorf("LINE_FORMAT with now: %v then %v, %d VictoriaLogs calls, want two clocks and 2 calls", first, second, len(backend.asked())-backendCalls)
	}

	before := len(backend.asked())
	plain := `{app="web"} | line_format "{{ __line__ | upper }}"`
	for i := 0; i < 3; i++ {
		if lines := lineFormatLines(t, lineFormatQueryRange(p, plain)); len(lines) != 1 || lines[0] != "HELLO WORLD" {
			t.Fatalf("repeat %d: %v", i, lines)
		}
	}
	if n := len(backend.asked()) - before; n != 1 {
		t.Errorf("a template without now asked VictoriaLogs %d times for 3 identical requests, want 1 (cached)", n)
	}
}

// Live tail renders the same template over each frame: __line__ reads the line of the row and __timestamp__ its time.
// conformance: semantics/line-format-template-functions
func TestLineFormatEntryFunctionsOnTail(t *testing.T) {
	row := `{"_time":"2026-01-01T00:00:01.5Z","_msg":"hello world","_stream":"{app=\"web\"}","app":"web"}`
	backend := newLineFormatBackend(t)
	p := lineFormatProxy(t, backend, true)
	tp := p.newTailPipeline(`{app="web"} | line_format "{{ __line__ | upper }} {{ __timestamp__ | unixEpoch }}"`, false)
	entries, err := p.tailEntries(t.Context(), tp, []byte(row+"\n"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("tail entries %v, %v", entries, err)
	}
	if got := entries[0].value.([]interface{})[1]; got != "HELLO WORLD 1767225601" {
		t.Fatalf("tail line %q (stream %v)", got, entries[0].stream)
	}
}

// templateFunctionOnVictoriaLogs refuses a template that calls a function only where its output reaches the answer:
// the rows are the shapes measured against Loki on a stack (the PR body's table), each a refusal (Loki's 500 where
// VictoriaLogs would print the template's text) or a query sent as it is (its answer equals Loki's without the
// template). Log queries are given as the text backendLogQuery leaves (a trailing line_format already taken out).
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateFunctionRefusedWhereItsOutputReachesTheAnswer(t *testing.T) {
	for q, refused := range map[string]bool{
		// A line filter, a parser or decolorize reads the formatted line; a bytes range function measures it.
		`{app="lf"} | line_format "{{ substr 0 4 __line__ }}" |= "GET"`:                                         true,
		`{app="lf"} | line_format "{{ .env | ToUpper }}" |= "DEV"`:                                              true,
		`count_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" |= "GET" [10m])`:                   true,
		`count_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" | json [10m])`:                     true,
		`count_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" | decolorize [10m])`:               true,
		`bytes_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" [10m])`:                            true,
		`sum by (env) (bytes_rate({app="lf"} | line_format "{{ .env | upper }}" [10m]))`:                        true,
		`count_over_time({app="lf"} | line_format "{{ upper .a }}" | line_format "{{ __line__ }}" |= "A" [1m])`: true,
		// A label_format value that survives to the answer, or that a later stage reads.
		`{app="lf"} | label_format x="{{ .env | upper }}"`:                                                                                                                    true,
		`sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`:                                                                                true,
		`count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m])`:                                                                                             true,
		`topk(1, count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`:                                                                                    true,
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" | x="DEV" [10m]))`:                                                                    true,
		`sum by (env) (sum_over_time({app="lf"} | label_format x="{{ len .env }}" | unwrap x [10m]))`:                                                                         true,
		`{app="lf"} | label_format x="{{ .env | upper }}" | line_format "{{ .x }}"`:                                                                                           true,
		`sum(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m])) / sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`: true,
		// The output no answer reads: sent as it is.
		`count_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" [10m])`:                                     false,
		`sum(count_over_time({app="lf"} | line_format "{{ .env | upper }}" [10m]))`:                                      false,
		`sum by (env) (count_over_time({app="lf"} | line_format "{{ __line__ | upper }}" [10m]))`:                        false,
		`sum by (env) (rate({app="lf"} | label_format y="{{ .env | upper }}" [10m]))`:                                    false,
		`sum without (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`:                      false,
		`{app="lf"} | label_format x="{{ .env | upper }}" | drop x`:                                                      false,
		`{app="lf"} | label_format x="{{ .env | upper }}" | keep app, env`:                                               false,
		`count_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" [10m]) / count_over_time({app="lf"} [10m])`: false,
		`count_over_time({app="lf"} | line_format "{{ upper .a }}" | line_format "{{ .b }}" |= "B" [1m])`:                false,
		`{app="lf"} | line_format "{{ .env }}" |= "dev"`:                                                                 false,
		`{app="lf"} | label_format x="{{ .env }}-1"`:                                                                     false,
		// The later stages: a keep matcher names the label, a rename reads it, a parser may write it again, a template
		// calls __line__; a label_format that replaces it first, a keep that leaves it out.
		`{app="lf"} | label_format x="{{ .env | upper }}" | keep env, x="A"`:                                true,
		`{app="lf"} | label_format x="{{ .env | upper }}" | label_format y=x`:                               true,
		`{app="lf"} | label_format x="{{ .env | upper }}" | logfmt | drop x`:                                true,
		`count_over_time({app="lf"} | line_format "{{ upper .a }}" | label_format y="{{ __line__ }}" [1m])`: true,
		`{app="lf"} | label_format x="{{ .env | upper }}" | label_format x="{{ .app }}"`:                    false,
		`{app="lf"} | label_format x="{{ .env | upper }}" | keep app`:                                       false,
		`{app="lf"} | label_format x="{{ .env | upper }}" | keep app, env="dev"`:                            false,
		// The aggregations around: sort and topk keep every label, a range grouping and a label_replace under a by
		// do not keep the template's label.
		`sort(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [1m]))`:                                                   true,
		`topk by (env) (1, count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [1m]))`:                                      true,
		`sum by (env) (label_replace(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [1m]), "y", "$1", "env", "(.*)"))`: false,
		`max_over_time({app="lf"} | label_format x="{{ .env | upper }}" | unwrap n [1m]) by (env)`:                                       false,
		`sum(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) > 0)`:                                               false,
		// A join of two vectors reads the labels it matches on: every label, the on() list, all but the ignoring() list.
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) / count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`: true,
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) / count_over_time({app="lf"} [10m]))`:                                       true,
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) / on(env) count_over_time({app="lf"} [10m]))`:                               false,
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) / ignoring(x) count_over_time({app="lf"} [10m]))`:                           false,
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) / on(x) count_over_time({app="lf"} [10m]))`:                                 true,
		// An operand the evaluator runs (an unwrap, a label_replace over one) is asked alone with every label.
		`sum by (env) (sum_over_time({app="lf"} | label_format x="{{ .env | upper }}" | unwrap n [10m]) / count_over_time({app="lf"} [10m]))`:                                 true,
		`sum by (env) (label_replace(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]), "y", "$1", "env", "(.*)") / count_over_time({app="lf"} [10m]))`: true,
	} {
		if got := templateFunctionOnVictoriaLogs(q) != nil; got != refused {
			t.Errorf("%s: refused %v, want %v", q, got, refused)
		}
	}
}

// The refusal sits in the one translation every route reads (translateQueryOpts): the log query of a live tail with a
// stage after a template that calls a function answers Loki's fixed 500. A metric query the template pipeline
// evaluator runs, a json parser with expressions after the template included, and a binary operation over one, is
// answered on both endpoints, VictoriaLogs asked for the lines before the template only.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateFunctionRefusedOnEveryRoute(t *testing.T) {
	backend := newLineFormatBackend(t)
	p := lineFormatProxy(t, backend, true)
	parsed := `sum by (x) (count_over_time({app="web"} | label_format x="{{ len .app }}" | json y="a" | drop __error__ [1m]))`
	for _, req := range []string{
		"/loki/api/v1/query?" + url.Values{"query": {parsed}, "time": {"1767225602"}}.Encode(),
		"/loki/api/v1/query_range?" + url.Values{"query": {parsed}, "start": {"1767225600"}, "end": {"1767225602"}, "step": {"1"}}.Encode(),
	} {
		if res := doCompatProxyRequest(p, req, nil); res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"x":"3"`) {
			t.Errorf("%s: %d %s", req, res.Code, res.Body)
		}
	}
	for _, q := range backend.asked() {
		if strings.Contains(q, "web") && strings.Contains(q, "json") {
			t.Errorf("VictoriaLogs was asked for the stages after the template: %s", q)
		}
	}
	metric := `sum by (x) (count_over_time({app="web"} | label_format x="{{ __line__ | upper | trunc 3 }}" [1m]))`
	for _, req := range []string{
		"/loki/api/v1/query?" + url.Values{"query": {metric}, "time": {"1767225602"}}.Encode(),
		"/loki/api/v1/query_range?" + url.Values{"query": {metric}, "start": {"1767225600"}, "end": {"1767225602"}, "step": {"1"}}.Encode(),
	} {
		res := doCompatProxyRequest(p, req, nil)
		if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"x":"HEL"`) {
			t.Errorf("%s: %d %s", req, res.Code, res.Body)
		}
	}
	// A range function over a label the template writes, unwrapped: the label's value, the label left out.
	unwrapped := `sum_over_time({app="web"} | label_format x="{{ len .app }}" | unwrap x [1m])`
	for _, req := range []string{
		"/loki/api/v1/query?" + url.Values{"query": {unwrapped}, "time": {"1767225602"}}.Encode(),
		"/loki/api/v1/query_range?" + url.Values{"query": {unwrapped}, "start": {"1767225600"}, "end": {"1767225602"}, "step": {"1"}}.Encode(),
	} {
		res := doCompatProxyRequest(p, req, nil)
		if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `,"3"]`) || strings.Contains(res.Body.String(), `"x":`) {
			t.Errorf("%s: %d %s", req, res.Code, res.Body)
		}
	}
	// The sides disagree on x: Loki finds no pair, and neither does the join of the operands the evaluator answers.
	binary := `count_over_time({app="web"} | label_format x="{{ .app | upper }}" [1m]) / count_over_time({app="web"} [1m])`
	for _, req := range []string{
		"/loki/api/v1/query?" + url.Values{"query": {binary}, "time": {"1767225602"}}.Encode(),
		"/loki/api/v1/query_range?" + url.Values{"query": {binary}, "start": {"1767225600"}, "end": {"1767225602"}, "step": {"1"}}.Encode(),
	} {
		res := doCompatProxyRequest(p, req, nil)
		if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"result":[]`) {
			t.Errorf("%s: %d %s", req, res.Code, res.Body)
		}
	}
	for _, q := range backend.asked() {
		if strings.Contains(q, "format") && templateFunctionAsked(q) {
			t.Errorf("VictoriaLogs was asked to run a template function: %s", q)
		}
	}
	// The translation refuses a stage after the template for any route that did not decide the query whole; the live
	// tail marks its request decided and keeps main's translation (TestTailKeepsMainForAStageAfterAFunctionTemplate).
	if _, err := p.translateLogResponseQuery(t.Context(), `{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`); err == nil {
		t.Error("a query with a template VictoriaLogs would print was translated")
	}
	if _, err := p.translateLogResponseQuery(withTemplatesChecked(t.Context()), `{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`); err != nil {
		t.Errorf("the tail's translation was refused: %v", err)
	}
	if _, err := p.translateLogResponseQuery(t.Context(), `{app="web"} | line_format "{{ __line__ | upper }}"`); err != nil {
		t.Errorf("a trailing line_format the proxy renders was refused: %v", err)
	}
}

// The handlers decide the refusal once for the whole query (templateRootRefusal) and mark the request, so an operand
// translated alone (a binary side, a label_replace or post-aggregation operand) is not refused for a label its
// enclosing aggregation drops. The rows were measured against Loki on a stack: main answered them as Loki does.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateFunctionRefusalIsDecidedAtTheRoot(t *testing.T) {
	backend := newLineFormatBackend(t)
	p := lineFormatProxy(t, backend, true)
	for _, q := range []string{
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) / on(env) count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`,
		`sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) * 2)`,
		`sum(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]) > 0)`,
	} {
		if err := p.templateRootRefusal(t.Context(), q, false); err != nil {
			t.Errorf("%s: refused at the root: %v", q, err)
		}
	}
	operand := `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m])`
	if _, err := p.translateQueryWithContext(t.Context(), operand); err == nil {
		t.Error("an operand alone, with no decision at the root, was not refused")
	}
	if _, err := p.translateQueryWithContext(withTemplatesChecked(t.Context()), operand); err != nil {
		t.Errorf("an operand of a request decided at the root was refused: %v", err)
	}
	// The root decides a log query from the text it sends: a trailing line_format the proxy renders is not refused, a
	// log query that keeps a template VictoriaLogs would print is; an instant log query answers Loki's instant error.
	if err := p.templateRootRefusal(t.Context(), `{app="lf"} | line_format "{{ __line__ | trunc 3 }}"`, false); err != nil {
		t.Errorf("trailing line_format: %v", err)
	}
	if err := p.templateRootRefusal(t.Context(), `{app="lf"} | label_format x="{{ .env | upper }}"`, false); err == nil {
		t.Error("a label_format the answer keeps was not refused")
	}
	err := p.templateRootRefusal(t.Context(), `{app="lf"} | label_format x="{{ .env | upper }}"`, true)
	if e, ok := lokierr.As(err); !ok || e.Status() != http.StatusBadRequest || !strings.Contains(e.Text(), "log queries are not supported as an instant query type") {
		t.Errorf("instant log query: %v", err)
	}
	// Through the route: the binary row reaches VictoriaLogs instead of the refusal.
	before := len(backend.asked())
	q := url.Values{"query": {`sum by (env) (count_over_time({app="web"} | label_format x="{{ .app | upper }}" [1m]) * 2)`}, "start": {"1767225600"}, "end": {"1767225602"}, "step": {"1"}}
	if res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+q.Encode(), nil); len(backend.asked()) == before {
		t.Errorf("the binary row was refused before VictoriaLogs: %d %s", res.Code, res.Body)
	}
}

// The fence's reading of a log query from its tree (logQueryTemplateRefused) and the handlers' reading of the text
// they send (templateRootRefusal, after backendLogQuery) agree on every log row of the refusal table.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestLogQueryTemplateRefusedMatchesTheRoot(t *testing.T) {
	backend := newLineFormatBackend(t)
	p := lineFormatProxy(t, backend, true)
	for _, q := range []string{
		`{app="lf"} | line_format "{{ __line__ | trunc 3 }}"`,
		`{app="lf"} | line_format "{{ __line__ | trunc 3 }}" |= "x"`,
		`{app="lf"} | line_format "{{ .a | upper }}" | line_format "{{ .b }}"`,
		`{app="lf"} | line_format "{{ .a }}" | line_format "{{ __line__ | upper }}"`,
		`{app="lf"} | line_format "{{ upper .a }}" | json`,
		`{app="lf"} | line_format "{{ upper .a }}" | decolorize`,
		`{app="lf"} | line_format "{{ upper .a }}" | label_format y="{{ __line__ }}"`,
		`{app="lf"} | label_format x="{{ .env | upper }}"`,
		`{app="lf"} | label_format x="{{ .env | upper }}" | drop x`,
		`{app="lf"} | label_format x="{{ .env | upper }}" | line_format "{{ .x }}"`,
		`{app="lf"} | line_format "{{ .a }}" |= "x"`,
		`{app="lf"} | json | line_format "{{ .a | lower }}" | keep a`,
	} {
		lq, err := parsedLogQuery(q)
		if err != nil {
			t.Fatal(err)
		}
		root := p.templateRootRefusal(t.Context(), q, false) != nil
		if tree := logQueryTemplateRefused(lq); tree != root {
			t.Errorf("%s: tree %v, root %v", q, tree, root)
		}
	}
}
