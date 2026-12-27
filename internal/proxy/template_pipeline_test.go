package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// templateRowsBackend is a VictoriaLogs that answers its rows as /select/logsql/query does: those in [start, end), by
// time in the query's sort order, at most limit of them. status, when set, is its answer to every query.
type templateRowsBackend struct {
	*httptest.Server
	rows   []templateBackendRow
	status int
	calls  atomic.Int64
}

type templateBackendRow struct {
	ns  int64
	msg string
	app string
}

func newTemplateRowsBackend(t testing.TB, rows []templateBackendRow) *templateRowsBackend {
	t.Helper()
	b := &templateRowsBackend{rows: rows}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if b.status != 0 && strings.HasPrefix(r.URL.Path, "/select/") {
			b.calls.Add(1)
			http.Error(w, "backend broke", b.status)
			return
		}
		if r.URL.Path != "/select/logsql/query" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
			return
		}
		b.calls.Add(1)
		if b.status != 0 {
			http.Error(w, "backend broke", b.status)
			return
		}
		from, to := templateBackendTime(r.Form.Get("start"), math.MinInt64), templateBackendTime(r.Form.Get("end"), math.MaxInt64)
		var out []templateBackendRow
		for _, row := range b.rows {
			if row.ns >= from && row.ns <= to {
				out = append(out, row)
			}
		}
		desc := strings.Contains(r.Form.Get("query"), "_time desc")
		sort.SliceStable(out, func(i, j int) bool {
			if desc {
				return out[i].ns > out[j].ns
			}
			return out[i].ns < out[j].ns
		})
		var limit int
		if _, err := fmt.Sscan(r.Form.Get("limit"), &limit); err == nil && limit > 0 && len(out) > limit {
			out = out[:limit]
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		var body bytes.Buffer
		for _, row := range out {
			ts := time.Unix(0, row.ns).UTC().Format(time.RFC3339Nano)
			fmt.Fprintf(&body, `{"_time":%q,"_msg":%q,"_stream":"{app=\"%s\"}","app":%q}`+"\n", ts, row.msg, row.app, row.app)
		}
		_, _ = w.Write(body.Bytes())
	}))
	t.Cleanup(b.Close)
	return b
}

// templateBackendTime reads a VictoriaLogs time bound (nanoseconds or RFC 3339), or empty.
func templateBackendTime(raw string, empty int64) int64 {
	if raw == "" {
		return empty
	}
	if ns, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return ns
	}
	ts, _ := time.Parse(time.RFC3339Nano, raw)
	return ts.UnixNano()
}

func templateTestProxy(t *testing.T, backend string, configure func(*Config)) *Proxy {
	t.Helper()
	cfg := Config{BackendURL: backend, Cache: cache.New(time.Minute, 100), CompatCache: cache.New(time.Minute, 100), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	if configure != nil {
		configure(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
	return p
}

// templateLogLines is the lines of a streams answer in time order (newest first unless forward).
func templateLogLines(t *testing.T, body []byte, forward bool) []string {
	t.Helper()
	var r struct {
		Data struct {
			Result []struct {
				Values [][]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	type entry struct{ ts, line string }
	var entries []entry
	for _, s := range r.Data.Result {
		for _, v := range s.Values {
			entries = append(entries, entry{v[0], v[1]})
		}
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if forward {
			return entries[i].ts < entries[j].ts
		}
		return entries[i].ts > entries[j].ts
	})
	lines := make([]string, len(entries))
	for i, e := range entries {
		lines[i] = e.line
	}
	return lines
}

func templateLogRequest(query string, limit int, forward bool) string {
	direction := "backward"
	if forward {
		direction = "forward"
	}
	return "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {"1767225600"}, "end": {"1767225700"},
		"limit": {fmt.Sprint(limit)}, "direction": {direction}}.Encode()
}

// The shapes the evaluator answers and the ones it leaves to the refusal: a log query or a range aggregation of one
// (count, rate, bytes) under sum, avg, min, max, count, topk or bottomk, whose stages from the first template that
// calls a function are a line_format, a label_format, a line filter, a leaf label filter, a drop, a keep or a
// decolorize. Loki's optimizer leaves out a line_format no line filter or parser reads under a function that does
// not measure the line, so the split comes after it.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelinePlanShapes(t *testing.T) {
	for q, want := range map[string]string{
		`{app="a"} | line_format "{{ upper .a }}" | json foo="bar"`:                                               `{app="a"}`,
		`{app="a"} | line_format "{{ upper .a }}" | logfmt --strict`:                                              `{app="a"}`,
		`{app="a"} | line_format "{{ upper .a }}" | regexp "(?P<x>.)"`:                                            `{app="a"}`,
		`{app="a"} | line_format "{{ upper .a }}" |= "A"`:                                                         `{app="a"}`,
		`{app="a"} |= "x" | label_format y=app | label_format x="{{ upper .app }}" | x > 1 | drop y | decolorize`: `{app="a"} |= "x" | label_format y=app`,
		`sum by (x) (count_over_time({app="a"} | label_format x="{{ upper .app }}" [1m]))`:                        `{app="a"}`,
		`topk(2, avg(rate({app="a"} | label_format x="{{ upper .app }}" [1m])))`:                                  `{app="a"}`,
		`count_over_time({app="a"} | line_format "{{ upper .a }}" | label_format x="{{ upper .app }}" [1m])`:      `{app="a"}`,
		`bytes_rate({app="a"} | line_format "{{ upper .a }}" [1m])`:                                               `{app="a"}`,
		`count_over_time({app="a"} | label_format x="{{ upper .app }}" | ip("10.0.0.1")!="" [1m])`:                "",
		`{app="a"} | line_format "{{ .a }}"`:                                                                      "",
		`{app="a"} | line_format "{{ upper .a }}" | json`:                                                         `{app="a"}`,
		`sum_over_time({app="a"} | label_format x="{{ len .app }}" | unwrap x [1m])`:                              `{app="a"}`,
		`count_over_time({app="a"} | label_format x="{{ upper .app }}" [1m] offset 1m)`:                           `{app="a"}`,
		`count_over_time({app="a"} | label_format x="{{ upper .app }}" [1m]) by (x)`:                              "",
		`sort(count_over_time({app="a"} | label_format x="{{ upper .app }}" [1m]))`:                               `{app="a"}`,
		`count_over_time({app="a"} | label_format x="{{ upper .app }}" [1m]) / count_over_time({app="a"}[1m])`:    "",
		`{app="a"} | label_format x="{{ upper .app }}" | x="a" or x="b"`:                                          `{app="a"}`,
		`{app="a"} | label_format x="{{ upper .app }}" | x > "1x"`:                                                "",
	} {
		plan := templatePipelinePlanOf(q, false)
		got := ""
		if plan != nil {
			got = plan.prefix
		}
		if got != want {
			t.Errorf("%s: prefix %q, want %q", q, got, want)
		}
	}
	if templatePipelinePlanOf(`{app="a"} | label_format x="{{ upper .app }}"`, true) != nil {
		t.Error("an instant log query was planned")
	}
	if templatePipelinePlanOf(`{app="a"`, false) != nil {
		t.Error("a query that does not parse was planned")
	}
	// The optimizer's rule: a line_format before a line filter stays, one before a label filter does not.
	if plan := templatePipelinePlanOf(`count_over_time({app="a"} | line_format "{{ .b }}" | label_format x="{{ upper .app }}" | x="A" [1m])`, false); plan == nil || plan.prefix != `{app="a"}` {
		t.Errorf("plan %+v", plan)
	}
	if plan := templatePipelinePlanOf(`count_over_time({app="a"} | line_format "{{ .b }}" | label_format x="{{ upper .app }}" |= "A" [1m])`, false); plan == nil || plan.prefix != `{app="a"} | line_format "{{ .b }}"` {
		t.Errorf("plan %+v", plan)
	}
}

// The prefix is paged until the limit fills or the window ends: a page whose entries all share the time of the page
// before moves past it, in both directions, and each entry is read once.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelinePagesThePrefix(t *testing.T) {
	base := time.Unix(1767225600, 0).UnixNano()
	var rows []templateBackendRow
	for i := 0; i < 5; i++ {
		rows = append(rows, templateBackendRow{ns: base + 10e9, msg: fmt.Sprintf("same %d", i), app: "web"})
	}
	for i := 0; i < 12; i++ {
		msg := "skip"
		if i%3 == 0 {
			msg = "keep"
		}
		rows = append(rows, templateBackendRow{ns: base + int64(20+i)*1e9, msg: fmt.Sprintf("%s %02d", msg, i), app: "web"})
	}
	backend := newTemplateRowsBackend(t, rows)
	p := templateTestProxy(t, backend.URL, nil)
	q := `{app="web"} | line_format "{{ __line__ | upper }}" |= "KEEP"`
	res := doCompatProxyRequest(p, templateLogRequest(q, 3, false), nil)
	if got := templateLogLines(t, res.Body.Bytes(), false); res.Code != http.StatusOK || strings.Join(got, ",") != "KEEP 09,KEEP 06,KEEP 03" {
		t.Fatalf("backward: %d %v", res.Code, got)
	}
	res = doCompatProxyRequest(p, templateLogRequest(q, 10, true), nil)
	if got := templateLogLines(t, res.Body.Bytes(), true); res.Code != http.StatusOK || strings.Join(got, ",") != "KEEP 00,KEEP 03,KEEP 06,KEEP 09" {
		t.Fatalf("forward: %d %v", res.Code, got)
	}
	// Five entries at one time and a page of two: the reader moves past the time it cannot page through.
	same := `{app="web"} | line_format "{{ __line__ | upper }}" |= "SAME"`
	for _, forward := range []bool{false, true} {
		res = doCompatProxyRequest(p, templateLogRequest(same, 2, forward), nil)
		if got := templateLogLines(t, res.Body.Bytes(), forward); res.Code != http.StatusOK || len(got) != 2 {
			t.Errorf("forward %v: %d %v", forward, res.Code, got)
		}
	}
}

// The entries read go on past -manual-range-metric-row-limit page by page (one page in memory); a failure of the routes
// to a page is the answer as the routes gave it; a template output over the proxy's bound fails the request.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineBounds(t *testing.T) {
	base := time.Unix(1767225600, 0).UnixNano()
	var rows []templateBackendRow
	for i := 0; i < 30; i++ {
		rows = append(rows, templateBackendRow{ns: base + int64(i)*1e9, msg: "line", app: "web"})
	}
	backend := newTemplateRowsBackend(t, rows)
	p := templateTestProxy(t, backend.URL, func(c *Config) { c.RangeMetricRowLimit = 10 })
	// A log query reads page by page past the bound, as Loki reads on (owner decision 2026-12-09): the filter keeps none.
	res := doCompatProxyRequest(p, templateLogRequest(`{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`, 20, false), nil)
	if res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"result":[]`) {
		t.Errorf("past the row bound: %d %s", res.Code, res.Body)
	}
	if res := doCompatProxyRequest(p, templateLogRequest(`{app="web"} | line_format "{{ __line__ | upper }}"`, 20, false), nil); res.Code != http.StatusOK || len(templateLogLines(t, res.Body.Bytes(), false)) != 20 {
		t.Errorf("past the row bound, limit 20: %d %s", res.Code, res.Body)
	}
	// A metric read as raw rows splits a read past the bound in time chunks (the raw-row evaluator's reader): the
	// samples it keeps are bounded by the grid, not by the rows read. A read through the routes pages on past it.
	metric := "/loki/api/v1/query?" + url.Values{"query": {`count_over_time({app="web"} | label_format x="{{ __line__ | upper }}" [1m])`}, "time": {"1767225630"}}.Encode()
	if res := doCompatProxyRequest(p, metric, nil); res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"30"`) {
		t.Errorf("metric in chunks: %d %s", res.Code, res.Body)
	}
	paged := "/loki/api/v1/query?" + url.Values{"query": {`count_over_time({app="web"} | drop pod | label_format x="{{ __line__ | upper }}" [1m])`}, "time": {"1767225630"}}.Encode()
	if res := doCompatProxyRequest(p, paged, nil); res.Code != http.StatusOK || !strings.Contains(res.Body.String(), `"30"`) {
		t.Errorf("metric through the routes past the row bound: %d %s", res.Code, res.Body)
	}

	broken := newTemplateRowsBackend(t, rows)
	broken.status = http.StatusBadGateway
	p = templateTestProxy(t, broken.URL, nil)
	res = doCompatProxyRequest(p, templateLogRequest(`{app="web"} | label_format x="{{ upper .app }}"`, 5, false), nil)
	if res.Code < 500 {
		t.Errorf("backend failure: %d %s", res.Code, res.Body)
	}
	// A metric whose stages read labels only asks the metric routes for the prefix's counts: their failure is the answer.
	labelOnly := "/loki/api/v1/query?" + url.Values{"query": {`sum by (x) (count_over_time({app="web"} | label_format x="{{ upper .app }}" [1m]))`}, "time": {"1767225630"}}.Encode()
	if res := doCompatProxyRequest(p, labelOnly, nil); res.Code < 500 {
		t.Errorf("backend failure, label-only metric: %d %s", res.Code, res.Body)
	}

	wide := newTemplateRowsBackend(t, []templateBackendRow{{ns: base, msg: "x", app: "web"}})
	p = templateTestProxy(t, wide.URL, nil)
	res = doCompatProxyRequest(p, templateLogRequest(`{app="web"} | line_format "{{ repeat 70000 __line__ }}" |= "x"`, 5, false), nil)
	if res.Code == http.StatusOK {
		t.Errorf("a template output over the bound was answered: %.200s", res.Body)
	}
	res = doCompatProxyRequest(p, "/loki/api/v1/query_range?"+url.Values{"query": {`{app="web"} | label_format x="{{ upper .app }}"`}, "start": {"bad"}}.Encode(), nil)
	if res.Code != http.StatusBadRequest {
		t.Errorf("bad start: %d %s", res.Code, res.Body)
	}
}

// The label filters after a template read the entry as Loki's do: an ip() comparison keeps an entry with an error
// and drops one without the label; a numeric comparison drops one without the label and keeps the first error.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineLabelFilters(t *testing.T) {
	entry := func(labels map[string]string) *templatePipelineEntry {
		e := &templatePipelineEntry{labels: map[string]templateLabel{}}
		for k, v := range labels {
			e.labels[k] = templateLabel{value: v}
		}
		return e
	}
	compile := func(q string) templateLabelFilter {
		lq, err := parsedLogQuery(q)
		if err != nil {
			t.Fatal(err)
		}
		f, ok := compileTemplateLabelFilter(lq.Pipeline[0].(*logqlpkg.LabelFilterStage))
		if !ok {
			t.Fatalf("%s: not compiled", q)
		}
		return f
	}
	ip := compile(`{a="b"} | addr = ip("10.0.0.0/8")`)
	if !templateLabelFilterKeeps(ip, entry(map[string]string{"addr": "10.1.2.3"})) || templateLabelFilterKeeps(ip, entry(map[string]string{"addr": "192.168.0.1"})) {
		t.Error("ip comparison")
	}
	if templateLabelFilterKeeps(ip, entry(nil)) || !templateLabelFilterKeeps(ip, entry(map[string]string{errorLabel: "TemplateFormatErr"})) {
		t.Error("ip comparison: a missing label drops, an error keeps")
	}
	num := compile(`{a="b"} | n > 2`)
	if templateLabelFilterKeeps(num, entry(nil)) || !templateLabelFilterKeeps(num, entry(map[string]string{"n": "3"})) {
		t.Error("numeric comparison")
	}
	e := entry(map[string]string{"n": "x", errorLabel: "TemplateFormatErr", errorDetailsLabel: "first"})
	if !templateLabelFilterKeeps(num, e) || e.labels[errorLabel].value != "TemplateFormatErr" || e.labels[errorDetailsLabel].value != "first" {
		t.Errorf("a conversion error over an error: %+v", e.labels)
	}
}

// A template error is the entry's (its error labels) unless it is a bound of the proxy, a limit of the resolver or a
// canceled request, which fail the request.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineRequestFailures(t *testing.T) {
	ctx := context.Background()
	if !templateRequestFailure(ctx, templateLimitError("over")) {
		t.Error("a bound of the proxy")
	}
	if !templateRequestFailure(ctx, lokierr.LimitReached(flagManualRangeMetricRowLimit, 1, nil)) {
		t.Error("a limit of the resolver")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if !templateRequestFailure(canceled, errors.New("x")) {
		t.Error("a canceled request")
	}
	if templateRequestFailure(ctx, errors.New("error calling div: runtime error: integer divide by zero")) {
		t.Error("an entry's error")
	}
	if (&templateOutput{remaining: 1}).charge(2) == nil {
		t.Error("an answer over the formatted-response bound")
	}
	if (&templatePrefixFailure{code: 502}).Error() == "" {
		t.Error("failure text")
	}
}

// The prefix answer is read as the routes write it; a malformed one fails the request.
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplatePipelineDecodesThePrefix(t *testing.T) {
	page, err := decodeTemplatePrefixPage([]byte(`{"data":{"result":[{"stream":{"app":"a"},"values":[["2","x",{"structuredMetadata":{"m":"1"},"parsed":{"p":"2"}}],["1","y"]]}]}}`), true)
	if err != nil || len(page.entries) != 2 || page.entries[0].line != "y" || page.entries[1].labels["m"].category != categoryMetadata || page.entries[1].labels["p"].category != categoryParsed {
		t.Fatalf("%+v %v", page, err)
	}
	for _, body := range []string{
		`not json`,
		`{"data":{"result":[{"stream":{},"values":[["1"]]}]}}`,
		`{"data":{"result":[{"stream":{},"values":[[1,"x"]]}]}}`,
		`{"data":{"result":[{"stream":{},"values":[["x","x"]]}]}}`,
		`{"data":{"result":[{"stream":{},"values":[["1",2]]}]}}`,
		`{"data":{"result":[{"stream":{},"values":[["1","x",[]]]}]}}`,
	} {
		if _, err := decodeTemplatePrefixPage([]byte(body), false); err == nil {
			t.Errorf("%s: decoded", body)
		}
	}
}

// templateVolumeRows is an hour of request lines, six a second, over two environments.
func templateVolumeRows(base int64) []templateBackendRow {
	lines := []string{"GET /api/users 200 12ms", "POST /api/orders 500 3ms", "GET /health 200 1ms", "DELETE /api/items 404 2ms"}
	rows := make([]templateBackendRow, 0, 21600)
	for i := 0; i < 21600; i++ {
		app := "dev"
		if i%3 == 0 {
			app = "prod"
		}
		rows = append(rows, templateBackendRow{ns: base + int64(i)*166_666_666, msg: fmt.Sprintf("%s req=%d", lines[i%len(lines)], i), app: app})
	}
	return rows
}

// BenchmarkTemplatePipeline is the evaluator over an hour of lines (21600): a log query whose filter after the
// template keeps a quarter of them (limit 100), the same with an `or` alternative and with a pattern filter, and a
// grouped count over a label_format, the answer cache off, so every iteration reads the prefix from the backend.
func BenchmarkTemplatePipeline(b *testing.B) {
	base := time.Unix(1767225600, 0).UnixNano()
	backend := newTemplateRowsBackend(b, templateVolumeRows(base))
	for _, bc := range []struct{ name, target string }{
		{"logs", "/loki/api/v1/query_range?" + url.Values{"query": {`{app=~".+"} | line_format "{{ __line__ | upper }}" |= "DELETE /API/ITEMS 404 2MS REQ=2"`},
			"start": {"1767225600"}, "end": {"1767229200"}, "limit": {"1000"}}.Encode()},
		{"metric", "/loki/api/v1/query_range?" + url.Values{"query": {`sum by (x) (count_over_time({app=~".+"} | label_format x="{{ .app | upper }}" [5m]))`},
			"start": {"1767225600"}, "end": {"1767229200"}, "step": {"60"}}.Encode()},
		{"logs-or", "/loki/api/v1/query_range?" + url.Values{"query": {`{app=~".+"} | line_format "{{ __line__ | upper }}" |= "DELETE /API/ITEMS 404 2MS REQ=2" or "GET /HEALTH 200 1MS REQ=3"`},
			"start": {"1767225600"}, "end": {"1767229200"}, "limit": {"1000"}}.Encode()},
		{"logs-pattern", "/loki/api/v1/query_range?" + url.Values{"query": {`{app=~".+"} | line_format "{{ __line__ | upper }}" |> "DELETE <_> 404 <_>"`},
			"start": {"1767225600"}, "end": {"1767229200"}, "limit": {"1000"}}.Encode()},
		{"logs-unpack", "/loki/api/v1/query_range?" + url.Values{"query": {`{app=~".+"} | unpack | line_format "{{ __line__ | upper }}" |= "DELETE /API/ITEMS 404 2MS REQ=2"`},
			"start": {"1767225600"}, "end": {"1767229200"}, "limit": {"1000"}}.Encode()},
	} {
		b.Run(bc.name, func(b *testing.B) {
			p, err := New(Config{BackendURL: backend.URL, LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			b.ReportAllocs()
			for b.Loop() {
				req := httptest.NewRequest(http.MethodGet, bc.target, nil)
				req.Header.Set("X-Scope-OrgID", "0")
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("%d %.300s", rec.Code, rec.Body)
				}
			}
		})
	}
}
