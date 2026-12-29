package cluster

import (
	"bytes"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// The golden files of testdata/run-2026-12-26 hold 369 rows of the recorded differential run of 2026-12-26 (every
// error-text and status cluster, every eighth other cluster, the non-differing rows of each source and verdict, rows
// with escaped non-ASCII text) and what this package writes for them: clusters.json, report.md and each row's cluster
// id. The Python cluster.py wrote the same files byte for byte before the error templates masked generated values
// and named series; every id that masking changed is one of the claims the registry moved with it. The rows are the
// parity stack's generated data.
const goldenRun = "testdata/run-2026-12-26"

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path) // #nosec G304 -- test data
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func goldenRows(t *testing.T) []Row {
	t.Helper()
	rows, err := LoadRows(filepath.Join(goldenRun, "results.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestClustersMatchTheGoldenRun(t *testing.T) {
	rows := goldenRows(t)
	health, err := Decode(readFile(t, filepath.Join(goldenRun, "health.json")))
	if err != nil {
		t.Fatal(err)
	}
	clusters := List(Clusters(rows))
	stats, err := Summary(rows)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := File(clusters, stats), string(readFile(t, filepath.Join(goldenRun, "clusters.json"))); got != want {
		t.Errorf("clusters.json differs from the golden file at byte %d", firstDiff(got, want))
	}
	if got, want := Markdown(clusters, stats, health, 40), string(readFile(t, filepath.Join(goldenRun, "report.md"))); got != want {
		t.Errorf("report.md differs from the golden file at byte %d", firstDiff(got, want))
	}
	var ids strings.Builder
	for _, row := range rows {
		id := "-"
		if Differs(row) {
			id = SignatureID(SignatureOf(row))
		}
		ids.WriteString(id + "\n")
	}
	if got, want := ids.String(), string(readFile(t, filepath.Join(goldenRun, "ids.txt"))); got != want {
		t.Errorf("row cluster ids differ from the golden file at byte %d", firstDiff(got, want))
	}
}

func firstDiff(a, b string) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

func facet(kind, detail, example, documented string) any {
	f := map[string]any{"kind": kind, "detail": detail, "example": example}
	if documented != "" {
		f["documented"] = documented
	}
	return f
}

func row(query, endpoint string, facets ...any) Row {
	return Row{"id": query, "source": "seeded", "endpoint": endpoint, "encoding": "categorize",
		"params": map[string]any{"query": query}, "verdict": "diff", "facets": facets}
}

func pipelineErrorRow(loki, proxy string) Row {
	return Row{
		"endpoint": "query_range", "query": `sum(rate({app="a"} | logfmt | unwrap v [1m]))`, "verdict": "diff",
		"facets": []any{Facet{"kind": "error-text", "detail": "error text differs", "example": "loki " + loki + " | proxy " + proxy}},
	}
}

// Loki names one of the failing series, chosen at random (quality/pipeline-error-series-chosen-at-random), so two
// runs with the same error name different series. The series is masked only when it is all that differs: the same
// error type and the same text up to the series on both sides. Anything else keeps its own cluster.
func TestSeriesIsMaskedOnlyWhenTheTemplatesAgree(t *testing.T) {
	id := func(r Row) string { return SignatureID(SignatureOf(r)) }
	const lokiText = `pipeline error: 'SampleExtractionErr' for series: '{app="a", pod="p-1"}'.`
	sameButSeries := []Row{
		pipelineErrorRow(lokiText, `pipeline error: 'SampleExtractionErr' for series: '{app="a", pod="p-7"}'.`),
		pipelineErrorRow(`pipeline error: 'SampleExtractionErr' for series: '{app="a", pod="p-2"}'.`,
			`pipeline error: 'SampleExtractionErr' for series: '{app="a", pod="p-9", zone="z"}'.`),
	}
	if a, b := id(sameButSeries[0]), id(sameButSeries[1]); a != b {
		t.Errorf("rows that differ only in the named series have ids %s and %s, want one cluster", a, b)
	}
	if d := SignatureOf(sameButSeries[0])[3]; !strings.HasSuffix(d, "for series: S") {
		t.Errorf("detail %q does not mask the series", d)
	}
	otherTemplate := []Row{
		// another error type on the proxy's side
		pipelineErrorRow(lokiText, `pipeline error: 'LabelFilterErr' for series: '{app="a", pod="p-7"}'.`),
		// the proxy names no series
		pipelineErrorRow(lokiText, `pipeline error: 'SampleExtractionErr'.`),
		// Loki names no series
		pipelineErrorRow(`pipeline error: 'SampleExtractionErr'.`, `pipeline error: 'SampleExtractionErr' for series: '{app="a", pod="p-7"}'.`),
		// another text before the series
		pipelineErrorRow(lokiText, `stats error: 'SampleExtractionErr' for series: '{app="a", pod="p-7"}'.`),
	}
	for _, r := range otherTemplate {
		if a, b := id(r), id(sameButSeries[0]); a == b {
			t.Errorf("%v merged with the series-only pair (id %s)", r["facets"], a)
		}
		if d := SignatureOf(r)[3]; strings.Contains(d, "for series: S") {
			t.Errorf("detail %q masks a series whose templates differ", d)
		}
	}
	if a, b := id(otherTemplate[0]), id(otherTemplate[3]); a == b {
		t.Errorf("two different templates share id %s", a)
	}
}

func TestDetailMasksGeneratedHexValues(t *testing.T) {
	for in, want := range map[string]string{
		"trace 4bf92f3577b34da6 not found":     "trace H not found",
		"value 1a2b3c":                         "value H",
		"value 123456 abcdef":                  "value N abcdef", // a digit and a letter, both needed
		"key deadbeefcafe":                     "key deadbeefcafe",
		"id 1a2b3":                             "id NaNbN",     // shorter than six: only the number mask
		"zz4bf92f3577 'ab12cd34' a1b2c3d4e5f6": "zzNbfNfN Q H", // a word holding a non-hex letter is not one
	} {
		if got := detailTemplate(in, false); got != want {
			t.Errorf("detailTemplate(%q) = %q, want %q", in, got, want)
		}
	}
	// The sweep corpus groups by ErrorTemplate, which keeps its masks (quotes and numbers) and no other.
	if got := ErrorTemplate("trace 4bf92f3577b34da6 not found"); got != "trace NbfNfNbNdaN not found" {
		t.Errorf("ErrorTemplate masked a hex value: %q", got)
	}
}

func TestSameSignatureClustersAndRanksByImpactThenQueries(t *testing.T) {
	rows := []Row{
		row(`{a="1"} | json`, "query_range", facet("labels", "loki-only __error__", "ex", "")),
		row(`{a="2"} | json`, "query_range", facet("labels", "loki-only __error__", "ex", "")),
		row(`{a="3"}`, "format_query", facet("labels", "x", "ex", "")),
		row(`{a="4"}`, "detected_fields", facet("labels", "y", "ex", "profiles/detected-fields-no-extracted-suffix")),
	}
	clusters := List(Clusters(rows))
	first, second, last := clusters[0].(map[string]any), clusters[1].(map[string]any), clusters[len(clusters)-1].(map[string]any)
	if first["queries"] != 2 || first["impact"] != "explore-visible" || first["rank"] != 1 {
		t.Errorf("first cluster: %v", first)
	}
	if second["impact"] != "api-only" {
		t.Errorf("second cluster: %v", second)
	}
	if _, ranked := last["rank"]; !truthy(last["documented"]) || ranked {
		t.Errorf("a documented cluster is listed last without a rank: %v", last)
	}
}

func TestOneClusterPerRequestByPrimaryFacet(t *testing.T) {
	r := row(`sum(rate({a="1"}[1m]))`, "query_range",
		facet("values", "values differ (proxy higher)", "v", ""),
		facet("status", "loki 200 proxy 400", `loki - | proxy cannot parse "abc" at 12`, ""))
	clusters := List(Clusters([]Row{r}))
	if len(clusters) != 1 {
		t.Fatalf("%d clusters", len(clusters))
	}
	c := clusters[0].(map[string]any)
	if want := []string{"query_range", "sum", "status", "loki 200 proxy 400: cannot parse Q at N"}; !reflect.DeepEqual(c["signature"], want) {
		t.Errorf("signature %q, want %q", c["signature"], want)
	}
	if want := map[string]any{"values: values differ (proxy higher)": 1}; !reflect.DeepEqual(c["also"], want) {
		t.Errorf("also %v, want %v", c["also"], want)
	}
}

func TestDocumentedFacetIsPrimaryOnlyWhenAlone(t *testing.T) {
	bytesDiffer := facet("stats", "bytes differ", "b", "quality/index-stats-bytes-and-chunks").(map[string]any)
	entriesDiffer := facet("stats", "entries differ", "e", "").(map[string]any)
	if p, _ := Primary([]Facet{bytesDiffer, entriesDiffer}); p["detail"] != "entries differ" {
		t.Errorf("primary of both: %v", p)
	}
	if p, _ := Primary([]Facet{bytesDiffer}); p["detail"] != "bytes differ" {
		t.Errorf("primary of the documented one alone: %v", p)
	}
}

func TestSignatureSeparatesFilterKinds(t *testing.T) {
	got := map[string]bool{}
	for _, q := range []string{`{a="1"} !> "<_> x"`, `{a="1"} | b!=""`, `{a="1"} |= "x"`} {
		got[SignatureOf(row(q, "query_range", facet("entries", "proxy-empty", "e", "")))[1]] = true
	}
	if want := map[string]bool{"logs[pattern-filter]": true, "logs[label-filter]": true, "logs[line-filter]": true}; !reflect.DeepEqual(got, want) {
		t.Errorf("shapes %v, want %v", got, want)
	}
	doc := row(`{a="1"}`, "query_range", facet("stats", "bytes differ", "e", "quality/index-stats-bytes-and-chunks"))
	if d := SignatureOf(doc)[3]; !strings.HasSuffix(d, "[quality/index-stats-bytes-and-chunks]") {
		t.Errorf("documented detail %q", d)
	}
}

func TestShape(t *testing.T) {
	for query, want := range map[string]string{
		`sum by (a) (count_over_time({a="1"} | json | b!="" [5m]))`: "sum[json,label-filter]",
		`{a="1"} |= "x"`:  "logs[line-filter]",
		"":                "-",
		`{a="1"} | jsonx`: "logs", // jsonx is no stage, and "| jsonx" is no label filter either
		`{a="1"} | jsoné`: "logs", // é is a word character for Python's \b, as for this port
		`{a="1"} | json!`: "logs[json]",
		"\u00a0sum(count_over_time({a=\"1\"}[1m]))": "sum", // Python's \s takes the no-break space
		"\u00a0{a=\"1\"} | logfmt":                  "logs[logfmt]",
		`{a="1"} |> "<_> x" | drop a`:               "logs[drop,pattern-filter]",
	} {
		if got := Shape(query); got != want {
			t.Errorf("Shape(%q) = %q, want %q", query, got, want)
		}
	}
}

func TestErrorTemplate(t *testing.T) {
	for text, want := range map[string]string{
		`Parse error at line 1, col 12: syntax error: unexpected "x"`: "parse error at line N, col N: syntax error: unexpected Q",
		"a\u2003\x1cb  \n c":     "a b c",                      // str.split() whitespace
		"limit ٣٤ reached":       "limit N reached",            // \d is any decimal digit
		"İSTANBUL":               "i\u0307stanbul",             // str.lower(): U+0130 is two code points
		"ΟΔΟΣ ΟΔΟΣ ΣΑ aΣb":       "οδο\u03c2 οδο\u03c2 σα aσb", // final sigma only at the end of a word
		strings.Repeat("é", 100): strings.Repeat("é", 80),      // cut to 80 code points
	} {
		if got := ErrorTemplate(text); got != want {
			t.Errorf("ErrorTemplate(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestPythonJSONText(t *testing.T) {
	v, err := Decode([]byte(`{"b": [1, 2.50, null, true, {}], "a": "é\u2028😀\u007f<>&/\"\\\n\t", "c": []}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pyJSON(v), `{"a": "\u00e9\u2028\ud83d\ude00\u007f<>&/\"\\\n\t", "b": [1, 2.50, null, true, {}], "c": []}`; got != want {
		t.Errorf("pyJSON:\n got %s\nwant %s", got, want)
	}
	if got, want := pyJSONIndent(map[string]any{"x": []any{1, map[string]any{"y": "z"}}}), "{\n \"x\": [\n  1,\n  {\n   \"y\": \"z\"\n  }\n ]\n}"; got != want {
		t.Errorf("pyJSONIndent:\n got %s\nwant %s", got, want)
	}
	// The first 8 hex digits of the SHA-256 of Python's json.dumps(signature).
	if got := SignatureID([]string{"query_range", "sum", "status", "x"}); got != "72eb90d6" {
		t.Errorf("SignatureID = %s", got)
	}
}

func TestServeAnswersTheAdapter(t *testing.T) {
	var in bytes.Buffer
	for _, req := range []map[string]any{
		{"op": "shape", "query": `{a="1"} |= "x"`},
		{"op": "shape", "query": nil},
		{"op": "shape", "query": "\u00a0{a=\"1\"} | logfmt"},
		{"op": "error_template", "text": `Cannot parse "x" at 3`},
		{"op": "signature_of", "row": row(`sum(x)`, "query", facet("status", "d", `loki a | proxy b "q"`, ""))},
		{"op": "summary", "rows": []any{map[string]any{"source": "s", "verdict": "diff"}, map[string]any{"source": "s"}}},
		{"op": "summary", "rows": []any{map[string]any{"source": "s", "verdict": "odd"}}},
		{"op": "nope"},
	} {
		b, _ := json.Marshal(req)
		in.Write(append(b, '\n'))
	}
	in.WriteString("not json\n")
	var out bytes.Buffer
	if err := Serve(&in, &out); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"result": "logs[line-filter]"}`,
		`{"result": "-"}`,
		`{"result": "logs[logfmt]"}`,
		`{"result": "cannot parse Q at N"}`,
		`{"result": ["query", "sum", "status", "d: b Q"]}`,
		`{"result": {"s": {"blocked": 1, "diff": 1, "requests": 2, "same": 0, "vacuous": 0}}}`,
		`{"error": "row None: verdict \"odd\" is none of same, diff, vacuous, blocked"}`,
		`{"error": "unknown op \"nope\""}`,
	}
	got := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(got) != len(want)+1 || !strings.HasPrefix(got[len(want)], `{"error": "invalid character`) {
		t.Fatalf("answers:\n%s", out.String())
	}
	for i, w := range want {
		if got[i] != w {
			t.Errorf("answer %d: %s, want %s", i, got[i], w)
		}
	}
}

func TestMarkdownOfAnAdapterRoundTrip(t *testing.T) {
	// run.py hands the clusters back to markdown() after a JSON round trip: numbers come back as json.Number.
	rows := goldenRows(t)
	stats, err := Summary(rows)
	if err != nil {
		t.Fatal(err)
	}
	direct := Markdown(List(Clusters(rows)), stats, nil, 5)
	back, err := Decode([]byte(pyJSON(map[string]any{"c": List(Clusters(rows)), "s": stats})))
	if err != nil {
		t.Fatal(err)
	}
	m := back.(map[string]any)
	if got := Markdown(m["c"].([]any), m["s"].(map[string]any), nil, 5); got != direct {
		t.Errorf("the round trip changes report.md at byte %d", firstDiff(got, direct))
	}
	if n := len(regexp.MustCompile("(?m)^\\| [0-9]+ \\| `").FindAllString(direct, -1)); n != 5 {
		t.Errorf("top 5 lists %d gap rows:\n%s", n, direct)
	}
}

// The fuzz-smoke job runs the root module's targets only, and bench is a module of its own, so the property runs here
// over 50000 seeded inputs on every test run: arbitrary bytes, and texts assembled from the parts the templates read.
func TestErrorTemplateAndShapeOnGeneratedTexts(t *testing.T) {
	parts := []string{`pipeline error: 'X' `, `for series: '{a="b"}'`, "for series: '{", " | proxy ", "loki ", "İΣ", "\u00a0", "٣",
		"\xff", "\xf0\x9f", "\U0001f600", "\x00", "\x1c", "4bf92f3577b34da6", "123456", "'", "`", `"`, `\`, " ", "\n", "| json",
		"sum(x", `| a="1"`, "|~", "|>"}
	r := rand.New(rand.NewSource(1)) // #nosec G404 -- a seeded test generator
	for range 50000 {
		var in strings.Builder
		for n := r.Intn(12); n > 0; n-- {
			if r.Intn(4) == 0 {
				in.WriteByte(byte(r.Intn(256)))
			} else {
				in.WriteString(parts[r.Intn(len(parts))])
			}
		}
		s := in.String()
		loki, proxy := sides(s)
		for _, tmpl := range []string{ErrorTemplate(s), detailTemplate(s, true), detailTemplate(proxy, sameApartFromSeries(loki, proxy))} {
			if len([]rune(tmpl)) > 80 || strings.Contains(tmpl, "  ") {
				t.Fatalf("the template of %q is %q", s, tmpl)
			}
		}
		_ = Shape(s)
		var b strings.Builder
		quotePy(&b, s)
		for _, c := range []byte(b.String()) {
			if c < 0x20 || c > 0x7e {
				t.Fatalf("quotePy(%q) is not ASCII: %q", s, b.String())
			}
		}
	}
}

func TestGrafanaRowsAndPythonValues(t *testing.T) {
	ds := Row{"id": "1", "source": "grafana", "endpoint": "ds_query", "origin": "dd-fields", "verdict": "diff",
		"facets": []any{facet("odd-kind", "d", "e", "")}}
	res := Row{"id": "2", "source": "grafana", "endpoint": "resource", "resource": "/labels", "origin": "explore",
		"resource_endpoint": "labels", "verdict": "diff", "facets": []any{facet("names", "d", "e", "")}}
	bare := Row{"id": "3", "source": "grafana", "endpoint": "resource", "resource": "/x", "verdict": "diff",
		"facets": []any{facet("names", "d", "e", "")}}
	for _, tc := range []struct {
		row    Row
		sig    []string
		impact string
	}{
		{ds, []string{"grafana:ds_query", "-", "odd-kind", "d"}, "drilldown-visible"},
		{res, []string{"grafana:labels", "-", "names", "d"}, "explore-visible"},
		{bare, []string{"grafana:resource", "-", "names", "d"}, "explore-visible"},
	} {
		if got := SignatureOf(tc.row); !reflect.DeepEqual(got, tc.sig) {
			t.Errorf("SignatureOf = %q, want %q", got, tc.sig)
		}
		if got := impactOf(tc.row); got != tc.impact {
			t.Errorf("impactOf = %q, want %q", got, tc.impact)
		}
	}
	if got := impactOf(Row{"endpoint": "nope"}); got != "api-only" {
		t.Errorf("impact of an unknown endpoint: %q", got)
	}
	for v, want := range map[any]string{nil: "None", true: "True", false: "False", 3: "3", json.Number("2.5"): "2.5"} {
		if got := pyStr(v); got != want {
			t.Errorf("pyStr(%v) = %q, want %q", v, got, want)
		}
	}
	if pyStr([]any{"a"}) != `["a"]` {
		t.Error(`pyStr(["a"])`)
	}
	for v, want := range map[any]bool{nil: false, "": false, "x": true, 0: false, 1: true, json.Number("0.0"): false,
		json.Number("1"): true, false: false} {
		if truthy(v) != want {
			t.Errorf("truthy(%v) != %v", v, want)
		}
	}
	if truthy([]any{}) || !truthy([]any{1}) || truthy(map[string]any{}) || !truthy(map[string]any{"a": 1}) || !truthy(struct{}{}) {
		t.Error("truthy of containers")
	}
}

func TestServeClustersAndReports(t *testing.T) {
	rows := []any{row(`{a="1"} | json`, "query_range", facet("labels", "x", "e", ""))}
	var in, out bytes.Buffer
	for _, req := range []map[string]any{
		{"op": "cluster", "rows": rows},
		{"op": "markdown", "clusters": []any{}, "stats": map[string]any{}, "health": nil, "top": 3},
		{"op": "markdown", "top": "x"},
		{"op": "signature_of", "row": map[string]any{}},
	} {
		b, _ := json.Marshal(req)
		in.Write(append(b, '\n'))
	}
	in.WriteString(`[1]` + "\n")
	in.WriteString(`{"op": "shape", "query": "{a=\"1\"} | json"}`) // the last request needs no newline
	if err := Serve(&in, &out); err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(got) != 6 || !strings.HasPrefix(got[0], `{"result": [{"also": {}, "documented": null, "encodings": {"categorize": 1}`) ||
		!strings.HasPrefix(got[1], `{"result": "# Proxy vs Loki differential run\n\n## Requests`) ||
		!strings.HasPrefix(got[2], `{"error": "top: `) || !strings.HasPrefix(got[3], `{"error": "`) ||
		got[4] != `{"error": "a request is a JSON object"}` || got[5] != `{"result": "logs[json]"}` {
		t.Errorf("answers:\n%s", out.String())
	}
}
