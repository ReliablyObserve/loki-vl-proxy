package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The raw-row evaluator of an ordered metric plan reads `| logfmt` as Loki's parser does (parseLogfmt): an escaped
// quote inside a quoted value does not end it, keys after it are read, the value is unescaped, a key is sanitized
// into a label name, an empty value sets no label, the first of duplicate keys wins and a key named like a stream
// label or structured metadata is name_extracted. A by (detected_level) metric with a label filter after the parser
// reaches this evaluator when a line of the window holds such an escape, so a reading that differs from Loki's
// changes the answer: `ID="ab\"cd"` matched no line, and every key after the escaped quote was lost.

// orderedLogfmtEdgeLines are lines whose reading by a quote-toggling tokenizer differs from Loki's: an escaped quote
// before other keys, an escaped backslash, \u escapes, a tab separator, duplicates (with an empty first value), an
// empty value, keys named like the stream label and the metadata, dotted and hyphenated keys, a leading digit, an
// unclosed quote and a bare key.
var orderedLogfmtEdgeLines = []string{
	`level=info ID="ab\"cd" host_id=h-2 caller=handler6.go:486`,
	`ts=2026-12-02T14:00:27Z level=warn msg="request handled for tenant t-107 path=/api/v1/q3" ID="ab\"cd" host_id=h-2 caller=handler6.go:486 k8s_pod_name=pod-abc-116 payload=cf4b`,
	`level=error ID="a\\b" next=1`,
	`level=debug ID="é\"x\"" after="q \"r\" s" tail=t`,
	"level=info\tID=\"ab\\\"cd\"\tafter=1",
	`a=1 a=2 m=dup`,
	`a= a=2 m=dup-empty`,
	`a= b=1 m=empty`,
	`app=zzz m=coll`,
	`meta=zzz m=coll-meta`,
	`host.id=h9 k8s-pod-name=p m=dot`,
	`1k=v m=digit`,
	`x="unterminated m=unterm`,
	`bare m=bare`,
	`msg="a \"b\" c" ID=v-after`,
	`ID="ab\"cd`,
}

// orderedLogfmtLabelCases are the lines of TestUnwrapParsersMatchRecordedLoki's logfmt cases (the same generator,
// seed and order, so they read the recorded answers) and the edge lines, with and without structured metadata that
// collides with a key.
func orderedLogfmtLabelCases() (recorded, edges []oraclerun.ProcessCase) {
	r := rand.New(rand.NewSource(20261116))
	stream := map[string]string{"app": "x"}
	for i, line := range unwrapParserLines("logfmt", r, 150) {
		c := oraclerun.ProcessCase{ID: fmt.Sprintf("logfmt/%d", i), Query: `{app="x"} | logfmt`, Labels: stream, Line: line}
		if i%3 == 0 {
			c.Metadata = map[string]string{"meta": "m", "v": "7"}
		}
		recorded = append(recorded, c)
	}
	for i, line := range orderedLogfmtEdgeLines {
		for _, metadata := range []map[string]string{nil, {"meta": "m", "host_id": "stored"}} {
			edges = append(edges, oraclerun.ProcessCase{ID: fmt.Sprintf("edge/%d/%d", i, len(metadata)), Query: `{app="x"} | logfmt`, Labels: stream, Line: line, Metadata: metadata})
		}
	}
	return recorded, edges
}

// TestOrderedLogfmtLabelsMatchRecordedLoki: the labels the ordered evaluator gives a line after `| logfmt` are the
// labels Loki's pipeline gives it (recorded with the pipeline oracle of test/oracle/loki), over generated lines and
// the edge lines, with and without colliding structured metadata.
//
// conformance: semantics/ordered-logfmt-escaped-quote
func TestOrderedLogfmtLabelsMatchRecordedLoki(t *testing.T) {
	recorded, edges := orderedLogfmtLabelCases()
	answers := lokiProcessAnswers(t, "ordered_logfmt_labels", edges)
	// unwrap_parsers is recorded by TestUnwrapParsersMatchRecordedLoki over every parser's lines: only read here.
	t.Setenv("LVP_RUN_ORACLES", "0")
	answers = append(lokiProcessAnswers(t, "unwrap_parsers", recorded), answers...)
	assertLogfmtLabelsMatchLoki(t, append(recorded, edges...), answers)
}

// assertLogfmtLabelsMatchLoki holds the labels the ordered evaluator's logfmt stage gives each case's line, beside its
// stream labels and structured metadata, to the labels of Loki's recorded pipeline answer.
func assertLogfmtLabelsMatchLoki(t *testing.T, cases []oraclerun.ProcessCase, answers []oraclerun.ProcessAnswer) {
	t.Helper()
	// The reading of every key: a plan with no label hints (an ordered plan over `| logfmt` always has some).
	plan := &orderedJSONMetricPlan{}
	for i, c := range cases {
		loki := answers[i]
		if loki.Error != "" || !loki.Keep {
			t.Fatalf("%s: Loki %+v", c.ID, loki)
		}
		got := cloneStringMap(c.Labels)
		for k, v := range c.Metadata {
			got[k] = v
		}
		if err := plan.parseLogfmt(c.Line, cloneStringMap(got), got, map[string]bool{}); err != nil {
			t.Fatalf("%s %q: %v", c.ID, c.Line, err)
		}
		// The oracle's answer is JSON, which writes an invalid UTF-8 byte as U+FFFD: the proxy's labels are compared
		// as JSON writes them.
		raw, _ := json.Marshal(got)
		got = map[string]string{}
		_ = json.Unmarshal(raw, &got)
		want := cloneStringMap(loki.Labels)
		for _, m := range []map[string]string{got, want} {
			if m[errorLabel] != "" {
				m[errorDetailsLabel] = "-"
			}
		}
		if g, w := unwrapLabelsText(got), unwrapLabelsText(want); g != w {
			t.Errorf("%s %q (metadata %v):\n proxy %s\n Loki  %s", c.ID, c.Line, c.Metadata, g, w)
		}
	}
}

// logfmtQuotedEscapeCases are a quoted value ending in each escape a printable ASCII character makes, \u escapes, a
// backslash before non-ASCII and invalid UTF-8, an apostrophe escape before and after other keys and an unclosed
// quote; each line with no ID label, in a stream labelled ID and with ID as structured metadata (the key then
// becomes ID_extracted).
func logfmtQuotedEscapeCases() []oraclerun.ProcessCase {
	var lines []string
	for c := byte(0x20); c < 0x7f; c++ {
		lines = append(lines, `ID="v\`+string(c)+`" next=1`)
	}
	lines = append(lines, `ID="\'"`, `k=1 ID="v\'" k2=3`, `ID="vA" next=1`, `ID="v\uZZZZ" next=1`, `ID="v\é" next=1`,
		`ID="v\`+"\xff"+`" next=1`, `ID="v\'`)
	var cases []oraclerun.ProcessCase
	for i, line := range lines {
		for j, labels := range []struct{ stream, metadata map[string]string }{
			{map[string]string{"app": "x"}, nil},
			{map[string]string{"app": "x", "ID": "v"}, nil},
			{map[string]string{"app": "x"}, map[string]string{"ID": "v"}},
		} {
			cases = append(cases, oraclerun.ProcessCase{ID: fmt.Sprintf("escape/%d/%d", i, j), Query: `{app="x"} | logfmt`, Labels: labels.stream, Metadata: labels.metadata, Line: line})
		}
	}
	return cases
}

// TestLogfmtQuotedEscapesMatchRecordedLoki: Loki's logfmt parser reads a quoted value's JSON escapes and \' (an
// apostrophe), and sets no label for any other escape; the ordered evaluator's logfmt stage gives each escape line
// Loki's labels, ID_extracted beside a stream label or structured metadata ID included (#2032: `ID="vvv\'"` in a
// stream labelled ID set no ID_extracted, so `| ID_extracted=""` kept a line Loki drops).
//
// conformance: semantics/logfmt-quoted-apostrophe-escape
func TestLogfmtQuotedEscapesMatchRecordedLoki(t *testing.T) {
	cases := logfmtQuotedEscapeCases()
	assertLogfmtLabelsMatchLoki(t, cases, lokiProcessAnswers(t, "logfmt_quoted_escapes", cases))
}

// TestOrderedLogfmtFilterAfterEscapedQuote is the edge table of the defect: an exact filter on a quoted value with an
// escaped quote, and filters and groupings on the keys after it, keep the line as Loki's labels do (the labels of
// TestOrderedLogfmtLabelsMatchRecordedLoki's first edge line).
//
// conformance: semantics/ordered-logfmt-escaped-quote
func TestOrderedLogfmtFilterAfterEscapedQuote(t *testing.T) {
	line := orderedLogfmtEdgeLines[0]
	base := map[string]string{"app": "x", "detected_level": "info"}
	for _, tc := range []struct {
		query string
		keep  bool
		label string
		value string
	}{
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | ID="ab\"cd" [1m]))`, true, "ID", `ab"cd`},
		{"sum by (detected_level) (count_over_time({app=\"x\"} | logfmt | ID=`ab\"cd` [1m]))", true, "ID", `ab"cd`},
		{`sum by (level, detected_level) (count_over_time({app="x"} | logfmt | ID="ab\"cd" | drop __error__, __error_details__ [1m]))`, true, "level", "info"},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | ID="ab\\\"cd" [1m]))`, false, "", ""},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | ID="ab" [1m]))`, false, "", ""},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | caller="handler6.go:486" [1m]))`, true, "caller", "handler6.go:486"},
		{`sum by (detected_level, host_id) (count_over_time({app="x"} | logfmt | host_id!="" [1m]))`, true, "host_id", "h-2"},
		{`sum by (detected_level) (count_over_time({app="x"} | logfmt | ID=~"ab\".*" [1m]))`, true, "ID", `ab"cd`},
	} {
		t.Run(tc.query, func(t *testing.T) {
			plan, ok := compileOrderedJSONMetric(tc.query)
			if !ok {
				t.Fatal("not an ordered metric plan")
			}
			labels, kept, err := plan.processWithStreamLabels(line, base, map[string]string{"app": "x"})
			if err != nil {
				t.Fatal(err)
			}
			if kept != tc.keep {
				t.Fatalf("kept %v, want %v (labels %v)", kept, tc.keep, labels)
			}
			if tc.keep && labels[tc.label] != tc.value {
				t.Fatalf("%s=%q, want %q", tc.label, labels[tc.label], tc.value)
			}
			if tc.keep && strings.Contains(tc.query, "level,") && labels["level"] != "info" {
				t.Fatalf("level=%q", labels["level"])
			}
		})
	}
}

// orderedLogfmtEscapeData is one stream of logfmt lines in the shape of the issue's data: one line in five holds
// ID="ab\"cd" (an escaped quote, the line Loki and VictoriaLogs read differently, which sends the detected_level
// shapes to the raw-row evaluator) before more keys, and some lines hold an escaped quote in msg. Loki's entries carry
// the detected_level Loki's ingest gives a logfmt line from its level key (structured metadata).
func orderedLogfmtEscapeData(s0 time.Time) (oraclerun.EngineStream, oraclerun.ServeDataSet, []pushdownRow) {
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "a"}}
	var store oraclerun.ServeDataSet
	var rows []pushdownRow
	levels := []string{"info", "warn", "error", "debug"}
	for i := 0; i < 60; i++ {
		ts := s0.Add(time.Duration(i) * 5 * time.Second)
		level := levels[i%4]
		id := fmt.Sprintf("0x%04d", i)
		switch i % 5 {
		case 0:
			id = `"ab\"cd"`
		case 1:
			id = "0xV"
		case 2:
			id = `"0xab cd"`
		}
		msg := "request"
		if i%3 == 0 {
			msg = `"handled \"q\" path=/x"`
		}
		line := fmt.Sprintf(`ts=%s level=%s msg=%s ID=%s host_id=h-%d caller=handler%d.go:1 payload=p%d`, ts.Format(time.RFC3339Nano), level, msg, id, i%3, i%2, i)
		stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line, Metadata: map[string]string{"detected_level": level}})
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "a"}}, Fields: [][2]string{{"_msg", line}}})
		rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "a"}, msg: line})
	}
	return stream, store, rows
}

// orderedLogfmtEscapeQueries are the issue's shapes (i_qt, e_qt), a filter and a grouping on keys after the escaped
// quote, a plain value, the other range functions and a regexp over the escaped value.
var orderedLogfmtEscapeQueries = []string{
	`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="ab\"cd" [1m]))`,
	`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="ab\"cd" | drop __error__, __error_details__ [1m]))`,
	`sum by (detected_level) (count_over_time({app="a"} | logfmt | caller="handler1.go:1" [1m]))`,
	`sum by (detected_level, host_id) (count_over_time({app="a"} | logfmt | host_id!="" [1m]))`,
	`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="0xV" [1m]))`,
	`sum by (detected_level) (rate({app="a"} | logfmt | ID="ab\"cd" [1m]))`,
	`sum by (detected_level) (bytes_over_time({app="a"} | logfmt | ID="ab\"cd" [1m]))`,
	`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID=~"ab\".*" [1m]))`,
	`sum by (detected_level) (count_over_time({app="a"} | logfmt | msg="handled \"q\" path=/x" [1m]))`,
}

func orderedLogfmtEscapeSet(s0 time.Time) (oraclerun.EngineDataSet, oraclerun.ServeDataSet, []pushdownRow) {
	stream, store, rows := orderedLogfmtEscapeData(s0)
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
	for i, q := range orderedLogfmtEscapeQueries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("escape/%d", i), q, s0.Add(time.Minute).UnixNano(), s0.Add(5*time.Minute).UnixNano(), time.Minute))
	}
	return set, store, rows
}

// TestOrderedLogfmtEscapedQuoteMatchesLoki: the issue's shapes over lines with an escaped quote answer what Loki
// answers (recorded with the engine oracle), through the full HTTP route over the fake VictoriaLogs every run and over
// VictoriaLogs v1.49.0 and v1.54.0 themselves (test/oracle/vl serve) with LVP_RUN_ORACLES=1.
//
// conformance: semantics/ordered-logfmt-escaped-quote
func TestOrderedLogfmtEscapedQuoteMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	set, store, rows := orderedLogfmtEscapeSet(s0)
	answers := lokiEngineAnswers(t, "ordered_logfmt_escaped_quote", []oraclerun.EngineDataSet{set})
	check := func(t *testing.T, p *Proxy) {
		for _, request := range set.Requests {
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
			want := answers[request.ID]
			if err := recordedParserDifference(recordedParserCase{Status: want.Status, Response: want.Body}, got.Code, got.Body.Bytes()); err != nil {
				t.Errorf("%s %s: %v", request.ID, orderedLogfmtEscapeQueries[mustAtoiSuffix(t, request.ID)], err)
			}
		}
	}
	t.Run("fake", func(t *testing.T) {
		b := newRestrictionBackend(t, rows)
		check(t, newRestrictionProxy(t, b.url, 0))
	})
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		return
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			p.storeBackendVersion(version.name, version.name)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			check(t, p)
		})
	}
}

func mustAtoiSuffix(t *testing.T, id string) int {
	t.Helper()
	n, err := strconv.Atoi(id[strings.LastIndexByte(id, '/')+1:])
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// An answer cached before the evaluator read logfmt as Loki does is not served after it: the response keys of the
// ordered logfmt shapes carry the fence (an older key, without it, is another key), and other shapes keep their keys.
//
// conformance: semantics/ordered-logfmt-escaped-quote, cache-response-key-versions
func TestOrderedLogfmtEvaluatorFence(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="ab\"cd" [1m]))`, true},
		{`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="ab\"cd" | drop __error__, __error_details__ [1m]))`, true},
		{`topk(2, sum by (detected_level) (rate({app="a"} | logfmt | caller="c" [1m])))`, true},
		{`sum by (detected_level) (count_over_time({app="a"} | json | logfmt | ID="v" [1m]))`, false},
		{`sum by (level) (count_over_time({app="a"} | logfmt | ID="v" [1m]))`, false},
		{`sum without (detected_level) (count_over_time({app="a"} | logfmt [1m]))`, false},
		{`sum by (detected_level) (count_over_time({app="a"} |= "x" [1m]))`, false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+url.Values{"query": {tc.query}, "start": {"1"}, "end": {"2"}, "step": {"1"}}.Encode(), nil)
		for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
			if got := strings.Contains(responseKeyFences(r, tc.query, site), orderedLogfmtEvaluatorResponseVersion); got != tc.want {
				t.Errorf("%s (site %d): fenced %v, want %v", tc.query, site, got, tc.want)
			}
		}
	}
}
