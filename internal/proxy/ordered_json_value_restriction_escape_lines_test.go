package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The parsed value restriction over a selector whose lines hold backslash escapes outside the filtered key
// (ordered_json_value_restriction.go, logfmtKeyPattern). Before the fix the restriction kept every line that held
// such an escape (a \u001b colour code, a \x sequence), so on a selector where most lines hold one the restricted
// read was about the full read: it passed the decoded-body cap, the request answered Loki's 500 ResourceExhausted
// and no parsed_value_restriction outcome was counted.

// escapeLinesID is an invented value of the shape of a 32-byte hex identifier: 66 characters, 0x first.
const escapeLinesID = "0x5a17c0de4b9e2f8137a6d0c4e95b28f7a3c1d6e04f9b72a8c5d3e1f60b4a9c27"

// escapeLinesShapes are the logs volume queries Grafana Explore sends for a `| logfmt | ID = `v` query (a backtick
// string, spaces around =, the range equal to the step), with and without the error label dropped.
func escapeLinesShapes(step time.Duration) []string {
	r := strconv.Itoa(int(step.Seconds())) + "s"
	sel := "{k8s_cluster_name=\"cluster-a\"} | logfmt | ID = `" + escapeLinesID + "`"
	return []string{
		"sum by (level, detected_level) (count_over_time(" + sel + " [" + r + "]))",
		"sum by (level, detected_level) (count_over_time(" + sel + " | drop __error__ [" + r + "]))",
	}
}

var escapeLinesSteps = []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}

// escapeLinesRows are 3h20m of logfmt lines, one every 10 s, in one stream stored as k8s.cluster.name. One line in
// forty holds ID=escapeLinesID. One in twenty of the others holds ID with another value. Every other line holds no ID
// key and an escape the restriction cannot rule out by itself (\u001b, \x1b or a backslash before a space), and every
// line holds an escaped quote, which sends the volume to the raw-row evaluator. lokiNames spells the stream label as
// Loki holds it and writes detected_level as structured metadata, as Loki stores it at ingestion.
func escapeLinesRows(s0 time.Time, lokiNames bool) []pushdownRow {
	const n = 1200
	escapes := []string{`\u001b[0m`, `\x1b`, `\ `}
	rows := make([]pushdownRow, 0, n)
	for i := 0; i < n; i++ {
		level := []string{"info", "warn", "error"}[i%3]
		var msg string
		switch {
		case i%40 == 0:
			msg = fmt.Sprintf(`level=%s ID=%s msg="request \"q\" %d" pad=%s`, level, escapeLinesID, i, strings.Repeat("x", 120))
		case i%20 == 1:
			msg = fmt.Sprintf(`level=%s ID=0x%s msg="request \"q\" %d%s" pad=%s`, level, strings.Repeat(strconv.Itoa(i%7), 64), i, escapes[i%3], strings.Repeat("x", 120))
		default:
			msg = fmt.Sprintf(`level=%s caller=main.go:%d msg="request \"q\" %d%s" pad=%s`, level, i%50, i, escapes[i%3], strings.Repeat("x", 120))
		}
		row := pushdownRow{ts: s0.Add(time.Duration(i) * 10 * time.Second), stream: map[string]string{"k8s.cluster.name": "cluster-a"}, msg: msg}
		if lokiNames {
			row.stream = map[string]string{"k8s_cluster_name": "cluster-a"}
			row.loki = map[string]string{"detected_level": level}
		}
		rows = append(rows, row)
	}
	return rows
}

// newEscapeLinesProxy is a proxy with the default flags, the field mappings k8s.cluster.name -> k8s_cluster_name and
// cluster (two Loki labels of one field, -field-mapping-label-mode=both), 1h query range windows and decoded backend
// bodies capped at limit bytes (0 keeps the defaults).
func newEscapeLinesProxy(t testing.TB, backendURL string, limit int) *Proxy {
	t.Helper()
	if limit > 0 {
		decodedBackendBodyFloorOverride.Store(int64(limit))
		t.Cleanup(func() { decodedBackendBodyFloorOverride.Store(0) })
	}
	p, err := New(Config{
		BackendURL: backendURL, Cache: cache.NewDisabled(), LogLevel: "error", BackendCompression: "gzip",
		MetadataInventoryParallelism: -1,
		LabelStyle:                   LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		FieldMappings: []FieldMapping{
			{VLField: "k8s.cluster.name", LokiLabel: "cluster"},
			{VLField: "k8s.cluster.name", LokiLabel: "k8s_cluster_name"},
		},
		FieldMappingLabelMode:      FieldMappingLabelModeBoth,
		QueryRangeWindowingEnabled: true, QueryRangeSplitInterval: time.Hour,
		ExecutionLimits: ExecutionLimitsConfig{BackendMaxDecodedResponseBytes: limit, BackendMaxBufferedResponseBytes: limit / 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.storeBackendVersion("v1.54.0", "v1.54.0")
	return p
}

// runEscapeLinesQuery sends a query_range request with Grafana Explore's headers and returns its status, its matrix
// (nil when it failed), its body when it failed, and the outcome its parsed value restriction recorded ("" when none).
func runEscapeLinesQuery(t *testing.T, p *Proxy, query string, start, end time.Time, step time.Duration) (int, map[string]map[int64]string, string, string) {
	t.Helper()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)}}
	rt := newRequestTelemetry()
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	req = req.WithContext(context.WithValue(req.Context(), requestTelemetryKey, rt))
	req.Header.Set("User-Agent", "Grafana/12.2.0")
	req.Header.Set("X-Query-Tags", "Source=grafana")
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)
	rt.mu.Lock()
	outcome := ""
	for _, o := range restrictionOutcomes {
		if rt.internalOpsByType[internalOperationBreakdownKey("parsed_value_restriction", o)] > 0 {
			outcome += o
		}
	}
	rt.mu.Unlock()
	if rec.Code != http.StatusOK {
		return rec.Code, nil, rec.Body.String(), outcome
	}
	return rec.Code, decodeExtractedMatrix(t, rec.Body.Bytes()), "", outcome
}

// The logs volume of Grafana Explore over a selector whose rows exceed the decoded-body cap and whose lines mostly hold
// escapes outside the ID key: on the base build the restricted read kept those lines, passed the cap and answered
// Loki's 500 ResourceExhausted with no restriction outcome counted. Now it keeps only the lines with the value, and
// the lines with an escape and the key ID, it stays under the cap, and the answer equals the raw evaluator over
// every row.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionEscapeLinesLargeSelector(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	const limit = 64 << 10
	rows := escapeLinesRows(s0, false)
	for _, step := range escapeLinesSteps {
		for _, query := range escapeLinesShapes(step) {
			t.Run(step.String()+"/"+query, func(t *testing.T) {
				b := newRestrictionBackend(t, rows)
				p := newEscapeLinesProxy(t, b.url, limit)
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					t.Fatal("not an ordered metric plan")
				}
				want := lokiPushdownReference(t, plan, rows, start.Truncate(step), end.Truncate(step), step)
				code, got, body, outcome := runEscapeLinesQuery(t, p, query, start.Truncate(step), end.Truncate(step), step)
				if code != http.StatusOK {
					t.Fatalf("status %d: %s (restriction outcome %q)", code, body, outcome)
				}
				if outcome != "restricted" {
					t.Fatalf("restriction outcome %q, want restricted", outcome)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("answer differs from the full read's evaluator\n got: %v\nwant: %v", got, want)
				}
				b.fake.mu.Lock()
				raws := append([]fakeRawQuery(nil), b.fake.rawQueries...)
				b.fake.mu.Unlock()
				wantText := `"k8s.cluster.name":="cluster-a" | filter ~"` + escapeLinesID + `" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:* | limit 1000001`
				if len(raws) != 1 || raws[0].query != wantText {
					t.Fatalf("raw reads %d: %v; want one read\n%s", len(raws), raws, wantText)
				}
				if b.rawBytes > limit {
					t.Fatalf("restricted read decoded %d bytes, above the %d cap", b.rawBytes, limit)
				}
			})
		}
	}
}

// The key of a logfmt value: the label with any character in place of an underscore, and for a name_extracted label
// the key of name too.
func TestParsedValueRestrictionLogfmtKeyPattern(t *testing.T) {
	for label, want := range map[string]string{
		"ID":                 `ID[\x{85}\p{Z}]*=`,
		"k8s_cluster":        `k8s.cluster[\x{85}\p{Z}]*=`,
		"a__b":               `a..b[\x{85}\p{Z}]*=`,
		"ID_extracted":       `(?:ID.extracted|ID)[\x{85}\p{Z}]*=`,
		"trace_id_extracted": `(?:trace.id.extracted|trace.id)[\x{85}\p{Z}]*=`,
		"x1":                 `x1[\x{85}\p{Z}]*=`,
	} {
		if got := logfmtKeyPattern(label); got != want {
			t.Fatalf("%s: %s, want %s", label, got, want)
		}
	}
	if (&orderedJSONMetricPlan{}).logfmtOnly() {
		t.Fatal("a plan without a parser is not logfmt only")
	}
	plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | json | ID="v" [1m]))`)
	jp := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	r := jp.parsedValueRestriction(jp.labelTranslator, plan)
	if r == nil || strings.Contains(r.pipe, `~"ID[`) {
		t.Fatalf("a json plan's escapes must not need the key (a JSON key can be written with \\u escapes): %+v", r)
	}
}

// Lines with escapes in and out of the filtered key, with the key spelled several ways, and a name_extracted label:
// the restricted read answers every query exactly as the full read, and the read keeps fewer rows than before when
// the lines with an escape hold no key.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionEscapeLinesMatchFullRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	lines := []string{
		`level=info ID=vvv msg="a\u001b"`,
		`level=info ID="\u0076vv"`,
		`level=warn ID="v\u0076v" x="\x1b"`,
		"level=info\tID=\"\\u0076vv\"",
		`level=info ID="a\u003cb"`,
		`level=info I.D="\u0076vv"`,
		`level=info I-D=vvv`,
		`level=info xID="\u0076vv"`,
		`level=info msg="ID=\u0076vv"`,
		`level=error msg="colour \u001b[0m" other=1`,
		`level=error msg="hex \x1b" other=2`,
		`level=error msg="space \ " other=3`,
		`level=info trace.id="\u0076vv"`,
		`level=info trace_id=vvv`,
		`level=info ID=other`,
	}
	var rows []pushdownRow
	for i := 0; i < 300; i++ {
		row := pushdownRow{ts: s0.Add(time.Duration(i) * time.Second), stream: map[string]string{"app": "a"}, msg: lines[i%len(lines)]}
		if i%7 == 3 {
			row.stream = map[string]string{"app": "a", "ID": "s"}
		}
		rows = append(rows, row)
	}
	var restricted int
	for _, query := range []string{
		`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" [1m]))`,
		`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" | drop __error__, __error_details__ [1m]))`,
		`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="a<b" [1m]))`,
		`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID_extracted="vvv" [1m]))`,
		`sum by (detected_level) (count_over_time({app="a"} | logfmt | trace_id="vvv" [1m]))`,
	} {
		t.Run(query, func(t *testing.T) {
			b := newRestrictionBackend(t, rows)
			p := newRestrictionProxy(t, b.url, 0)
			b.fake.stored = p.labelTranslator.ToVL
			plan, ok := compileOrderedJSONMetric(query)
			if !ok {
				t.Fatal("not an ordered metric plan")
			}
			want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
			b.reset()
			got, outcome, gotErr := collectRestricted(t, p, plan, start, end)
			if g, w := seriesBody(t, plan, got, gotErr, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
				t.Fatalf("restricted read differs from the full read (outcome %q)\n got: %s\nwant: %s", outcome, g, w)
			}
			if outcome == "restricted" {
				restricted++
			}
		})
	}
	if restricted == 0 {
		t.Fatal("no query was restricted")
	}
}

// A restricted read that still fails counts the failed outcome, so an operator sees that the restricted path ran:
// before, such a request counted no parsed_value_restriction outcome at all. Here the read fails at the decoded-body
// cap with every row at one nanosecond, which no time chunk can split (time_chunks_rows.go).
// conformance: semantics/parsed-value-restriction, semantics/bounded-raw-row-evaluator
func TestParsedValueRestrictionFailedReadCountsOutcome(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	rows := restrictionRows(s0, 2000, "logfmt")
	for i := range rows {
		rows[i].ts = s0.Add(2 * time.Minute)
	}
	b := newRestrictionBackend(t, rows)
	p := newRestrictionProxy(t, b.url, 32<<10)
	plan, _ := compileOrderedJSONMetric(`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | pad="` + strings.Repeat("x", 120) + `" [1m]))`)
	_, outcome, err := collectRestricted(t, p, plan, start, end)
	if err == nil || outcome != "failed" {
		t.Fatalf("err %v, outcome %q; want the cap's error and the failed outcome", err, outcome)
	}
	if status, _, text := lokiClientError(context.Background(), err); status != http.StatusInternalServerError || !strings.Contains(text, "ResourceExhausted") {
		t.Fatalf("answer %d %s, want Loki's ResourceExhausted", status, text)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rt := newRequestTelemetry()
	_, _ = p.collectOrderedJSONMetric(context.WithValue(ctx, requestTelemetryKey, rt), plan, start, end, time.Minute)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if n := rt.internalOpsByType[internalOperationBreakdownKey("parsed_value_restriction", "failed")]; n != 0 {
		t.Fatalf("a cancelled request counted %d failed outcomes", n)
	}
}

// logfmtKeyEnds are characters a logfmt key can end in right before '=': Unicode spaces (U+0085 and the Z classes,
// one and two of them), format characters that are not spaces (U+200B, U+FEFF), and the ASCII characters the logfmt
// scanner splits a key on.
var logfmtKeyEnds = []string{
	"\u00a0", "\u2003", "\u3000", "\u0085", "\u1680", "\u2000", "\u200a", "\u2028", "\u2029", "\u202f", "\u205f",
	"\u00a0\u2003", "\u200b", "\ufeff", "\t", "\v", " ",
}

// logfmtKeyEndLines are logfmt lines whose key ID ends in one of logfmtKeyEnds before '=', with the value vvv
// written as an escape (only the escape branch of the restriction can keep such a line) and as plain text, and a
// line whose key starts with U+00A0.
func logfmtKeyEndLines() []string {
	var lines []string
	for _, end := range logfmtKeyEnds {
		lines = append(lines,
			`level=info ID`+end+`="\u0076vv" msg="\"q\""`,
			`level=info ID`+end+`=vvv msg="\"q\""`,
		)
	}
	return append(lines, "level=info \u00a0ID=\"\\u0076vv\" msg=\"\\\"q\\\"\"")
}

// A logfmt key that ends in a Unicode space before '=': Loki's answer for each line (recorded, the Loki pipeline
// oracle), the evaluator's answer and the restriction. Every line Loki keeps for ID="vvv" passes the evaluator and the
// restricted read, and every line Loki drops is dropped by the evaluator.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLogfmtKeyEndsMatchRecordedLoki(t *testing.T) {
	stream := map[string]string{"app": "a"}
	var cases []oraclerun.ProcessCase
	for i, line := range logfmtKeyEndLines() {
		cases = append(cases,
			oraclerun.ProcessCase{ID: fmt.Sprintf("labels/%d", i), Query: `{app="a"} | logfmt`, Labels: stream, Line: line},
			oraclerun.ProcessCase{ID: fmt.Sprintf("filter/%d", i), Query: `{app="a"} | logfmt | ID="vvv"`, Labels: stream, Line: line},
		)
	}
	answers := lokiProcessAnswers(t, "parsed_value_restriction_logfmt_key_ends", cases)
	p := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" [1m]))`)
	if !ok {
		t.Fatal("not an ordered metric plan")
	}
	r := p.parsedValueRestriction(p.labelTranslator, plan)
	if r == nil {
		t.Fatal("no restriction")
	}
	filter := strings.TrimPrefix(r.pipe, " | filter ")
	fake := &pushdownFakeVL{}
	kept := 0
	for i := 0; i < len(cases); i += 2 {
		line, labels, filtered := cases[i].Line, answers[i], answers[i+1]
		if labels.Error != "" || filtered.Error != "" {
			t.Fatalf("%q: Loki refused the query: %s %s", line, labels.Error, filtered.Error)
		}
		if lokiKeeps := labels.Labels["ID"] == "vvv"; lokiKeeps != filtered.Keep {
			t.Fatalf("%q: Loki's labels %v and its ID=\"vvv\" filter (keep %v) disagree", line, labels.Labels, filtered.Keep)
		}
		row := pushdownRow{stream: stream, msg: line}
		base := cloneStringMap(stream)
		referenceDerivedLevel(base, row)
		_, keep, err := plan.processWithStreamLabels(line, base, stream)
		if evaluator := keep && err == nil; evaluator != filtered.Keep {
			t.Fatalf("%q: the evaluator keeps it %v (err %v), Loki %v (Loki's labels %v)", line, evaluator, err, filtered.Keep, labels.Labels)
		}
		if !filtered.Keep {
			continue
		}
		kept++
		if !fakeLogsQLMatch(t, filter, fake.values(row)) {
			t.Fatalf("%q: Loki keeps it for ID=\"vvv\", the restriction %s leaves it out", line, r.pipe)
		}
	}
	if kept == 0 {
		t.Fatal("Loki kept no line")
	}
}

// The logs volume over lines whose key ID ends in a Unicode space, among lines that hold an escape and no key: the
// request is restricted and answers what Loki answers (recorded).
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLogfmtKeyEndsVolumeMatchesRecordedLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	edge := logfmtKeyEndLines()
	var rows, lokiRows []pushdownRow
	for i := 0; i < 360; i++ {
		msg := `level=info msg="colour \u001b[0m \"q\"" other=1`
		if i%3 == 0 {
			msg = edge[(i/3)%len(edge)]
		}
		row := pushdownRow{ts: s0.Add(time.Duration(i) * time.Second), stream: map[string]string{"app": "a"}, msg: msg}
		rows = append(rows, row)
		row.loki = map[string]string{"detected_level": "info"}
		lokiRows = append(lokiRows, row)
	}
	query := "sum by (level, detected_level) (count_over_time({app=\"a\"} | logfmt | ID = `vvv` [1m]))"
	want := lokiPushdownMatrix(t, "parsed_value_restriction_logfmt_key_ends_volume", lokiRows, query, start, end, time.Minute)
	if len(want) == 0 {
		t.Fatal("Loki's answer is empty")
	}
	b := newRestrictionBackend(t, rows)
	p := newRestrictionProxy(t, b.url, 0)
	b.fake.stored = p.labelTranslator.ToVL
	code, got, body, outcome := runEscapeLinesQuery(t, p, query, start, end, time.Minute)
	if code != http.StatusOK {
		t.Fatalf("status %d: %s (restriction outcome %q)", code, body, outcome)
	}
	if outcome != "restricted" {
		t.Fatalf("restriction outcome %q, want restricted", outcome)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("answer differs from Loki's\n got: %v\nwant: %v", got, want)
	}
}

// A restricted read that answers Loki's pipeline error (a JSONParserErr 400 from a line that is not JSON) answers
// what the full read answers and counts no failed outcome: the read did not fail, the error is Loki's answer.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionPipelineErrorCountsNoFailure(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	rows := restrictionRows(s0, 2000, "json")
	rows[1000].msg = `{"level":"info","ID":"vvv","msg":"not \"q\" closed`
	b := newRestrictionBackend(t, rows)
	p := newRestrictionProxy(t, b.url, 0)
	plan, ok := compileOrderedJSONMetric(`sum by (level, detected_level) (count_over_time({app="a"} | json | ID="vvv" [1m]))`)
	if !ok {
		t.Fatal("not an ordered metric plan")
	}
	want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
	b.reset()
	got, outcome, err := collectRestricted(t, p, plan, start, end)
	if err == nil || !isOrderedJSONPipelineError(err) {
		t.Fatalf("err %v, want Loki's pipeline error", err)
	}
	if status, _, text := lokiClientError(context.Background(), err); status != http.StatusBadRequest || !strings.Contains(text, "JSONParserErr") {
		t.Fatalf("answer %d %s, want Loki's 400 JSONParserErr", status, text)
	}
	if g, w := seriesBody(t, plan, got, err, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
		t.Fatalf("restricted read differs from the full read\n got: %s\nwant: %s", g, w)
	}
	if outcome == "failed" {
		t.Fatal("a pipeline error answer counted the failed outcome")
	}
	if b.rawReads == 0 {
		t.Fatal("the restricted read did not run")
	}
}

// The logs volume shapes over the escape lines answer what Loki answers, recorded (lokiPushdownMatrix). Loki's data set
// holds the stream label as Loki spells it and detected_level as structured metadata, as Loki stores it at ingestion.
// The proxy reads the rows as VictoriaLogs stores them.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionEscapeLinesMatchRecordedLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	rows, lokiRows := escapeLinesRows(s0, false), escapeLinesRows(s0, true)
	for _, step := range escapeLinesSteps {
		for _, query := range escapeLinesShapes(step) {
			want := lokiPushdownMatrix(t, "parsed_value_restriction_escape_lines", lokiRows, query, start.Truncate(step), end.Truncate(step), step)
			t.Run(step.String()+"/"+query, func(t *testing.T) {
				b := newRestrictionBackend(t, rows)
				p := newEscapeLinesProxy(t, b.url, 64<<10)
				code, got, body, outcome := runEscapeLinesQuery(t, p, query, start.Truncate(step), end.Truncate(step), step)
				if code != http.StatusOK {
					t.Fatalf("status %d: %s (restriction outcome %q)", code, body, outcome)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("answer differs from Loki's\n got: %v\nwant: %v", got, want)
				}
			})
		}
	}
}
