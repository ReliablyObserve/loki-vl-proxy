package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// logfmtIdentityHazards are lines VictoriaLogs' unpack_logfmt may read differently from Loki's logfmt parser, beside
// plain ones.
var logfmtIdentityHazards = []string{
	`level=info msg=ok status=200`, `a=1 a=2`, `a= b=2`, `flag b=3`, `msg="say \"hi\"" c=4`, `msg="unterminated d=5`,
	`=novalue key==x`, `"q"=1 e=6`, `host.id=h1 k-dash=v`, `app=other f=7`, `detected_level=warn g=8`,
	"msg=\"unicode ü\" h=9", `x=1  y=2`, `level=error msg="a b" level=warn`, `k=v=w`, "tab\tsep=1",
	`hello world`, `Upper=1 upper=2`, `1abc=2`, `a.b.c=1`, `emptyquoted="" j=1`, `msg='single' s=1`,
	`msg="esc \\ back" t=1`, `msg="nl \n esc" u=1`, `z`, `a.b=1 a_b=2`, `a=1 b=2 a=`, `a= a=1`, ` lead=1`,
	`{"a":1}`, `a="x b="y`, `a="x"b=2`, `a="=" a=1`, `a=1 a="="`, `a="=" b=1`, `a="x y" a=z`,
	`a=x"y b=2`, "a=1\x01b=2", `a=1 b="c d" b=e`, `a=1 A=2`, `_a=1 a=2`, `a=1 __lvp_p_a=2`, `a="\""`, `a="\\"`,
	`a="x\\" b=2`, `a=\" b=2`, `a=b\c`, `trailing=1 `, `a=1  a=2`, "a=\xff", "k\xff=1", "a= b", "é=1",
	`a=1 b`, `b a=1`, `a=-1 b=+2`, `a="" a=1`, `a=1 a=""`, `i=7 x=1`, `level=warn x=1`, `service_name=s x=1`, `__error__=boom x=1`, `a=1 __error_details__=d`,
	`ts=12 level=info caller=handler.go:42 msg="request done" method=GET path=/api/v1/users status=200 duration=12ms`,
	`time=2026-12-15T10:00:00.123Z level=error err="dial tcp 10.0.0.1:5432: connect: connection refused" component=db`,
	`msg="user \"bob\" logged in" user=bob ip=10.1.2.3`, `level=info url="http://x/y?a=1&b=2" k=v`, `level=info empty= k=v`,
	`lvl=INFO latency=0.25 size=1KiB tags=a,b,c`, `level=info msg=hello\ world`,
	// The screen's boundaries: `=` inside a quoted value and spaces between pairs are read alike (clean), `=` inside a
	// bare value, a quoted value that never closes, a quote inside a bare value and two spaces inside a quoted value
	// are not (marked).
	`level=info msg="GET /x?a=1&b=2" status=200`, `msg="k=v=w"`, `a="=="`, `a="x=y" b=1`, `a="say \"x=y\"" b=1`,
	`a=1 b=2 `, `a=1   b=2`, `  a=1 b="x=y"  `, `a="x y"  b=1`, `a="x" b=c=d`, `a="x b=c=d`, `a=x"y b=c=d`,
	`a=1 b=c=d `, `msg="a  b"  c=1`, `a="x\" b=c=d`, `a="x\\" b=c=d`, `a="x"=y b=1`, `a=b"="c=d`, `a="x"  `,
	`  `, ` a=1  a=2 `, `a="1"  b= c=d=e`, `k=" " x=1`, `a="b\"" c="d=e"`,
}

// logfmtIdentityLine is a line of the generated part of the table: a few pairs over keys and values that hold the
// shapes the two readers disagree on.
func logfmtIdentityLine(r *rand.Rand) string {
	keys := []string{"a", "b", "c", "a.b", "a_b", "x-y", "1k", "K", "k", "lvl", "level", "app", "msg", "\"q\"", "q'", "é", "k\\", "", "detected_level", "i"}
	vals := []string{"1", "2", "", "x y", "a=b", "\"q\"", "'s'", "\\", "\\\"", "é", "=", "v=w", "\"", "x\"y", "-", "0.5", "\\u003d", "error", "WARN"}
	seps := []string{" ", " ", " ", "  ", "\t", ""}
	var b strings.Builder
	for i, n := 0, 1+r.Intn(4); i < n; i++ {
		if i > 0 {
			b.WriteString(seps[r.Intn(len(seps))])
		}
		k := keys[r.Intn(len(keys))]
		switch r.Intn(10) {
		case 0:
			b.WriteString(k)
			continue
		case 1:
			b.WriteString(k + "=")
			continue
		}
		v := vals[r.Intn(len(vals))]
		if r.Intn(2) == 0 {
			v = strconv.Quote(v)
			if r.Intn(8) == 0 {
				v = v[:len(v)-1]
			}
		}
		b.WriteString(k + "=" + v)
	}
	return b.String()
}

// logfmtIdentityQuoteLine is a line of the table's quote and space part: pairs whose values hold `=`, quotes and
// escapes inside and outside quoted values, unclosed quotes, quotes inside bare values, and runs of spaces between,
// before and after the pairs: the shapes the screen's quote-aware and space-aware terms decide.
func logfmtIdentityQuoteLine(r *rand.Rand) string {
	keys := []string{"a", "b", "msg", "url", "a"}
	vals := []string{"x", "v=w", "=", `"GET /p?a=1&b=2"`, `"x y"`, `"a=b c=d"`, `"say \"hi\" =x"`, `"\\"`, `"="`, `""`,
		`"x a=b`, `x"y`, `x"y=z`, `"a  b"`, `"x\"`, `"=x="`, `"a\"=\"b"`, "", `"x"y`, `1`}
	seps := []string{" ", " ", "  ", "   "}
	var b strings.Builder
	b.WriteString(strings.Repeat(" ", r.Intn(3)/2))
	for i, n := 0, 1+r.Intn(4); i < n; i++ {
		if i > 0 {
			b.WriteString(seps[r.Intn(len(seps))])
		}
		b.WriteString(keys[r.Intn(len(keys))] + "=" + vals[r.Intn(len(vals))])
	}
	b.WriteString(strings.Repeat(" ", r.Intn(4)/2))
	return b.String()
}

// logfmtIdentityFoldLines hold the Kelvin sign U+212A, which the screen's bare-value `=` term reads with a spelling of
// its own (lower.logfmtIdentityBareEqualsTerm): in a bare value between two `=`, before and after such a value, in a
// quoted value before a bare `=`, with `=` inside a quoted value, and on plain lines.
var logfmtIdentityFoldLines = []string{
	"a=b\u212ac=d", "\u212a a=b=c", "a=\"x\u212ay\" b=c=d", "a=\"x\u212a=y\"", "t=\u212a a=1", "\u212a=\u212a=",
	"a=\"\u212a\\\"=\" b=1", "a=\u212a=", "\u212a=1 b=2", "a=1 \u212a=2", "msg=\"\u212a k=v\" x=1", "a=x\u212a\"y b=c=d",
	"\u212a\u212a=1", "a=\u212a\u212a=\u212a", "K=1 k=2 \u212a=3", "a=\"\u212a\" b=1",
}

// logfmtIdentityFoldLine is a line of the table's Kelvin sign part: the quote and space part's shapes with the sign in
// keys, bare values and quoted values.
func logfmtIdentityFoldLine(r *rand.Rand) string {
	keys := []string{"a", "\u212a", "b\u212a", "K"}
	vals := []string{"x", "\u212a", "v=\u212a", "\u212a=w", "=", "\"x\u212a=y\"", "\"\u212a\"", "\"a=b \u212a\"", "x\"\u212a",
		"\"x \u212a=y", "\u212a\u212a", "\"\u212a\\\"=x\"", "", `1`}
	seps := []string{" ", " ", "  "}
	var b strings.Builder
	for i, n := 0, 1+r.Intn(4); i < n; i++ {
		if i > 0 {
			b.WriteString(seps[r.Intn(len(seps))])
		}
		b.WriteString(keys[r.Intn(len(keys))] + "=" + vals[r.Intn(len(vals))])
	}
	return b.String()
}

// logfmtIdentityRow is one line of the table with what Loki and VictoriaLogs store beside it: the stream labels (a
// level label on some), and the detected_level Loki's ingester writes as structured metadata (stored by
// VictoriaLogs as a field of the row).
type logfmtIdentityRow struct {
	line   string
	stream [][2]string
	// detectedLevel is empty for a row stored without one (VictoriaLogs' level chain derives it, as Loki's ingest
	// does); storedLevel is a `level` stored beside the line (structured metadata, a label of the series).
	detectedLevel, storedLevel string
}

func logfmtIdentityTable() []logfmtIdentityRow {
	r := rand.New(rand.NewSource(7))
	lines := append([]string{}, logfmtIdentityHazards...)
	for len(lines) < 4000 {
		lines = append(lines, logfmtIdentityLine(r))
	}
	q := rand.New(rand.NewSource(11))
	for len(lines) < 5500 {
		lines = append(lines, logfmtIdentityQuoteLine(q))
	}
	lines = append(lines, logfmtIdentityFoldLines...)
	k := rand.New(rand.NewSource(13))
	for len(lines) < 5800 {
		lines = append(lines, logfmtIdentityFoldLine(k))
	}
	levels := []string{"info", "error", "warn", "debug", "unknown"}
	rows := make([]logfmtIdentityRow, len(lines))
	for i, line := range lines {
		stream := [][2]string{{"app", "e"}, {"i", strconv.Itoa(i)}, {"service_name", "e"}}
		level := levels[i%len(levels)]
		if i%5 == 0 {
			// Loki's ingester takes detected_level from the stream's level label.
			stream, level = append(stream, [2]string{"level", "warn"}), "warn"
		}
		row := logfmtIdentityRow{line: line, stream: stream, detectedLevel: level}
		switch {
		case i%5 == 0:
		case i%7 == 3:
			row.detectedLevel = ""
		case i%11 == 4:
			row.detectedLevel, row.storedLevel = "", []string{"info", "ERROR", "Warn", "fatal"}[i%4]
		}
		rows[i] = row
	}
	return rows
}

const logfmtIdentityVLRecordingPath = "testdata/logfmt-identity-screen-vl.json.gz"

// TestLogfmtIdentityScreenMatchesLoki holds the logfmt series identity to Loki: over VictoriaLogs v1.49 and v1.56
// (test/oracle/vl serve), every row of a hostile line table that the screen leaves clean (lower.LogfmtIdentityDirty)
// is named, from its canonical value alone, with the labels Loki's `{...} | logfmt` gives the line (recorded with the
// pipeline oracle): stream labels, the stored detected_level, the parsed keys sanitized, `_extracted` beside a stream
// label or metadata of the same name, the first value of a repeated key. The rows the screen marks are counted; the
// exact reader answers those.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityScreenMatchesLoki(t *testing.T) {
	live := os.Getenv("LVP_RUN_ORACLES") == "1"
	var recorded logfmtVLRecording
	if !live {
		recorded = readLogfmtIdentityRecording(t)
	} else if os.Getenv("LVP_RECORD_VL_ORACLE") == "1" {
		recorded = logfmtVLRecording{}
		t.Cleanup(func() { writeLogfmtIdentityRecording(t, recorded) })
	}
	rows := logfmtIdentityTable()
	p := lineFieldsProxy(t, "http://127.0.0.1:1", "buffered")
	namer := p.newRootNamer(t.Context(), nil, bareParserMetricCompatSpec{funcName: "count_over_time", baseQuery: `{app="e"} | logfmt`})
	defer namer.close()
	cases := make([]oraclerun.ProcessCase, len(rows))
	for i, row := range rows {
		labels := map[string]string{}
		for _, kv := range row.stream {
			labels[kv[0]] = kv[1]
		}
		metadata := row.metadata()
		if row.detectedLevel == "" {
			// Loki's ingest stores the level it reads from the row; VictoriaLogs holds the row without it, and the level
			// chain derives the same (the proxy's derivation, held to Loki's ingest by its own tests).
			metadata[detectedLevelLabel] = logfmtIdentityIngestLevel(namer, row)
		}
		cases[i] = oraclerun.ProcessCase{ID: strconv.Itoa(i), Query: `{app="e"} | logfmt`, Labels: labels, Line: row.line, Metadata: metadata}
	}
	answers := lokiProcessAnswers(t, "logfmt_identity_screen", cases)
	at := time.Unix(1700000400, 0).UTC()
	var store oraclerun.ServeDataSet
	for i, row := range rows {
		fields := [][2]string{{"_msg", row.line}}
		for name, value := range row.metadata() {
			fields = append(fields, [2]string{name, value})
		}
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano() + int64(i), Stream: row.stream, Fields: fields})
	}
	// The route's exact read (logfmtIdentityText) over every row, with the row's number copied and the fields the fold
	// and the exact reader read.
	query := logfmtIdentityText(logsql.Wildcard{}, true,
		logsql.PipeCopy{Pairs: [][2]string{{"i", "__lvp_i"}}},
		logsql.PipeFields{Labels: []string{"__lvp_i", lower.LogfmtIdentityDirtyField, dynamicSeriesHashLabel, "_msg", lower.LogfmtIdentityStreamField, "level", detectedLevelLabel}},
		logsql.PipeRename{Pairs: [][2]string{{lower.LogfmtIdentityStreamField, "_stream"}}})
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			var backend *oraclerun.VLServer
			if live {
				var err error
				backend, err = oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(backend.Stop)
			}
			form := url.Values{"query": {query}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
			body := logfmtVLAnswer(t, backend, recorded, version.name, "identity", query, form)
			lines := strings.Split(strings.TrimSpace(string(body)), "\n")
			if len(lines) != len(rows) {
				t.Fatalf("%d rows for %d lines", len(lines), len(rows))
			}
			rowLevels := p.newLogRowLevels()
			dirty, clean, errored := 0, 0, 0
			var wrong []string
			for _, text := range lines {
				var row map[string]string
				if err := json.Unmarshal([]byte(text), &row); err != nil {
					t.Fatal(err)
				}
				i, err := strconv.Atoi(row["__lvp_i"])
				if err != nil {
					t.Fatalf("row %s: %v", text, err)
				}
				want := answers[i].Labels
				if want[errorLabel] != "" {
					errored++
				}
				got, ok := logfmtIdentityLabels(namer, row[dynamicSeriesHashLabel])
				if row[lower.LogfmtIdentityDirtyField] == "1" || !ok {
					// The screen or the proxy marks the row: the exact reader answers it.
					dirty++
					got = namer.logfmtIdentityRowLabels(logfmtIdentityEntry(row), &rowLevels)
				} else {
					clean++
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					wrong = append(wrong, fmt.Sprintf("line %q (dirty %v): proxy %v, Loki %v", rows[i].line, !ok || row[lower.LogfmtIdentityDirtyField] == "1", got, want))
				}
			}
			sort.Strings(wrong)
			for i, w := range wrong {
				if i == 30 {
					break
				}
				t.Error(w)
			}
			if len(wrong) > 0 {
				t.Fatalf("%d of %d rows are named otherwise than Loki names them", len(wrong), len(rows))
			}
			if clean < 300 || errored == 0 {
				t.Fatalf("%d clean rows, %d with __error__: the table no longer holds plain lines or error keys", clean, errored)
			}
			t.Logf("%s: %d rows, %d clean (folded), %d read exactly, %d name __error__ (Loki's pipeline error)", version.name, len(rows), clean, dirty, errored)
			checkLogfmtIdentityLineRead(t, p, namer, backend, recorded, version.name, at, rows, answers, cases)
		})
	}
}

// checkLogfmtIdentityLineRead holds the line read (logfmt_identity_lines.go) to Loki over the same table: VictoriaLogs'
// stats_query_range groups the rows by stream, stored level fields and line (lower.LogfmtIdentityLineStats), one group
// per row (each row has a stream of its own), and every group is named as the route names it (logfmtIdentityLineEntry,
// logfmtIdentityRowLabels) with the labels Loki gives its line, and its line's bytes are the bytes of the line Loki
// stores (a bytes function's sample).
//
// The query's logfmt flags (logfmtIdentityStageOf) name the same groups with Loki's labels for `| logfmt --strict`
// (the first pair it rejects names __error__), `| logfmt --keep-empty` (a key without a value is a label) and both
// (recorded with the pipeline oracle).
func checkLogfmtIdentityLineRead(t *testing.T, p *Proxy, namer *rootNamer, backend *oraclerun.VLServer, recorded logfmtVLRecording, version string, at time.Time, rows []logfmtIdentityRow, answers []oraclerun.ProcessAnswer, cases []oraclerun.ProcessCase) {
	t.Helper()
	query := logfmtIdentityLineText(logsql.Wildcard{}, lower.LogfmtIdentityLineStats()...)
	form := url.Values{"query": {query}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}, "step": {"5m"}}
	body := logfmtVLAnswerAt(t, backend, recorded, version, "line", "/select/logsql/stats_query_range", query, form)
	v, err := fj.ParseBytes(body)
	if err != nil {
		t.Fatal(err)
	}
	results := v.GetArray("data", "result")
	if len(results) != len(rows) {
		t.Fatalf("%d groups for %d rows", len(results), len(rows))
	}
	rowLevels := p.newLogRowLevels()
	var wrong []string
	for _, res := range results {
		entry, line := logfmtIdentityLineEntry(res.GetObject("metric"))
		i, err := strconv.Atoi(parseStreamLabelsUncached(asString(entry["_stream"]))["i"])
		if err != nil {
			t.Fatalf("group %s: %v", res.GetObject("metric"), err)
		}
		got := namer.logfmtIdentityRowLabels(entry, &rowLevels)
		if want := answers[i].Labels; fmt.Sprint(got) != fmt.Sprint(want) {
			wrong = append(wrong, fmt.Sprintf("line %q: line read %v, Loki %v", rows[i].line, got, want))
		}
		// Both engines are given the line through JSON, which reads a byte that is not UTF-8 as U+FFFD: that is the
		// line Loki counts.
		if stored := vlJSONText([]byte(rows[i].line)); len(line) != len(stored) {
			wrong = append(wrong, fmt.Sprintf("line %q: %d bytes read, %d stored", rows[i].line, len(line), len(stored)))
		}
	}
	sort.Strings(wrong)
	for i, w := range wrong {
		if i == 30 {
			break
		}
		t.Error(w)
	}
	if len(wrong) > 0 {
		t.Fatalf("%d of %d groups are named otherwise than Loki names their line", len(wrong), len(rows))
	}
	t.Logf("%s: line read, %d groups named as Loki names them", version, len(rows))
	for _, flags := range logfmtIdentityFlagStages {
		flagged := make([]oraclerun.ProcessCase, len(cases))
		for i, c := range cases {
			c.Query = `{app="e"} ` + flags.text
			flagged[i] = c
		}
		want := lokiProcessAnswers(t, "logfmt_identity_flags_"+flags.name, flagged)
		rowLevels := p.newLogRowLevels()
		var wrong []string
		differs, errored := 0, 0
		for _, res := range results {
			entry, _ := logfmtIdentityLineEntry(res.GetObject("metric"))
			i, _ := strconv.Atoi(parseStreamLabelsUncached(asString(entry["_stream"]))["i"])
			got := namer.logfmtIdentityRowLabelsWith(flags.stage, entry, &rowLevels)
			if fmt.Sprint(got) != fmt.Sprint(want[i].Labels) {
				wrong = append(wrong, fmt.Sprintf("%s line %q: line read %v, Loki %v", flags.text, rows[i].line, got, want[i].Labels))
			}
			if fmt.Sprint(want[i].Labels) != fmt.Sprint(answers[i].Labels) {
				differs++
			}
			if want[i].Labels[errorLabel] != "" {
				errored++
			}
		}
		sort.Strings(wrong)
		for i, w := range wrong {
			if i == 30 {
				break
			}
			t.Error(w)
		}
		if len(wrong) > 0 {
			t.Fatalf("%s: %d of %d groups are named otherwise than Loki names their line", flags.text, len(wrong), len(rows))
		}
		if differs < 1000 {
			t.Fatalf("%s: %d lines Loki names otherwise than without the flags: the table no longer tells them apart", flags.text, differs)
		}
		checkLogfmtFlagCandidates(t, backend, recorded, version, at, rows, flags.name, flags.stage, answers, want)
		t.Logf("%s: %s: %d groups named as Loki names them, %d otherwise than the bare parser, %d with __error__", version, flags.text, len(rows), differs, errored)
	}
}

// checkLogfmtFlagCandidates holds the flag screen (lower.LogfmtFlagCandidates) to Loki over the table, as VictoriaLogs
// reads its regexp: every row the screen leaves out is a line Loki names with the flags as without them (want, the
// flagged answers; bare, the answers without the flags).
func checkLogfmtFlagCandidates(t *testing.T, backend *oraclerun.VLServer, recorded logfmtVLRecording, version string, at time.Time, rows []logfmtIdentityRow, name string, stage *logqlpkg.ParserStage, bare, want []oraclerun.ProcessAnswer) {
	t.Helper()
	query := logfmtIdentityLineText(logsql.AllOf{logsql.Wildcard{}, lower.LogfmtFlagCandidates(stage.KeepEmpty)}, logsql.PipeFields{Labels: []string{"_stream"}})
	form := url.Values{"query": {query}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
	body := logfmtVLAnswer(t, backend, recorded, version, "flag_candidates_"+name, query, form)
	candidate := map[int]bool{}
	for _, text := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		if text == "" {
			continue
		}
		var row map[string]string
		if err := json.Unmarshal([]byte(text), &row); err != nil {
			t.Fatal(err)
		}
		i, err := strconv.Atoi(parseStreamLabelsUncached(row["_stream"])["i"])
		if err != nil {
			t.Fatalf("row %s: %v", text, err)
		}
		candidate[i] = true
	}
	plain, otherwise := 0, 0
	for i := range rows {
		if candidate[i] {
			continue
		}
		plain++
		if fmt.Sprint(want[i].Labels) != fmt.Sprint(bare[i].Labels) {
			otherwise++
			if otherwise <= 30 {
				t.Errorf("%s: line %q left out by the flag screen, named %v with the flags, %v without", name, rows[i].line, want[i].Labels, bare[i].Labels)
			}
		}
	}
	if otherwise > 0 {
		t.Fatalf("%s: %d of %d plain lines are named otherwise with the flags", name, otherwise, plain)
	}
	if plain < 100 || len(candidate) < 100 {
		t.Fatalf("%s: %d plain lines, %d candidates: the table no longer holds both", name, plain, len(candidate))
	}
	t.Logf("%s: %s: %d lines left out by the flag screen, each named as without the flags; %d candidates", version, name, plain, len(candidate))
}

// logfmtIdentityFlagStages are the logfmt flags the identity's line read names its groups with.
var logfmtIdentityFlagStages = []struct {
	name, text string
	stage      *logqlpkg.ParserStage
}{
	{"strict", "| logfmt --strict", &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true}},
	{"keep_empty", "| logfmt --keep-empty", &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, KeepEmpty: true}},
	{"strict_keep_empty", "| logfmt --strict --keep-empty", &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true, KeepEmpty: true}},
}

// metadata is what Loki stores beside the row as structured metadata, and VictoriaLogs as its fields.
func (r logfmtIdentityRow) metadata() map[string]string {
	m := map[string]string{}
	if r.detectedLevel != "" {
		m[detectedLevelLabel] = r.detectedLevel
	}
	if r.storedLevel != "" {
		m["level"] = r.storedLevel
	}
	return m
}

// logfmtIdentityEntry is a row of the VictoriaLogs answer as the route's exact read returns it.
func logfmtIdentityEntry(row map[string]string) map[string]interface{} {
	entry := map[string]interface{}{}
	for _, name := range []string{"_msg", "_stream", "level", detectedLevelLabel} {
		if v, ok := row[name]; ok {
			entry[name] = v
		}
	}
	return entry
}

// logfmtIdentityIngestLevel is the detected_level the proxy derives for a row stored without one, from the stored
// row alone (stream, stored level, line).
func logfmtIdentityIngestLevel(n *rootNamer, row logfmtIdentityRow) string {
	pairs := make([]string, 0, len(row.stream))
	for _, kv := range row.stream {
		pairs = append(pairs, kv[0]+"="+strconv.Quote(kv[1]))
	}
	sort.Strings(pairs)
	entry := map[string]interface{}{"_msg": row.line, "_stream": "{" + strings.Join(pairs, ",") + "}"}
	if row.storedLevel != "" {
		entry["level"] = row.storedLevel
	}
	levels := n.p.newLogRowLevels()
	labels := cloneStringMap(n.p.logQueryStreamDescriptor(n.lt, entry["_stream"].(string), row.storedLevel, n.streamLabelCache, n.streamDescriptorCache).translatedLabels)
	setBareParserMetricDetectedLevel(labels, entry, n.p.logQueryStreamDescriptor(n.lt, entry["_stream"].(string), row.storedLevel, n.streamLabelCache, n.streamDescriptorCache), &levels)
	return labels[detectedLevelLabel]
}

// logfmtIdentityLabels names a canonical value's series as the identity's clean groups are named, ok false for a
// value the proxy marks dirty itself (logfmtIdentityGroupDirty).
func logfmtIdentityLabels(n *rootNamer, value string) (map[string]string, bool) {
	if logfmtIdentityGroupDirty(value) {
		return nil, false
	}
	return n.logfmtIdentityMetric(value), true
}

func readLogfmtIdentityRecording(t *testing.T) logfmtVLRecording {
	t.Helper()
	f, err := os.Open(logfmtIdentityVLRecordingPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1 records it", logfmtIdentityVLRecordingPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec logfmtVLRecording
	if err := json.NewDecoder(zr).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

func writeLogfmtIdentityRecording(t *testing.T, rec logfmtVLRecording) {
	t.Helper()
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	zw.ModTime = time.Time{}
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(rec); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logfmtIdentityVLRecordingPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
