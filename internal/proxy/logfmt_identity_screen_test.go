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
	`a=1 b`, `b a=1`, `a=-1 b=+2`, `a="" a=1`, `a=1 a=""`, `i=7 x=1`, `level=warn x=1`, `service_name=s x=1`,
	`ts=12 level=info caller=handler.go:42 msg="request done" method=GET path=/api/v1/users status=200 duration=12ms`,
	`time=2026-12-15T10:00:00.123Z level=error err="dial tcp 10.0.0.1:5432: connect: connection refused" component=db`,
	`msg="user \"bob\" logged in" user=bob ip=10.1.2.3`, `level=info url="http://x/y?a=1&b=2" k=v`, `level=info empty= k=v`,
	`lvl=INFO latency=0.25 size=1KiB tags=a,b,c`, `level=info msg=hello\ world`,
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

// logfmtIdentityRow is one line of the table with what Loki and VictoriaLogs store beside it: the stream labels (a
// level label on some), and the detected_level Loki's ingester writes as structured metadata (stored by
// VictoriaLogs as a field of the row).
type logfmtIdentityRow struct {
	line          string
	stream        [][2]string
	detectedLevel string
}

func logfmtIdentityTable() []logfmtIdentityRow {
	r := rand.New(rand.NewSource(7))
	lines := append([]string{}, logfmtIdentityHazards...)
	for len(lines) < 4000 {
		lines = append(lines, logfmtIdentityLine(r))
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
		rows[i] = logfmtIdentityRow{line: line, stream: stream, detectedLevel: level}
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
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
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
	cases := make([]oraclerun.ProcessCase, len(rows))
	for i, row := range rows {
		labels := map[string]string{}
		for _, kv := range row.stream {
			labels[kv[0]] = kv[1]
		}
		cases[i] = oraclerun.ProcessCase{ID: strconv.Itoa(i), Query: `{app="e"} | logfmt`, Labels: labels, Line: row.line,
			Metadata: map[string]string{detectedLevelLabel: row.detectedLevel}}
	}
	answers := lokiProcessAnswers(t, "logfmt_identity_screen", cases)
	at := time.Unix(1700000400, 0).UTC()
	var store oraclerun.ServeDataSet
	for i, row := range rows {
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano() + int64(i), Stream: row.stream,
			Fields: [][2]string{{"_msg", row.line}, {detectedLevelLabel, row.detectedLevel}}})
	}
	var pipes []logsql.Pipe
	pipes = append(pipes, logsql.PipeCopy{Pairs: [][2]string{{"i", "__lvp_i"}}})
	pipes = append(pipes, lower.LogfmtIdentityScreenPipes()...)
	pipes = append(pipes, lower.LogfmtIdentityKeyPipes()...)
	pipes = append(pipes, logsql.PipeFields{Labels: []string{"__lvp_i", lower.LogfmtIdentityDirtyField, dynamicSeriesHashLabel}})
	query := appendMixedClassPipes("*", pipes)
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
			p := lineFieldsProxy(t, "http://127.0.0.1:1", "buffered")
			namer := p.newRootNamer(t.Context(), nil, bareParserMetricCompatSpec{funcName: "count_over_time", baseQuery: `{app="e"} | logfmt`})
			defer namer.close()
			dirty, clean := 0, 0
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
				if row[lower.LogfmtIdentityDirtyField] == "1" {
					dirty++
					continue
				}
				got, ok := logfmtIdentityLabels(namer, row[dynamicSeriesHashLabel])
				if !ok {
					dirty++ // the proxy marks the group: the exact reader answers it
					continue
				}
				clean++
				want := answers[i].Labels
				if fmt.Sprint(got) != fmt.Sprint(want) {
					wrong = append(wrong, fmt.Sprintf("line %q: proxy %v, Loki %v", rows[i].line, got, want))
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
				t.Fatalf("%d of %d clean rows are named otherwise than Loki names them", len(wrong), clean)
			}
			if clean < 300 {
				t.Fatalf("only %d clean rows: the table no longer holds plain lines", clean)
			}
			t.Logf("%s: %d rows, %d clean (Loki's labels), %d read exactly", version.name, len(rows), clean, dirty)
		})
	}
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
