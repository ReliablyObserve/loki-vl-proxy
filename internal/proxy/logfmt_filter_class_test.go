package proxy

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// logfmtFilterTestFilters are the filters of the class the guard tests hold to Loki, by key.
var logfmtFilterTestFilters = map[string][]struct{ op, value string }{
	"caller": {
		{"!=", ""}, {"=", "x"}, {"=", "a"}, {"=", "card"}, {"=~", "x.*"}, {"=~", "[a-z]+"}, {"=~", ".+"}, {"=~", "[^a]+"}, {"=~", "a|x"},
	},
	"k8s_pod_name": {{"!=", ""}, {"=", "x"}, {"=~", "x.*"}},
}

// logfmtFilterTestLines are the lines of the table: the forward-order table, the generated lines around each key and
// lines of the logfmt-only reading (a JSON body Loki's logfmt decoder reads its own way, quoted values, tabs).
func logfmtFilterTestLines() []string {
	seen := map[string]bool{}
	var lines []string
	add := func(line string) {
		if !seen[line] {
			seen[line] = true
			lines = append(lines, line)
		}
	}
	for _, line := range mixedForwardOrderLines {
		add(line)
	}
	for _, key := range []string{"caller", "k8s_pod_name"} {
		for _, line := range presenceGeneratedLines(2118, 1200, key) {
			add(line)
		}
	}
	for _, line := range []string{
		`level=info msg="hello world" caller=x`, `caller=x level=info`, `caller=a level=info msg="a b"`, `msg="a b" caller=card`,
		`caller=x msg="a \"b\" c"`, `msg="a \"b\" c" caller=x`, `msg="peer said \"busy\"" caller=a`, `caller="x y"`, `caller=x,y`, `caller=x;y`,
		`{"caller":"x"}`, `{"caller":"x"} level=info`, `level=info {"caller":"x"}`, `{caller=x}`, `{caller=x level=info}`, `{ caller=x }`,
		"level=info\tcaller=x", "caller=x\tlevel=info", "caller=x\nlevel=info", `caller=x  level=info`, `caller=x   `, `caller=x `, ` caller=x`,
		`caller=x level="info`, `caller=x level=info"`, `caller=x level=in"fo`, `"caller"=x`, `caller="x" level=info msg="open`,
		`level=info msg="open caller=x`, `level=info msg="open" caller=x`, `level=info msg="o\"pen caller=x`, `msg='x' caller=a`, `caller='x'`,
		`caller=a=b`, `caller==a`, `caller=a caller=b`, `caller= caller=b`, `caller="" caller=b`, `caller=b caller=`, `caller.x=1 caller=a`,
		`req=1 caller=a`, `k8s=1 k8s_pod_name=x`, `k8s.pod=1 k8s_pod_name=x`, `k8s.pod.name=x`, `k8s-pod-name=x k8s_pod_name=y`, `k8s_pod_name=y k8s-pod-name=x`,
		`k8s_pod_name=x`, `k8s_pod_name=card`, `k8s_pod_name="x y"`, `Caller=x`, `CALLER=x`, `caller_extracted=x`, `callers=x`, `acaller=x`,
		"caller=é", "caller=żółw", "caller=a b", "caller=a b", "caller=K", "caller=x\u0085", "caller=x y",
	} {
		add(line)
	}
	return lines
}

// logfmtFilterTestCases are the lines under the logfmt pipelines of each key: the labels after `| logfmt`, and one
// pipeline per filter.
func logfmtFilterTestCases(lines []string) []oraclerun.ProcessCase {
	var cases []oraclerun.ProcessCase
	for ki, key := range []string{"caller", "k8s_pod_name"} {
		queries := []string{`{app="e"} | logfmt`}
		for _, f := range logfmtFilterTestFilters[key] {
			queries = append(queries, fmt.Sprintf(`{app="e"} | logfmt | %s%s%q`, key, f.op, f.value))
		}
		for qi, q := range queries {
			for li, line := range lines {
				cases = append(cases, oraclerun.ProcessCase{ID: fmt.Sprintf("%d/%d/%d", ki, qi, li), Query: q, Labels: map[string]string{"app": "e"}, Line: line})
			}
		}
	}
	return cases
}

// TestLogfmtFilterClassGuardsMatchRecordedLoki holds the logfmt filter class's dirty-row guards to Loki: over
// VictoriaLogs v1.49 and v1.56 (test/oracle/vl serve), every line of the table that the class calls clean has, under
// each filter of the class, the keep and the value Loki's `| logfmt | K<filter>` gives it (recorded with the pipeline
// oracle). It also logs, per guard, the lines on which only that guard stands between the unpack and a different
// answer.
//
// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtFilterClassGuardsMatchRecordedLoki(t *testing.T) {
	live := os.Getenv("LVP_RUN_ORACLES") == "1"
	var recorded logfmtVLRecording
	if !live {
		recorded = readLogfmtVLRecording(t)
	} else if os.Getenv("LVP_RECORD_VL_ORACLE") == "1" {
		recorded = logfmtVLRecording{}
		t.Cleanup(func() { writeLogfmtVLRecording(t, recorded) })
	}
	lines := logfmtFilterTestLines()
	cases := logfmtFilterTestCases(lines)
	answers := lokiProcessAnswers(t, "logfmt_filter_class", cases)
	type want struct {
		value string
		keep  []bool
	}
	keys := []string{"caller", "k8s_pod_name"}
	wants := map[string][]want{} // key -> per line
	n := 0
	for _, key := range keys {
		perLine := make([]want, len(lines))
		for qi := 0; qi <= len(logfmtFilterTestFilters[key]); qi++ {
			for li := range lines {
				answer := answers[n]
				n++
				if answer.Error != "" {
					t.Fatalf("Loki rejects %q: %s", cases[n-1].Query, answer.Error)
				}
				if qi == 0 {
					perLine[li].value = answer.Labels[key]
					continue
				}
				perLine[li].keep = append(perLine[li].keep, answer.Keep)
			}
		}
		wants[key] = perLine
	}
	at := time.Unix(1700000400, 0).UTC()
	var store oraclerun.ServeDataSet
	for i, line := range lines {
		store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at.UnixNano(), Stream: [][2]string{{"app", fmt.Sprintf("p%d", i)}}, Fields: [][2]string{{"_msg", line}}})
	}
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
			needed := map[string][]string{}
			dirtyCount, cleanCount := 0, 0
			for _, key := range keys {
				class := logfmtFilterClass{key: key}
				line, word := logfmtDirtyGuards(class)
				var names []string
				var parts []logsql.FilterExpr
				for _, g := range line {
					names, parts = append(names, g.name), append(parts, g.filter)
				}
				for _, g := range word {
					names, parts = append(names, g.name), append(parts, logsql.AllOf{presenceMsg(logsql.FieldOpPhrase, key), g.filter})
				}
				pipes := []logsql.Pipe{
					logsql.PipeUnpackLogfmt{Fields: []string{key}, ResultPrefix: logfmtGuardPrefix},
					logsql.PipeFormat{Template: "1", ResultField: "__vlr", If: class.dirtyFilter()},
				}
				fields := []string{class.valueField(), "__vlr"}
				for i, part := range parts {
					field := fmt.Sprintf("__vlg_g%d", i)
					pipes = append(pipes, logsql.PipeFormat{Template: "1", ResultField: field, If: part})
					fields = append(fields, field)
				}
				query := appendMixedClassPipes("*", pipes)
				var conds []string
				for i, f := range logfmtFilterTestFilters[key] {
					cond, err := translator.NewLabelFilterCondition(class.valueField(), f.op, f.value)
					if err != nil {
						t.Fatal(err)
					}
					field := fmt.Sprintf("__vlg_k%d", i)
					conds = append(conds, field)
					query += " | format if (" + logsQLLabelCondition(cond) + ") \"1\" as " + field
					fields = append(fields, field)
				}
				query = appendMixedClassPipes(query, []logsql.Pipe{logsql.PipeFields{Labels: append([]string{"_stream"}, fields...)}})
				form := url.Values{"query": {query}, "start": {at.Add(-time.Minute).Format(time.RFC3339)}, "end": {at.Add(time.Minute).Format(time.RFC3339)}}
				body := logfmtVLAnswer(t, backend, recorded, version.name, key, query, form)
				rows := strings.Split(strings.TrimSpace(string(body)), "\n")
				if len(rows) != len(lines) {
					t.Fatalf("%s: %d rows for %d lines", key, len(rows), len(lines))
				}
				for _, text := range rows {
					var row map[string]string
					if err := json.Unmarshal([]byte(text), &row); err != nil {
						t.Fatal(err)
					}
					var index int
					if _, err := fmt.Sscanf(row["_stream"], `{app="p%d"}`, &index); err != nil {
						t.Fatalf("stream %q: %v", row["_stream"], err)
					}
					l, loki := lines[index], wants[key][index]
					// The value the class reads equals Loki's whenever the row is clean; the keep of every filter too.
					agrees := true
					value := row[class.valueField()]
					if value != loki.value {
						agrees = false
					}
					for i := range conds {
						if (row[conds[i]] == "1") != loki.keep[i] {
							agrees = false
						}
					}
					if row["__vlr"] == "1" {
						dirtyCount++
						var fired []string
						for i, name := range names {
							if row[fmt.Sprintf("__vlg_g%d", i)] == "1" {
								fired = append(fired, name)
							}
						}
						if len(fired) == 0 {
							t.Errorf("%s %q: dirty with no guard part", key, l)
						}
						if !agrees && len(fired) == 1 {
							needed[fired[0]] = append(needed[fired[0]], key+" "+l)
						}
						continue
					}
					cleanCount++
					if !agrees {
						t.Errorf("%s %q: clean, but VictoriaLogs reads value %q keeps %v and Loki value %q keeps %v", key, l, value, conds, loki.value, loki.keep)
					}
				}
			}
			t.Logf("%d lines, %d clean and %d dirty key readings", len(lines), cleanCount, dirtyCount)
			line, word := logfmtDirtyGuards(logfmtFilterClass{key: "caller"})
			var names []string
			for _, g := range append(line, word...) {
				names = append(names, g.name)
			}
			sort.Strings(names)
			for _, name := range slices.Compact(names) {
				t.Logf("guard %-14s alone separates %d line(s) from a different answer: %q", name, len(needed[name]), needed[name])
			}
		})
	}
}

// logfmtVLRecordingPath holds VictoriaLogs' answers to the guard test's queries, per version and key, with the hash
// of the query text each answers: the CI run replays them, so a change to the class's guard text fails until the
// file is recorded again (LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1).
const logfmtVLRecordingPath = "testdata/vl_oracle/logfmt_filter_class.json.gz"

type logfmtVLRecording map[string]struct {
	Query string `json:"query_sha256"`
	Body  string `json:"body"`
}

func readLogfmtVLRecording(t *testing.T) logfmtVLRecording {
	t.Helper()
	f, err := os.Open(logfmtVLRecordingPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1 records it", logfmtVLRecordingPath, err)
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

func writeLogfmtVLRecording(t *testing.T, rec logfmtVLRecording) {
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
	if err := os.MkdirAll(filepath.Dir(logfmtVLRecordingPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logfmtVLRecordingPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// logfmtVLAnswer is VictoriaLogs' answer to the guard query: read from the oracle (and recorded on request), or
// replayed from the recording when its query text is the one the recording answers.
func logfmtVLAnswer(t *testing.T, backend *oraclerun.VLServer, rec logfmtVLRecording, version, key, query string, form url.Values) []byte {
	t.Helper()
	return logfmtVLAnswerAt(t, backend, rec, version, key, "/select/logsql/query", query, form)
}

// logfmtVLAnswerAt is logfmtVLAnswer from the endpoint path.
func logfmtVLAnswerAt(t *testing.T, backend *oraclerun.VLServer, rec logfmtVLRecording, version, key, path, query string, form url.Values) []byte {
	t.Helper()
	sum := sha256.Sum256([]byte(query))
	hash := hex.EncodeToString(sum[:])
	name := version + "|" + key
	if backend == nil {
		got, ok := rec[name]
		if !ok || got.Query != hash {
			t.Fatalf("%s: the recorded VictoriaLogs answer is not for the class's current guard query (%s): record it with LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1", name, hash[:12])
		}
		return []byte(got.Body)
	}
	resp, err := http.PostForm(backend.URL+path, form)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if rec != nil {
		rec[name] = struct {
			Query string `json:"query_sha256"`
			Body  string `json:"body"`
		}{hash, string(body)}
	}
	return body
}
