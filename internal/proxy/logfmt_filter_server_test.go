package proxy

import (
	"bufio"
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
	"strconv"
	"testing"
	"time"
)

// The logfmt filter class's lines are also held to a real Loki server (3.7.10): every line of the guard table is
// pushed as a stream of its own to the server, whole hours later than the recorded times, and each filter of the
// class is asked as `sum by (n) (count_over_time({app="lfcsrv", g="<group>"} | logfmt | K<filter> [1h]))`. The file
// keeps, per filter, the lines the server counts and its build. TestLogfmtFilterClassRecordedServerMatchesPipeline
// holds those to the pipeline oracle's keep decision, which the guard test uses, so a line Loki's logfmt parser
// rejects (a parse error the grouping folds away, answered with 200) is held to the server and not only to the engine.
//
// LVP_RECORD_LOKI_SERVER=<Loki URL> records the file.

const logfmtFilterServerPath = "testdata/logfmt_filter_class_server.json.gz"

const logfmtFilterServerGroup = 300

type logfmtFilterServerRecord struct {
	Build  string           `json:"loki_build"`
	Lines  string           `json:"lines_sha256"`
	Counts map[string][]int `json:"counts"` // "key|op|value" -> lines the server counts (indexes)
	Status map[string]int   `json:"status"` // "key|op|value" -> the worst HTTP status over the groups
}

func logfmtFilterServerKey(key, op, value string) string { return key + "|" + op + "|" + value }

func logfmtFilterLinesHash(lines []string) string {
	h := sha256.New()
	for _, l := range lines {
		_, _ = h.Write([]byte(strconv.Itoa(len(l)) + ":" + l + "\n"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func logfmtServerGet(t *testing.T, base, path string, form url.Values) ([]byte, int) {
	t.Helper()
	var resp *http.Response
	var err error
	if form == nil {
		resp, err = http.Get(base + path)
	} else {
		resp, err = http.PostForm(base+path, form)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return body, resp.StatusCode
}

func recordLogfmtFilterServer(t *testing.T, base string, lines []string) {
	t.Helper()
	var info struct{ Version, Revision string }
	b, _ := logfmtServerGet(t, base, "/loki/api/v1/status/buildinfo", nil)
	_ = json.Unmarshal(b, &info)
	// A whole number of hours before now: Loki reads such lines from its store after the flush, as the bench seed's.
	baseTime := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	type stream struct {
		Stream map[string]string `json:"stream"`
		Values [][]any           `json:"values"`
	}
	var streams []stream
	for i, line := range lines {
		ts := baseTime.Add(time.Duration(i+1) * time.Second / 2).UnixNano()
		streams = append(streams, stream{
			Stream: map[string]string{"app": "lfcsrv", "g": strconv.Itoa(i / logfmtFilterServerGroup), "n": strconv.Itoa(i)},
			Values: [][]any{{strconv.FormatInt(ts, 10), line}},
		})
	}
	for from := 0; from < len(streams); from += 500 {
		to := min(from+500, len(streams))
		body, _ := json.Marshal(map[string]any{"streams": streams[from:to]})
		resp, err := http.Post(base+"/loki/api/v1/push", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		msg, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatalf("push: %d %s", resp.StatusCode, msg)
		}
	}
	if r, err := http.Post(base+"/flush", "", nil); err == nil {
		_ = r.Body.Close()
	}
	at := baseTime.Add(time.Hour)
	instant := func(q string) ([]byte, int) {
		return logfmtServerGet(t, base, "/loki/api/v1/query", url.Values{"query": {q}, "time": {strconv.FormatInt(at.Unix(), 10)}})
	}
	for deadline := time.Now().Add(5 * time.Minute); ; {
		b, status := instant(`sum(count_over_time({app="lfcsrv"}[1h]))`)
		var doc struct {
			Data struct {
				Result []struct {
					Value [2]any `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if status == http.StatusOK && json.Unmarshal(b, &doc) == nil && len(doc.Data.Result) == 1 && doc.Data.Result[0].Value[1] == strconv.Itoa(len(lines)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Loki counts %s of %d lines after the flush", b, len(lines))
		}
		time.Sleep(5 * time.Second)
	}
	rec := logfmtFilterServerRecord{Build: info.Version + " " + info.Revision, Lines: logfmtFilterLinesHash(lines), Counts: map[string][]int{}, Status: map[string]int{}}
	for key, filters := range logfmtFilterTestFilters {
		for _, f := range filters {
			name := logfmtFilterServerKey(key, f.op, f.value)
			rec.Counts[name] = []int{}
			for g := 0; g*logfmtFilterServerGroup < len(lines); g++ {
				q := fmt.Sprintf(`sum by (n) (count_over_time({app="lfcsrv", g="%d"} | logfmt | %s%s%q [1h]))`, g, key, f.op, f.value)
				b, status := instant(q)
				if status > rec.Status[name] {
					rec.Status[name] = status
				}
				if status != http.StatusOK {
					continue
				}
				var doc struct {
					Data struct {
						Result []struct {
							Metric map[string]string `json:"metric"`
							Value  [2]any            `json:"value"`
						} `json:"result"`
					} `json:"data"`
				}
				if err := json.Unmarshal(b, &doc); err != nil {
					t.Fatal(err)
				}
				for _, r := range doc.Data.Result {
					n, _ := strconv.Atoi(r.Metric["n"])
					if v, _ := strconv.ParseFloat(fmt.Sprint(r.Value[1]), 64); v > 0 {
						rec.Counts[name] = append(rec.Counts[name], n)
					}
				}
			}
		}
	}
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	zw.ModTime = time.Time{}
	if err := json.NewEncoder(zw).Encode(rec); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logfmtFilterServerPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d filters over %d lines from Loki %s", len(rec.Counts), len(lines), rec.Build)
}

// TestLogfmtFilterClassRecordedServerMatchesPipeline holds the recorded Loki server's answers over the guard table to
// the pipeline oracle's keep decision of each line under each filter.
//
// conformance: semantics/logfmt-filter-native-guards
func TestLogfmtFilterClassRecordedServerMatchesPipeline(t *testing.T) {
	lines := logfmtFilterTestLines()
	if base := os.Getenv("LVP_RECORD_LOKI_SERVER"); base != "" {
		recordLogfmtFilterServer(t, base, lines)
	}
	f, err := os.Open(logfmtFilterServerPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RECORD_LOKI_SERVER=<Loki URL> records it", logfmtFilterServerPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec logfmtFilterServerRecord
	if err := json.NewDecoder(bufio.NewReader(zr)).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	if rec.Lines != logfmtFilterLinesHash(lines) {
		t.Fatalf("the recorded lines are not the table's: re-record with LVP_RECORD_LOKI_SERVER")
	}
	answers := lokiProcessAnswers(t, "logfmt_filter_class", logfmtFilterTestCases(lines))
	n := 0
	mismatch := 0
	for _, key := range []string{"caller", "k8s_pod_name"} {
		n += len(lines) // the labels-only pipeline
		for _, flt := range logfmtFilterTestFilters[key] {
			name := logfmtFilterServerKey(key, flt.op, flt.value)
			if rec.Status[name] != http.StatusOK {
				t.Errorf("%s: Loki answered %d", name, rec.Status[name])
			}
			server := map[int]bool{}
			for _, i := range rec.Counts[name] {
				server[i] = true
			}
			for li, line := range lines {
				keep := answers[n].Keep
				n++
				if server[li] != keep {
					mismatch++
					if mismatch <= 20 {
						t.Errorf("%s over %q: Loki server counts %v, the pipeline keeps %v", name, line, server[li], keep)
					}
				}
			}
		}
	}
	if mismatch > 0 {
		t.Errorf("%d lines differ between the Loki server (%s) and the pipeline oracle", mismatch, rec.Build)
	}
}
