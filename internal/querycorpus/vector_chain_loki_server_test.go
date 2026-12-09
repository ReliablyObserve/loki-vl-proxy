package querycorpus_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The Loki server is the reference where its answers differ from its engine's. An avg_over_time grouped by labels
// of its own is one: the server (3.7.10, the bench stack) divides the sum of the unwrapped values by the count of
// the group's lines, those without the unwrapped label too, where the engine alone leaves those lines out
// (semantics/aggregation-over-range-by-not-applied). The queries of vectorChainServerQueries are held to the
// server's answers, recorded with LVP_RECORD_LOKI_SERVER=<Loki URL> (the bench stack's Loki, for one): the
// fixture's streams are pushed to it a whole number of days later than the fixture writes them (so every step grid
// and split interval falls alike), its answers are read back and moved by the same days, and the file keeps them
// with the server's build. The engine's answers stay recorded too (their inputs hash keeps the file current).

const vectorChainServerPath = "testdata/vector-chain-loki-server.jsonl.gz"

// vectorChainServerQueries are the differential's queries whose reference is the recorded Loki server.
var vectorChainServerQueries = []string{
	`min by (ns) (avg_over_time({job="vcl"} | logfmt | unwrap amount [5m]) by (ns, app))`,
	`min by (ns) (avg_over_time({job="vcu"} | logfmt | unwrap amount [5m]) by (ns, app))`,
	`avg_over_time({job="vcu"} | logfmt | unwrap amount [5m]) by (ns, app)`,
	`min by (ns) (avg_over_time({job="vcr"} | logfmt | unwrap amount [5m]) by (ns, app))`,
	`avg_over_time({job="vcr"} | logfmt | unwrap amount [5m]) by (ns, app)`,
	`avg_over_time({job="vcr"} | logfmt | unwrap amount [5m])`,
}

// vectorChainServerRecord is one query's recorded server answers, at the fixture's times.
type vectorChainServerRecord struct {
	Q      string                      `json:"q"`
	Inputs string                      `json:"inputs"`
	Build  string                      `json:"loki_build"`
	Loki   map[string]metricLokiAnswer `json:"loki"`
}

// readVectorChainServer reads the recorded server answers by query.
func readVectorChainServer(t *testing.T) map[string]*vectorChainServerRecord {
	t.Helper()
	f, err := os.Open(vectorChainServerPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RECORD_LOKI_SERVER=<Loki URL> records it", vectorChainServerPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*vectorChainServerRecord{}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	for sc.Scan() {
		var r vectorChainServerRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		out[r.Q] = &r
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// recordVectorChainServer pushes the fixtures of the server queries to the Loki at base and records its answers.
func recordVectorChainServer(t *testing.T, base string, queries []metricQuery) {
	t.Helper()
	byQ := map[string]metricQuery{}
	for _, mq := range queries {
		byQ[mq.q] = mq
	}
	// Whole hours (metricEnd is midnight), so the shifted requests keep every grid and Loki's hourly query splits; the
	// shifted fixture ends between 10 and 70 minutes ago. Lines a day old were accepted but never read back by the stack's
	// Loki within minutes of a flush; lines of the last hours are read as the stack's own seed is.
	shift := time.Now().Add(-10 * time.Minute).Sub(metricEnd).Truncate(time.Hour)
	build := lokiServerGet(t, base, "/loki/api/v1/status/buildinfo")
	var info struct{ Version, Revision string }
	_ = json.Unmarshal(build, &info)
	pushed := map[string]bool{}
	var recs []vectorChainServerRecord
	for _, q := range vectorChainServerQueries {
		mq, ok := byQ[q]
		if !ok {
			t.Fatalf("%s is not a differential query", q)
		}
		if h := mq.fix.hash(); !pushed[h] {
			pushed[h] = true
			pushLokiServer(t, base, mq.fix, shift)
		}
		rec := vectorChainServerRecord{Q: q, Inputs: mq.inputsHash(), Build: info.Version + " " + info.Revision, Loki: map[string]metricLokiAnswer{}}
		for _, mr := range mq.reqs {
			form, path := shiftedForm(t, mr, shift)
			body, status := lokiServerQuery(t, base, path, form)
			answer := metricLokiAnswer{Status: status}
			if status == http.StatusOK {
				answer.Body = unshiftAnswer(t, body, shift)
			} else {
				answer.Error = strings.TrimSpace(string(body))
			}
			rec.Loki[mr.kind] = answer
		}
		recs = append(recs, rec)
	}
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	zw.ModTime = time.Time{}
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	for _, r := range recs {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vectorChainServerPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d queries from Loki %s %s, %s later than the fixture", len(recs), info.Version, info.Revision, shift)
}

// pushLokiServer pushes a fixture to the Loki at base, shift later, flushes it and waits until Loki's range path
// counts all of its lines.
func pushLokiServer(t *testing.T, base string, fix metricFixture, shift time.Duration) {
	t.Helper()
	type stream struct {
		Stream map[string]string `json:"stream"`
		Values [][]any           `json:"values"`
	}
	streams := make([]stream, len(fix.Streams))
	for i, labels := range fix.Streams {
		streams[i].Stream = labels
	}
	for _, e := range fix.Entries {
		v := []any{strconv.FormatInt(e.TS+int64(shift), 10), e.Line}
		if len(e.Metadata) > 0 {
			v = append(v, e.Metadata)
		}
		streams[e.Stream].Values = append(streams[e.Stream].Values, v)
	}
	body, err := json.Marshal(map[string]any{"streams": streams})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(base+"/loki/api/v1/push", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	msg, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("push: %d %s", resp.StatusCode, msg)
	}
	// Loki reads data older than its query_ingesters_within from its store only, and its range path sizes shards
	// from the index the flush writes: the lines are flushed, then counted on the range path until all are read.
	flush, err := http.Post(base+"/flush", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = flush.Body.Close()
	jobs := map[string]bool{}
	for _, s := range fix.Streams {
		jobs[s["job"]] = true
	}
	names := make([]string, 0, len(jobs))
	for j := range jobs {
		names = append(names, j)
	}
	sort.Strings(names)
	// Tumbling ten-minute windows from 90 minutes before the end: every line of the fixture (it spans 80) counted once.
	end := metricEnd.Add(shift)
	form := url.Values{"query": {fmt.Sprintf(`sum(count_over_time({job=~"%s"}[10m]))`, strings.Join(names, "|"))},
		"start": {end.Add(-80 * time.Minute).Format(time.RFC3339)}, "end": {end.Format(time.RFC3339)}, "step": {"600"}}
	var got float64
	for deadline := time.Now().Add(5 * time.Minute); ; {
		b, status := lokiServerQuery(t, base, "/loki/api/v1/query_range", form)
		got = 0
		var doc struct {
			Data struct {
				Result []struct {
					Values [][2]any `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if status == http.StatusOK && json.Unmarshal(b, &doc) == nil {
			for _, r := range doc.Data.Result {
				for _, v := range r.Values {
					n, _ := strconv.ParseFloat(fmt.Sprint(v[1]), 64)
					got += n
				}
			}
		}
		if int(got) == len(fix.Entries) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Loki's range path reads %v of the %d pushed lines: %d %.300s", got, len(fix.Entries), status, b)
		}
		time.Sleep(5 * time.Second)
	}
}

// shiftedForm is a request's form with its times shift later, and its path.
func shiftedForm(t *testing.T, mr metricRequest, shift time.Duration) (url.Values, string) {
	t.Helper()
	form := url.Values{}
	for k, v := range mr.form {
		form[k] = append([]string(nil), v...)
	}
	if mr.instant {
		sec, err := strconv.ParseInt(form.Get("time"), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		form.Set("time", strconv.FormatInt(sec+int64(shift/time.Second), 10))
		return form, "/loki/api/v1/query"
	}
	for _, k := range []string{"start", "end"} {
		at, err := time.Parse(time.RFC3339Nano, form.Get(k))
		if err != nil {
			t.Fatal(err)
		}
		form.Set(k, at.Add(shift).Format(time.RFC3339Nano))
	}
	return form, "/loki/api/v1/query_range"
}

func lokiServerQuery(t *testing.T, base, path string, form url.Values) ([]byte, int) {
	t.Helper()
	resp, err := http.PostForm(base+path, form)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return b, resp.StatusCode
}

func lokiServerGet(t *testing.T, base, path string) []byte {
	t.Helper()
	resp, err := http.Get(base + path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %v %.300s", path, resp.StatusCode, err, b)
	}
	return b
}

// unshiftAnswer moves the times of a Loki answer (a vector or a matrix) shift earlier, back to the fixture's, and
// drops the statistics, which time and the server's state make vary.
func unshiftAnswer(t *testing.T, body []byte, shift time.Duration) json.RawMessage {
	t.Helper()
	var doc struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string           `json:"resultType"`
			Result     []map[string]any `json:"result"`
		} `json:"data"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("%v: %.300s", err, body)
	}
	back := func(p []any) {
		n, err := p[0].(json.Number).Float64()
		if err != nil {
			t.Fatal(err)
		}
		p[0] = json.Number(strconv.FormatFloat(n-shift.Seconds(), 'f', -1, 64))
	}
	if doc.Data.Result == nil {
		doc.Data.Result = []map[string]any{}
	}
	for _, r := range doc.Data.Result {
		if v, ok := r["value"].([]any); ok {
			back(v)
		}
		if vs, ok := r["values"].([]any); ok {
			for _, v := range vs {
				back(v.([]any))
			}
		}
	}
	out, err := json.Marshal(map[string]any{"status": doc.Status, "data": map[string]any{"resultType": doc.Data.ResultType, "result": doc.Data.Result}})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
