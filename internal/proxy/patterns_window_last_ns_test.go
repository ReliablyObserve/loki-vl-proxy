package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// conformance: semantics/query-range-window-last-nanosecond

// The recording of TestPatternsWindowsCountTheLastNanosecond: real
// VictoriaLogs' (v1.56.0) answer to every read the /patterns flows send, by
// path and form. LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1 records it again.
const patternsLastNsRecordingPath = "testdata/patterns_window_last_ns_vl.json.gz"

// patternsLastNsRows: one pattern's lines once a minute from start+1m to
// end-1m, and one at each interior hour's last nanosecond.
func patternsLastNsRows(start, end time.Time) []int64 {
	var rows []int64
	for ts := start.Add(time.Minute); ts.Before(end.Add(-time.Minute)); ts = ts.Add(time.Minute) {
		rows = append(rows, ts.Add(7*time.Second).UnixNano())
	}
	for h := start.Truncate(time.Hour).Add(time.Hour); h.Before(end); h = h.Add(time.Hour) {
		rows = append(rows, h.Add(-time.Nanosecond).UnixNano())
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i] < rows[j] })
	return rows
}

// TestPatternsWindowsCountTheLastNanosecond: /patterns over a range split into
// windows counts every line of the range once, a line at a window's last
// nanosecond included, as Loki counts every line it was sent. Until 2026-12-24
// the counts flow's and the sampled flow's windows ended 1 ns before the next
// one started and VictoriaLogs, reading a window's end left out, read that
// nanosecond in no window.
func TestPatternsWindowsCountTheLastNanosecond(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 10, 0, 0, time.UTC)
	end := start.Add(3 * time.Hour)
	rows := patternsLastNsRows(start, end)

	var mu sync.Mutex
	recorded := map[string]vlAnswer{}
	upstream := ""
	if os.Getenv("LVP_RUN_ORACLES") == "1" && os.Getenv("LVP_RECORD_VL_ORACLE") == "1" {
		var set oraclerun.ServeDataSet
		for _, ts := range rows {
			set.Rows = append(set.Rows, oraclerun.ServeRow{TS: ts, Stream: [][2]string{{"app", "web"}}, Fields: [][2]string{{"_msg", "request served path=/api status=ok"}, {"level", "info"}}})
		}
		backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), "", []oraclerun.ServeDataSet{set})
		if err != nil {
			t.Fatal(err)
		}
		defer backend.Stop()
		upstream = backend.URL
		defer writePatternsLastNsRecording(t, recorded)
	} else {
		recorded = readPatternsLastNsRecording(t)
	}
	front := vlReplayFront(t, "v1.56.0", upstream, recorded, &mu)
	srv := httptest.NewServer(front)
	defer srv.Close()

	for _, flow := range []struct {
		name   string
		counts bool
	}{{"counts", true}, {"sampled", false}} {
		t.Run(flow.name, func(t *testing.T) {
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", PatternsCounts: flow.counts})
			if err != nil {
				t.Fatal(err)
			}
			q := url.Values{"query": {`{app="web"}`}, "start": {strconv.FormatInt(start.Unix(), 10)}, "end": {strconv.FormatInt(end.Unix(), 10)}, "step": {"60s"}}
			w := httptest.NewRecorder()
			p.handlePatterns(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+q.Encode(), nil))
			if w.Code != http.StatusOK {
				t.Fatalf("status %d: %s", w.Code, w.Body)
			}
			var resp patternsResponse
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			counted := 0
			for _, e := range resp.Data {
				for _, s := range e.Samples {
					n, _ := numberToInt(s[1])
					counted += n
				}
			}
			if counted != len(rows) {
				t.Fatalf("%d lines counted, want every line of the range: %d (%d of them at an hour's last nanosecond)", counted, len(rows), 3)
			}
		})
	}
}

func readPatternsLastNsRecording(t *testing.T) map[string]vlAnswer {
	t.Helper()
	f, err := os.Open(patternsLastNsRecordingPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1 records it", patternsLastNsRecordingPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	answers := map[string]vlAnswer{}
	if err := json.NewDecoder(zr).Decode(&answers); err != nil {
		t.Fatal(err)
	}
	return answers
}

func writePatternsLastNsRecording(t *testing.T, answers map[string]vlAnswer) {
	t.Helper()
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err := json.NewEncoder(zw).Encode(answers); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(patternsLastNsRecordingPath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
