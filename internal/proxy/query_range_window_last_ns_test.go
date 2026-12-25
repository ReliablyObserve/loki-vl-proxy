package proxy

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// conformance: semantics/query-range-window-last-nanosecond

// The recording of TestQueryRangeWindowLastNanosecondMatchesLoki: Loki's
// answer to each request (the Loki engine) and real VictoriaLogs' answer to
// each boundary probe, per version. LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1
// records it again.
const windowLastNsRecordingPath = "testdata/query_range_window_last_ns.json.gz"

type windowLastNsRecording struct {
	// Loki is the timestamps of Loki's answer to each request, in its order.
	Loki map[string][]int64 `json:"loki"`
	// VL is real VictoriaLogs' rows for each probe ("start:end"), by version.
	VL map[string]map[string][]int64 `json:"vl"`
}

// windowLastNsBase is the hour the data is laid out around: far enough back
// that every window is settled (kept by the window cache).
var windowLastNsBase = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// windowLastNsRows is one stream's rows: every 7 minutes, and at each hour
// from 30h before the base to 4h after it, the hour's last nanosecond, the
// hour itself and its first nanosecond after: the rows a window's end decides.
func windowLastNsRows() []int64 {
	seen := map[int64]bool{}
	from, to := windowLastNsBase.Add(-30*time.Hour), windowLastNsBase.Add(4*time.Hour)
	for ts := from; ts.Before(to); ts = ts.Add(7 * time.Minute) {
		seen[ts.Add(13*time.Second).UnixNano()] = true
	}
	for h := from; h.Before(to); h = h.Add(time.Hour) {
		for _, d := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond} {
			seen[h.Add(d).UnixNano()] = true
		}
	}
	rows := make([]int64, 0, len(seen))
	for ts := range seen {
		rows = append(rows, ts)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i] < rows[j] })
	return rows
}

type windowLastNsCase struct {
	id         string
	start, end time.Time
	limit      int
	direction  string
}

// windowLastNsCases: both directions; ranges ending on and off the hour, one
// window and several, up to 25h; every row, and limits that cut the answer
// right at, before and after an interior window's last nanosecond.
func windowLastNsCases(rows []int64) []windowLastNsCase {
	b := windowLastNsBase
	ranges := []struct {
		name       string
		start, end time.Time
	}{
		{"3h off the hour", b.Add(-10 * time.Minute), b.Add(2*time.Hour + 50*time.Minute)},
		{"3h on the hour", b.Add(-time.Hour), b.Add(2 * time.Hour)},
		{"1h on the hour", b, b.Add(time.Hour)},
		{"2h ending 1ns past the hour", b, b.Add(2*time.Hour + time.Nanosecond)},
		{"6h off the hour", b.Add(-3*time.Hour - 50*time.Minute), b.Add(2*time.Hour + 10*time.Minute)},
		{"25h", b.Add(-25 * time.Hour), b},
	}
	var cases []windowLastNsCase
	for _, r := range ranges {
		for _, dir := range []string{"backward", "forward"} {
			all := lokiNewestOrOldest(rows, nil, r.start.UnixNano(), r.end.UnixNano(), 0, dir)
			limits := []int{5000}
			// The first interior hour's last nanosecond in read order: the limit
			// that ends the answer on it, and one each side.
			for i, ts := range all {
				if (ts+1)%int64(time.Hour) == 0 && ts+1 > r.start.UnixNano() && ts+1 < r.end.UnixNano() {
					limits = append(limits, i, i+1, i+2)
					break
				}
			}
			for _, limit := range limits {
				if limit <= 0 {
					continue
				}
				cases = append(cases, windowLastNsCase{
					id:    fmt.Sprintf("%s %s limit %d", r.name, dir, limit),
					start: r.start, end: r.end, limit: limit, direction: dir,
				})
			}
		}
	}
	return cases
}

// windowLastNsProbes are [start, end) reads around an hour: VictoriaLogs reads
// a window from its start up to its end left out.
func windowLastNsProbes() [][2]int64 {
	h := windowLastNsBase.Add(time.Hour).UnixNano()
	return [][2]int64{{h - 1000, h - 1}, {h - 1000, h}, {h - 1, h}, {h, h}, {h, h + 1}, {h - int64(time.Hour), h}}
}

// TestQueryRangeWindowLastNanosecondMatchesLoki: a windowed log query answers
// Loki's lines, the rows at an interior window's last nanosecond included.
// Until 2026-12-24 each window but the last ended 1 ns before the next one
// started and VictoriaLogs, reading a window's end left out, read that
// nanosecond in no window: a 3h query lost its rows at hh:59:59.999999999.
//
// In CI the proxy reads the lead-window fake, whose [start, end) reads equal
// real VictoriaLogs' recorded answers to the boundary probes, and its answers
// must equal Loki's recorded ones. With LVP_RUN_ORACLES=1 the proxy also reads
// real VictoriaLogs (v1.49.0 and v1.56.0) and must answer the same.
func TestQueryRangeWindowLastNanosecondMatchesLoki(t *testing.T) {
	rows := windowLastNsRows()
	cases := windowLastNsCases(rows)
	probes := windowLastNsProbes()
	oracles := os.Getenv("LVP_RUN_ORACLES") == "1"
	var rec windowLastNsRecording
	if oracles && os.Getenv("LVP_RECORD_VL_ORACLE") == "1" {
		rec = recordWindowLastNs(t, rows, cases, probes)
		writeWindowLastNsRecording(t, rec)
	} else {
		rec = readWindowLastNsRecording(t)
	}

	// The fake reads what real VictoriaLogs reads.
	fake := &leadWindowFakeVL{rows: rows}
	for version, answers := range rec.VL {
		for _, pr := range probes {
			key := strconv.FormatInt(pr[0], 10) + ":" + strconv.FormatInt(pr[1], 10)
			want, ok := answers[key]
			if !ok {
				t.Fatalf("%s: probe %s not recorded", version, key)
			}
			if got := fake.between(pr[0], pr[1]); !sameTimestamps(got, want) {
				t.Fatalf("probe [%d, %d): the fake reads %v, VictoriaLogs %s %v", pr[0], pr[1], got, version, want)
			}
		}
	}
	if len(rec.VL) < 2 {
		t.Fatalf("%d VictoriaLogs versions recorded, want v1.49.0 and v1.56.0", len(rec.VL))
	}

	check := func(name string, backend string) {
		for _, c := range cases {
			want, ok := rec.Loki[c.id]
			if !ok {
				t.Fatalf("%s: not recorded", c.id)
			}
			p := newLeadWindowProxy(t, backend, 6)
			code, got := leadWindowQuery(t, p, c.start, c.end, c.limit, c.direction)
			if code != http.StatusOK || !sameTimestamps(got, want) {
				t.Errorf("%s, %s: status %d, %d lines, Loki %d; missing %v", name, c.id, code, len(got), len(want), missingTimestamps(want, got))
			}
		}
	}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	check("fake", srv.URL)

	if !oracles {
		return
	}
	for _, v := range windowLastNsVLVersions {
		backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{windowLastNsServeRows(rows)})
		if err != nil {
			t.Fatal(err)
		}
		front := httptest.NewServer(levelSweepVLFront(v.version, backend.URL))
		check("VictoriaLogs "+v.version, front.URL)
		front.Close()
		backend.Stop()
	}
}

var windowLastNsVLVersions = []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}}

func windowLastNsServeRows(rows []int64) oraclerun.ServeDataSet {
	var set oraclerun.ServeDataSet
	for _, ts := range rows {
		set.Rows = append(set.Rows, oraclerun.ServeRow{TS: ts, Stream: [][2]string{{"app", "svc"}}, Fields: [][2]string{{"_msg", "line " + strconv.FormatInt(ts, 10)}}})
	}
	return set
}

func recordWindowLastNs(t *testing.T, rows []int64, cases []windowLastNsCase, probes [][2]int64) windowLastNsRecording {
	t.Helper()
	rec := windowLastNsRecording{Loki: map[string][]int64{}, VL: map[string]map[string][]int64{}}
	st := oraclerun.EngineStream{Labels: map[string]string{"app": "svc"}}
	for _, ts := range rows {
		st.Entries = append(st.Entries, oraclerun.EngineEntry{TS: ts, Line: "line " + strconv.FormatInt(ts, 10)})
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{st}}
	for _, c := range cases {
		form := url.Values{"query": {`{app="svc"}`}, "start": {strconv.FormatInt(c.start.UnixNano(), 10)},
			"end": {strconv.FormatInt(c.end.UnixNano(), 10)}, "limit": {strconv.Itoa(c.limit)}, "direction": {c.direction}}
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: c.id, Unaligned: true, Form: form.Encode()})
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		a := answers[c.id]
		if a.Status != http.StatusOK {
			t.Fatalf("%s: Loki status %d %s", c.id, a.Status, a.Error)
		}
		var body struct {
			Data struct {
				Result []struct {
					Values [][]string `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(a.Body, &body); err != nil {
			t.Fatalf("%s: %v", c.id, err)
		}
		got := []int64{}
		for _, s := range body.Data.Result {
			for _, v := range s.Values {
				ts, err := strconv.ParseInt(v[0], 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, ts)
			}
		}
		rec.Loki[c.id] = got
	}
	for _, v := range windowLastNsVLVersions {
		backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{windowLastNsServeRows(rows)})
		if err != nil {
			t.Fatal(err)
		}
		rec.VL[v.version] = map[string][]int64{}
		for _, pr := range probes {
			rec.VL[v.version][strconv.FormatInt(pr[0], 10)+":"+strconv.FormatInt(pr[1], 10)] = windowLastNsProbe(t, backend.URL, pr[0], pr[1])
		}
		backend.Stop()
	}
	return rec
}

// windowLastNsProbe is the rows real VictoriaLogs answers for [start, end), oldest first.
func windowLastNsProbe(t *testing.T, base string, start, end int64) []int64 {
	t.Helper()
	form := url.Values{"query": {`app:="svc" | sort by (_time)`}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(end, 10)}}
	resp, err := http.PostForm(base+"/select/logsql/query", form)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("probe [%d, %d): %d %s", start, end, resp.StatusCode, b)
	}
	got := []int64{}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "" {
			continue
		}
		var row struct {
			Time string `json:"_time"`
		}
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		ts, err := time.Parse(time.RFC3339Nano, row.Time)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ts.UnixNano())
	}
	return got
}

func readWindowLastNsRecording(t *testing.T) windowLastNsRecording {
	t.Helper()
	f, err := os.Open(windowLastNsRecordingPath)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 LVP_RECORD_VL_ORACLE=1 records it", windowLastNsRecordingPath, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec windowLastNsRecording
	if err := json.NewDecoder(zr).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

func writeWindowLastNsRecording(t *testing.T, rec windowLastNsRecording) {
	t.Helper()
	f, err := os.Create(windowLastNsRecordingPath)
	if err != nil {
		t.Fatal(err)
	}
	zw, _ := gzip.NewWriterLevel(f, gzip.BestCompression)
	enc := json.NewEncoder(zw)
	if err := enc.Encode(rec); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func sameTimestamps(a, b []int64) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

func missingTimestamps(want, got []int64) []string {
	have := map[int64]bool{}
	for _, ts := range got {
		have[ts] = true
	}
	var out []string
	for _, ts := range want {
		if !have[ts] {
			out = append(out, time.Unix(0, ts).UTC().Format(time.RFC3339Nano))
		}
	}
	if len(out) > 5 {
		out = append(out[:5], fmt.Sprintf("and %d more", len(out)-5))
	}
	return out
}
