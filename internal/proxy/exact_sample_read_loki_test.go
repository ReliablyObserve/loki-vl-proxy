package proxy

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// sum_over_time, and avg_over_time over an extraction list, to Loki's last digit. Loki adds a window's samples one by
// one in time order; a sum per bucket adds them in another order, and VictoriaLogs' decimal parse reads 1.89 as
// 1.8900000000000001. The answers are Loki's engine's (testdata/loki_engine/exact_digits.jsonl.gz) compared as text,
// over answers VictoriaLogs v1.49.0 and v1.54.0 gave to the proxy's own requests (testdata/vl_answers/); a request
// with no recorded answer fails the test. LVP_RUN_ORACLES=1 records both again.

// exactValues are the values of a set's lines, in turn.
var exactValues = map[string][]string{
	// Several decimals a bucket, and texts VictoriaLogs' parse misreads (0.7, 1.89, 1.755).
	"decimal": {"0.1", "0.2", "0.7", "1.89", "1.755", "33.3", "1234.57", "-0.3", "-0", "5"},
	// Whole numbers only: the whole-number sum is Loki's.
	"whole": {"1", "2", "300", "70000", "999999999999999", "0", "5"},
	// Whole numbers whose total passes 2^53: the sum would round, so the samples are added.
	"huge":     {"999999999999999", "999999999999999", "999999999999999", "1"},
	"duration": {"1.89s", "700ms", "1h1.755s", "3us", "0s"},
	"bytes":    {"1.89KB", "7B", "1.5MiB", "0.7kB"},
}

var exactSets = []string{"decimal", "whole", "huge", "duration", "bytes"}

const exactStart, exactSpan = int64(1_700_000_000), int64(120)

type exactCase struct {
	set, id, query string
	instant        bool
}

func exactCases() []exactCase {
	var out []exactCase
	for _, set := range exactSets {
		unwrap := "amount"
		switch set {
		case "duration":
			unwrap = "duration(amount)"
		case "bytes":
			unwrap = "bytes(amount)"
		}
		for _, parser := range []string{"logfmt", "logfmt route,amount"} {
			id := set + "-logfmt"
			if strings.Contains(parser, ",") {
				id += "-list"
			}
			q := `({app="` + set + `"} | ` + parser + ` | unwrap ` + unwrap + ` [1m])`
			out = append(out, exactCase{set, id + "-sum", "sum_over_time" + q, false})
			if set == "decimal" || set == "huge" {
				out = append(out, exactCase{set, id + "-sum-instant", "sum_over_time" + q, true})
			}
			if strings.Contains(parser, ",") {
				out = append(out, exactCase{set, id + "-avg", "avg_over_time" + q, false})
			}
		}
	}
	return out
}

// exactData is each set's lines for Loki's engine and VictoriaLogs' store: two routes, a line every 2.3 s of each, so
// a 10 s bucket holds several.
func exactData() ([]oraclerun.EngineDataSet, oraclerun.ServeDataSet) {
	var sets []oraclerun.EngineDataSet
	var store oraclerun.ServeDataSet
	for _, name := range exactSets {
		values := exactValues[name]
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": name, "service_name": name, "detected_level": "unknown"}}
		i := 0
		for at := (exactStart - 70) * int64(time.Second); at <= (exactStart+exactSpan)*int64(time.Second); at += 1_150 * int64(time.Millisecond) {
			line := fmt.Sprintf("route=r%d amount=%s", i%2, values[(i/2+i%2*3)%len(values)])
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: at, Line: line})
			store.Rows = append(store.Rows, oraclerun.ServeRow{TS: at, Stream: [][2]string{{"app", name}, {"service_name", name}}, Fields: [][2]string{{"_msg", line}}})
			i++
		}
		set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
		for _, c := range exactCases() {
			if c.set != name {
				continue
			}
			step := 10 * time.Second
			if c.instant {
				step = 0
			}
			set.Requests = append(set.Requests, lokiMetricRequest(c.id, c.query, exactStart, exactStart+exactSpan, step))
		}
		sets = append(sets, set)
	}
	return sets, store
}

type vlExchange struct {
	Request string `json:"request"`
	Status  int    `json:"status"`
	Body    string `json:"body"`
}

// recordedVL serves VictoriaLogs' recorded answers, keyed by path and form without the timeout; with upstream set it
// asks VictoriaLogs and keeps each answer for save.
type recordedVL struct {
	mu       sync.Mutex
	upstream string
	answers  map[string]vlExchange
	missing  []string
	calls    int
	// reads counts the bucket reads that add in the proxy or sum whole numbers.
	reads int
}

func (v *recordedVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	form := url.Values{}
	for k, values := range r.Form {
		if k != "timeout" {
			form[k] = values
		}
	}
	// The label inventory's reads in the background are at the wall clock's window: not part of an answer.
	if form.Get("query") == "*" {
		_, _ = io.WriteString(w, `{"values":[]}`)
		return
	}
	key := r.URL.Path + "?" + form.Encode()
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls++
	if strings.HasSuffix(r.URL.Path, "/stats_query_range") {
		v.reads++
	}
	a, ok := v.answers[key]
	if v.upstream != "" && !ok {
		resp, err := http.PostForm(v.upstream+r.URL.Path, r.Form)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		a, ok = vlExchange{Request: key, Status: resp.StatusCode, Body: string(body)}, true
		v.answers[key] = a
	}
	if !ok {
		v.missing = append(v.missing, key)
		http.Error(w, "not recorded", http.StatusInternalServerError)
		return
	}
	if strings.HasPrefix(a.Body, "{") {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(a.Status)
	_, _ = io.WriteString(w, a.Body)
}

func openRecordedVL(t *testing.T, version, modfile string, store oraclerun.ServeDataSet) (*recordedVL, func()) {
	t.Helper()
	path := filepath.Join("testdata", "vl_answers", "exact_digits_"+version+".jsonl.gz")
	v := &recordedVL{answers: map[string]vlExchange{}}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		server, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), modfile, []oraclerun.ServeDataSet{store})
		if err != nil {
			t.Fatal(err)
		}
		v.upstream = server.URL
		return v, func() {
			server.Stop()
			keys := make([]string, 0, len(v.answers))
			for k := range v.answers {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var buf bytes.Buffer
			zw := gzip.NewWriter(&buf)
			enc := json.NewEncoder(zw)
			for _, k := range keys {
				if err := enc.Encode(v.answers[k]); err != nil {
					t.Fatal(err)
				}
			}
			if err := zw.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("%v: record VictoriaLogs' answers with LVP_RUN_ORACLES=1", err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 1<<28)
	for sc.Scan() {
		var e vlExchange
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		v.answers[e.Request] = e
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return v, func() {}
}

// TestSumAndListAverageMatchLokiDigits: every point of sum_over_time, and of avg_over_time over an extraction list,
// is Loki's text: whether the window's rows take the whole-number sum first or list their samples at once.
//
// conformance: semantics/sum-over-time-bucket-fold-digits, semantics/avg-over-time-loki-mean
func TestSumAndListAverageMatchLokiDigits(t *testing.T) {
	sets, store := exactData()
	answers := lokiEngineAnswers(t, "exact_digits", sets)
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			vl, done := openRecordedVL(t, version.name, version.modfile, store)
			defer done()
			backend := httptest.NewServer(vl)
			defer backend.Close()
			defer func(rows int64) { exactWholeProbeRows = rows }(exactWholeProbeRows)
			for _, probe := range []int64{20_000, 0} {
				exactWholeProbeRows = probe
				for _, c := range exactCases() {
					t.Run(fmt.Sprintf("probe-from-%d-rows/%s", probe, c.id), func(t *testing.T) {
						requireExactAnswer(t, vl, backend.URL, sets, answers, c)
					})
				}
			}
		})
	}
}

func requireExactAnswer(t *testing.T, vl *recordedVL, backend string, sets []oraclerun.EngineDataSet, answers map[string]lokiEngineAnswer, c exactCase) {
	t.Helper()
	want := answers[c.id]
	if want.Status != http.StatusOK {
		t.Fatalf("recorded Loki answer %d %s", want.Status, want.Error)
	}
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	path := "/loki/api/v1/query_range?"
	if c.instant {
		path = "/loki/api/v1/query?"
	}
	var req oraclerun.EngineRequest
	for _, set := range sets {
		for _, r := range set.Requests {
			if r.ID == c.id {
				req = r
			}
		}
	}
	res := doCompatProxyRequest(p, path+req.Form, map[string]string{"X-Scope-OrgID": "0"})
	vl.mu.Lock()
	missing := vl.missing
	vl.missing = nil
	reads := vl.reads
	vl.reads = 0
	vl.mu.Unlock()
	if len(missing) > 0 {
		t.Fatalf("VictoriaLogs request not recorded (LVP_RUN_ORACLES=1 records): %.600s", missing[0])
	}
	if reads == 0 {
		t.Errorf("no bucket read: the raw evaluator answered")
	}
	if res.Code != http.StatusOK {
		t.Fatalf("proxy %d: %.300s", res.Code, res.Body.String())
	}
	got, err := decodeLokiSeries(res.Body.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	loki, err := decodeLokiSeries(want.Body)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Points) != len(loki.Points) {
		t.Fatalf("proxy %d series, Loki %d", len(got.Points), len(loki.Points))
	}
	wrong, total := 0, 0
	for key, points := range loki.Points {
		gotPoints, ok := got.Points[key]
		if !ok {
			t.Fatalf("no series %s from the proxy: %.300s", key, res.Body.String())
		}
		if len(gotPoints) != len(points) {
			t.Errorf("%s: proxy %d points, Loki %d", key, len(gotPoints), len(points))
		}
		for at, v := range points {
			total++
			if gotPoints[at] != v {
				if wrong++; wrong == 1 {
					t.Errorf("%s at %d: proxy %s, Loki %s", key, at, gotPoints[at], v)
				}
			}
		}
	}
	if wrong > 0 || total == 0 {
		t.Errorf("%d of %d points differ from Loki", wrong, total)
	}
}
