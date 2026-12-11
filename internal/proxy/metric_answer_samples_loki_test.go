package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Issue #2072's request, a range function of an unwrapped label at a 1 s step over hours, answered by the proxy and
// by Loki's engine (test/oracle/loki engine; LVP_RUN_ORACLES=1 records it again) over the same lines: 100 streams
// with a line every 30 s for 3 hours (10,801 points a series, under Loki's 11,000), 1,080,100 samples. Three requests:
// #2072's own (min_over_time, which the bucket merge answered without counting its samples), the same range as
// quantile_over_time(0.5, …), which the raw evaluator refused above 1,000,000 samples before (400), and the same range
// as max_over_time(…) * 2, whose operand the scalar match held whole past its bounds before (400). Loki's answers are
// about 33 MB, so what is kept of each is its digest (series, samples, and the SHA-256 of its points in a canonical
// order) in testdata/loki_engine/metric_answer_samples_2072*.json.

const (
	samples2072Recorded = "metric_answer_samples_2072.json"
	samples2072Query    = `min_over_time({app="samples"} | logfmt | unwrap v [1m])`
	// The median of the one or two lines a minute holds: half the sum of two quarters, exact in a float64.
	samples2072QuantileRecorded = "metric_answer_samples_2072_quantile.json"
	samples2072QuantileQuery    = `quantile_over_time(0.5, {app="samples"} | logfmt | unwrap v [1m])`
	// A number applied to the range: the operand was held whole on the way to the scalar match, past its bounds above
	// about a million samples (400); the range's answer now streams through the number (binary_scalar_root.go).
	samples2072DoubleRecorded = "metric_answer_samples_2072_double.json"
	samples2072DoubleQuery    = `max_over_time({app="samples"} | logfmt | unwrap v [1m]) * 2`
	samples2072Pods           = 100
	samples2072Start          = int64(1_800_000_000)
	samples2072Span           = 3 * 3600
)

// samples2072Digest is what is recorded of an answer.
type samples2072Digest struct {
	Key     string `json:"inputs"`
	Status  int    `json:"status"`
	Series  int    `json:"series"`
	Samples int    `json:"samples"`
	SHA256  string `json:"sha256"`
}

// samples2072Value is the value of pod's line i: quarters from 0 to 249.75.
func samples2072Value(pod, i int) string {
	return strconv.FormatFloat(float64((i*37+pod*11)%1000)/4, 'f', -1, 64)
}

// samples2072Set is the lines (a line every 30 s from 30 s before the start) and the request.
func samples2072Set(name, query string) (oraclerun.EngineDataSet, []vlemu.Row) {
	var set oraclerun.EngineDataSet
	var rows []vlemu.Row
	for pod := 0; pod < samples2072Pods; pod++ {
		name := fmt.Sprintf("p%02d", pod)
		// The labels Loki's ingest gives such a stream: service_name from app, and detected_level "unknown" for lines
		// without a level (the engine is given them as they would be stored).
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": "samples", "pod": name, "service_name": "samples", "detected_level": "unknown"}}
		for i, at := 0, samples2072Start-30; at <= samples2072Start+samples2072Span; i, at = i+1, at+30 {
			// Each pod's lines a second apart from the others', so no two lines share a time.
			ts := at*1e9 + int64(pod)*int64(time.Second)/samples2072Pods
			line := "v=" + samples2072Value(pod, i)
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts, Line: line})
			value, _ := strconv.ParseFloat(samples2072Value(pod, i), 64)
			rows = append(rows, vlemu.Row{TS: ts, Stream: `{app="samples",pod="` + name + `",service_name="samples"}`, Labels: map[string]string{}, Value: value, Msg: line})
		}
		set.Streams = append(set.Streams, stream)
	}
	set.Requests = []oraclerun.EngineRequest{lokiMetricRequest(name, query, samples2072Start, samples2072Start+samples2072Span, time.Second)}
	return set, rows
}

// digestSamples2072 is the digest of a query_range answer: its points in a canonical order (series by label text,
// points by time, each value as written).
func digestSamples2072(t *testing.T, key string, status int, body []byte) samples2072Digest {
	t.Helper()
	d := samples2072Digest{Key: key, Status: status}
	if status != http.StatusOK {
		return d
	}
	series, err := decodeLokiSeries(body)
	if err != nil {
		t.Fatalf("%v: %.300s", err, body)
	}
	labels := make([]string, 0, len(series.Points))
	for l := range series.Points {
		labels = append(labels, l)
	}
	sort.Strings(labels)
	h := sha256.New()
	for _, l := range labels {
		points := series.Points[l]
		at := make([]int64, 0, len(points))
		for ts := range points {
			at = append(at, ts)
		}
		sort.Slice(at, func(i, j int) bool { return at[i] < at[j] })
		_, _ = fmt.Fprintf(h, "%s\n", l)
		for _, ts := range at {
			_, _ = fmt.Fprintf(h, "%d %s\n", ts, points[ts])
		}
		d.Samples += len(at)
	}
	d.Series, d.SHA256 = len(labels), hex.EncodeToString(h.Sum(nil))
	return d
}

// samples2072Loki is the recorded digest of Loki's answer, recorded first with LVP_RUN_ORACLES=1.
func samples2072Loki(t *testing.T, set oraclerun.EngineDataSet, recorded string) samples2072Digest {
	t.Helper()
	path := filepath.Join(lokiEngineDir(), recorded)
	key := lokiEngineKey(set, set.Requests[0])
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
		if err != nil {
			t.Fatal(err)
		}
		a := answers[set.Requests[0].ID]
		if a.Status != http.StatusOK {
			t.Fatalf("Loki answered %d %s", a.Status, a.Error)
		}
		b, _ := json.MarshalIndent(digestSamples2072(t, key, a.Status, a.Body), "", "  ")
		if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v: record Loki's answer with LVP_RUN_ORACLES=1", err)
	}
	var d samples2072Digest
	if err := json.Unmarshal(b, &d); err != nil {
		t.Fatal(err)
	}
	if d.Key != key {
		t.Fatalf("%s: recorded for other lines or another request: record again with LVP_RUN_ORACLES=1", path)
	}
	return d
}

// TestMetricAnswerSamplesMatchRecordedLoki: the proxy answers #2072's request, the same range as a quantile and doubled, at
// its default bounds as Loki does: 200 with Loki's 100 series and 1,080,100 samples, every point equal (the digests).
//
// conformance: semantics/metric-answer-samples-loki-maximum, semantics/scalar-on-range-metric-streams
func TestMetricAnswerSamplesMatchRecordedLoki(t *testing.T) {
	if testing.Short() {
		t.Skip("about a million samples")
	}
	for _, c := range []struct{ name, query, recorded string }{
		{"2072", samples2072Query, samples2072Recorded},
		{"2072-quantile", samples2072QuantileQuery, samples2072QuantileRecorded},
		{"2072-double", samples2072DoubleQuery, samples2072DoubleRecorded},
	} {
		t.Run(c.name, func(t *testing.T) { matchSamples2072(t, c.name, c.query, c.recorded) })
	}
}

func matchSamples2072(t *testing.T, name, query, recorded string) {
	set, rows := samples2072Set(name, query)
	want := samples2072Loki(t, set, recorded)
	if want.Status != http.StatusOK || want.Samples <= 1_000_000 {
		t.Fatalf("recorded Loki answer: %+v", want)
	}
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+set.Requests[0].Form, map[string]string{"X-Scope-OrgID": "0"})
	got := digestSamples2072(t, want.Key, res.Code, res.Body.Bytes())
	if got != want {
		body := res.Body.String()
		if strings.Contains(body, `"error"`) {
			t.Fatalf("proxy %+v (%.300s), Loki %+v", got, body, want)
		}
		t.Fatalf("proxy %+v, Loki %+v", got, want)
	}
}
