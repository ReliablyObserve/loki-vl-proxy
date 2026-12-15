package proxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Count and digest the wire bytes without holding a second matrix.
type rootDigestWriter struct {
	*httptest.ResponseRecorder
	sum           hash.Hash
	size, largest int
}

func (w *rootDigestWriter) SetWriteDeadline(time.Time) error { return nil }
func (w *rootDigestWriter) Write(b []byte) (int, error) {
	if w.Code != http.StatusOK {
		return w.ResponseRecorder.Write(b)
	}
	w.size += len(b)
	w.largest = max(w.largest, len(b))
	return w.sum.Write(b)
}

// conformance: semantics/metric-answer-samples-loki-maximum, semantics/unwrap-bare-root-sum-series, loki_api_v1_query_range
func TestRootSumStreamBeyondDefault(t *testing.T) {
	const points = 11000
	const count = 501
	const samples = count * points
	start := time.Unix(1700000000, 0)
	c := rootChunkRead{manualFunc: "sum", startT: start, endT: start.Add((points - 1) * time.Second), step: time.Second, window: points * time.Second}
	series := make(map[string]manualSeriesSamples, count)
	var values strings.Builder
	for i := 0; i < points; i++ {
		if i > 0 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, `[%d,"1"]`, start.Unix()+int64(i))
	}
	want := sha256.New()
	fmt.Fprint(want, `{"data":{"result":[`)
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("%04d", i)
		series[key] = manualSeriesSamples{Metric: map[string]string{"id": key}, Samples: []rangeMetricSample{{ts: start.Add(-time.Second).UnixNano(), value: 1}}}
		if i > 0 {
			fmt.Fprint(want, ",")
		}
		fmt.Fprintf(want, `{"metric":{"id":"%s"},"values":[%s]}`, key, values.String())
	}
	fmt.Fprint(want, `],"resultType":"matrix"},"status":"success"}`)
	for _, tc := range []struct {
		name         string
		flag, tenant int
		ok           bool
	}{
		{"automatic", 0, 0, true},
		{"held", 0, 0, false},
		{"no deadline", 0, 0, false},
		{"no connection deadline support", 0, 0, false},
		{"explicit default", DefaultBinaryMetricMaxOutputSamples, 0, false},
		{"one short", samples - 1, 0, false},
		{"tenant default value", 0, DefaultBinaryMetricMaxOutputSamples, false},
		{"at limit", samples, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{MaxStatsQuerySeries: count}
			cfg.ExecutionLimits.BinaryMetricMaxOutputSamples = tc.flag
			if tc.tenant > 0 {
				cfg.TenantLimits = map[string]map[string]any{"0": {"binary_metric_max_output_samples": tc.tenant}}
			}
			p := answerStreamProxy(t, tc.name != "held", 64<<10, cfg)
			if tc.name == "no deadline" {
				p.streamedAnswerWriteTimeout = 0
			}
			rec := &rootDigestWriter{ResponseRecorder: httptest.NewRecorder(), sum: sha256.New()}
			var parent http.ResponseWriter = rec
			if tc.name == "no connection deadline support" {
				parent = rec.ResponseRecorder
			}
			// This in-memory writer checks bytes and sample limits. Keep CPU
			// time under race and coverage instrumentation off the request
			// clock. TestAnswerStreamLifetimeAndPace exercises real deadlines.
			var code int
			synctest.Test(t, func(t *testing.T) {
				ctx, w, done := answerStreamRequest(p, parent, nil)
				defer done()
				ctx = withExecutionLimits(ctx, p.requestExecutionLimits("0"))
				code = p.writeRootMatrix(ctx, w, c, series)
			})
			if !tc.ok {
				if code != 400 || rec.Code != 400 || rec.size != 0 || rec.Body.String() != "limit reached while evaluating the query" {
					t.Fatalf("status %d/%d, streamed %d, error %.140q", code, rec.Code, rec.size, rec.Body.String())
				}
				return
			}
			if code != 200 || rec.Code != 200 || !rec.Flushed || rec.largest > 1<<20 || string(rec.sum.Sum(nil)) != string(want.Sum(nil)) {
				t.Fatalf("status %d/%d bytes=%d largest=%d error=%.130q", code, rec.Code, rec.size, rec.largest, rec.Body.String())
			}
			t.Logf("samples=%d bytes=%d largest write=%d", samples, rec.size, rec.largest)
		})
	}
}

// rootSumDigest sorts only the per-series hashes. Each covers the complete
// label set and the ordered timestamp/value pairs as returned over HTTP.
func rootSumDigest(t *testing.T, r io.Reader) string {
	t.Helper()
	var reply struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Metric map[string]string
				Values json.RawMessage
			}
		}
	}
	if err := json.NewDecoder(r).Decode(&reply); err != nil {
		t.Fatal(err)
	}
	if reply.Status != "success" || reply.Data.ResultType != "matrix" || len(reply.Data.Result) != 1101 {
		t.Fatalf("unexpected %s %s %d", reply.Status, reply.Data.ResultType, len(reply.Data.Result))
	}
	var hashes []string
	for _, s := range reply.Data.Result {
		if bytes.Count(s.Values, []byte("[")) != 5001 {
			t.Fatalf("incomplete series %v", s.Metric)
		}
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, fmt.Sprintf("%x", sha256.Sum256(b)))
	}
	sort.Strings(hashes)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(hashes, "\n"))))
}

// conformance: semantics/metric-answer-samples-loki-maximum, semantics/unwrap-bare-root-sum-series, loki_api_v1_query_range
func TestRootSumStreamMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("5,505,000 samples")
	}
	const streamStart int64 = 1767225600
	const q = `sum_over_time({app="samples"} | json | unwrap v [5000s])`
	req := lokiMetricRequest("root-sum-stream", q, streamStart, streamStart+4999, time.Second)
	set := oraclerun.EngineDataSet{MaxSeries: 1101, Requests: []oraclerun.EngineRequest{req}}
	var rows []vlemu.Row
	for i := 0; i < set.MaxSeries; i++ {
		name := fmt.Sprintf("p%04d", i)
		ts := streamStart*1e9 - int64(i+1)*100000
		line := fmt.Sprintf(`{"v":%d}`, i+1)
		labels := map[string]string{"app": "samples", "pod": name, "service_name": "samples", "detected_level": "unknown"}
		set.Streams = append(set.Streams, oraclerun.EngineStream{Labels: labels, Entries: []oraclerun.EngineEntry{{TS: ts, Line: line}}})
		rows = append(rows, vlemu.Row{TS: ts, Stream: `{app="samples",pod="` + name + `",service_name="samples"}`, Labels: map[string]string{}, Value: float64(i + 1), Msg: line})
	}
	path := filepath.Join(lokiEngineDir(), "root_sum_stream.json")
	key := lokiEngineKey(set, req)
	var want samples2072Digest
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		answers, err := oraclerun.LokiEngine("../../test/oracle/loki", []oraclerun.EngineDataSet{set})
		if err != nil {
			t.Fatal(err)
		}
		a := answers[req.ID]
		if a.Status != 200 {
			t.Fatalf("Loki %d %s", a.Status, a.Error)
		}
		want = samples2072Digest{Key: key, Status: a.Status, Series: set.MaxSeries, Samples: set.MaxSeries * 5000, SHA256: rootSumDigest(t, bytes.NewReader(a.Body))}
		b, err := json.MarshalIndent(want, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, append(b, '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, &want); err != nil || want.Key != key || want.Status != 200 || want.Series != 1101 || want.Samples != 5505000 {
		t.Fatalf("stale recording: %v %+v", err, want)
	}
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	p, err := New(Config{BackendURL: backend.URL, LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: set.MaxSeries, StreamedAnswerWriteTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err = p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	res, err := srv.Client().Get(srv.URL + "/loki/api/v1/query_range?" + req.Form)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != want.Status {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 300))
		t.Fatalf("proxy %d %.300s vs Loki %d, routes %v", res.StatusCode, b, want.Status, shadowCounts(t, p))
	}
	if got := rootSumDigest(t, res.Body); got != want.SHA256 {
		t.Fatalf("proxy %s vs Loki %s", got, want.SHA256)
	}
}
