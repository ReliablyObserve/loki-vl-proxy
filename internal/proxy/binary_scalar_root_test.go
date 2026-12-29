package proxy

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// scalarRootRows: three routes, a line every 20 s for 30 minutes, values that include 0, negatives, fractions and
// large and small magnitudes.
func scalarRootRows(start int64) []vlemu.Row {
	values := []float64{0, 2.5, -3, 1e300, 1.5e-7, 123456789012.375, 7, -0.5, 42, 0.1}
	var rows []vlemu.Row
	for s := 0; s < 3; s++ {
		route := fmt.Sprintf("/r%d", s)
		for i, at := 0, start-60; at <= start+1800; i, at = i+1, at+20 {
			v := values[(i+s*3)%len(values)]
			text := strconv.FormatFloat(v, 'f', -1, 64)
			rows = append(rows, vlemu.Row{TS: at*1e9 + int64(s)*int64(time.Millisecond), Stream: `{app="sr",route="` + route + `"}`, Labels: map[string]string{}, Value: v, Msg: "v=" + text})
		}
	}
	return rows
}

func scalarRootProxy(t *testing.T, rows []vlemu.Row, streamed bool) *Proxy {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	t.Cleanup(backend.Close)
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	if streamed {
		cfg.StreamedAnswerWriteTimeout = time.Minute
	}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestScalarRootMatchesTheHeldPath: a range aggregation and a number joined by an arithmetic operator answers what the
// held path (the route off: the operand captured whole, then matchBinaryScalarContext) answers, byte for byte with the
// stats left out: the status, Content-Type, series, their order and labels, timestamps, value text and warnings, and
// one stats block. Every range function, grouping by and without, an offset, a Grafana interval token, every
// operator with the number on either side (a zero divisor, 0 * -1 = -0 as Loki writes it), the route under an
// aggregation and an outer binary, and a series limit error. The route answers first, so each operand's first
// answer is read cold through the value writer.
//
// conformance: semantics/metric-answer-samples-loki-maximum, semantics/scalar-on-range-metric-streams
func TestScalarRootMatchesTheHeldPath(t *testing.T) {
	const start = int64(1_800_000_000)
	rows := scalarRootRows(start)
	p := scalarRootProxy(t, rows, false)
	t.Cleanup(func() { scalarRootOff.Store(false) })
	U := `{app="sr"} | logfmt | unwrap v`
	operands := []string{
		`rate({app="sr"} [1m])`,
		`count_over_time({app="sr"} [1m])`,
		`bytes_rate({app="sr"} [1m])`,
		`bytes_over_time({app="sr"} [1m])`,
		"avg_over_time(" + U + " [1m])",
		"sum_over_time(" + U + " [2m])",
		"min_over_time(" + U + " [1m]) by (route)",
		"max_over_time(" + U + " [1m])",
		"max_over_time(" + U + " [1m]) without (route)",
		"stdvar_over_time(" + U + " [1m])",
		"stddev_over_time(" + U + " [1m])",
		"quantile_over_time(0.5, " + U + " [1m])",
		"first_over_time(" + U + " [1m])",
		"last_over_time(" + U + " [1m])",
		"rate_counter(" + U + " [1m])",
		`absent_over_time({app="none"} [1m])`,
		`count_over_time({app="sr"} [1m] offset 5m)`,
		`count_over_time({app="sr"} [$__auto])`,
	}
	ask := func(query, tenant string) *httptest.ResponseRecorder {
		form := url.Values{"query": {query}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(start+1800, 10)}, "step": {"15"}}.Encode()
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form, nil)
		req.Header.Set("X-Scope-OrgID", tenant)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	compare := func(query, tenant string) int {
		t.Helper()
		scalarRootOff.Store(false)
		got := ask(query, tenant)
		scalarRootOff.Store(true)
		want := ask(query, tenant)
		scalarRootOff.Store(false)
		if got.Code != want.Code || got.Header().Get("Content-Type") != want.Header().Get("Content-Type") {
			t.Fatalf("%s: %d %s, held path %d %s: %.300s | %.300s", query, got.Code, got.Header().Get("Content-Type"), want.Code, want.Header().Get("Content-Type"), got.Body.String(), want.Body.String())
		}
		if g, w := strings.Count(got.Body.String(), `"stats":`), strings.Count(want.Body.String(), `"stats":`); g != w || (got.Code == http.StatusOK && g != 1) {
			t.Fatalf("%s: %d stats blocks, held path %d", query, g, w)
		}
		if got.Code >= http.StatusBadRequest {
			if got.Body.String() != want.Body.String() {
				t.Fatalf("%s: %q, held path %q", query, got.Body.String(), want.Body.String())
			}
			return got.Code
		}
		// The same JSON (key order aside: the root writes its own envelope, as it does for the range aggregation alone).
		var g, w any
		gb, wb := stripQueryStats(got.Body.Bytes()), stripQueryStats(want.Body.Bytes())
		if err := json.Unmarshal(gb, &g); err != nil {
			t.Fatalf("%s: %v: %.300s", query, err, gb)
		}
		if err := json.Unmarshal(wb, &w); err != nil {
			t.Fatalf("%s: held path: %v: %.300s", query, err, wb)
		}
		if !reflect.DeepEqual(g, w) {
			g, w := gb, wb
			t.Fatalf("%s: %s\n%.600s\nheld path\n%.600s", query, scalarRootDiff(w, g), g, w)
		}
		return got.Code
	}
	answered := 0
	for _, operand := range operands {
		for _, op := range []string{"+", "-", "*", "/", "%", "^"} {
			for _, number := range []float64{2, -1, 0, 0.5} {
				for _, left := range []bool{false, true} {
					n := strconv.FormatFloat(number, 'f', -1, 64)
					query := operand + " " + op + " " + n
					if left {
						query = n + " " + op + " " + operand
					}
					if compare(query, "0") == http.StatusOK {
						answered++
					}
				}
			}
		}
	}
	if answered < len(operands)*6*4*2*3/4 {
		t.Fatalf("%d of %d answered", answered, len(operands)*6*4*2)
	}
	for _, query := range []string{
		"sum by (route) (max_over_time(" + U + " [1m]) * 2)",
		"(max_over_time(" + U + " [1m]) * 2) + count_over_time({app=\"sr\"} [1m])",
		"topk(2, max_over_time(" + U + " [1m]) * -1)",
	} {
		if code := compare(query, "0"); code != http.StatusOK {
			t.Fatalf("%s: %d", query, code)
		}
	}
	p.tenantLimits = map[string]map[string]any{"limited": {limitMaxQuerySeries: 2}}
	if code := compare("max_over_time("+U+" [1m]) by (route) * 2", "limited"); code < http.StatusBadRequest {
		t.Fatalf("the series limit answered %d", code)
	}
}

// scalarRootDiff compares two matrix answers: series order, labels, timestamps and value text.
func scalarRootDiff(want, got []byte) string {
	type series struct {
		Metric map[string]string `json:"metric"`
		Values [][]any           `json:"values"`
	}
	read := func(body []byte) ([]series, error) {
		var r struct {
			Status string `json:"status"`
			Data   struct {
				ResultType string   `json:"resultType"`
				Result     []series `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		if r.Status != "success" || r.Data.ResultType != "matrix" {
			return nil, fmt.Errorf("status %q type %q", r.Status, r.Data.ResultType)
		}
		return r.Data.Result, nil
	}
	w, err := read(want)
	if err != nil {
		return "held: " + err.Error()
	}
	g, err := read(got)
	if err != nil {
		return "route: " + err.Error()
	}
	if len(w) != len(g) {
		return fmt.Sprintf("%d series, held path %d", len(g), len(w))
	}
	for i := range w {
		wl, _ := json.Marshal(w[i].Metric)
		gl, _ := json.Marshal(g[i].Metric)
		if string(wl) != string(gl) {
			return fmt.Sprintf("series %d is %s, held path %s", i, gl, wl)
		}
		wv, _ := json.Marshal(w[i].Values)
		gv, _ := json.Marshal(g[i].Values)
		if string(wv) != string(gv) {
			return fmt.Sprintf("series %s values %.300s, held path %.300s", wl, gv, wv)
		}
	}
	return ""
}

// TestScalarRootStreams: the answer streams through the value writer (here from its first series) and reads as the
// buffered answer does.
//
// conformance: semantics/metric-answer-samples-loki-maximum, semantics/scalar-on-range-metric-streams
func TestScalarRootStreams(t *testing.T) {
	const start = int64(1_800_000_000)
	p := scalarRootProxy(t, scalarRootRows(start), true)
	form := url.Values{"query": {`max_over_time({app="sr"} | logfmt | unwrap v [1m]) * -1`}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(start+1800, 10)}, "step": {"15"}}.Encode()
	target := "/loki/api/v1/query_range?" + form
	buffered := smServedRequest(t, p, target)
	answerStreamThreshold.Store(1)
	t.Cleanup(func() { answerStreamThreshold.Store(0) })
	before := answerStreamsStarted.Load()
	streamed := smServedRequest(t, p, target)
	if streamed.Code != http.StatusOK || answerStreamsStarted.Load() == before {
		t.Fatalf("status %d, streamed %d", streamed.Code, answerStreamsStarted.Load()-before)
	}
	if buffered.Code != http.StatusOK {
		t.Fatalf("buffered %d %.300s", buffered.Code, buffered.Body.String())
	}
	if diff := scalarRootDiff(buffered.Body.Bytes(), streamed.Body.Bytes()); diff != "" {
		t.Fatal(diff)
	}
}

// TestScalarRootOf: only a range aggregation and a number joined by an arithmetic operator in a range answer.
func TestScalarRootOf(t *testing.T) {
	for query, want := range map[string]bool{
		`max_over_time({a="b"} | logfmt | unwrap v [1m]) * 2`:         true,
		`2 - rate({a="b"}[1m])`:                                       true,
		`count_over_time({a="b"}[1m]) / 0`:                            true,
		`count_over_time({a="b"}[1m]) ^ 2`:                            true,
		`count_over_time({a="b"}[1m]) > 2`:                            false, // drops points
		`count_over_time({a="b"}[1m]) > bool 2`:                       false,
		`sum(count_over_time({a="b"}[1m])) * 2`:                       false, // not a range aggregation
		`count_over_time({a="b"}[1m]) * count_over_time({a="b"}[1m])`: false,
		`2 * 3`: false,
	} {
		expr, err := logqlpkg.Parse(query)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		bin, ok := expr.(*logqlpkg.BinOpExpr)
		if !ok {
			t.Fatalf("%s: %T", query, expr)
		}
		if _, got := scalarRootOf(bin, "matrix"); got != want {
			t.Fatalf("%s: %v, want %v", query, got, want)
		}
		if _, got := scalarRootOf(bin, "vector"); got {
			t.Fatalf("%s: an instant answer took the route", query)
		}
	}
}

// TestScalarValueWriter: the writer rewrites only the value of each point, whatever the writes' boundaries (a byte at
// a time included), leaves labels named or valued "values" and escaped text alone, and passes an error answer through.
func TestScalarValueWriter(t *testing.T) {
	body := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"values":"values","q":"a\"b\\","x":"[1,\"2\"]"},"values":[[1,"2"],[2.5,"-0"],[3,"NaN"],[4,"+Inf"]]},` +
		`{"metric":{},"values":[[1,"0"]]}],"stats":{"summary":{"values":[1,"2"]}}}}`
	want := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"values":"values","q":"a\"b\\","x":"[1,\"2\"]"},"values":[[1,"-2"],[2.5,"0"],[3,"NaN"],[4,"-Inf"]]},` +
		`{"metric":{},"values":[[1,"-0"]]}],"stats":{"summary":{"values":[1,"2"]}}}}`
	neg := func(v float64) float64 { return v * -1 }
	for _, chunk := range []int{1, 2, 7, len(body)} {
		rec := httptest.NewRecorder()
		rec.Header().Set("Content-Length", strconv.Itoa(len(body)))
		sw := &scalarValueWriter{ResponseWriter: rec, apply: neg, status: http.StatusOK}
		for i := 0; i < len(body); i += chunk {
			end := min(i+chunk, len(body))
			if n, err := sw.Write([]byte(body[i:end])); err != nil || n != end-i {
				t.Fatalf("chunk %d: %d %v", chunk, n, err)
			}
		}
		sw.finish()
		res := rec.Result()
		_ = res.Body.Close()
		const contentType = "application/json; charset=UTF-8"
		if res.Header.Get("Content-Type") != contentType || rec.Header().Get("Content-Type") != contentType {
			t.Fatalf("chunk %d: unexpected initial or final JSON header: %v, %v", chunk, res.Header, rec.Header())
		}
		if rec.Body.String() != want {
			t.Fatalf("chunk %d:\n%s\nwant\n%s", chunk, rec.Body.String(), want)
		}
		if rec.Header().Get("Content-Length") != "" {
			t.Fatalf("chunk %d: Content-Length kept", chunk)
		}
	}
	rec := httptest.NewRecorder()
	sw := &scalarValueWriter{ResponseWriter: rec, apply: neg, status: http.StatusOK}
	sw.WriteHeader(http.StatusBadRequest)
	errBody := `{"status":"error","values":[[1,"2"]]}`
	_, _ = sw.Write([]byte(errBody))
	if rec.Code != http.StatusBadRequest || rec.Body.String() != errBody {
		t.Fatalf("error answer: %d %s", rec.Code, rec.Body.String())
	}
	if got := strconv.FormatFloat(neg(0), 'f', -1, 64); got != "-0" || math.Signbit(neg(0)) != true {
		t.Fatalf("0 * -1 is %s", got)
	}
	if !strings.Contains(want, `"-0"`) {
		t.Fatal("the table lost its -0 row")
	}
}

// scalarFlushRecorder counts the flushes that reach it.
type scalarFlushRecorder struct {
	*httptest.ResponseRecorder
	flushes int
}

func (f *scalarFlushRecorder) Flush() { f.flushes++ }

// TestScalarValueWriterCutAndFlush: an answer cut inside a string writes what it held as it came; a flush reaches the
// writer underneath, and the writer is reached through Unwrap and answerStreamParent.
func TestScalarValueWriterCutAndFlush(t *testing.T) {
	rec := &scalarFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	sw := &scalarValueWriter{ResponseWriter: rec, apply: func(v float64) float64 { return v * 2 }, status: http.StatusOK}
	_, _ = sw.Write([]byte(`{"data":{"result":[{"values":[[1,"2"],[2,"3`))
	sw.Flush()
	sw.finish()
	sw.finish()
	if got := rec.Body.String(); got != `{"data":{"result":[{"values":[[1,"4"],[2,"3` {
		t.Fatalf("cut answer %q", got)
	}
	if rec.flushes != 1 || sw.Unwrap() != http.ResponseWriter(rec) || sw.answerStreamParent() != http.ResponseWriter(rec) {
		t.Fatalf("flushes %d", rec.flushes)
	}
	plain := &scalarValueWriter{ResponseWriter: struct{ http.ResponseWriter }{httptest.NewRecorder()}, apply: func(v float64) float64 { return v }}
	plain.Flush()                     // a writer underneath with no Flush
	sw.WriteHeader(http.StatusTeapot) // after the first byte: ignored
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
}
