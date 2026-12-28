package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// templatePipelineRows are the lines the template pipeline queries read: request lines of two environments (a share
// holding GET, one with a non-ASCII rune, one with color codes), lines whose stream label a template divides by zero,
// and lines with structured metadata (a field to VictoriaLogs), over ten minutes, so a small limit pages.
func templatePipelineRows(s0 time.Time) []pushdownRow {
	var rows []pushdownRow
	dev := []string{"GET /api/users 200 12ms", "POST /api/orders 500 3ms", "GET /health 200 1ms", "PUT /api/x é 201 7ms", "\x1b[31mGET /red 200 5ms\x1b[0m"}
	prod := []string{"GET /api/users 200 40ms", "DELETE /api/y 404 2ms"}
	for i := 0; i < 120; i++ {
		ts := s0.Add(time.Duration(i) * 5 * time.Second)
		rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "lf", "env": "dev", "service_name": "lf"}, msg: dev[i%len(dev)]})
		if i%2 == 0 {
			rows = append(rows, pushdownRow{ts: ts.Add(time.Second), stream: map[string]string{"app": "lf", "env": "prod", "service_name": "lf"}, msg: prod[(i/2)%len(prod)]})
		}
		if i%10 == 0 {
			rows = append(rows, pushdownRow{ts: ts.Add(2 * time.Second), stream: map[string]string{"app": "lf2", "env": "dev", "n": strconv.Itoa(i % 20 / 10), "service_name": "lf2"}, msg: "divide me " + strconv.Itoa(i)})
		}
		if i%6 == 0 {
			trace := "t" + strconv.Itoa(i%4)
			rows = append(rows, pushdownRow{ts: ts.Add(3 * time.Second), stream: map[string]string{"app": "lfm", "env": "dev", "service_name": "lfm"},
				vl: map[string]string{"trace": trace}, loki: map[string]string{"trace": trace}, msg: "meta line " + strconv.Itoa(i)})
		}
	}
	return rows
}

// templatePipelineRequest is one request of TestTemplatePipelineMatchesLoki: a log query_range (limit, direction,
// categorized), a metric query_range (step) or an instant metric query.
type templatePipelineRequest struct {
	id, query   string
	limit       int
	forward     bool
	categorized bool
	step        time.Duration // 0: instant metric query, or a log query
	metric      bool
	// statsReads, when not 0, is the VictoriaLogs stats reads the answer takes (templateStatsReads).
	statsReads int
	// known is the registry case of a difference from Loki the request is held at: the answer must still differ, so
	// the list only shrinks (a request that answers as Loki fails until it is dropped and its case closed).
	known string
	// tiesOf, when set, is the id of the request without its ranking: series tie at the ranking's cut, and Loki picks
	// among them at random, so the answer is held to one Loki can give (templateTiedRankingDiff).
	tiesOf string
}

// templateStatsReads are the VictoriaLogs stats reads of an instant binary expression whose operands read the same
// stats, which it reads once (binaryReadMemo): an operand the evaluator answers reads its prefix's series, the other
// operand's own read when it is the prefix's metric, and an operand on both sides reads them twice. (A range query's
// second operand takes the first one's reads from the extent cache.)
var templateStatsReads = map[string]int{
	"binary-no-pair": 1, "binary-self": 1, "binary-ignoring": 1, "agg-binary-no-pair": 1, "agg-binary-self": 1,
}

func templatePipelineRequests() []templatePipelineRequest {
	logs := []struct{ id, q string }{
		{"L4", `{app="lf"} | line_format "{{ substr 0 4 __line__ }}" |= "GET"`},
		{"L5", `{app="lf"} | label_format x="{{ .env | upper }}"`},
		{"L8", `{app="lf"} | line_format "{{ .env | ToUpper }}" |= "DEV"`},
		{"div-label", `{app="lf2"} | label_format x="{{ div 1 .n }}"`},
		{"div-line-filter", `{app="lf2"} | line_format "{{ div 1 .n }}" |= "me"`},
		{"metadata-rename", `{app="lfm"} | label_format trace="{{ .trace | upper }}", y=env`},
		{"label-filter", `{app="lf"} | label_format x="{{ .env | upper }}" | x="DEV"`},
		{"empty-value", `{app="lf"} | label_format x="{{ .missing | upper }}"`},
		{"decolorize", `{app="lf"} | line_format "{{ __line__ | trunc 9 }}" | decolorize |= "GET"`},
		{"keep", `{app="lf"} | label_format x="{{ .env | upper }}" | keep x, app`},
		{"numeric-error", `{app="lf"} | label_format x="{{ .env | upper }}" | x > 1`},
		{"logfmt-after", `{app="lf"} | line_format "a={{ .env | upper }} env=x b=\"{{ __line__ | trunc 3 }}\"" | logfmt`},
		{"json-after", `{app="lf"} | label_format x="{{ .env | upper }}" | line_format "{\"x\":\"y\",\"e\":\"{{ .x }}\",\"n\":{\"m\":1}}" | json`},
		{"json-error", `{app="lf"} | line_format "{{ __line__ | trunc 5 }}" | json | __error__!=""`},
		{"compound-filter", `{app="lf"} | label_format x="{{ .env | upper }}" | x="DEV" or (x > 1 and env="prod")`},
		{"drop-error", `{app="lf2"} | label_format x="{{ div 1 .n }}" | drop __error__, __error_details__`},
		{"error-filter", `{app="lf2"} | label_format x="{{ div 1 .n }}" | __error__=""`},
		{"prefix-filter", `{app="lf"} |= "api" | label_format x="{{ .env | upper }}" | line_format "{{ .x }} {{ __line__ }}"`},
	}
	var out []templatePipelineRequest
	for _, l := range logs {
		out = append(out,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100},
			templatePipelineRequest{id: l.id + "/categorized", query: l.q, limit: 100, categorized: true},
			templatePipelineRequest{id: l.id + "/limit7", query: l.q, limit: 7},
			templatePipelineRequest{id: l.id + "/forward7", query: l.q, limit: 7, forward: true},
		)
	}
	metrics := []struct{ id, q string }{
		{"M2", `bytes_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" [10m])`},
		{"M3", `count_over_time({app="lf"} | line_format "{{ __line__ | trunc 3 }}" |= "GET" [10m])`},
		{"M4", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`},
		{"M5", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m])`},
		{"M11", `topk(1, count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [10m]))`},
		{"M12", `sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" | x="DEV" [10m]))`},
		{"M14", `sum by (env) (bytes_rate({app="lf"} | line_format "{{ .env | upper }}" [10m]))`},
		{"div-metric", `count_over_time({app="lf2"} | label_format x="{{ div 1 .n }}" [10m])`},
		{"empty-metric", `count_over_time({app="lf"} | label_format x="{{ .missing | upper }}" [10m])`},
		{"avg-rate", `avg by (x) (rate({app="lf"} | label_format x="{{ .env | upper }}" [1m]))`},
		{"short-window", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [30s])`},
		{"bottomk-sum", `bottomk(1, sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [2m])))`},
		{"max-bytes", `max(bytes_over_time({app="lf"} | line_format "{{ __line__ | trunc 4 }}" |= "GET" [5m]))`},
		{"sort", `sort(count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [3m]))`},
		{"binary-no-pair", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) / count_over_time({app="lf"} [5m])`},
		{"binary-self", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) / count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m])`},
		{"binary-ignoring", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) / ignoring(x) count_over_time({app="lf"} [5m])`},
		{"binary-scalar", `count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) > 20`},
		{"agg-binary-no-pair", `sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) / count_over_time({app="lf"} [5m]))`},
		{"agg-binary-self", `sum by (env) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) / count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]))`},
		{"agg-binary", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [5m]) * 2)`},
		{"logfmt-metric", `sum by (a) (count_over_time({app="lf"} | line_format "a={{ .env | upper }}" | logfmt [10m]))`},
		{"offset", `sum by (x) (count_over_time({app="lf"} | label_format x="{{ .env | upper }}" [2m] offset 3m))`},
		{"offset-paged", `count_over_time({app="lf"} | drop n | label_format x="{{ .env | upper }}" [2m] offset 90s)`},
		{"sort-desc-sum", `sort_desc(sum by (x) (bytes_over_time({app="lf"} | label_format x="{{ .env | upper }}" [3m])))`},
	}
	for _, m := range metrics {
		out = append(out,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true, statsReads: templateStatsReads[m.id]},
		)
	}
	return out
}

func (q templatePipelineRequest) form(start, end time.Time) url.Values {
	f := url.Values{"query": {q.query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	switch {
	case q.metric && q.step == 0:
		return url.Values{"query": {q.query}, "time": {strconv.FormatInt(end.UnixNano(), 10)}}
	case q.metric:
		f.Set("step", strconv.FormatFloat(q.step.Seconds(), 'f', -1, 64))
	default:
		f.Set("limit", strconv.Itoa(q.limit))
		f.Set("direction", "backward")
		if q.forward {
			f.Set("direction", "forward")
		}
	}
	return f
}

func (q templatePipelineRequest) engineRequest(start, end time.Time) oraclerun.EngineRequest {
	req := oraclerun.EngineRequest{ID: q.id, Form: q.form(start, end).Encode(), Unaligned: true, Instant: q.metric && q.step == 0}
	if req.Instant {
		req.Unaligned = false
	}
	if q.categorized {
		req.EncodingFlags = "categorize-labels"
	}
	return req
}

// templatePipelineVLAnswers holds what VictoriaLogs answered the proxy for each request of
// TestTemplatePipelineMatchesLoki, by version (recorded with LVP_RUN_ORACLES=1 from the serve oracle).
const templatePipelineVLAnswers = "testdata/template_pipeline_vl_answers.json.gz"

// The stages after a template that calls a function, whose output the answer reads, answer what Loki answers (Loki's
// engine over the same lines, recorded with the engine oracle): log queries (a line filter or a label filter after a
// line_format or label_format, a label_format's labels, template errors, renames of structured metadata, drop and keep
// of the error labels, decolorize) with each limit and direction and both encodings, and range aggregations of them
// (count, rate, bytes, under sum, avg, max, topk, bottomk; a pipeline error; windows shorter than the step), range and
// instant, through the proxy's routes against VictoriaLogs v1.49.0 and v1.56.0 (their own query handlers, recorded
// through the serve oracle and replayed; LVP_RUN_ORACLES=1 records both again).
//
// conformance: semantics/line-format-template-functions-on-victorialogs, loki_api_v1_query_range, loki_api_v1_query
func TestTemplatePipelineMatchesLoki(t *testing.T) {
	compareTemplateRowsWithLoki(t, "template_pipeline", templatePipelineVLAnswers, templatePipelineRequests())
}

// compareTemplateRowsWithLoki sends each request to the proxy over templatePipelineRows against VictoriaLogs v1.49.0
// and v1.56.0 (their recorded answers in vlAnswers, replayed) and compares its answer with Loki's engine over the same
// lines (recorded as testdata/loki_engine/<name>.jsonl.gz). LVP_RUN_ORACLES=1 records both again.
func compareTemplateRowsWithLoki(t *testing.T, name, vlAnswers string, requests []templatePipelineRequest) {
	compareRowsWithLoki(t, name, vlAnswers, templatePipelineRows, requests)
}

// compareRowsWithLoki is compareTemplateRowsWithLoki over the lines rowsOf gives.
func compareRowsWithLoki(t *testing.T, name, vlAnswers string, rowsOf func(time.Time) []pushdownRow, requests []templatePipelineRequest, configure ...func(*Config)) {
	t.Cleanup(querycorpus.PauseRecording())
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0, s0.Add(10*time.Minute)
	rows := rowsOf(s0)
	set := oraclerun.EngineDataSet{Streams: pushdownEngineStreams(rows)}
	for _, q := range requests {
		set.Requests = append(set.Requests, q.engineRequest(start, end))
	}
	loki := lokiEngineAnswers(t, name, []oraclerun.EngineDataSet{set})
	recording := os.Getenv("LVP_RUN_ORACLES") == "1"
	recorded := map[string]map[string]vlAnswer{}
	if !recording {
		recorded = readVLAnswers(t, vlAnswers)
	}
	var mu sync.Mutex
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		upstream := ""
		if recording {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{planSpellingServeSet(rows)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			upstream = srv.URL
			recorded[v.version] = map[string]vlAnswer{}
		}
		var statsReads atomic.Int64
		replay := vlReplayFront(t, v.version, upstream, recorded[v.version], &mu)
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/select/logsql/stats_query") {
				statsReads.Add(1)
			}
			replay.ServeHTTP(w, r)
		}))
		t.Cleanup(front.Close)
		cfg := Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", BackendMinVersion: "v1.40.0",
			BackendVersionCheckTimeout: time.Second, BackendFeatureProbesDisabled: true, EmitStructuredMetadata: true}
		for _, c := range configure {
			c(&cfg)
		}
		p, err := New(cfg)
		if err == nil && p.lokiCompatibleProfile() {
			// The listing of stream label names the Loki profile refreshes in the background asks VictoriaLogs for the
			// last hour by the wall clock: a recorded answer cannot hold it, and the names it adds change an answer
			// with its timing. Without it the proxy answers as on its first request (the cold fallback), as it does
			// on every replica.
			p.stopStreamLabelNames()
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		for _, q := range requests {
			path := "/loki/api/v1/query_range?"
			if q.metric && q.step == 0 {
				path = "/loki/api/v1/query?"
			}
			req := httptest.NewRequest(http.MethodGet, path+q.form(start, end).Encode(), nil)
			req.Header.Set("X-Scope-OrgID", "0")
			if q.categorized {
				req.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			}
			rec := httptest.NewRecorder()
			statsReads.Store(0)
			mux.ServeHTTP(rec, req)
			diff := ""
			if q.tiesOf != "" {
				diff = templateTiedRankingDiff(loki[q.id], loki[q.tiesOf], rec)
			} else {
				diff = templatePipelineDiff(q, loki[q.id], rec)
			}
			if q.known != "" {
				if diff == "" {
					t.Errorf("%s %s %q: answers as Loki: drop it from the known differences and close %s", v.version, q.id, q.query, q.known)
				}
				continue
			}
			if diff != "" {
				t.Errorf("%s %s %q: %s", v.version, q.id, q.query, diff)
			}
			if got := statsReads.Load(); q.statsReads > 0 && got != int64(q.statsReads) {
				t.Errorf("%s %s %q: %d VictoriaLogs stats reads, want %d", v.version, q.id, q.query, got, q.statsReads)
			}
		}
	}
	if recording {
		writeVLAnswers(t, vlAnswers, recorded)
	}
}

// templatePipelineDiff compares the proxy's answer with Loki's: the status, Loki's error text for an error, and the
// answer's data otherwise (templateAnswerOf).
func templatePipelineDiff(q templatePipelineRequest, want lokiEngineAnswer, got *httptest.ResponseRecorder) string {
	if want.Status != http.StatusOK {
		// The proxy's series carry the detected_level Loki derives at ingest, which the engine oracle does not.
		body := strings.ReplaceAll(strings.ReplaceAll(got.Body.String(), `detected_level=\"unknown\", `, ""), `detected_level="unknown", `, "")
		if got.Code != want.Status || !strings.Contains(body, want.Error) && !strings.Contains(body, jsonQuoted(want.Error)) {
			return fmt.Sprintf("got %d %q, want Loki's %d %q", got.Code, body, want.Status, jsonQuoted(want.Error))
		}
		return ""
	}
	if got.Code != http.StatusOK {
		return fmt.Sprintf("got %d %.400s, want 200", got.Code, got.Body)
	}
	ordered := q.metric && q.step == 0 && strings.HasPrefix(q.query, "sort")
	fused := templateFusedRounding(q.query)
	g, err := templateAnswerOf(got.Body.Bytes(), q.metric, ordered, fused)
	if err != nil {
		return err.Error()
	}
	w, err := templateAnswerOf(want.Body, q.metric, ordered, fused)
	if err != nil {
		return "Loki: " + err.Error()
	}
	if g != w {
		return fmt.Sprintf("\n got: %s\nwant: %s", g, w)
	}
	if !q.metric {
		// Loki answers the streams in the order of their labels; a client that lists them as they come (Grafana's
		// frame) sees that order.
		if g, w := templateStreamOrder(got.Body.Bytes()), templateStreamOrder(want.Body); !slices.Equal(g, w) {
			return fmt.Sprintf("stream order\n got: %v\nwant: %v", g, w)
		}
	}
	return ""
}

// templateTiedRankingDiff holds the answer of a ranking whose cut falls among tied series to one Loki can give: at each
// time as many series with the same values as Loki's recorded answer, each a series of Loki's unranked answer with its
// value there. ranked and unranked are Loki's answers of the ranking and of its operand.
func templateTiedRankingDiff(ranked, unranked lokiEngineAnswer, got *httptest.ResponseRecorder) string {
	if got.Code != http.StatusOK || ranked.Status != http.StatusOK || unranked.Status != http.StatusOK {
		return fmt.Sprintf("got %d %.400s, Loki's ranking %d, its operand %d, want 200", got.Code, got.Body, ranked.Status, unranked.Status)
	}
	// points is the value of each series at each time.
	points := func(body []byte) (map[string]map[string]string, error) {
		var r struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Value  []any             `json:"value"`
					Values [][]any           `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		out := map[string]map[string]string{}
		for _, s := range r.Data.Result {
			delete(s.Metric, "detected_level") // the engine oracle does not derive it
			if s.Value != nil {
				s.Values = append(s.Values, s.Value)
			}
			for _, v := range s.Values {
				at := fmt.Sprint(v[0])
				if out[at] == nil {
					out[at] = map[string]string{}
				}
				out[at][canonicalLabelsKey(s.Metric)] = fmt.Sprint(v[1])
			}
		}
		return out, nil
	}
	var answers [3]map[string]map[string]string
	for i, body := range [][]byte{got.Body.Bytes(), ranked.Body, unranked.Body} {
		var err error
		if answers[i], err = points(body); err != nil {
			return err.Error()
		}
	}
	g, w, all := answers[0], answers[1], answers[2]
	if len(g) != len(w) || len(w) == 0 {
		return fmt.Sprintf("%d times answered, Loki answers %d", len(g), len(w))
	}
	for at, series := range w {
		if a, b := slices.Sorted(maps.Values(g[at])), slices.Sorted(maps.Values(series)); !slices.Equal(a, b) {
			return fmt.Sprintf("at %s the values %v, Loki's %v", at, a, b)
		}
		for name, value := range g[at] {
			if all[at][name] != value {
				return fmt.Sprintf("at %s the series %s=%s, Loki's operand has %q", at, name, value, all[at][name])
			}
		}
	}
	return ""
}

// templateStreamOrder is the label sets of a streams answer in the order it lists them (detected_level left out: the
// engine oracle does not derive it).
func templateStreamOrder(body []byte) []string {
	var r struct {
		Data struct {
			Result []struct {
				Stream map[string]string `json:"stream"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &r) != nil {
		return nil
	}
	out := make([]string, 0, len(r.Data.Result))
	for _, s := range r.Data.Result {
		delete(s.Stream, "detected_level")
		out = append(out, canonicalLabelText(s.Stream))
	}
	return out
}

// templateFusedRounding is whether a query's samples may differ from the recorded ones in their last bit: the recorded
// answers come from Loki's arm64 build, where the Go compiler fuses a multiply and an add into one rounding (a
// variance's running sum, a quantile's interpolation), and on another CPU neither Loki's build nor the proxy's fuses
// them. On arm64 every sample is compared exactly; elsewhere the samples of a variance or a quantile are compared to 15
// significant digits (templateSampleText), every other sample exactly.
func templateFusedRounding(query string) bool {
	return runtime.GOARCH != "arm64" && (strings.Contains(query, "stddev") || strings.Contains(query, "stdvar") || strings.Contains(query, "quantile"))
}

// templateSampleText is a sample's value to 15 significant digits, the digits a float64 holds exactly
// (templateFusedRounding).
func templateSampleText(v string) string {
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return v
	}
	return strconv.FormatFloat(f, 'g', 15, 64)
}

// templateAnswerOf is an answer's data as comparable text: the result type and the encoding flags, then for streams
// each stream (by its labels) with its entries in order (time, line and categorized labels), for a matrix or a vector
// each series (by its labels) with its points, in the answer's order when it is ordered (an instant sort). The
// detected_level Loki's engine oracle does not derive (Loki derives it at ingest) is left out.
func templateAnswerOf(body []byte, metric, ordered, fused bool) (string, error) {
	var r struct {
		Data struct {
			ResultType    string          `json:"resultType"`
			EncodingFlags []string        `json:"encodingFlags"`
			Result        json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return "", err
	}
	head := r.Data.ResultType + " " + strings.Join(r.Data.EncodingFlags, ",")
	if metric && ordered {
		var series []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		}
		if err := json.Unmarshal(r.Data.Result, &series); err != nil {
			return "", err
		}
		var b strings.Builder
		for _, s := range series {
			delete(s.Metric, "detected_level")
			fmt.Fprintf(&b, "\n%s %v", canonicalLabelText(s.Metric), s.Value)
		}
		return head + b.String(), nil
	}
	if metric {
		s, err := decodeLokiSeries(body)
		if err != nil {
			return "", err
		}
		var lines []string
		for key, points := range s.Points {
			times := make([]int64, 0, len(points))
			for ts := range points {
				times = append(times, ts)
			}
			sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
			var b strings.Builder
			// The label may sort first ({detected_level="unknown", env="dev"}) or be the only one.
			key = strings.NewReplacer(`, detected_level="unknown"`, "", `{detected_level="unknown", `, "{", `{detected_level="unknown"}`, "{}").Replace(key)
			b.WriteString(key)
			for _, ts := range times {
				value := points[ts]
				if fused {
					value = templateSampleText(value)
				}
				fmt.Fprintf(&b, " %d=%s", ts, value)
			}
			lines = append(lines, b.String())
		}
		sort.Strings(lines)
		return head + "\n" + strings.Join(lines, "\n"), nil
	}
	var streams []struct {
		Stream map[string]string   `json:"stream"`
		Values [][]json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(r.Data.Result, &streams); err != nil {
		return "", err
	}
	var lines []string
	for _, s := range streams {
		delete(s.Stream, "detected_level")
		var b strings.Builder
		b.WriteString(canonicalLabelText(s.Stream))
		for _, v := range s.Values {
			b.WriteString("\n  ")
			for i, part := range v {
				if i == 2 {
					var c templateCategorized
					if err := json.Unmarshal(part, &c); err != nil {
						return "", err
					}
					delete(c.StructuredMetadata, "detected_level")
					fmt.Fprintf(&b, " meta=%s parsed=%s", canonicalLabelText(c.StructuredMetadata), canonicalLabelText(c.Parsed))
					continue
				}
				b.Write(part)
				b.WriteByte(' ')
			}
		}
		lines = append(lines, b.String())
	}
	sort.Strings(lines)
	return head + "\n" + strings.Join(lines, "\n"), nil
}
