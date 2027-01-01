package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// parserProbeDropRows are the data sets of the parser probe differential: lines only `| json` reads, lines only
// `| logfmt` reads, both kinds in one stream, and lines neither reads as its own format.
func parserProbeDropRows(at time.Time) map[string][]pushdownRow {
	stream := map[string]string{"app": "pp"}
	// Loki's ingester stores the level it detects in each line as structured metadata.
	level := func(l string) map[string]string { return map[string]string{"detected_level": l} }
	jsonLine := func(i int) string {
		return fmt.Sprintf(`{"route":"/r%d","level":"info","x":%d}`, parserProbeDropRoute(i), i%5+1)
	}
	logfmtLine := func(i int) string {
		return fmt.Sprintf(`route=/r%d level=warn x=%d`, parserProbeDropRoute(i), i%5+1)
	}
	sets := map[string][]pushdownRow{}
	for i := 0; i < 24; i++ {
		ts := at.Add(-time.Duration(24-i) * 20 * time.Second)
		sets["json"] = append(sets["json"], pushdownRow{ts: ts, msg: jsonLine(i), stream: stream, loki: level("info")})
		sets["logfmt"] = append(sets["logfmt"], pushdownRow{ts: ts, msg: logfmtLine(i), stream: stream, loki: level("warn")})
		mixed := pushdownRow{ts: ts, msg: jsonLine(i), stream: stream, loki: level("info")}
		if i%3 == 0 {
			mixed = pushdownRow{ts: ts, msg: logfmtLine(i), stream: stream, loki: level("warn")}
		}
		sets["mixed"] = append(sets["mixed"], mixed)
		sets["plain"] = append(sets["plain"], pushdownRow{ts: ts, msg: fmt.Sprintf("plain text line %d", i), stream: stream, loki: level("unknown")})
	}
	return sets
}

// parserProbeDropRoute spreads the lines over three routes unevenly (1/2, 1/3, 1/6 of them), so that no two routes
// count alike in a window: a ranking or a sort over tied values orders them as each engine happens to.
func parserProbeDropRoute(i int) int {
	return [6]int{0, 0, 0, 1, 1, 2}[i%6]
}

// parserProbeDropQueries are the queries naming both `| json` and `| logfmt` whose second parser is the last stage
// before the range, in both orders, with and without a drop of the error labels after them, and their one-parser
// controls: the range functions over the lines (count, rate, bytes, bytes_rate, absent), under the wrappers Loki
// keeps a parser error and an answer through (sum, sum by, sum without, max, min, avg, count, stddev, stdvar, topk,
// bottomk, sort, sort_desc, label_replace, a nested aggregation, a binary with a number, offset), and
// quantile_over_time over an unwrap for the probe's log query. A function over an unwrap has the unwrap as its
// last stage, so no parser stage is the last before its range.
func parserProbeDropQueries() []string {
	var out []string
	// The one-parser pipelines are the controls: the queries the probe leaves, which it never reads.
	for _, pipe := range []string{`| json | logfmt`, `| logfmt | json`, `| json | logfmt | drop __error__, __error_details__`, `| logfmt | json | drop __error__, __error_details__`,
		`| json`, `| logfmt`, `| json | drop __error__, __error_details__`, `| logfmt | drop __error__, __error_details__`} {
		sel := `{app="pp"} ` + pipe
		count := `count_over_time(` + sel + ` [5m])`
		for _, wrap := range []string{"%s", "sum(%s)", "sum by (route) (%s)", "max(%s)", "min(%s)", "avg(%s)", "count(%s)",
			"topk(2, sum by (route) (%s))", "bottomk(2, sum by (route) (%s))", "sort(sum by (route) (%s))", "sort_desc(sum by (route) (%s))",
			`label_replace(sum(%s), "copy", "$1", "route", "(.*)")`, "sum(%s) + 1", "1 + sum(%s)",
			"sum without (route) (%s)", "stddev(%s)", "stdvar(%s)", "max(sum by (route) (%s))"} {
			out = append(out, fmt.Sprintf(wrap, count))
		}
		out = append(out, `sum(count_over_time(`+sel+` [5m] offset 2m))`)
		for _, fn := range []string{"rate", "bytes_over_time", "bytes_rate"} {
			r := fn + `(` + sel + ` [5m])`
			out = append(out, r, `sum(`+r+`)`)
		}
		out = append(out, `absent_over_time(`+sel+` [5m])`)
		unwrap := strings.Replace(sel, " | drop", " | unwrap x | drop", 1)
		if !strings.Contains(unwrap, "unwrap") {
			unwrap += " | unwrap x"
		}
		for _, fn := range []string{"quantile_over_time(0.9, "} {
			r := fn + unwrap + ` [5m])`
			out = append(out, r, `sum(`+r+`)`)
		}
	}
	return out
}

// The parser probe keeps one of `| json` and `| logfmt` (preferWorkingParser). It removed the other with a text
// pattern that, for a metric query, took everything after the stage up to the next `|`: a stage that was the last
// one before its range took the range and the closing parentheses with it (#1821). An instant query then answered
// "log queries are not supported as an instant query type", a range query answered log streams read with the cut
// text as a phrase, a bare range function answered 500. Its probe query was read from the text too, and took a
// quantile_over_time's parameter into the log query. Both are read from the parsed tree now.
//
// Every request here, instant and range, over four data sets, shows no cut: no VictoriaLogs read carries LogQL text, the
// probe is well formed and bounded, a metric query answers a vector or a matrix and never a 500. The backend is a fake
// that keeps the reads; what the requests answer is held to Loki by TestParserProbeDropMatchesRecordedLoki.
//
// conformance: semantics/parser-probe-drop-keeps-range
func TestParserProbeDropKeepsTheRange(t *testing.T) {
	at := time.Unix(1700000400, 0).UTC()
	rows := parserProbeDropRows(at)
	for _, set := range parserProbeDropSets(at) {
		backend, fake := newPushdownFakeVL(t, rows[set.name], func(s string) string { return s })
		fake.projectRaw = true
		for _, req := range set.requests {
			p := newTestProxy(t, backend.URL)
			fake.mu.Lock()
			raw := len(fake.rawQueries)
			fake.mu.Unlock()
			got := doCompatProxyRequest(p, parserProbePath(req), nil)
			fake.mu.Lock()
			reads := append([]fakeRawQuery(nil), fake.rawQueries[raw:]...)
			fake.mu.Unlock()
			for _, read := range reads {
				// The probe and every raw read carry LogsQL, never LogQL text read as a phrase.
				if strings.Contains(read.query, "_over_time") || strings.Contains(read.query, "rate(") {
					t.Errorf("%s: a raw read of the LogQL text: %q", req.ID, read.query)
				}
				if strings.HasSuffix(read.query, "| sort by (_time desc)") && (!strings.HasPrefix(read.query, `app:="pp" `) || read.start == math.MinInt64 || read.end == math.MaxInt64) {
					t.Errorf("%s: malformed or unbounded parser probe: %+v", req.ID, read)
				}
			}
			body := got.Body.String()
			if got.Code >= 500 || strings.Contains(body, "log queries are not supported") || strings.Contains(body, `"streams"`) {
				t.Errorf("%s: the query was cut: %d %s", req.ID, got.Code, body)
			}
		}
	}
}

type parserProbeDropSet struct {
	name     string
	requests []oraclerun.EngineRequest
}

// parserProbeDropSets are the requests over each data set, instant and at a step of a minute.
func parserProbeDropSets(at time.Time) []parserProbeDropSet {
	queries := parserProbeDropQueries()
	var out []parserProbeDropSet
	for _, name := range []string{"json", "logfmt", "mixed", "plain"} {
		set := parserProbeDropSet{name: name}
		for _, step := range []time.Duration{0, time.Minute} {
			for _, q := range queries {
				set.requests = append(set.requests, lokiMetricRequest(fmt.Sprintf("%s/%v/%s", name, step, q), q, at.Add(-5*time.Minute).UnixNano(), at.UnixNano(), step))
			}
		}
		out = append(out, set)
	}
	return out
}

func parserProbePath(req oraclerun.EngineRequest) string {
	if req.Instant {
		return "/loki/api/v1/query?" + req.Form
	}
	return "/loki/api/v1/query_range?" + req.Form
}

const (
	parserProbeDropVLAnswers = "testdata/parser_probe_drop_vl_answers.json.gz"
	// parserProbeDropKnown names the registry case of each request that answers otherwise than Loki: case -> ids.
	parserProbeDropKnown = "testdata/parser_probe_drop_known_differences.json"
)

// The same requests answer what Loki answers (its recorded engine answers) on the shipped settings, against
// VictoriaLogs v1.49.0 and v1.57.0 (recorded, replayed; LVP_RUN_ORACLES=1 records them again). A request that differs
// is listed under the registry case it belongs to (parserProbeDropKnown); the list only shrinks: a listed request that
// answers as Loki fails until it is dropped. LVP_PARSER_PROBE_DROP_DIFF=<file> writes the differences.
//
// conformance: semantics/parser-probe-drop-keeps-range, semantics/two-parsers-keep-one, loki_api_v1_query, loki_api_v1_query_range
func TestParserProbeDropMatchesRecordedLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	at := time.Unix(1700000400, 0).UTC()
	rows := parserProbeDropRows(at)
	sets := parserProbeDropSets(at)
	engine := make([]oraclerun.EngineDataSet, 0, len(sets))
	for _, set := range sets {
		engine = append(engine, oraclerun.EngineDataSet{Streams: pushdownEngineStreams(rows[set.name]), Requests: set.requests})
	}
	loki := lokiEngineAnswers(t, "parser_probe_drop", engine)
	recording := os.Getenv("LVP_RUN_ORACLES") == "1"
	recorded := map[string]map[string]vlAnswer{}
	if !recording {
		recorded = readVLAnswers(t, parserProbeDropVLAnswers)
	}
	versions := []struct{ version, modfile string }{{"v1.57.0", ""}, {"v1.49.0", "go.v1.49.0.mod"}}
	if testing.Short() && !recording {
		versions = versions[:1]
	}
	shipped := lokiComparisonConfig(t, "")
	differs := map[string]string{}
	var mu sync.Mutex
	for _, v := range versions {
		for _, set := range sets {
			key, upstream := v.version+" "+set.name, ""
			if recording {
				srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{planSpellingServeSet(rows[set.name])})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(srv.Stop)
				upstream, recorded[key] = srv.URL, map[string]vlAnswer{}
			}
			front := httptest.NewServer(vlReplayFront(t, v.version, upstream, recorded[key], &mu))
			t.Cleanup(front.Close)
			for _, req := range set.requests {
				rec := askShippedProxy(t, shipped, front.URL, parserProbePath(req))
				err := parserProbeLokiDifference(loki[req.ID], rec.Code, rec.Body.Bytes())
				if err != nil && !parserProbeKeepsATiedSeries(t, req.ID, loki, rec) {
					differs[req.ID] = fmt.Sprintf("%s: %v\nproxy: %.700s\nLoki: %.700s", v.version, err, parserProbeSeriesText(rec.Body.String()), loki[req.ID].Body)
				}
			}
		}
	}
	if recording {
		writeVLAnswers(t, parserProbeDropVLAnswers, recorded)
	}
	if path := os.Getenv("LVP_PARSER_PROBE_DROP_DIFF"); path != "" {
		b, err := json.MarshalIndent(differs, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	holdParserProbeKnown(t, differs)
}

// parserProbeSeriesText is an answer without its statistics, whose times differ in every run.
func parserProbeSeriesText(body string) string {
	series, _, _ := strings.Cut(body, `"stats":`)
	return series
}

// askShippedProxy asks one request of a new proxy (no answer of an earlier request is reused) on cfg. The probes of
// the request all run out before a verdict is read, so the same requests reach VictoriaLogs in every run.
func askShippedProxy(t *testing.T, cfg Config, backendURL, path string) *httptest.ResponseRecorder {
	t.Helper()
	cfg.BackendURL, cfg.Cache = backendURL, cache.New(time.Minute, 1000)
	defer cfg.Cache.Close()
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	p.stopStreamLabelNames() // its background read asks by the wall clock: a recording cannot hold it (compareRowsWithLoki)
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req.WithContext(WithDeterministicProbes(req.Context())))
	return rec
}

// parserProbeKeepsATiedSeries is whether a topk or bottomk answer differs from Loki's only in which of several series
// with one value it keeps: at every step the same values as Loki's, each the value Loki's answer without the ranking
// has for that series.
func parserProbeKeepsATiedSeries(t *testing.T, id string, loki map[string]lokiEngineAnswer, got *httptest.ResponseRecorder) bool {
	t.Helper()
	ranked := parserProbeRanking.FindStringSubmatch(id)
	if ranked == nil || got.Code != http.StatusOK || loki[id].Status != http.StatusOK {
		return false
	}
	whole, ok := loki[ranked[1]+ranked[2]]
	if !ok {
		t.Fatalf("%s: no request without the ranking", id)
	}
	ours, _ := lokiMetricPoints(t, id, lokiEngineAnswer{Status: got.Code, Body: got.Body.Bytes()})
	theirs, _ := lokiMetricPoints(t, id, loki[id])
	all, _ := lokiMetricPoints(t, id, whole)
	valuesAt := func(series map[string]map[int64]float64) map[int64][]float64 {
		out := map[int64][]float64{}
		for _, points := range series {
			for at, v := range points {
				out[at] = append(out[at], v)
			}
		}
		for _, vs := range out {
			sort.Float64s(vs)
		}
		return out
	}
	for series, points := range ours {
		for at, v := range points {
			if want, ok := all[series][at]; !ok || want != v {
				return false
			}
		}
	}
	return reflect.DeepEqual(valuesAt(ours), valuesAt(theirs))
}

var parserProbeRanking = regexp.MustCompile(`^([a-z]+/[^/]+/)(?:topk|bottomk)\(2, (.*)\)$`)

// holdParserProbeKnown holds the requests that differ from Loki to parserProbeDropKnown: each is listed once, under a
// case that is not fixed, and each listed request still differs.
func holdParserProbeKnown(t *testing.T, differs map[string]string) {
	t.Helper()
	data, err := os.ReadFile(parserProbeDropKnown)
	if err != nil {
		t.Fatal(err)
	}
	var known map[string][]string
	if err := json.Unmarshal(data, &known); err != nil {
		t.Fatal(err)
	}
	caseOf := map[string]string{}
	for name, ids := range known {
		body, err := os.ReadFile(filepath.Join("..", "..", "conformance", "registry", "cases", filepath.FromSlash(name)+".yaml"))
		if err != nil {
			t.Errorf("%s: %v", parserProbeDropKnown, err)
		} else if !parserProbeOpenCase.Match(body) {
			t.Errorf("%s names %s, which is not an open or owner-kept case", parserProbeDropKnown, name)
		}
		for _, id := range ids {
			if other, twice := caseOf[id]; twice {
				t.Errorf("%s is listed under %s and %s", id, other, name)
			}
			caseOf[id] = name
			if _, ok := differs[id]; !ok {
				t.Errorf("%s: answers as Loki: drop it from %s (%s)", id, name, parserProbeDropKnown)
			}
		}
	}
	for id, diff := range differs {
		if caseOf[id] == "" {
			t.Errorf("%s: differs from Loki: %s", id, diff)
		}
	}
}

var parserProbeOpenCase = regexp.MustCompile(`(?m)^  status: (open|owner-kept)$`)

// parserProbeLokiDifference is how the proxy's answer differs from Loki's recorded one, or nil: the status, a
// pipeline error's diagnostic (the failing series' text apart), or the series and values.
func parserProbeLokiDifference(want lokiEngineAnswer, code int, body []byte) error {
	if code != want.Status {
		return fmt.Errorf("status %d, Loki %d", code, want.Status)
	}
	if want.Status != 200 {
		if recordedParserDiagnostic(string(body)) != recordedParserDiagnostic(want.Error) {
			return fmt.Errorf("error %q, Loki %q", body, want.Error)
		}
		return nil
	}
	if parserProbeEmptyAnswer(want.Body) && parserProbeEmptyAnswer(body) {
		return nil // absent_over_time over present lines: neither answers a series
	}
	return recordedParserDifference(recordedParserCase{Status: 200, Response: want.Body}, code, body)
}

// parserProbeEmptyAnswer reports a success answer with no series.
func parserProbeEmptyAnswer(body []byte) bool {
	var reply struct {
		Status string `json:"status"`
		Data   struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	return json.Unmarshal(body, &reply) == nil && reply.Status == "success" && len(reply.Data.Result) == 0
}
