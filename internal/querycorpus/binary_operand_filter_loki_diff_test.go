package querycorpus_test

import (
	"encoding/json"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The Loki differential of the binary route's operand filter (internal/proxy binary_operand_filter.go): a binary
// expression one of whose operands answers more than -backend-max-buffered-response-bytes once encoded, while the
// VictoriaLogs read under it fits (a json-labelled `count_over_time(... [1h])` at a fine step: one bucket per line
// is read, every step of the hour is answered). Loki answers these; the proxy answered its message-size error
// (500 ResourceExhausted) before the filter. Real Loki (the engine oracle) and the proxy in front of real
// VictoriaLogs (the serve oracle, v1.54.0 and v1.49.0) answer every request: same status, and on 200 the same series
// and points; on an error Loki's text. The shapes are those of the parity run's clusters (empty joins on default,
// ignoring() and on() matching), plus joins whose filtered operand keeps series (group_left, one-to-one, and,
// unless) and a "one" side whose repeated keys Loki rejects.
//
// The answers are recorded (binaryOperandFilterAnswersPath; LVP_RUN_ORACLES=1 records them again).

const binaryOperandFilterAnswersPath = "testdata/binary-operand-filter-loki-diff.jsonl.gz"

// binaryOperandFilterBuf is the buffered bound of the bounded runs: above the VictoriaLogs read of the wide operand,
// below its encoded answer.
const binaryOperandFilterBuf = 256 << 10

const binaryWide = `count_over_time({app="bin-json"} | json [1h])`

var binaryOperandFilterQueries = []string{
	binaryWide,
	`rate({app="bin-json"}[5m]) + ` + binaryWide,
	`sum(rate({app="bin-json"}[5m])) / ignoring (a) group_left ` + binaryWide,
	`avg by (a, b) (count_over_time({app="bin-json"}[1m])) ^ ignoring () ` + binaryWide,
	binaryWide + ` / bool on (a) sum_over_time({app="bin-json"} | unwrap c [5m])`,
	binaryWide + ` * on (client_ip) group_left sum by (client_ip) (count_over_time({app="bin-json"} | json | client_ip="hot" [1h]))`,
	`sum by (peer_ip) (` + binaryWide + ` * on (client_ip) group_left sum by (client_ip) (count_over_time({app="bin-json"} | json | client_ip="hot" [1h])))`,
	binaryWide + ` and on (client_ip) sum by (client_ip) (count_over_time({app="bin-json"} | json | client_ip="hot" [1h]))`,
	`sum by (client_ip) (count_over_time({app="bin-json"} | json | client_ip=~"hot|solo|none" [1h])) unless on (client_ip) ` + binaryWide,
	`sum by (client_ip) (count_over_time({app="bin-json"} | json | client_ip="hot" [1h])) + on (client_ip) ` + binaryWide,
	`sum by (client_ip, bytes) (count_over_time({app="bin-json"} | json | client_ip="solo" [1h])) * on (client_ip, bytes) ` + binaryWide,
}

// binaryOperandFilterFixture: four hundred clients of one line each (one series each), a client of thirty lines
// whose series differ in bytes ("hot"), one of two lines ("dup", a key the one side repeats), and one of one line
// ("solo"), every line with a long user agent.
func binaryOperandFilterFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{{"app": "bin-json", "service_name": "bin-json"}}}
	first := metricEnd.Add(-rankedParserSpan - time.Hour)
	span := metricEnd.Sub(first)
	n := 0
	add := func(client string, lines int) {
		for i := 0; i < lines; i++ {
			at := first.Add(time.Duration((int64(span)/467)*int64(n)) + 500*time.Microsecond)
			n++
			js := `{"client_ip":"` + client + `","peer_ip":"10.0.0.` + strconv.Itoa(n%4+1) + `","ua":"Mozilla/5.0 (X11; Linux x86_64) Gecko/20100101 Firefox/120.0","bytes":` + strconv.Itoa(100+i) + `}`
			f.Entries = append(f.Entries, metricEntry{Stream: 0, TS: at.UnixNano(), Line: js})
		}
	}
	for j := 0; j < 400; j++ {
		add("c"+strconv.Itoa(j), 1)
	}
	add("hot", 30)
	add("dup", 2)
	add("solo", 1)
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// binaryOperandFilterRequests: 80 s at one second, at the default bound and at binaryOperandFilterBuf, the bounded
// run also with the bounds moved onto the step grid.
func binaryOperandFilterRequests(q string) []metricRequest {
	step := time.Second
	end := alignDown(metricEnd, step)
	start := alignDown(metricEnd.Add(-rankedParserSpan), step)
	form := url.Values{"query": {q}, "start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "step": {"1"}}
	route := lower.RouteRequest{Step: step, Span: end.Sub(start), End: end}
	return []metricRequest{
		{kind: "80s step=1s", form: form, route: route},
		{kind: "80s step=1s bytes", form: form, route: route, bufLimit: binaryOperandFilterBuf},
		{kind: "80s step=1s bytes aligned", form: form, route: route, bufLimit: binaryOperandFilterBuf, align: true},
	}
}

func binaryOperandFilterMetricQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := binaryOperandFilterFixture()
	var out []metricQuery
	for _, q := range binaryOperandFilterQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: binaryOperandFilterRequests(q)})
	}
	return out
}

// TestBinaryOperandFilterMatchesLoki replays the recorded answers through the handler: every run is Loki's answer,
// and every bounded run is the unbounded run's answer.
//
// conformance: semantics/json-count-mixed-window-binary-failures
func TestBinaryOperandFilterMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := binaryOperandFilterMetricQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, binaryOperandFilterAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, binaryOperandFilterAnswersPath)
	nonEmpty, errs := 0, 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				if run.status != loki.Status {
					t.Errorf("%s %s %s: status %d, Loki %d (%s): %.300s", prof.name, mr.kind, mq.q, run.status, loki.Status, loki.Error, run.body)
					continue
				}
				if loki.Status != 200 {
					if !strings.Contains(run.body, loki.Error) {
						t.Errorf("%s %s %s: %.300s, Loki %q", prof.name, mr.kind, mq.q, run.body, loki.Error)
					}
					errs++
					continue
				}
				got, gotW := decodeStepMatrix(t, []byte(run.body))
				want, _ := decodeStepMatrix(t, loki.Body)
				if len(gotW) != 0 {
					t.Errorf("%s %s %s: warnings %q", prof.name, mr.kind, mq.q, gotW)
				}
				for series, values := range want {
					for ts, lv := range values {
						if v, ok := got[series][ts]; !ok || !equalSample(v, lv) {
							t.Errorf("%s %s %s: %s at %s: %q, Loki %s", prof.name, mr.kind, mq.q, series, ts, v, lv)
						}
					}
				}
				for series, values := range got {
					for ts, v := range values {
						if _, ok := want[series][ts]; !ok {
							t.Errorf("%s %s %s: %s at %s: %s, Loki has no point", prof.name, mr.kind, mq.q, series, ts, v)
						}
					}
				}
				if len(want) > 0 {
					nonEmpty++
				}
			}
		}
	}
	t.Logf("%d runs answer series, %d answer Loki's error", nonEmpty, errs)
	if nonEmpty == 0 || errs == 0 {
		t.Fatal("the shapes no longer answer both series and an error")
	}
}

// TestBinaryOperandFilterOperandPassesTheBound holds the premise: at the filter's bound the wide operand alone still
// answers (the VictoriaLogs read fits), and its encoded answer passes the bound.
//
// conformance: semantics/json-count-mixed-window-binary-failures
func TestBinaryOperandFilterOperandPassesTheBound(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	answers := readMetricAnswersFrom(t, binaryOperandFilterAnswersPath)
	rec := answers[binaryWide]
	if rec == nil {
		t.Fatal("no recorded answers")
	}
	// The wide operand alone, at the bound: it is not a binary operand, so its answer is not captured.
	mr := binaryOperandFilterRequests(binaryWide)[1]
	prof := diffProfiles()[0]
	run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
	if len(run.missing) > 0 || run.status != 200 {
		t.Fatalf("the wide operand alone: %d, %d requests not recorded", run.status, len(run.missing))
	}
	var resp struct {
		Data struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(run.body), &resp); err != nil {
		t.Fatal(err)
	}
	if len(run.body) <= binaryOperandFilterBuf || len(resp.Data.Result) < 400 {
		t.Fatalf("the wide operand answers %d bytes in %d series: no longer above the bound of %d", len(run.body), len(resp.Data.Result), binaryOperandFilterBuf)
	}
}
