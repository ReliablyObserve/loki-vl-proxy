package querycorpus_test

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The data kinds of the generated differential. Each one is built from the metric differential's data of a query
// (buildMetricFixture: streams named from the query's selectors, so every query selects data):
//   - mixed: that data as is (json, logfmt, plain and broken lines, structured metadata, unwrap samples);
//   - plain: the same streams and times, every line a text no parser reads as the query's fields;
//   - highcard: every stream the query selects split into limitDiffHighcardStreams streams by a pod label, one line
//     each, so the series limits trip (Loki's 500, the proxy's 1000, the tight profile's 50);
//   - wide: the mixed lines padded to limitDiffWideLineBytes and repeated limitDiffWideRepeat times, so the tight
//     byte and sample bounds trip and the default ones do not.
const (
	limitDiffKindMixed    = "mixed"
	limitDiffKindPlain    = "plain"
	limitDiffKindHighcard = "highcard"
	limitDiffKindWide     = "wide"

	limitDiffHighcardStreams = 2100
	limitDiffWideLineBytes   = 1024
	limitDiffWideRepeat      = 4
)

func limitDiffKinds() []string {
	return []string{limitDiffKindMixed, limitDiffKindPlain, limitDiffKindHighcard, limitDiffKindWide}
}

// limitDiffPlainLines are lines no parser reads a field of the query from.
var limitDiffPlainLines = []string{
	`ERROR request failed for user 42`,
	`INFO GET /api/users 200 120ms`,
	`WARN disk usage 91%`,
	`panic: runtime error: index out of range`,
}

// limitDiffFixture is the data of kind for a query's plan.
func limitDiffFixture(kind string, p *queryplan.Plan) metricFixture {
	f := buildMetricFixture(p)
	switch kind {
	case limitDiffKindPlain:
		for i := range f.Entries {
			f.Entries[i].Line = limitDiffPlainLines[i%len(limitDiffPlainLines)]
		}
	case limitDiffKindHighcard:
		f = highcardFixture(f, p)
	case limitDiffKindWide:
		f = wideFixture(f)
	}
	return f
}

// highcardFixture splits every stream a selector of the query selects into limitDiffHighcardStreams streams (label
// pod), each holding one of the stream's lines at its own time shifted by the pod's index in milliseconds (every time
// distinct). A stream no selector selects keeps its lines as they are: it holds the selector's exclusion, and split it
// would only add data nothing reads.
func highcardFixture(f metricFixture, p *queryplan.Plan) metricFixture {
	sels := logSelects(p.Root)
	selected := func(s map[string]string) bool {
		for _, sel := range sels {
			if matchesAll(sel.Matchers, s) {
				return true
			}
		}
		return false
	}
	byStream := map[int][]metricEntry{}
	for _, e := range f.Entries {
		byStream[e.Stream] = append(byStream[e.Stream], e)
	}
	out := metricFixture{Selected: f.Selected}
	streams := make([]int, 0, len(byStream))
	for s := range byStream {
		streams = append(streams, s)
	}
	sort.Ints(streams)
	for _, s := range streams {
		es := byStream[s]
		if !selected(f.Streams[s]) {
			idx := len(out.Streams)
			out.Streams = append(out.Streams, f.Streams[s])
			for _, e := range es {
				e.Stream = idx
				out.Entries = append(out.Entries, e)
			}
			continue
		}
		for pod := 0; pod < limitDiffHighcardStreams; pod++ {
			labels := map[string]string{"pod": fmt.Sprintf("p%04d", pod)}
			for k, v := range f.Streams[s] {
				labels[k] = v
			}
			e := es[pod%len(es)]
			e.Stream = len(out.Streams)
			e.TS += int64(pod) * int64(time.Millisecond)
			out.Streams = append(out.Streams, labels)
			out.Entries = append(out.Entries, e)
		}
	}
	return out
}

// wideFixture pads every line to limitDiffWideLineBytes (json lines inside a pad field, others with a trailing pad)
// and repeats the data limitDiffWideRepeat times, each copy a second later per repeat.
func wideFixture(f metricFixture) metricFixture {
	out := metricFixture{Streams: f.Streams, Selected: f.Selected * limitDiffWideRepeat}
	for r := 0; r < limitDiffWideRepeat; r++ {
		for _, e := range f.Entries {
			e.TS += int64(r) * int64(time.Second)
			e.Line = padLine(e.Line, limitDiffWideLineBytes)
			out.Entries = append(out.Entries, e)
		}
	}
	return out
}

func padLine(line string, size int) string {
	if len(line) >= size {
		return line
	}
	pad := strings.Repeat("x", size-len(line)-12)
	if strings.HasPrefix(line, "{") && strings.HasSuffix(line, "}") && len(line) > 2 {
		return line[:len(line)-1] + `,"pad":"` + pad + `"}`
	}
	return line + " pad=" + pad
}

// limitDiffRequests are the five route-parity request profiles of a query (internal/proxy routeProfiles): instant,
// step=range, step<range, step>range over 1h, and a 24h window at a 1m step, bounds on the step's grid.
func limitDiffRequests(q string, r time.Duration) []metricRequest {
	out := metricRequests(q, r)
	step := time.Minute
	end := alignDown(metricEnd, step)
	start := alignDown(metricEnd.Add(-24*time.Hour), step)
	out = append(out, metricRequest{kind: "24h chunk", form: map[string][]string{
		"query": {q}, "start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "step": {"60"},
	}})
	return out
}

// limitDiffMetricQueries are the metric queries of the sweep's representatives (one per shape signature, the first
// by text), in text order.
func limitDiffMetricQueries(t *testing.T) ([]metricQuery, map[string]int) {
	t.Helper()
	bySig, _, _ := sweepSignatures(t)
	var reps []string
	for _, qs := range bySig {
		sorted := append([]string(nil), qs...)
		sort.Strings(sorted)
		reps = append(reps, sorted[0])
	}
	sort.Strings(reps)
	var out []metricQuery
	left := map[string]int{"representatives": len(reps)}
	for _, q := range reps {
		expr, msg := logql.ValidateLogQLExpr(q)
		if msg != "" || expr == nil {
			left["the proxy's validation rejects it"]++
			continue
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			left["no plan"]++
			continue
		}
		if !metricRoot(p.Root) {
			left["log query"]++
			continue
		}
		queryplan.Resolve(p)
		if metricNowDependent(p.Root) {
			left["wall clock"]++
			continue
		}
		out = append(out, metricQuery{q: q, plan: p, reqs: limitDiffRequests(q, firstRangeOf(p.Root))})
	}
	return out, left
}

// TestLimitDiffEngineDryRun measures the Loki engine side of the generated differential: per data kind, the wall
// time, the answer bytes and the statuses of the sweep representatives' metric requests. It writes nothing.
// LVP_RUN_ORACLES=1 LVP_LIMIT_DIFF_DRY=<queries, 0 for all>.
func TestLimitDiffEngineDryRun(t *testing.T) {
	n, err := strconv.Atoi(os.Getenv("LVP_LIMIT_DIFF_DRY"))
	if os.Getenv("LVP_RUN_ORACLES") != "1" || err != nil {
		t.Skip("set LVP_RUN_ORACLES=1 LVP_LIMIT_DIFF_DRY=<n>")
	}
	queries, left := limitDiffMetricQueries(t)
	t.Logf("metric representatives: %d of %v", len(queries), left)
	if n > 0 && n < len(queries) {
		// A spread of the sorted list, not its head.
		var pick []metricQuery
		for i := 0; i < n; i++ {
			pick = append(pick, queries[i*len(queries)/n])
		}
		queries = pick
	}
	oracle := filepath.Join("..", "..", "test", "oracle", "loki")
	for _, kind := range limitDiffKinds() {
		for _, maxSeries := range []int{500, 50} {
			if maxSeries == 50 && kind != limitDiffKindHighcard {
				continue
			}
			sets := make([]oraclerun.EngineDataSet, len(queries))
			lines := 0
			for i, mq := range queries {
				fix := limitDiffFixture(kind, mq.plan)
				lines += len(fix.Entries)
				sets[i] = oraclerun.EngineDataSet{Streams: fix.lokiStreams(), MaxSeries: maxSeries}
				for _, r := range mq.reqs {
					sets[i].Requests = append(sets[i].Requests, oraclerun.EngineRequest{ID: strconv.Itoa(i) + "/" + r.kind, Instant: r.instant, Form: r.form.Encode()})
				}
			}
			start := time.Now()
			answers, err := oraclerun.LokiEngine(oracle, sets)
			if err != nil {
				t.Fatal(err)
			}
			took := time.Since(start)
			bytes := 0
			statuses := map[string]int{}
			examples := map[string][]string{}
			for _, a := range answers {
				bytes += len(a.Body) + len(a.Error)
				key := strconv.Itoa(a.Status)
				if a.Status != 200 {
					msg := a.Error
					if i := strings.IndexAny(msg, "(:"); i > 0 {
						msg = msg[:i]
					}
					key += " " + msg
				}
				statuses[key]++
				if a.Status != 200 && len(examples[key]) < 3 {
					i, _ := strconv.Atoi(strings.SplitN(a.ID, "/", 2)[0])
					examples[key] = append(examples[key], a.ID+" "+queries[i].q+" -> "+a.Error)
				}
			}
			keys := make([]string, 0, len(statuses))
			for k := range statuses {
				keys = append(keys, fmt.Sprintf("%s=%d", k, statuses[k]))
			}
			sort.Strings(keys)
			t.Logf("kind %-8s max_series %4d: %d queries, %d lines, %d answers, %s, %.1f MB answers; %s",
				kind, maxSeries, len(queries), lines, len(answers), took.Round(time.Millisecond), float64(bytes)/1e6, strings.Join(keys, " "))
			for _, k := range sortedKeysOf(examples) {
				t.Logf("  %s: %s", k, strings.Join(examples[k], "\n    "))
			}
		}
	}
}
