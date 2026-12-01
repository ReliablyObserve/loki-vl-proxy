package querycorpus_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The generated differential: one representative query per query shape the planner tells apart, run by Loki's
// engine and by the proxy's real handlers over VictoriaLogs, on every data kind (limit_diff_fixture_test.go), request
// profile and limit profile, each answer compared with Loki's (status, error text, data).
//
//   - Queries: the grammar sweep's rows Loki accepts, one per (shape signature, lower.Construct of the root, native
//     or the delegation reason under the first diff profile), the first by text. The signature drops label names,
//     so it cannot tell a parsed label from a stream label, which the planner routes differently: the construct and
//     the reason keep both. Rows the proxy's validation rejects are kept (Loki's answer is compared like data).
//   - Requests: a metric root runs the five route-parity request profiles (limitDiffRequests); a log root the log
//     differential's request shape, a query_range with a limit and a direction (limitDiffLogRequests).
//   - Limit profiles: the proxy's limits and Loki's max_query_series per profile (limitDiffLimitProfiles), on the
//     data kinds limitDiffKindProfiles names.
//   - Loki: the engine oracle (test/oracle/loki/engine), log queries through its log pipeline. VictoriaLogs: the serve
//     oracle (v1.54.0, v1.49.0) behind the metric differential's recording front.
//
// Answers are recorded per data kind (testdata/limit-diff/<kind>.jsonl.gz, the metric differential's record format:
// Loki's answer per request kind and max_query_series, VictoriaLogs' answers by request, each body once). The test
// runs only when LVP_LIMIT_DIFF names the data kinds ("all" for every one); LVP_RUN_ORACLES=1 records them first,
// LVP_LIMIT_DIFF_SAMPLE=<n> takes a spread of n queries and LVP_LIMIT_DIFF_ROOTS=log|metric one side (measurements:
// no recording is written for them).

const (
	limitDiffDir = "testdata/limit-diff"
	// limitDiffDefaultEngineMaxSeries is Loki's max_query_series in the default limit profile: Loki's own default, so
	// the proxy's larger default (-max-stats-query-series 1000) shows as a documented class; one constant to change.
	limitDiffDefaultEngineMaxSeries = 500
	// limitDiffLogRoots runs log queries as well as metric ones: the route work reaches log paths too.
	limitDiffLogRoots = true
	// limitDiffRecordRuns bounds the handler runs of one request while recording.
	limitDiffRecordRuns = 8
	// limitDiffBatchLines bounds the lines one VictoriaLogs serve process holds while recording.
	limitDiffBatchLines = 400_000
)

// limitDiffFixtureVersions change when a kind's data changes on purpose: only that kind is recorded again.
var limitDiffFixtureVersions = map[string]string{
	limitDiffKindMixed:    "1",
	limitDiffKindPlain:    "1",
	limitDiffKindHighcard: "3",
	limitDiffKindWide:     "1",
}

// limitProfile is a set of proxy limits and Loki's max_query_series for them.
type limitProfile struct {
	name            string
	engineMaxSeries int
	limits          func(*proxy.Config)
}

func limitDiffLimitProfiles() []limitProfile {
	return []limitProfile{
		// The registry defaults (0 is each limit's built-in default).
		{"default", limitDiffDefaultEngineMaxSeries, func(c *proxy.Config) { c.MaxStatsQuerySeries = 0 }},
		// Bounds low enough for the highcard and wide data to reach them.
		{"tight", 50, func(c *proxy.Config) {
			c.MaxStatsQuerySeries = 50
			c.RangeMetricRowLimit = 10_000
			c.OrderedJSONMetricMaxSamples = 100_000
			c.ExecutionLimits.BinaryMetricMaxOperandBytes = 256 << 10
			c.ExecutionLimits.BinaryMetricMaxEvaluations = 8
			c.ExecutionLimits.BinaryMetricMaxDepth = 4
			c.ExecutionLimits.BinaryMetricMaxOperandSamples = 1000
			c.ExecutionLimits.BinaryMetricMaxOutputSamples = 1000
			c.ExecutionLimits.MetricEvalMaxPoints = 1000
		}},
		// The proxy's series and entries limits at Loki's defaults.
		{"loki-equal", 500, func(c *proxy.Config) {
			c.MaxStatsQuerySeries = 500
			c.ExecutionLimits.MaxEntriesLimitPerQuery = 5000
		}},
	}
}

// limitDiffKindProfiles are the limit profiles each data kind runs: the 240-line mixed and plain data reach no
// bound, so only the default runs there.
var limitDiffKindProfiles = map[string][]string{
	limitDiffKindMixed:    {"default"},
	limitDiffKindPlain:    {"default"},
	limitDiffKindHighcard: {"default", "tight", "loki-equal"},
	limitDiffKindWide:     {"default", "tight", "loki-equal"},
}

// limitDiffLogKinds are the data kinds log roots run on: no bound of Loki's engine reads a log query's data (its
// entries limit is a request check the engine does not hold), so the highcard and wide data add nothing for them.
var limitDiffLogKinds = map[string]bool{limitDiffKindMixed: true, limitDiffKindPlain: true}

func limitProfilesOf(kind string) []limitProfile {
	var out []limitProfile
	for _, lp := range limitDiffLimitProfiles() {
		for _, name := range limitDiffKindProfiles[kind] {
			if lp.name == name {
				out = append(out, lp)
			}
		}
	}
	return out
}

// limitDiffQuery is one representative.
type limitDiffQuery struct {
	q    string
	plan *queryplan.Plan // nil when the proxy's validation rejects the query
	log  bool
	// construct is lower.Construct of the root ("rejected" for a query the validation rejects), reason the
	// delegation reason under the first diff profile ("native" when the plan routes a request of it).
	construct, reason string
	reqs              []metricRequest
}

// limitDiffLogRequests are a log query's requests: the log differential's query_range (limit 5000, backward) and a
// forward one whose limit 20 cuts the data (at 100 it matched exactly as often as the backward request on a
// 500-query sample: the data seldom selects that many lines), over the metric differential's window.
func limitDiffLogRequests(q string) []metricRequest {
	start, end := metricEnd.Add(-metricWindow), metricEnd
	mk := func(kind, direction string, limit int) metricRequest {
		return metricRequest{kind: kind, form: url.Values{
			"query": {q}, "start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)},
			"limit": {strconv.Itoa(limit)}, "direction": {direction},
		}}
	}
	return []metricRequest{mk("log backward", "backward", 5000), mk("log forward 20", "forward", 20)}
}

// limitDiffReason names why the planner delegates a query: the construct of its NotLoweredError; any other error
// is one reason, so the text of an error (names, numbers) never splits representatives.
func limitDiffReason(err error) string {
	var nl *lower.NotLoweredError
	if errors.As(err, &nl) {
		return nl.Construct
	}
	return "another lowering error"
}

// limitDiffQueryOf is a sweep row as the differential runs it, or why it is left out.
func limitDiffQueryOf(q string) (limitDiffQuery, string) {
	prof := diffProfiles()[0]
	expr, msg := logql.ValidateLogQLExpr(q)
	if msg != "" || expr == nil {
		return limitDiffQuery{q: q, construct: "rejected", reason: "the proxy's validation rejects it", reqs: limitDiffRequests(q, 5*time.Minute)}, ""
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return limitDiffQuery{}, "no plan"
	}
	queryplan.Resolve(p)
	if metricNowDependent(p.Root) {
		return limitDiffQuery{}, "the answer depends on the wall clock"
	}
	out := limitDiffQuery{q: q, plan: p, construct: lower.Construct(p.Root), reason: "native"}
	if _, ok := p.Root.(*queryplan.LogSelect); ok {
		if !limitDiffLogRoots {
			return limitDiffQuery{}, "log query"
		}
		out.log, out.reqs = true, limitDiffLogRequests(q)
		if _, err := lower.PlanQuery(logql.CanonicalizeLogRanges(q), p, lower.Profile{Caps: prof.caps(), Label: prof.toVL()}); err != nil {
			out.reason = limitDiffReason(err)
		}
		return out, ""
	}
	out.reqs = limitDiffRequests(q, firstRangeOf(p.Root))
	mp := metricProfile(prof)
	if err := metricPlanGate(q, p, mp); err != nil {
		out.reason = limitDiffReason(err)
		return out, ""
	}
	first := ""
	for _, r := range out.reqs {
		_, err := lower.RouteQuery(p, mp, r.route)
		if err == nil {
			return out, ""
		}
		if first == "" {
			first = limitDiffReason(err)
		}
	}
	out.reason = first
	return out, ""
}

// limitDiffQueries are the representatives, in text order, and the rows left out by reason.
func limitDiffQueries(t *testing.T) ([]limitDiffQuery, map[string]int) {
	t.Helper()
	bySig, _, _ := sweepSignatures(t)
	left := map[string]int{"signatures": len(bySig)}
	best := map[string]limitDiffQuery{}
	for sig, qs := range bySig {
		for _, q := range qs {
			ldq, skip := limitDiffQueryOf(q)
			if skip != "" {
				left[skip]++
				continue
			}
			key := sig + "\x00" + ldq.construct + "\x00" + ldq.reason
			if cur, ok := best[key]; !ok || q < cur.q {
				best[key] = ldq
			}
		}
	}
	out := make([]limitDiffQuery, 0, len(best))
	for _, ldq := range best {
		out = append(out, ldq)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].q < out[j].q })
	return out, left
}

// limitDiffRuns are the queries a data kind runs.
func limitDiffRuns(kind string, queries []limitDiffQuery) []limitDiffQuery {
	var out []limitDiffQuery
	for _, ldq := range queries {
		if !ldq.log || limitDiffLogKinds[kind] {
			out = append(out, ldq)
		}
	}
	return out
}

// fixture is the query's data of kind (none for a query the validation rejects).
func (ldq limitDiffQuery) fixture(kind string) metricFixture {
	if ldq.plan == nil {
		return metricFixture{}
	}
	return limitDiffFixture(kind, ldq.plan)
}

// inputs is the identity of a query's data, requests and limit profiles in kind.
func (ldq limitDiffQuery) inputs(kind string, fix metricFixture) string {
	var b strings.Builder
	b.WriteString(kind + "\x00" + limitDiffFixtureVersions[kind] + "\x00" + fix.hash())
	for _, r := range ldq.reqs {
		b.WriteString("\x00" + r.kind + "\x00" + r.form.Encode())
	}
	for _, lp := range limitProfilesOf(kind) {
		b.WriteString("\x00" + lp.name + "\x00" + strconv.Itoa(lp.engineMaxSeries))
	}
	return shortHash(b.String())
}

// lokiKey names Loki's answer to a request kind at a max_query_series.
func lokiKey(reqKind string, maxSeries int) string {
	return reqKind + " @" + strconv.Itoa(maxSeries)
}

func limitDiffPath(kind string) string { return filepath.Join(limitDiffDir, kind+".jsonl.gz") }

// engineMaxSeriesOf are the distinct max_query_series of kind's limit profiles.
func engineMaxSeriesOf(kind string) []int {
	seen := map[int]bool{}
	var out []int
	for _, lp := range limitProfilesOf(kind) {
		if !seen[lp.engineMaxSeries] {
			seen[lp.engineMaxSeries] = true
			out = append(out, lp.engineMaxSeries)
		}
	}
	return out
}

// recordLimitDiff runs the oracles for kind: Loki's engine once over every query, VictoriaLogs' serve per batch of
// queries (at most limitDiffBatchLines lines), every request of every limit profile through the handler.
func recordLimitDiff(t *testing.T, kind string, queries []limitDiffQuery) []*metricRecord {
	t.Helper()
	root := filepath.Join("..", "..")
	fixes := make([]metricFixture, len(queries))
	recs := make([]*metricRecord, len(queries))
	var sets []oraclerun.EngineDataSet
	for i, ldq := range queries {
		fixes[i] = ldq.fixture(kind)
		recs[i] = &metricRecord{Q: ldq.q, Inputs: ldq.inputs(kind, fixes[i]), Loki: map[string]metricLokiAnswer{}, VL: map[string]map[string]metricVLAnswer{}}
		for _, ms := range engineMaxSeriesOf(kind) {
			set := oraclerun.EngineDataSet{Streams: fixes[i].lokiStreams(), MaxSeries: ms}
			for _, r := range ldq.reqs {
				if engineCannotModel(ldq, r) != "" {
					continue
				}
				set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: strconv.Itoa(i) + "/" + lokiKey(r.kind, ms), Instant: r.instant, Form: r.form.Encode()})
			}
			sets = append(sets, set)
		}
	}
	start := time.Now()
	loki, err := oraclerun.LokiEngine(filepath.Join(root, "test", "oracle", "loki"), sets)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: Loki's engine answered %d requests in %s", kind, len(loki), time.Since(start).Round(time.Millisecond))
	for i, ldq := range queries {
		for _, ms := range engineMaxSeriesOf(kind) {
			for _, r := range ldq.reqs {
				a := loki[strconv.Itoa(i)+"/"+lokiKey(r.kind, ms)]
				if why := engineCannotModel(ldq, r); why != "" {
					a = oraclerun.EngineAnswer{Status: lokiCannotModel, Error: "engine-cannot-model: " + why}
				}
				recs[i].Loki[lokiKey(r.kind, ms)] = metricLokiAnswer{Status: a.Status, Body: a.Body, Error: a.Error}
			}
		}
	}
	tenants := make([]uint32, len(queries))
	owner := map[uint32]string{}
	for i, ldq := range queries {
		tenants[i] = diffTenant(ldq.q, "limit")
		if other, dup := owner[tenants[i]]; dup {
			t.Fatalf("the queries %q and %q take the same tenant %d", ldq.q, other, tenants[i])
		}
		owner[tenants[i]] = ldq.q
	}
	pace, _ := time.ParseDuration(os.Getenv("LVP_RECORD_PACE"))
	for _, prof := range diffProfiles() {
		start := time.Now()
		for lo := 0; lo < len(queries); {
			hi, lines := lo, 0
			for hi < len(queries) && (hi == lo || lines+len(fixes[hi].Entries) <= limitDiffBatchLines) {
				lines += len(fixes[hi].Entries)
				hi++
			}
			data := make([]oraclerun.ServeDataSet, 0, hi-lo)
			for i := lo; i < hi; i++ {
				data = append(data, oraclerun.ServeDataSet{Tenant: tenants[i], Rows: fixes[i].vlRows(prof.toVL())})
			}
			srv, err := oraclerun.StartVLServe(filepath.Join(root, "test", "oracle", "vl"), prof.modfile, data)
			if err != nil {
				t.Fatal(err)
			}
			for i := lo; i < hi; i++ {
				front := &metricFront{version: prof.version, upstream: srv.URL, tenant: tenants[i], recorded: map[string]metricVLAnswer{}, clockFree: true, reuse: true}
				for _, lp := range limitProfilesOf(kind) {
					for _, r := range queries[i].reqs {
						r.limits = lp.limits
						// Until a run forwards nothing (at most limitDiffRecordRuns): after the first run, recorded
						// reads are answered at once, as a replay answers them, so the reads a handler sends only
						// when its answers come fast (parallel window reads under a tight bound) are recorded too.
						for n := 0; n < limitDiffRecordRuns; n++ {
							front.mu.Lock()
							front.forwarded = 0
							front.mu.Unlock()
							runMetricHandler(t, prof, r, front)
							front.mu.Lock()
							forwarded := front.forwarded
							front.mu.Unlock()
							if n > 0 && forwarded == 0 {
								break
							}
						}
					}
				}
				recs[i].VL[prof.version] = front.recorded
				if pace > 0 {
					time.Sleep(pace)
				}
			}
			srv.Stop()
			lo = hi
		}
		t.Logf("%s: VictoriaLogs %s answered the handler's requests in %s", kind, prof.version, time.Since(start).Round(time.Millisecond))
	}
	return recs
}

// engineCannotModel names why Loki's engine oracle cannot answer a request ("" when it can): approx_topk over a
// range, which Loki serves through its sharded query frontend and the un-split engine never finishes (measured: no
// answer within the engine's 20 s bound, even over no data). Such a request is counted, not compared.
func engineCannotModel(ldq limitDiffQuery, r metricRequest) string {
	if r.instant || ldq.plan == nil {
		return ""
	}
	found := false
	var walk func(queryplan.Node)
	walk = func(n queryplan.Node) {
		switch v := n.(type) {
		case *queryplan.Opaque:
			found = found || v.Func == "approx_topk"
		case *queryplan.VectorAgg:
			walk(v.In)
		case *queryplan.Rank:
			walk(v.In)
		case *queryplan.LabelReplace:
			walk(v.In)
		case *queryplan.BinOp:
			walk(v.L)
			walk(v.R)
		}
	}
	walk(ldq.plan.Root)
	if found {
		return "approx_topk over a range"
	}
	return ""
}

// lokiCannotModel is the status of a Loki answer the engine oracle cannot give (its own timeout answers it too).
const lokiCannotModel = -2

// ---- comparison ----

// scalarOperand is whether the plan aggregates, ranks or relabels an operand made of numbers alone (a literal or an
// operation on literals): Loki's evaluator has no case for one and answers 500 `unexpected expr type
// (*syntax.LiteralExpr) ...` (recorded from real Loki: internal/lokierr/testdata/loki_error_answers.jsonl r1561,
// registry error unmapped-evaluator-unexpected-expr).
func scalarOperand(n queryplan.Node) bool {
	numbers := func(n queryplan.Node) bool {
		var walk func(queryplan.Node) bool
		walk = func(n queryplan.Node) bool {
			switch v := n.(type) {
			case *queryplan.Scalar:
				return true
			case *queryplan.BinOp:
				return walk(v.L) && walk(v.R)
			}
			return false
		}
		return walk(n)
	}
	switch v := n.(type) {
	case *queryplan.VectorAgg:
		return numbers(v.In) || scalarOperand(v.In)
	case *queryplan.Rank:
		return numbers(v.In) || scalarOperand(v.In)
	case *queryplan.LabelReplace:
		return numbers(v.In) || scalarOperand(v.In)
	case *queryplan.BinOp:
		return scalarOperand(v.L) || scalarOperand(v.R)
	}
	return false
}

// checkLokiAnswer fails an answer of Loki's engine the harness may have caused: a panic, or Loki's evaluator
// rejecting an expression type for any other query than one scalarOperand names. Loki's own 500s (many-to-many
// matching, multiple matches) are its answers.
func checkLokiAnswer(ldq limitDiffQuery, a metricLokiAnswer) error {
	switch {
	case a.Status == lokiCannotModel && strings.HasPrefix(a.Error, "engine-cannot-model: "):
	case a.Status <= 0:
		return fmt.Errorf("the engine oracle failed on %q: %s", ldq.q, a.Error)
	case a.Status == 500 && strings.HasPrefix(a.Error, "unexpected expr type"):
		if ldq.plan == nil || !scalarOperand(ldq.plan.Root) || !strings.HasPrefix(a.Error, "unexpected expr type (*syntax.LiteralExpr)") {
			return fmt.Errorf("the engine oracle answers %q with %q, which no recorded Loki answer explains: classify it", ldq.q, a.Error)
		}
	}
	return nil
}

// logEntry is one entry of a streams answer.
type logEntry struct {
	labels map[string]string
	line   string
}

// decodeStreams reads a streams answer: its entries by timestamp, and per stream the timestamps in the order given.
func decodeStreams(body []byte) (string, map[string]logEntry, [][]string, error) {
	var resp struct {
		Data struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Stream map[string]string `json:"stream"`
				Values [][]string        `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return "", nil, nil, err
	}
	entries := map[string]logEntry{}
	var order [][]string
	for _, s := range resp.Data.Result {
		labels := map[string]string{}
		for k, v := range s.Stream {
			if k != "detected_level" {
				labels[k] = v
			}
		}
		var ts []string
		for _, v := range s.Values {
			if len(v) < 2 {
				return "", nil, nil, fmt.Errorf("value %v", v)
			}
			key := v[0]
			if _, dup := entries[key]; dup {
				key += " (twice)"
			}
			entries[key] = logEntry{labels: labels, line: v[1]}
			ts = append(ts, v[0])
		}
		order = append(order, ts)
	}
	return resp.Data.ResultType, entries, order, nil
}

// compareLogs holds a log answer to Loki's: the same status and error text (compareMetric's rules), the same lines
// by timestamp with the same text and labels (detected_level left out on both sides, as in the log differential:
// Loki adds it at ingest), each stream in the request's direction.
func compareLogs(loki metricLokiAnswer, run metricHandlerRun, backward bool) metricDiff {
	if loki.Status != run.status || loki.Status != 200 {
		return compareMetric(loki, run)
	}
	d := metricDiff{classes: map[string]string{}}
	wantType, want, _, err := decodeStreams(loki.Body)
	if err != nil {
		d.add("Loki's answer does not decode", err.Error())
		return d
	}
	gotType, got, order, err := decodeStreams([]byte(run.body))
	if err != nil {
		d.add("the answer does not decode", err.Error())
		return d
	}
	if gotType != wantType {
		d.add("answers another result type", gotType+", Loki "+wantType)
		return d
	}
	for ts, w := range want {
		g, ok := got[ts]
		if !ok {
			d.add("misses a line Loki has", fmt.Sprintf("%s %.120q", ts, w.line))
			continue
		}
		if g.line != w.line {
			d.add("writes another line", fmt.Sprintf("%s: %.120q, Loki %.120q", ts, g.line, w.line))
		}
		example := fmt.Sprintf("{%s}, Loki {%s}", labelsKey(g.labels), labelsKey(w.labels))
		for k, v := range w.labels {
			gv, ok := g.labels[k]
			switch {
			case !ok:
				d.add("labels: misses "+metricLabelClass(k), example)
			case gv != v:
				d.add("labels: writes another value of "+metricLabelClass(k), example)
			}
		}
		for k := range g.labels {
			if _, ok := w.labels[k]; !ok {
				d.add("labels: adds "+metricLabelClass(k), example)
			}
		}
	}
	for ts, g := range got {
		if _, ok := want[ts]; !ok {
			d.add("adds a line Loki does not have", fmt.Sprintf("%s %.120q", ts, g.line))
		}
	}
	for _, ts := range order {
		for i := 1; i < len(ts); i++ {
			a, _ := strconv.ParseInt(ts[i-1], 10, 64)
			b, _ := strconv.ParseInt(ts[i], 10, 64)
			if (backward && a < b) || (!backward && a > b) {
				d.add("orders a stream's lines otherwise", ts[i-1]+" before "+ts[i])
				break
			}
		}
	}
	return d
}

// limitDiffOutcome is a run's outcome for the class key: Loki's and the proxy's status and error text, numbers and
// quoted values left out.
func limitDiffOutcome(loki metricLokiAnswer, run metricHandlerRun) string {
	template := func(status int, text string) string {
		if status == 200 {
			return "200"
		}
		var b strings.Builder
		quoted := false
		for _, r := range text {
			switch {
			case r == '"':
				quoted = !quoted
				if quoted {
					b.WriteString(`"…"`)
				}
			case quoted:
			case r >= '0' && r <= '9':
				if !strings.HasSuffix(b.String(), "N") {
					b.WriteByte('N')
				}
			default:
				b.WriteRune(r)
			}
		}
		s := strings.TrimSpace(b.String())
		if len(s) > 100 {
			s = s[:100]
		}
		return strconv.Itoa(status) + " " + s
	}
	return "Loki " + template(loki.Status, loki.Error) + " | proxy " + template(run.status, proxyErrorText(run.body))
}

// limitDiffCounts are a run set's counts: runs, matches, and per class key its runs and an example.
type limitDiffCounts struct {
	runs, matches, lokiEmpty int
	// cannotModel are the requests Loki's engine oracle cannot answer (engineCannotModel), not compared.
	cannotModel int
	classes     map[string]int
	examples    map[string]string
}

// runLimitDiff replays every query of kind through the handler against the recorded answers.
func runLimitDiff(t *testing.T, kind string, queries []limitDiffQuery, answers map[string]*metricRecord) (map[string]*limitDiffCounts, []string) {
	t.Helper()
	counts := map[string]*limitDiffCounts{}
	var stale []string
	for _, ldq := range queries {
		fix := ldq.fixture(kind)
		rec := answers[ldq.q]
		if rec == nil || rec.Inputs != ldq.inputs(kind, fix) {
			stale = append(stale, "inputs of "+ldq.q)
			continue
		}
		for _, prof := range diffProfiles() {
			recorded := rec.VL[prof.version]
			for _, lp := range limitProfilesOf(kind) {
				for _, r := range ldq.reqs {
					loki, ok := rec.Loki[lokiKey(r.kind, lp.engineMaxSeries)]
					if !ok {
						stale = append(stale, r.kind+" of "+ldq.q)
						continue
					}
					if err := checkLokiAnswer(ldq, loki); err != nil {
						t.Error(err)
						continue
					}
					if loki.Status == lokiCannotModel {
						key := prof.name + " | " + lp.name + " | " + r.kind
						if counts[key] == nil {
							counts[key] = &limitDiffCounts{classes: map[string]int{}, examples: map[string]string{}}
						}
						counts[key].cannotModel++
						continue
					}
					r.limits = lp.limits
					run := runMetricHandler(t, prof, r, &metricFront{version: prof.version, answers: recorded, clockFree: true})
					if len(run.missing) > 0 {
						stale = append(stale, fmt.Sprintf("%s %s %s VictoriaLogs request %s of %s", prof.name, lp.name, r.kind, run.missing[0], ldq.q))
						continue
					}
					var d metricDiff
					if ldq.log {
						d = compareLogs(loki, run, r.form.Get("direction") == "backward")
					} else {
						d = compareMetric(loki, run)
					}
					key := prof.name + " | " + lp.name + " | " + r.kind
					c := counts[key]
					if c == nil {
						c = &limitDiffCounts{classes: map[string]int{}, examples: map[string]string{}}
						counts[key] = c
					}
					c.runs++
					if len(d.classes) == 0 {
						c.matches++
						if !ldq.log && lokiEmpty(loki) {
							c.lokiEmpty++
						}
						continue
					}
					outcome := limitDiffOutcome(loki, run)
					for cl, ex := range d.classes {
						ck := ldq.construct + " | " + ldq.reason + " | " + outcome + " | " + cl
						c.classes[ck]++
						if _, ok := c.examples[ck]; !ok {
							c.examples[ck] = fmt.Sprintf("%q :: %s", ldq.q, ex)
						}
					}
				}
			}
		}
	}
	return counts, stale
}

// limitDiffSample is a spread of n queries of the sorted list, not its head.
func limitDiffSample(queries []limitDiffQuery, n int) []limitDiffQuery {
	if n <= 0 || n >= len(queries) {
		return queries
	}
	out := make([]limitDiffQuery, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, queries[i*len(queries)/n])
	}
	return out
}

// TestLimitDifferential runs the generated differential (see the top of this file) for the data kinds LVP_LIMIT_DIFF
// names, and reports the runs, the matches and the difference classes (construct | delegation reason | Loki's and
// the proxy's outcome | difference) per diff profile, limit profile and request kind.
func TestLimitDifferential(t *testing.T) {
	sel := os.Getenv("LVP_LIMIT_DIFF")
	if sel == "" {
		t.Skip("set LVP_LIMIT_DIFF=<kind,...|all> (LVP_RUN_ORACLES=1 records first)")
	}
	t.Cleanup(querycorpus.PauseRecording())
	kinds := limitDiffKinds()
	if sel != "all" {
		kinds = strings.Split(sel, ",")
	}
	all, left := limitDiffQueries(t)
	logRoots, metric := 0, 0
	for _, ldq := range all {
		if ldq.log {
			logRoots++
		} else {
			metric++
		}
	}
	t.Logf("representatives: %d (%d log, %d metric or rejected); left out: %v", len(all), logRoots, metric, left)
	if roots := os.Getenv("LVP_LIMIT_DIFF_ROOTS"); roots == "log" || roots == "metric" {
		// One side only (a measurement): no recording is written.
		var side []limitDiffQuery
		for _, ldq := range all {
			if ldq.log == (roots == "log") {
				side = append(side, ldq)
			}
		}
		all = side
	}
	n, _ := strconv.Atoi(os.Getenv("LVP_LIMIT_DIFF_SAMPLE"))
	all = limitDiffSample(all, n)
	partial := n > 0 || os.Getenv("LVP_LIMIT_DIFF_ROOTS") != ""
	for _, kind := range kinds {
		if _, ok := limitDiffFixtureVersions[kind]; !ok {
			t.Fatalf("unknown data kind %q", kind)
		}
		queries := limitDiffRuns(kind, all)
		path := limitDiffPath(kind)
		var answers map[string]*metricRecord
		if os.Getenv("LVP_RUN_ORACLES") == "1" {
			start := time.Now()
			recs := recordLimitDiff(t, kind, queries)
			t.Logf("%s: recorded %d queries in %s", kind, len(recs), time.Since(start).Round(time.Millisecond))
			answers = map[string]*metricRecord{}
			for _, r := range recs {
				answers[r.Q] = r
			}
			out := path
			if partial {
				// A measurement: the recording's size, written aside.
				out = filepath.Join(t.TempDir(), kind+".jsonl.gz")
			} else if err := os.MkdirAll(limitDiffDir, 0o755); err != nil {
				t.Fatal(err)
			}
			writeMetricAnswers(t, out, recs)
			if st, err := os.Stat(out); err == nil {
				t.Logf("%s: wrote %s, %.1f MB", kind, out, float64(st.Size())/1e6)
			}
		} else {
			answers = readMetricAnswersFrom(t, path)
		}
		// LVP_LIMIT_DIFF_REPLAYS=<n> replays n times: every replay must count alike (the run is deterministic).
		replays, _ := strconv.Atoi(os.Getenv("LVP_LIMIT_DIFF_REPLAYS"))
		var first string
		for n := 0; n < max(replays, 1); n++ {
			start := time.Now()
			counts, stale := runLimitDiff(t, kind, queries, answers)
			if len(stale) > 0 {
				t.Fatalf("%s: %d recorded answers are stale (first: %s): record them again with LVP_RUN_ORACLES=1", kind, len(stale), stale[0])
			}
			got := limitDiffCountsKey(counts)
			if n == 0 {
				first = got
				reportLimitDiff(t, kind, len(queries), counts, time.Since(start))
				continue
			}
			if got != first {
				t.Fatalf("%s: replay %d counts otherwise than replay 1", kind, n+1)
			}
			t.Logf("%s: replay %d counts as replay 1 (%s)", kind, n+1, time.Since(start).Round(time.Millisecond))
		}
	}
}

// limitDiffCountsKey is the counts as text, to compare two replays.
func limitDiffCountsKey(counts map[string]*limitDiffCounts) string {
	var b strings.Builder
	for _, key := range sortedKeysOf(counts) {
		c := counts[key]
		fmt.Fprintf(&b, "%s %d %d %d %d\n", key, c.runs, c.matches, c.lokiEmpty, c.cannotModel)
		for _, ck := range sortedKeysOf(c.classes) {
			fmt.Fprintf(&b, "  %s %d\n", ck, c.classes[ck])
		}
	}
	return b.String()
}

func reportLimitDiff(t *testing.T, kind string, queries int, counts map[string]*limitDiffCounts, took time.Duration) {
	t.Helper()
	runs, matches := 0, 0
	classes := map[string]int{}
	examples := map[string]string{}
	var b strings.Builder
	for _, key := range sortedKeysOf(counts) {
		c := counts[key]
		runs += c.runs
		matches += c.matches
		fmt.Fprintf(&b, "  %-50s runs %6d  match %6d (Loki empty %d)  engine-cannot-model %d  classes %d\n", key, c.runs, c.matches, c.lokiEmpty, c.cannotModel, len(c.classes))
		for ck, n := range c.classes {
			classes[ck] += n
			if _, ok := examples[ck]; !ok {
				examples[ck] = c.examples[ck]
			}
		}
	}
	keys := sortedKeysOf(classes)
	sort.SliceStable(keys, func(i, j int) bool { return classes[keys[i]] > classes[keys[j]] })
	fmt.Fprintf(&b, "  %d classes, largest first:\n", len(keys))
	for i, ck := range keys {
		if i == 40 {
			fmt.Fprintf(&b, "    ... %d more\n", len(keys)-i)
			break
		}
		fmt.Fprintf(&b, "    %6d  %s\n            e.g. %.300s\n", classes[ck], ck, examples[ck])
	}
	t.Logf("%s: %d queries, %d runs, %d match Loki (%.1f%%), replay %s\n%s", kind, queries, runs, matches, 100*float64(matches)/float64(max(runs, 1)), took.Round(time.Millisecond), b.String())
}

// TestLimitDiffEngineLogsMatchProcess holds the engine oracle's log path to the Loki process oracle the log
// differential records (testdata/plan-loki-vl-diff.jsonl.gz): over every corpus log row's data, the lines the engine
// answers are the lines the process oracle keeps, with its line text and labels (detected_level left out on both
// sides). LVP_RUN_ORACLES=1.
func TestLimitDiffEngineLogsMatchProcess(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("set LVP_RUN_ORACLES=1")
	}
	queries := diffQueries(t)
	answers := readDiffAnswers(t)
	var sets []oraclerun.EngineDataSet
	var used []diffQuery
	for _, dq := range queries {
		rec := answers[dq.q]
		if rec == nil || rec.Fixture != dq.fix.hash() || rec.LokiErr != "" {
			continue
		}
		streams := make([]oraclerun.EngineStream, len(dq.fix.Streams))
		for i, s := range dq.fix.Streams {
			streams[i].Labels = s
		}
		for i, e := range dq.fix.Entries {
			streams[e.Stream].Entries = append(streams[e.Stream].Entries, oraclerun.EngineEntry{TS: diffStart.UnixNano() + int64(i), Line: e.Line, Metadata: e.Metadata})
		}
		form := url.Values{"query": {dq.q}, "start": {strconv.FormatInt(diffStart.Add(-time.Minute).Unix(), 10)},
			"end": {strconv.FormatInt(diffStart.Add(time.Minute).Unix(), 10)}, "limit": {"5000"}, "direction": {"forward"}}
		sets = append(sets, oraclerun.EngineDataSet{Streams: streams, Requests: []oraclerun.EngineRequest{{ID: strconv.Itoa(len(used)), Form: form.Encode()}}})
		used = append(used, dq)
	}
	got, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), sets)
	if err != nil {
		t.Fatal(err)
	}
	bad := 0
	for i, dq := range used {
		a := got[strconv.Itoa(i)]
		if a.Status != 200 {
			bad++
			t.Errorf("%q: the engine answers %d %s, the process oracle keeps lines", dq.q, a.Status, a.Error)
			continue
		}
		_, entries, _, err := decodeStreams(a.Body)
		if err != nil {
			t.Fatal(err)
		}
		var diffs []string
		for j, e := range dq.fix.Entries {
			want := answers[dq.q].Loki[j]
			ts := strconv.FormatInt(diffStart.UnixNano()+int64(j), 10)
			g, ok := entries[ts]
			switch {
			case (want.Selected && want.Keep) != ok:
				diffs = append(diffs, fmt.Sprintf("line %d selected %v kept %v, engine %v", j, want.Selected, want.Keep, ok))
			case !ok:
			case want.Line != nil && g.line != *want.Line, want.Line == nil && g.line != e.Line:
				diffs = append(diffs, fmt.Sprintf("line %d text %q", j, g.line))
			case labelsKey(g.labels) != labelsKey(want.labels()):
				diffs = append(diffs, fmt.Sprintf("line %d labels {%s}, process {%s}", j, labelsKey(g.labels), labelsKey(want.labels())))
			}
		}
		if len(diffs) > 0 {
			if bad++; bad <= 10 {
				t.Errorf("%q: %s", dq.q, strings.Join(diffs[:min(len(diffs), 3)], "; "))
			}
		}
	}
	t.Logf("%d corpus log rows: the engine and the process oracle differ on %d", len(used), bad)
}
