package querycorpus_test

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	translatepkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The Loki differential of metric queries: plan-corpus rows whose plan is a metric query the plan routes natively,
// run by real Loki and by real VictoriaLogs over the same data, through the proxy's real query and query_range
// handlers.
//
//   - Data: buildMetricFixture, the streams and lines of the log differential for each log selector of the query,
//     spread over the request window (plan_loki_vl_metric_diff_fixture_test.go).
//   - Requests: an instant query at metricEnd, and query_range over the hour before it with the step equal to the
//     query's first range, a fifth of it and three times it (the route parity request profiles), bounds on the
//     step's grid.
//   - Loki: the Loki oracle's engine command (test/oracle/loki/engine): Loki's HTTP parameter parser, the engine
//     over an in-memory querier, Loki's response encoder and error status.
//   - VictoriaLogs: the VictoriaLogs oracle's serve command (test/oracle/vl/serve, v1.54.0 and v1.49.0): the data
//     stored as the Loki push API hands it over, answered by VictoriaLogs' own query handlers.
//   - Proxy: a fresh proxy's query or query_range handler (proxy.New, the Loki-compatible profile of the log
//     differential) sends its requests to VictoriaLogs through a recording front server
//     (plan_loki_vl_metric_diff_proxy_test.go), and its answer is compared with Loki's.
//
// Plan and translator: the handlers serve metric queries from the string translator and route them with the
// handlers' own rules, which the plan's route rule (lower.RouteQuery) is held to on every corpus row by the route
// parity test (internal/proxy TestPlanRouteParity). A run counts for the plan when the route rule routes the query
// natively for the request, and every stats text the route lowers is the filter part of a request the handler sent:
// its answer is then the plan's. Every run counts for the translator (the handler as it serves today, reported).
//
// Comparison, per request: the same status (and, for an error, Loki's text); the same result type; the same series
// by label set; per series the same timestamps and, per point, the same value. A value equal only within a relative
// 1e-9 (float summation order) matches, counted apart. Series are matched by their whole label set; a series of one
// side that has no equal on the other is classed by the labels it differs in from the nearest series.
//
// The oracle answers are recorded (testdata/plan-loki-vl-metric-diff.jsonl.gz): Loki's answer per request, and
// VictoriaLogs' answer per request the handler sent, keyed by path and form. CI replays them (the fast path); a
// fixture, a request or a VictoriaLogs request that was not recorded fails as stale until LVP_RUN_ORACLES=1 records
// them again (with LVP_LOKI_DIFF_CHECK=1, the live answers are compared with the committed ones instead: CI's oracle
// step). The counts are the loki_metric_differential section of conformance/registry/query-plan.json
// (LVP_QUERY_PLAN_UPDATE=1 rewrites it): plan_matches_loki may only rise, and every query where the plan differs from
// Loki is listed with its registry case in testdata/loki-metric-differential-known.json.
//
// Not compared (counted): metric rows the route rule does not route natively for any request (their delegation
// reasons), a request kind it does not route for a row, queries Loki rejects at parse (the parse oracles hold
// them), and queries whose answer depends on the wall clock.

const (
	metricAnswersPath = "testdata/plan-loki-vl-metric-diff.jsonl.gz"
	metricKnownPath   = "testdata/loki-metric-differential-known.json"
	// metricDelegatedKnownPath lists the rows the plan does not answer whose handler answer differs from Loki's.
	metricDelegatedKnownPath = "testdata/loki-metric-differential-delegated-known.json"
	// metricFloatTolerance is the relative difference two float values may have and still match: the order of a
	// float sum is not the same in two engines.
	metricFloatTolerance = 1e-9
)

// metricLastDigitsClass is the difference class of a run the plan does not answer whose values equal Loki's only
// within the float tolerance.
const metricLastDigitsClass = "writes another value in the last digits"

// metricKind is one request shape.
type metricKind struct {
	name    string
	instant bool
	step    func(r time.Duration) time.Duration
}

func metricKinds() []metricKind {
	return []metricKind{
		{name: "instant", instant: true},
		{name: "step=range", step: func(r time.Duration) time.Duration { return r }},
		{name: "step<range", step: func(r time.Duration) time.Duration { return max(r/5, time.Second) }},
		{name: "step>range", step: func(r time.Duration) time.Duration { return 3 * r }},
	}
}

// metricRequest is one request of a query.
type metricRequest struct {
	kind    string
	instant bool
	// align runs the request on a proxy that moves the bounds to the step's grid itself (-align-queries-with-step,
	// the deployed default), for bounds off the grid.
	align bool
	form  url.Values
	route lower.RouteRequest
	// rowLimit is the proxy's -manual-range-metric-row-limit for the request (0: the default).
	rowLimit int
	// seriesLimit is the proxy's series limit (-max-stats-query-series) for the request (0: the differential's 500).
	seriesLimit int
	// drilldown sends the request as Grafana Logs Drilldown does (its X-Query-Tags source).
	drilldown bool
	// bufLimit is the proxy's -backend-max-buffered-response-bytes for the request (0: the default); stepMode its
	// -range-metric-step-mode ("": the default).
	bufLimit int
	stepMode string
	// Record both read strategies against exactly the same Loki answer.
	alsoDefaultBuffer bool
	// loweringOff runs the request on a proxy with -query-plan-lowering=false (the string translator serves it).
	loweringOff bool
	// prior is a request the same proxy answers first, whose answer is not compared: this request is a window moved
	// from it (a dashboard's refresh), read with what the first left in the proxy's caches.
	prior url.Values
	// storesOnRequestPath runs the proxy's cache stores on the request's own path, for a request whose VictoriaLogs
	// calls depend on whether an earlier part of it has stored its steps yet.
	storesOnRequestPath bool
	// storesHeld runs the proxy with no store finished before the request ends (the other order), and extentCache
	// with the extent cache on, as deployed, for a request no prior turns it on for. alsoStoreOrders records the calls
	// of those runs (storeOrder) beside the request's own, against the same Loki answer.
	storesHeld, extentCache, alsoStoreOrders bool
}

// storeOrders is how many ways storeOrder runs a request.
const storeOrders = 4

// storeOrder is r run the n-th way: stores finished or held, and, for a range request with no prior, the extent cache
// off or on (off, nothing of the request reads what an earlier part of it stored).
func storeOrder(r metricRequest, n int) metricRequest {
	r.storesHeld = n&1 != 0
	r.extentCache = n&2 != 0 && r.prior == nil && !r.instant
	return r
}

// metricQuery is one corpus row of the differential.
type metricQuery struct {
	q, id string
	plan  *queryplan.Plan
	fix   metricFixture
	reqs  []metricRequest
	// routes are, per profile and request kind, the plan's route (nil when the rule delegates the request).
	routes map[string]map[string]*lower.QueryRoute
	// streamNames, when set, are the tenant's stream label names: the requests are also recorded as a proxy that
	// has listed them answers them (metricFront.streamNames).
	streamNames []string
	// delegated is why the plan does not route the row for any request of the first profile (empty: it does).
	delegated string
	// evaluated are, per profile and request kind, the requests whose template stages the plan declares for the
	// proxy to evaluate (lower.TemplateStagesError): counted as the plan's proxy-evaluated runs, not as not_plan.
	evaluated map[string]map[string]bool
	// httpReceipts keeps, in the row's record, Loki's error answers as its HTTP error writer puts them on the wire
	// (metricLokiAnswer.HTTP).
	httpReceipts bool
	// maxSeries is Loki's max_query_series for the row's requests (0: none the data sets reach), for a row recorded at
	// the proxy's own series limit (500, runMetricHandlerAtClock).
	maxSeries int
}

// metricRequests are a query's requests: instant at metricEnd, and query_range over metricWindow before it, both
// bounds moved down to the step's grid (as Loki's query frontend aligns them, so neither side moves them).
func metricRequests(q string, r time.Duration) []metricRequest {
	var out []metricRequest
	for _, k := range metricKinds() {
		form := url.Values{"query": {q}}
		mr := metricRequest{kind: k.name, instant: k.instant}
		if k.instant {
			form.Set("time", strconv.FormatInt(metricEnd.Unix(), 10))
			mr.route = lower.RouteRequest{Instant: true, End: metricEnd}
		} else {
			// Loki keeps a step in whole milliseconds; the bounds are written to the millisecond, so a step that is
			// not whole seconds keeps them on its grid. Such a step is written as a duration in milliseconds: Loki
			// reads float seconds through float64 nanoseconds and truncates them (1.037 is 1036.999999 ms), the
			// difference semantics/sub-second-step-grid holds, which would move every point of the run.
			step := k.step(r).Truncate(time.Millisecond)
			end := alignDown(metricEnd, step)
			start := alignDown(metricEnd.Add(-metricWindow), step)
			form.Set("start", start.Format(time.RFC3339Nano))
			form.Set("end", end.Format(time.RFC3339Nano))
			if step%time.Second == 0 {
				form.Set("step", strconv.FormatInt(int64(step/time.Second), 10))
			} else {
				form.Set("step", strconv.FormatInt(step.Milliseconds(), 10)+"ms")
			}
			mr.route = lower.RouteRequest{Step: step, Span: end.Sub(start), End: end}
		}
		mr.form = form
		out = append(out, mr)
	}
	return out
}

// alignDown moves t down to a multiple of step since the Unix epoch, in milliseconds, as Loki's query frontend
// aligns a range request's bounds.
func alignDown(t time.Time, step time.Duration) time.Time {
	ms := step.Milliseconds()
	if ms <= 0 {
		return t
	}
	return time.UnixMilli(t.UnixMilli() / ms * ms).UTC()
}

// metricRoot is whether a plan root is a metric query.
func metricRoot(n queryplan.Node) bool {
	switch n.(type) {
	case *queryplan.RangeAgg, *queryplan.VectorAgg, *queryplan.BinOp, *queryplan.LabelReplace, *queryplan.Rank:
		return true
	}
	return false
}

// metricProfile is the lowering profile of the handler for a diff profile: its VictoriaLogs capabilities and its
// upstream label names, and on the Loki-compatible profile the bucket merge of a range function at the root over a
// parser's unwrapped label (lower.Profile RootMerge) with the differential proxy's stats slots (the built-in
// -stats-query-range-concurrency, 6) and series limit (MaxStatsQuerySeries, 500).
func metricProfile(prof diffProfile) lower.Profile {
	return lower.Profile{Caps: prof.caps(), Label: translatepkg.WithStreamLabels(prof.toVL(), nil),
		StoredSpellings: prof.style == proxy.LabelStyleUnderscores,
		RootMerge:       prof.style == proxy.LabelStyleUnderscores && prof.mode == proxy.MetadataFieldModeTranslated,
		StatsSlots:      6, SeriesLimit: 500}
}

// metricScope is the differential's rows and why the other metric rows are left out.
type metricScope struct {
	queries []metricQuery
	// excluded are the metric rows not compared with Loki, by reason.
	excluded map[string]int
	// routed counts the rows the plan routes for at least one request of the first profile; delegated the others
	// (compared through the handler alone), by the plan's delegation reason.
	routed    int
	delegated map[string]int
	// proxyEvaluated counts the rows whose template stages the plan declares for the proxy to evaluate
	// (lower.TemplateStagesError): a plan route, not a delegation.
	proxyEvaluated int
}

// metricDiffQueries are the plan-corpus metric rows: each is compared with Loki through the handler, the plan's
// route counted apart for the rows the plan routes natively for at least one request under the first profile.
func metricDiffQueries(t *testing.T) metricScope {
	t.Helper()
	sc := metricScope{excluded: map[string]int{}, delegated: map[string]int{}}
	limit, _ := strconv.Atoi(os.Getenv("LVP_METRIC_DIFF_LIMIT"))
	for _, q := range planCorpus(t) {
		expr, msg := logql.ValidateLogQLExpr(q)
		if msg != "" || expr == nil {
			continue
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil || !metricRoot(p.Root) {
			continue
		}
		queryplan.Resolve(p)
		if metricNowDependent(p.Root) {
			sc.excluded["the answer depends on the wall clock"]++
			continue
		}
		mq := metricQuery{q: q, id: queryID("logql", q), plan: p, routes: map[string]map[string]*lower.QueryRoute{},
			evaluated: map[string]map[string]bool{}}
		mq.reqs = metricRequests(q, firstRangeOf(p.Root))
		native := false
		reason := ""
		for _, prof := range diffProfiles() {
			mq.routes[prof.name] = map[string]*lower.QueryRoute{}
			mq.evaluated[prof.name] = map[string]bool{}
			if err := metricPlanGate(q, p, metricProfile(prof)); err != nil {
				if reason == "" {
					reason = delegationReason(err)
				}
				if errors.As(err, new(*lower.TemplateStagesError)) {
					for _, mr := range mq.reqs {
						mq.evaluated[prof.name][mr.kind] = true
					}
				}
				continue
			}
			for _, mr := range mq.reqs {
				r, err := lower.RouteQuery(p, metricProfile(prof), mr.route)
				if err != nil {
					if reason == "" {
						reason = delegationReason(err)
					}
					if errors.As(err, new(*lower.TemplateStagesError)) {
						mq.evaluated[prof.name][mr.kind] = true
					}
					continue
				}
				mq.routes[prof.name][mr.kind] = &r
				if prof.name == diffProfiles()[0].name {
					native = true
				}
			}
		}
		mq.fix = buildMetricFixture(p)
		if mq.fix.Selected == 0 {
			sc.excluded["the query selects no line, so its fixture compares nothing"]++
			continue
		}
		switch {
		case native:
			sc.routed++
		case reason == lower.TemplateStagesConstruct:
			mq.delegated = reason
			sc.proxyEvaluated++
		default:
			mq.delegated = reason
			sc.delegated[reason]++
		}
		sc.queries = append(sc.queries, mq)
		if limit > 0 && len(sc.queries) == limit {
			break
		}
	}
	return sc
}

// metricPlanGate is the plan's delegation of a query the handlers read by its text another way, as the route parity
// prediction has it (internal/proxy predictMetricRoute): a range aggregation at the root spelled otherwise than
// "<op>(", a text the handlers' request rewrite changes (a comment, a keyword in upper case), or a plan the lowering
// does not write.
func metricPlanGate(q string, p *queryplan.Plan, prof lower.Profile) error {
	_, err := lower.PlanQuery(q, p, prof)
	if errors.As(err, new(*lower.TemplateStagesError)) {
		// The handlers evaluate the template stages whatever the spelling (templateRootRefusal reads the tree).
		return err
	}
	if ra, ok := p.Root.(*queryplan.RangeAgg); ok && !strings.HasPrefix(strings.TrimSpace(q), string(ra.Op)+"(") {
		return &lower.NotLoweredError{Construct: "RangeAgg route spelling"}
	}
	if logql.LowercaseKeywords(logql.StripParserFlags(logql.StripComments(q))) != q {
		return &lower.NotLoweredError{Construct: lower.Construct(p.Root) + " route rewrite"}
	}
	return err
}

// delegationReason names why the route rule delegates a request: the construct of its NotLoweredError.
func delegationReason(err error) string {
	var nl *lower.NotLoweredError
	if errors.As(err, &nl) {
		return nl.Construct
	}
	return err.Error()
}

// metricNowDependent is whether a plan's answer depends on the time it is evaluated at beyond the request (its
// resolved semantics say so).
func metricNowDependent(n queryplan.Node) bool {
	dep := false
	var walk func(queryplan.Node)
	walk = func(n queryplan.Node) {
		switch v := n.(type) {
		case *queryplan.RangeAgg:
			if v.Sem != nil && v.Sem.NowDep {
				dep = true
			}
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
	walk(n)
	return dep
}

// firstRangeOf is the range of the plan's first range aggregation, 5m when it has none (the route parity rule).
func firstRangeOf(n queryplan.Node) time.Duration {
	switch v := n.(type) {
	case *queryplan.RangeAgg:
		return v.Range
	case *queryplan.VectorAgg:
		return firstRangeOf(v.In)
	case *queryplan.Rank:
		return firstRangeOf(v.In)
	case *queryplan.LabelReplace:
		return firstRangeOf(v.In)
	case *queryplan.BinOp:
		if d := firstRangeOf(v.L); d != 5*time.Minute {
			return d
		}
		return firstRangeOf(v.R)
	}
	return 5 * time.Minute
}

// planSent is whether every stats text the route lowers is the filter part of a request the handler sent: the
// handler's answer is then the plan's.
func planSent(prof diffProfile, r *lower.QueryRoute, sent []string) bool {
	queries := sentStatsQueries(sent)
	for _, op := range r.Operands() {
		// Route describes the lowering before its outbound safety pass.
		// Guard only the prediction. The observed wire filter must match it.
		raw := logsql.GuardReservedFieldCase(op.Text)
		want := filterPart(prof.sentForm(raw))
		found := false
		for _, q := range queries {
			if metricFilterSent(prof, raw, want, q, op.LevelProbe && op.Window == lower.WindowPhase) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// The window builder can reprint an outer group or select the compact
// encoding when it appends the window pipes. Reproduce that choice with
// the plan's filter and the observed suffix, never the observed filter.
func metricFilterSent(prof diffProfile, raw, want, sent string, phaseProbe bool) bool {
	got := filterPart(sent)
	if got == want {
		return true
	}
	if !strings.Contains(want, "~") {
		return false
	}
	if want == "("+got+")" {
		if q, err := logsql.Parse(want); err == nil && q.String() == got {
			return true
		}
	}
	if at := translator.FirstTopLevelPipe(sent); at >= 0 {
		suffix := sent[at:]
		// The phase filter follows the complete detected-level chain.
		// The sender narrows that chain only after choosing its encoding.
		if phaseProbe {
			if _, phase, ok := strings.Cut(suffix, " | math ((_time - "); ok && strings.Contains(phase, " as __lvp_window_phase | filter ") {
				chain := translatepkg.BuildDetectedLevelChain(translatepkg.DetectedLevelFieldNames, translatepkg.DetectedLevelChainGrouping, nil)
				suffix = chain + " | math ((_time - " + phase
			}
		}
		return filterPart(prof.sentForm(filterPart(raw)+" "+suffix)) == got
	}
	return false
}

// filterPart is a LogsQL text before its first pipe. Keep whitespace inside quoted values.
func filterPart(q string) string {
	if i := translator.FirstTopLevelPipe(q); i >= 0 {
		q = q[:i]
	}
	return strings.TrimSpace(q)
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestMetricFilterRequiresGuardedOperand(t *testing.T) {
	const raw = `app:="a  b" ~"(?s)^.+ GET .+ 200$"`
	const suffix = " | stats count()"
	for _, prof := range diffProfiles() {
		want := prof.sentForm(raw)
		if raw == want || !metricFilterSent(prof, raw, want, want+suffix, false) {
			t.Fatalf("%s did not exercise a guarded filter", prof.name)
		}
		for _, other := range []string{raw, strings.ReplaceAll(want, "a  b", "a b"), strings.ReplaceAll(want, "GET", "PUT")} {
			if metricFilterSent(prof, raw, want, other+suffix, false) {
				t.Errorf("%s credited another filter %q", prof.name, other)
			}
		}
	}
}

// A copy into the reserved-field scratch name before building the error
// counters used to silently drop the bad sample from the instant sum.
//
// conformance: semantics/reserved-field-name-case-outbound
func TestReservedUnwrapConversionMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const query = `sum(sum_over_time({service_name="api-gateway"} | logfmt | unwrap _TIME [5m]))`
	rec := readMetricAnswers(t)[query]
	for _, mq := range metricDiffQueries(t).queries {
		if mq.q != query {
			continue
		}
		if rec == nil || rec.Inputs != mq.inputsHash() || len(mq.reqs) != len(metricKinds()) {
			t.Fatal("reserved unwrap requires a current fixture and all grids")
		}
		for _, mr := range mq.reqs {
			loki := rec.Loki[mr.kind]
			if loki.Status != http.StatusBadRequest || !strings.Contains(loki.Error, "SampleExtractionErr") || !strings.Contains(loki.Error, `_TIME="abc"`) {
				t.Fatalf("%s missing the Loki conversion error: %+v", mr.kind, loki)
			}
			for _, prof := range diffProfiles() {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) != 0 {
					t.Fatalf("%s %s missing responses: %v", prof.name, mr.kind, missing)
				}
				if run.status != loki.Status || run.body != loki.Error {
					t.Errorf("%s %s returned %d %q, Loki returned %d %q", prof.name, mr.kind, run.status, run.body, loki.Status, loki.Error)
				}
				if mr.kind == "instant" && !strings.Contains(strings.Join(sentStatsQueries(run.sent), "\n"), "__lvp_bad") {
					t.Errorf("%s instant sum omitted its conversion counter", prof.name)
				}
			}
		}
		return
	}
	t.Fatal("reserved unwrap query missing from the metric differential")
}

// ---- recorded answers ----

// metricLokiAnswer is Loki's answer to one request.
type metricLokiAnswer struct {
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body,omitempty"`
	Error  string          `json:"error,omitempty"`
	// HTTP is an error answer as Loki writes it over HTTP (status, Content-Type and every byte of the body), kept
	// for the rows that ask for it (metricQuery.httpReceipts).
	HTTP *oraclerun.EngineHTTPAnswer `json:"http,omitempty"`
	// Choices, FirstStep, Operand and Draws make the comparison independent of Loki's random choices
	// (loki_random_choice_test.go): the other answers Loki gives the same request over the same data, a pipeline
	// error's first failing step and the series Loki names there, Loki's answer to the operand of a ranking at the
	// root, and the number of identical requests the choices come from.
	Choices []metricLokiChoice `json:"choices,omitempty"`
	// FloatValues are, per series (labelsKey) and timestamp, the other values Loki's identical requests gave where they
	// differ from this answer only in the last digits (another order of a float sum).
	FloatValues map[string]map[string][]string `json:"float_values,omitempty"`
	FirstStep   *metricFirstStep               `json:"first_step,omitempty"`
	Operand     json.RawMessage                `json:"operand,omitempty"`
	Draws       int                            `json:"draws,omitempty"`
}

type metricRecord struct {
	Q string `json:"q"`
	// Inputs is the hash of the fixture and the request forms the answers were recorded for.
	Inputs string                      `json:"inputs"`
	Loki   map[string]metricLokiAnswer `json:"loki"`
	// VL are VictoriaLogs' answers per version, by the hash of the request key (shortHash of metricRequestKey).
	VL map[string]map[string]metricVLAnswer `json:"-"`
	// VLText are the request keys of VL by version and hash, for a record made in this run (never stored).
	VLText map[string]map[string]string `json:"-"`
}

// metricStoredRecord is a record as the file holds it: each distinct VictoriaLogs body once (the versions mostly
// answer alike), each answer its status and the index of its body.
type metricStoredRecord struct {
	Q      string                                   `json:"q"`
	Inputs string                                   `json:"inputs"`
	Loki   map[string]metricLokiAnswer              `json:"loki"`
	Bodies []string                                 `json:"bodies"`
	VL     map[string]map[string]metricStoredAnswer `json:"vl"`
}

type metricStoredAnswer struct {
	Status int `json:"s"`
	Body   int `json:"b"`
}

func (r *metricRecord) stored() metricStoredRecord {
	out := metricStoredRecord{Q: r.Q, Inputs: r.Inputs, Loki: r.Loki, Bodies: []string{}, VL: map[string]map[string]metricStoredAnswer{}}
	index := map[string]int{}
	for _, version := range sortedKeysOf(r.VL) {
		out.VL[version] = map[string]metricStoredAnswer{}
		answers := r.VL[version]
		for _, key := range sortedKeysOf(answers) {
			a := answers[key]
			i, ok := index[a.Body]
			if !ok {
				i = len(out.Bodies)
				index[a.Body] = i
				out.Bodies = append(out.Bodies, a.Body)
			}
			out.VL[version][key] = metricStoredAnswer{Status: a.Status, Body: i}
		}
	}
	return out
}

func (s metricStoredRecord) record() (*metricRecord, error) {
	r := &metricRecord{Q: s.Q, Inputs: s.Inputs, Loki: s.Loki, VL: map[string]map[string]metricVLAnswer{}}
	for version, answers := range s.VL {
		r.VL[version] = map[string]metricVLAnswer{}
		for key, a := range answers {
			if a.Body < 0 || a.Body >= len(s.Bodies) {
				return nil, fmt.Errorf("%s: body %d of %d", s.Q, a.Body, len(s.Bodies))
			}
			r.VL[version][key] = metricVLAnswer{Status: a.Status, Body: s.Bodies[a.Body]}
		}
	}
	return r, nil
}

func sortedKeysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// inputsHash is the identity of a query's data and requests.
func (mq metricQuery) inputsHash() string {
	var b strings.Builder
	b.WriteString(mq.fix.hash())
	for _, r := range mq.reqs {
		b.WriteString("\x00" + r.kind + "\x00" + r.form.Encode())
		if r.prior != nil {
			b.WriteString("\x00prior\x00" + r.prior.Encode())
		}
	}
	if len(mq.streamNames) > 0 {
		b.WriteString("\x00streams\x00" + strings.Join(mq.streamNames, ","))
	}
	if mq.maxSeries > 0 {
		b.WriteString("\x00max_series\x00" + strconv.Itoa(mq.maxSeries))
	}
	return shortHash(b.String())
}

func readMetricAnswers(t *testing.T) map[string]*metricRecord {
	t.Helper()
	return readMetricAnswersFrom(t, metricAnswersPath)
}

// readMetricAnswersFrom reads the recorded answers of path.
func readMetricAnswersFrom(t *testing.T, path string) map[string]*metricRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("%s: %v: LVP_RUN_ORACLES=1 records it", path, err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*metricRecord{}
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 1<<28)
	for sc.Scan() {
		var stored metricStoredRecord
		if err := json.Unmarshal(sc.Bytes(), &stored); err != nil {
			t.Fatal(err)
		}
		r, err := stored.record()
		if err != nil {
			t.Fatal(err)
		}
		out[r.Q] = r
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func writeMetricAnswers(t *testing.T, path string, recs []*metricRecord) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	zw, err := gzip.NewWriterLevel(f, gzip.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	// The header carries no time, so the same answers write the same bytes (encoding/json sorts map keys).
	zw.ModTime = time.Time{}
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	for _, r := range recs {
		if err := enc.Encode(r.stored()); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// metricTenant is the tenant a query's data set is stored under. VictoriaLogs writes the tenant into every row's
// _stream_id, so the recorded answers that return rows hold it: it is taken from the query, never from the query's
// place in the differential, which moves whenever a metric row is added to the corpus ahead of it and would make the
// live oracles answer otherwise than the recording (diffTenant does the same for the log differential). It is never
// 0, the default tenant.
func metricTenant(query string) uint32 {
	return diffTenant(query, "metric")
}

// recordMissingMetricAnswers records only the queries path holds no answers for (or answers for other inputs) and
// keeps every other record as it is: Loki breaks the ties of a ranking by the order of a Go map, so recording a
// query again can move the series it keeps, and a recording that grows by new rows must not move the old ones.
// The records are written in the order of queries.
func recordMissingMetricAnswers(t *testing.T, path string, queries []metricQuery) {
	t.Helper()
	committed := map[string]*metricRecord{}
	if _, err := os.Stat(path); err == nil {
		committed = readMetricAnswersFrom(t, path)
	}
	// LVP_METRIC_DIFF_RERECORD names a file of queries (one per line) to record again though a record is kept: the
	// rows whose handler sends a varying set of requests (a replay found a request no record holds).
	again := map[string]bool{}
	if f := os.Getenv("LVP_METRIC_DIFF_RERECORD"); f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range strings.Split(string(b), "\n") {
			if l = strings.TrimSpace(l); l != "" {
				again[l] = true
			}
		}
	}
	// A record keeps only the VictoriaLogs versions diffProfiles names; one that lacks a version is recorded again, so
	// a VictoriaLogs bump records every row (TestMetricAnswersHoldTheDiffVersions fails on any other version).
	dropped := 0
	for _, c := range committed {
		stale, _ := metricRecordVersions(c)
		for _, v := range stale {
			delete(c.VL, v)
			dropped++
		}
	}
	var missing []metricQuery
	for _, mq := range queries {
		c := committed[mq.q]
		var lacks []string
		if c != nil {
			_, lacks = metricRecordVersions(c)
		}
		if c == nil || c.Inputs != mq.inputsHash() || again[strings.TrimSpace(mq.q)] || len(lacks) > 0 {
			missing = append(missing, mq)
		}
	}
	if dropped > 0 {
		t.Logf("dropped %d VictoriaLogs version answers diffProfiles no longer names", dropped)
	}
	seen := map[uint32]string{}
	for _, mq := range queries {
		tenant := metricTenant(mq.q)
		if other, dup := seen[tenant]; dup {
			t.Fatalf("the queries %q and %q take the same tenant %d: change metricTenant", mq.q, other, tenant)
		}
		seen[tenant] = mq.q
	}
	t.Logf("recording %d of %d queries, keeping the other records", len(missing), len(queries))
	fresh := map[string]*metricRecord{}
	if len(missing) > 0 {
		aside := filepath.Join(t.TempDir(), "missing.jsonl.gz")
		recordMetricAnswersTo(t, aside, aside, missing, choiceScope(path))
		fresh = readMetricAnswersFrom(t, aside)
		for q, r := range fresh {
			// A row recorded again keeps its committed Loki answers where the new ones differ only by a random choice.
			keepLokiChoices(t, r, committed[q])
		}
	}
	recs := make([]*metricRecord, 0, len(queries))
	for _, mq := range queries {
		if r := fresh[mq.q]; r != nil {
			recs = append(recs, r)
		} else if c := committed[mq.q]; c != nil && c.Inputs == mq.inputsHash() {
			recs = append(recs, c)
		}
	}
	writeMetricAnswers(t, path, recs)
}

// recordAllMetricAnswers records every query again (LVP_RUN_ORACLES=1, or LVP_METRIC_DIFF_RECORD=full): both oracles
// answer afresh, and where Loki's new answer differs from the committed one only by a random choice the committed
// record proves, the committed answer stays and the choices of both recordings are kept (keepLokiChoices). A new
// recording so moves no answer, count or known list by Loki's random choices.
func recordAllMetricAnswers(t *testing.T, path string, queries []metricQuery) {
	t.Helper()
	committed := map[string]*metricRecord{}
	if _, err := os.Stat(path); err == nil {
		committed = readMetricAnswersFrom(t, path)
	}
	aside := filepath.Join(t.TempDir(), "all.jsonl.gz")
	recordMetricAnswersTo(t, path, aside, queries, choiceScope(path))
	writeKeptMetricAnswers(t, path, queries, readMetricAnswersFrom(t, aside), committed)
}

// recordMetricLokiAnswersAgain records Loki's answers again and keeps every committed VictoriaLogs answer
// (LVP_METRIC_DIFF_RECORD=loki): a change of the Loki side alone (its recorded choices) moves no VictoriaLogs byte.
// Every query must have a committed record of its inputs.
func recordMetricLokiAnswersAgain(t *testing.T, path string, queries []metricQuery) {
	t.Helper()
	committed := readMetricAnswersFrom(t, path)
	recs := recordLokiAnswers(t, queries, choiceScope(path))
	fresh := map[string]*metricRecord{}
	for _, r := range recs {
		c := committed[r.Q]
		if c == nil || c.Inputs != r.Inputs {
			t.Fatalf("%s: no committed record of its inputs; record every answer (LVP_METRIC_DIFF_RECORD=full)", r.Q)
		}
		r.VL = c.VL
		fresh[r.Q] = r
	}
	writeKeptMetricAnswers(t, path, queries, fresh, committed)
}

// writeKeptMetricAnswers writes fresh records in the order of queries, keeping committed Loki answers where the new
// ones differ only by a proven random choice.
func writeKeptMetricAnswers(t *testing.T, path string, queries []metricQuery, fresh, committed map[string]*metricRecord) {
	t.Helper()
	recs := make([]*metricRecord, 0, len(queries))
	changed := 0
	for _, mq := range queries {
		r := fresh[mq.q]
		if r == nil {
			t.Fatalf("%s: not recorded", mq.q)
		}
		changed += keepLokiChoices(t, r, committed[mq.q])
		recs = append(recs, r)
	}
	writeMetricAnswers(t, path, recs)
	t.Logf("recorded %s: %d queries, %d Loki answers changed otherwise than by a random choice", path, len(recs), changed)
}

// recordMetricAnswers runs the oracles into path: Loki's engine over every query's requests, with Loki's random choices
// and first failing steps (recordLokiChoices), and every request the handler sends, under every profile, through
// VictoriaLogs' query server of each version. A new recording keeps the committed Loki answers where the new ones
// differ only by a random choice (recordAllMetricAnswers); LVP_METRIC_DIFF_RECORD=loki records Loki's side alone and
// keeps every VictoriaLogs byte (recordMetricLokiAnswersAgain); LVP_LOKI_DIFF_CHECK=1 compares with path instead.
func recordMetricAnswers(t *testing.T, path string, queries []metricQuery) {
	t.Helper()
	switch {
	case os.Getenv("LVP_LOKI_DIFF_CHECK") == "1":
		recordMetricAnswersTo(t, path, path, queries, choiceScope(path))
	case os.Getenv("LVP_METRIC_DIFF_RECORD") == "loki":
		recordMetricLokiAnswersAgain(t, path, queries)
	default:
		recordAllMetricAnswers(t, path, queries)
	}
}

// lokiChoiceScope is which of Loki's random choices a recording keeps (recordLokiChoices).
type lokiChoiceScope int

const (
	// noLokiChoices records Loki's one answer per request.
	noLokiChoices lokiChoiceScope = iota
	// lokiErrorChoices records, for a pipeline error only, the series Loki names over identical requests, its first
	// failing step and every complete wire answer: what compareMetric needs to hold a pipeline error.
	lokiErrorChoices
	// allLokiChoices records every request's random choices too: float orders, ties and a ranking's operand.
	allLokiChoices
)

// choiceScope is the scope of path's recording: every choice, but for the ranked parser window, whose rankings at
// 50 ms steps have operands of about 50 MB a request (beyond what a record line can hold) and whose committed record
// keeps no other choice: a pipeline error's there.
func choiceScope(path string) lokiChoiceScope {
	if path == rankedParserAnswersPath {
		return lokiErrorChoices
	}
	return allLokiChoices
}

// recordMetricAnswersTo records into out (LVP_LOKI_DIFF_CHECK=1: compares with path instead); choices records Loki's
// random choices in its scope (recordLokiChoices) and every Loki error as written on the wire.
func recordMetricAnswersTo(t *testing.T, path, out string, queries []metricQuery, choices lokiChoiceScope) {
	t.Helper()
	recs := recordLokiAnswers(t, queries, choices)
	recordVLAnswers(t, path, queries, recs)
	if os.Getenv("LVP_LOKI_DIFF_CHECK") == "1" {
		checkLiveMetricAnswers(t, path, queries, recs)
		return
	}
	writeMetricAnswers(t, out, recs)
	t.Logf("recorded %s: %d queries", out, len(recs))
}

// recordLokiAnswers runs Loki's engine over every query's requests (and, with choices, recordLokiChoices).
func recordLokiAnswers(t *testing.T, queries []metricQuery, choices lokiChoiceScope) []*metricRecord {
	t.Helper()
	root := filepath.Join("..", "..")
	recs := make([]*metricRecord, len(queries))
	sets := make([]oraclerun.EngineDataSet, len(queries))
	for i, mq := range queries {
		recs[i] = &metricRecord{Q: mq.q, Inputs: mq.inputsHash(), Loki: map[string]metricLokiAnswer{}, VL: map[string]map[string]metricVLAnswer{}}
		sets[i].Streams = mq.fix.lokiStreams()
		sets[i].MaxSeries = mq.maxSeries
		sets[i].IngestNames = mq.fix.IngestNames
		for _, r := range mq.reqs {
			sets[i].Requests = append(sets[i].Requests, oraclerun.EngineRequest{ID: strconv.Itoa(i) + "/" + r.kind, Instant: r.instant, Form: r.form.Encode()})
		}
	}
	loki, err := oraclerun.LokiEngine(filepath.Join(root, "test", "oracle", "loki"), sets)
	if err != nil {
		t.Fatal(err)
	}
	for i, mq := range queries {
		for _, r := range mq.reqs {
			a := loki[strconv.Itoa(i)+"/"+r.kind]
			ans := metricLokiAnswer{Status: a.Status, Body: a.Body, Error: a.Error}
			if mq.httpReceipts || choices != noLokiChoices {
				ans.HTTP = a.HTTP
			}
			recs[i].Loki[r.kind] = ans
		}
	}
	recordLogAnswers(t, queries, recs)
	if choices != noLokiChoices {
		recordLokiChoices(t, queries, recs, choices == lokiErrorChoices)
	}
	return recs
}

// recordVLAnswers runs every request the handler sends, under every profile, through VictoriaLogs' query server of each
// version, into recs.
func recordVLAnswers(t *testing.T, path string, queries []metricQuery, recs []*metricRecord) {
	t.Helper()
	root := filepath.Join("..", "..")
	byVersion := map[string][]diffProfile{}
	var versions []string
	for _, prof := range diffProfiles() {
		if _, ok := byVersion[prof.version]; !ok {
			versions = append(versions, prof.version)
		}
		byVersion[prof.version] = append(byVersion[prof.version], prof)
	}
	settle := os.Getenv("LVP_METRIC_DIFF_SETTLE") == "1"
	tenants := make([]uint32, len(queries))
	owner := map[uint32]string{}
	for i, mq := range queries {
		tenants[i] = metricTenant(mq.q)
		if other, dup := owner[tenants[i]]; dup {
			t.Fatalf("the queries %q and %q take the same tenant %d: change metricTenant", mq.q, other, tenants[i])
		}
		owner[tenants[i]] = mq.q
	}
	for _, version := range versions {
		profs := byVersion[version]
		data := make([]oraclerun.ServeDataSet, len(queries))
		for i, mq := range queries {
			data[i] = oraclerun.ServeDataSet{Tenant: tenants[i], Rows: mq.fix.vlRows(profs[0].toVL())}
		}
		srv, err := oraclerun.StartVLServe(filepath.Join(root, "test", "oracle", "vl"), profs[0].modfile, data)
		if err != nil {
			t.Fatal(err)
		}
		for i, mq := range queries {
			front := &metricFront{version: version, upstream: srv.URL, tenant: tenants[i], recorded: map[string]metricVLAnswer{}, texts: map[string]string{}}
			for _, prof := range profs {
				for _, r := range mq.reqs {
					// Twice: a probe a sibling's answer cancels in one run may be sent in another.
					runMetricHandler(t, prof, r, front)
					runMetricHandler(t, prof, r, front)
					if rootSumEarlierJSON(mq.id) {
						// Both modes have the same Loki request, but issue different VL reads.
						off := r
						off.loweringOff = true
						runMetricHandler(t, prof, off, front)
						runMetricHandler(t, prof, off, front)
					}
					if path == alikeKeysAnswersPath {
						runAlikeKeysLegacy(t, prof, r, front, nil)
					}
					if r.alsoDefaultBuffer {
						defaults := r
						defaults.bufLimit = 0
						runMetricHandler(t, prof, defaults, front)
						runMetricHandler(t, prof, defaults, front)
					}
					if r.alsoStoreOrders {
						for n := 1; n < storeOrders; n++ {
							runMetricHandler(t, prof, storeOrder(r, n), front)
							runMetricHandler(t, prof, storeOrder(r, n), front)
						}
					}
					if settle {
						settleMetricRuns(t, prof, r, front)
						// The caller guard can win every ordinary settle run. Record the
						// delayed order too, including the row reads following stats (#2163).
						if mq.q == slowProbeLogfmtQuery {
							front.beforeReply = delayLogfmtProbe
							settleMetricRuns(t, prof, r, front)
							front.beforeReply = nil
						}
					}
					if len(mq.streamNames) > 0 {
						front.streamNames = mq.streamNames
						runMetricHandler(t, prof, r, front)
						runMetricHandler(t, prof, r, front)
						front.streamNames = nil
					}
				}
			}
			recs[i].VL[version] = front.recorded
			if recs[i].VLText == nil {
				recs[i].VLText = map[string]map[string]string{}
			}
			recs[i].VLText[version] = front.texts
			// LVP_RECORD_PACE (a duration) waits after each query: every run is a fresh proxy with its own
			// connections, and a recording of many queries can use up the host's ephemeral ports while the closed
			// ones wait out TIME_WAIT (a run that cannot dial records no answer).
			if pace, err := time.ParseDuration(os.Getenv("LVP_RECORD_PACE")); err == nil && pace > 0 {
				time.Sleep(pace)
			}
		}
		srv.Stop()
	}
}

// checkLiveMetricAnswers compares a live recording with the committed one (CI's oracle step): every record must be equal
// up to Loki's random choices the committed record holds (lokiChoiceDifference), or, for a row the plan does not route,
// answer with the same statuses (delegatedStatusOnlyDifference).
func checkLiveMetricAnswers(t *testing.T, path string, queries []metricQuery, recs []*metricRecord) {
	t.Helper()
	committed := readMetricAnswersFrom(t, path)
	delegated := map[string]bool{}
	for _, mq := range queries {
		delegated[mq.q] = mq.delegated != ""
	}
	changed := 0
	for _, r := range recs {
		got, _ := json.Marshal(r.stored())
		var want []byte
		c := committed[r.Q]
		if c != nil {
			want, _ = json.Marshal(c.stored())
		}
		if string(got) == string(want) || lokiChoiceDifference(t, r, c) ||
			(delegated[r.Q] && delegatedStatusOnlyDifference(r, c) && lokiChoicesHold(t, r, c)) {
			continue
		}
		if changed++; changed <= 5 {
			t.Errorf("the oracles answer %s otherwise than %s records (delegated %v):\n%s", r.Q, path, delegated[r.Q], strings.Join(liveDifference(r, c), "\n"))
			dumpLiveDifference(t, r, c)
		}
	}
	if changed > 0 || len(committed) != len(recs) {
		t.Fatalf("%d of %d queries answered otherwise (%d recorded): record them again with LVP_RUN_ORACLES=1", changed, len(recs), len(committed))
	}
	t.Logf("the oracles answer the %d queries as %s records", len(recs), path)
}

// delegatedStatusOnlyDifference reports a live record of a row the plan does not route that differs from the
// committed one in more than the plan-routed rows may: a handler that races its probes and reads raw rows in
// parallel chunks sends a varying set of VictoriaLogs requests, Loki names a random series in a pipeline error and
// sums floats in a random order, and VictoriaLogs returns any rows of a limited read. The inputs must be equal, and
// every request both records hold, and every request of the query, must answer with the same status; the bodies of
// these rows are held by the replay against the committed recording, which the live oracles do not re-derive exactly.
func delegatedStatusOnlyDifference(live, committed *metricRecord) bool {
	if live == nil || committed == nil || live.Inputs != committed.Inputs || len(live.Loki) != len(committed.Loki) {
		return false
	}
	for kind, l := range live.Loki {
		if c, ok := committed.Loki[kind]; !ok || c.Status != l.Status {
			return false
		}
	}
	for version, answers := range live.VL {
		for key, a := range answers {
			if c, ok := committed.VL[version][key]; ok && c.Status != a.Status {
				return false
			}
		}
	}
	return true
}

// settleMetricRuns runs a request again at the speed of a replay (a recorded request is answered from the record,
// only a new one reaches VictoriaLogs) until twelve runs in a row send no request the front has not recorded (at
// most 400 runs): a handler that races its probes ends in one of several requests by which answer comes first, and the
// slow runs of a recording see one outcome, the replay another. LVP_METRIC_DIFF_SETTLE=1 turns it on.
func settleMetricRuns(t *testing.T, prof diffProfile, r metricRequest, front *metricFront) {
	t.Helper()
	front.fast = true
	defer func() { front.fast = false }()
	still := 0
	for run := 0; run < 400 && still < 12; run++ {
		front.mu.Lock()
		before := len(front.recorded)
		front.mu.Unlock()
		runMetricHandler(t, prof, r, front)
		front.mu.Lock()
		if len(front.recorded) == before {
			still++
		} else {
			still = 0
		}
		front.mu.Unlock()
	}
}

// reorderedTie reports two vectors that hold the same samples, with the same values at every position: they differ only
// in which of the series sharing a value comes first.
func reorderedTie(a, b json.RawMessage) bool {
	read := func(body json.RawMessage) (samples, values []string, ok bool) {
		var answer struct {
			Data struct {
				ResultType string `json:"resultType"`
				Result     []struct {
					Metric map[string]string `json:"metric"`
					Value  [2]any            `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if json.Unmarshal(body, &answer) != nil || answer.Data.ResultType != "vector" {
			return nil, nil, false
		}
		for _, s := range answer.Data.Result {
			sample, err := json.Marshal(s)
			if err != nil {
				return nil, nil, false
			}
			samples = append(samples, string(sample))
			values = append(values, fmt.Sprint(s.Value[1]))
		}
		sort.Strings(samples)
		return samples, values, true
	}
	as, av, okA := read(a)
	bs, bv, okB := read(b)
	return okA && okB && slices.Equal(as, bs) && slices.Equal(av, bv)
}

// ---- comparison ----

// metricSeries is one series of an answer: its labels and its points (timestamp text to value text).
type metricSeries struct {
	labels map[string]string
	points map[string]string
}

// metricResult is a decoded answer.
type metricResult struct {
	resultType string
	series     map[string]metricSeries
}

func labelsKey(m map[string]string) string {
	var b strings.Builder
	for _, k := range sortedKeys(m) {
		b.WriteString(k + "=" + strconv.Quote(m[k]) + ",")
	}
	return b.String()
}

// decodeMetricBody reads a Loki-shaped query answer.
// addMetricPoint adds the value v at ts to points. Loki writes a point of one time more than once where groups share
// a label set (semantics/logfmt-keep-empty-empty-label-output-merge), in an order of its own each request
// (quality/same-time-points-order-at-random): the values of one time are kept together, in value order, so a
// repeated point is compared whatever its order and differs from a single one.
func addMetricPoint(points map[string]string, ts, v string) {
	have, ok := points[ts]
	if !ok {
		points[ts] = v
		return
	}
	values := append(strings.Split(have, " | "), v)
	slices.Sort(values)
	points[ts] = strings.Join(values, " | ")
}

func decodeMetricBody(body []byte) (metricResult, error) {
	var resp struct {
		Data struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return metricResult{}, err
	}
	out := metricResult{resultType: resp.Data.ResultType, series: map[string]metricSeries{}}
	point := func(p []json.RawMessage) (string, string, error) {
		if len(p) != 2 {
			return "", "", fmt.Errorf("point of %d elements", len(p))
		}
		var ts json.Number
		if err := json.Unmarshal(p[0], &ts); err != nil {
			return "", "", err
		}
		var v string
		if err := json.Unmarshal(p[1], &v); err != nil {
			return "", "", err
		}
		f, err := ts.Float64()
		if err != nil {
			return "", "", err
		}
		return strconv.FormatFloat(f, 'f', 3, 64), v, nil
	}
	switch out.resultType {
	case "matrix", "vector":
		var series []struct {
			Metric map[string]string   `json:"metric"`
			Values [][]json.RawMessage `json:"values"`
			Value  []json.RawMessage   `json:"value"`
		}
		if err := json.Unmarshal(resp.Data.Result, &series); err != nil {
			return metricResult{}, err
		}
		for _, s := range series {
			ms := metricSeries{labels: s.Metric, points: map[string]string{}}
			if ms.labels == nil {
				ms.labels = map[string]string{}
			}
			values := s.Values
			if out.resultType == "vector" {
				values = [][]json.RawMessage{s.Value}
			}
			for _, p := range values {
				ts, v, err := point(p)
				if err != nil {
					return metricResult{}, err
				}
				addMetricPoint(ms.points, ts, v)
			}
			key := labelsKey(ms.labels)
			if prev, dup := out.series[key]; dup {
				// A series written twice (an instant answer's elements of one label set) keeps every point.
				for ts, v := range ms.points {
					addMetricPoint(prev.points, ts, v)
				}
				continue
			}
			out.series[key] = ms
		}
	case "scalar":
		var p []json.RawMessage
		if err := json.Unmarshal(resp.Data.Result, &p); err != nil {
			return metricResult{}, err
		}
		ts, v, err := point(p)
		if err != nil {
			return metricResult{}, err
		}
		out.series[""] = metricSeries{labels: map[string]string{}, points: map[string]string{ts: v}}
	default:
		return metricResult{}, fmt.Errorf("result type %q", out.resultType)
	}
	return out, nil
}

// proxyErrorText is the error text of a proxy error answer: Loki's error body is the text itself; a JSON body's
// error or message field is read too.
func proxyErrorText(body string) string {
	var j struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal([]byte(body), &j) == nil {
		if j.Error != "" {
			return j.Error
		}
		if j.Message != "" {
			return j.Message
		}
	}
	return body
}

// metricLabelClass names the kind of a series label for the difference classes.
func metricLabelClass(name string) string {
	switch {
	case name == "__error__" || name == "__error_details__":
		return name
	case name == "detected_level":
		return "detected_level"
	case strings.HasSuffix(name, "_extracted"):
		return "an _extracted label"
	}
	return "a label"
}

// metricDiff is one run's comparison: its difference classes, an example of each, and whether it matched only
// within the float tolerance.
type metricDiff struct {
	classes map[string]string
	float   bool
	// floatChoice: a value matched only another value Loki's identical requests gave (metricLokiAnswer.FloatValues).
	floatChoice bool
}

func (d *metricDiff) add(class, example string) {
	if _, ok := d.classes[class]; !ok {
		d.classes[class] = example
	}
}

// compareOneMetricAnswer holds the handler's answer to one Loki answer: its status, an error as Loki writes it on the
// wire (or its text where no wire answer is recorded), an answer's series and values. compareMetric holds it to Loki's
// recorded random choices and first failing step too.
func compareOneMetricAnswer(loki metricLokiAnswer, run metricHandlerRun) metricDiff {
	d := metricDiff{classes: map[string]string{}}
	if loki.Status != run.status {
		lokiText, proxyText := loki.Error, proxyErrorText(run.body)
		if loki.Status == 200 {
			lokiText = "an answer"
		}
		if run.status == 200 {
			proxyText = "an answer"
		}
		d.add(fmt.Sprintf("answers status %d where Loki answers %d", run.status, loki.Status), fmt.Sprintf("proxy %.200q, Loki %.200q", proxyText, lokiText))
		return d
	}
	if loki.Status != 200 && loki.HTTP != nil {
		// Loki's error as its HTTP error writer puts it on the wire: the status, the Content-Type and every byte of the
		// body, with no change to either side's text.
		if !sameCompleteError(loki, run) {
			d.add("writes another error text", fmt.Sprintf("proxy %d %q %.200q, Loki %d %q %.200q", run.status, run.header.Get("Content-Type"), run.body,
				loki.HTTP.Status, loki.HTTP.ContentType, loki.HTTP.Body))
		}
		return d
	}
	if loki.Status != 200 {
		if got := strings.TrimSpace(proxyErrorText(run.body)); got != strings.TrimSpace(loki.Error) {
			d.add("writes another error text", fmt.Sprintf("proxy %.200q, Loki %.200q", got, loki.Error))
		}
		return d
	}
	want, err := decodeMetricBody(loki.Body)
	if err != nil {
		d.add("Loki's answer does not decode", err.Error())
		return d
	}
	got, err := decodeMetricBody([]byte(run.body))
	if err != nil {
		d.add("the answer does not decode", err.Error())
		return d
	}
	if got.resultType != want.resultType {
		d.add("answers another result type", fmt.Sprintf("%s, Loki %s", got.resultType, want.resultType))
		return d
	}
	var missing, extra []metricSeries
	for k, w := range want.series {
		g, ok := got.series[k]
		if !ok {
			missing = append(missing, w)
			continue
		}
		comparePoints(&d, k, g, w, loki.FloatValues[k])
	}
	for k, g := range got.series {
		if _, ok := want.series[k]; !ok {
			extra = append(extra, g)
		}
	}
	classifySeries(&d, missing, extra)
	return d
}

// comparePoints compares the points of a series both sides answer.
func comparePoints(d *metricDiff, key string, got, want metricSeries, others map[string][]string) {
	for ts, w := range want.points {
		g, ok := got.points[ts]
		switch {
		case !ok:
			d.add("misses a point Loki has", fmt.Sprintf("{%s} at %s: Loki %s", key, ts, w))
		case g != w:
			if slices.Contains(others[ts], g) {
				// Another value Loki itself gave this point for the same request (another order of a float sum).
				d.floatChoice = true
				continue
			}
			gf, gerr := strconv.ParseFloat(g, 64)
			close := false
			for _, v := range append([]string{w}, others[ts]...) {
				if wf, werr := strconv.ParseFloat(v, 64); gerr == nil && werr == nil && math.Abs(gf-wf) <= metricFloatTolerance*math.Max(math.Abs(gf), math.Abs(wf)) {
					close = true
				}
			}
			if close {
				d.float = true
				continue
			}
			d.add("writes another value", fmt.Sprintf("{%s} at %s: %s, Loki %s", key, ts, g, w))
		}
	}
	for ts, g := range got.points {
		if _, ok := want.points[ts]; !ok {
			d.add("adds a point Loki does not have", fmt.Sprintf("{%s} at %s: %s", key, ts, g))
		}
	}
}

// classifySeries classes the series one side has and the other does not: by the labels a missing series differs
// in from the nearest extra one (one class per kind of label), or as a series missed or added outright.
func classifySeries(d *metricDiff, missing, extra []metricSeries) {
	used := make([]bool, len(extra))
	sort.Slice(missing, func(i, j int) bool { return labelsKey(missing[i].labels) < labelsKey(missing[j].labels) })
	sort.Slice(extra, func(i, j int) bool { return labelsKey(extra[i].labels) < labelsKey(extra[j].labels) })
	for _, w := range missing {
		best, bestShared := -1, -1
		for i, g := range extra {
			shared := 0
			for k, v := range w.labels {
				if g.labels[k] == v {
					shared++
				}
			}
			if shared > bestShared {
				best, bestShared = i, shared
			}
		}
		if best < 0 || (bestShared == 0 && len(w.labels) > 0) {
			d.add("misses a series Loki has", fmt.Sprintf("{%s}", labelsKey(w.labels)))
			continue
		}
		used[best] = true
		g := extra[best]
		example := fmt.Sprintf("{%s}, Loki {%s}", labelsKey(g.labels), labelsKey(w.labels))
		for k, v := range w.labels {
			gv, ok := g.labels[k]
			switch {
			case !ok:
				d.add("series: misses "+metricLabelClass(k), example)
			case gv != v:
				d.add("series: writes another value of "+metricLabelClass(k), example)
			}
		}
		for k := range g.labels {
			if _, ok := w.labels[k]; !ok {
				d.add("series: adds "+metricLabelClass(k), example)
			}
		}
	}
	for i, g := range extra {
		if !used[i] {
			d.add("adds a series Loki does not have", fmt.Sprintf("{%s}", labelsKey(g.labels)))
		}
	}
}

// ---- the section ----

// metricKindCounts are the counts of one profile and request kind.
type metricKindCounts struct {
	// Runs are the requests compared; NotComparable the others, by reason.
	Runs          int            `json:"runs"`
	NotComparable map[string]int `json:"not_comparable,omitempty"`
	// PlanRuns are the runs the plan's route answers (the route rule routes them and the handler sent its texts);
	// NotPlan the others, by reason.
	PlanRuns int            `json:"plan_runs"`
	NotPlan  map[string]int `json:"not_plan,omitempty"`
	// ProxyEvaluatedRuns are the runs whose template stages the plan declares for the proxy to evaluate, compared
	// through the handler that evaluates them (the differing ones are delegated_differ_rows too).
	ProxyEvaluatedRuns int `json:"proxy_evaluated_runs,omitempty"`
	// PlanMatchesLoki are the plan's runs that answer as Loki does; TranslatorMatchesLoki every run that does
	// (reported); FloatTolerance the matching runs with a value equal only within the float tolerance.
	PlanMatchesLoki int `json:"plan_matches_loki"`
	// PlanMatchesLokiEmpty are the plan's matching runs where Loki answers no series (or an error): both sides
	// empty is a match the data says little about, counted apart.
	PlanMatchesLokiEmpty  int `json:"plan_matches_loki_empty"`
	TranslatorMatchesLoki int `json:"translator_matches_loki"`
	FloatTolerance        int `json:"float_tolerance"`
	// LokiChoices are the runs that match a recorded Loki answer other than the primary, by the kind of Loki's random
	// choice (loki_random_choice_test.go); RankCutTies the runs that differ from Loki's answer only by a tie at the cut of
	// a ranking at the root, proven against Loki's answer to its operand.
	LokiChoices map[string]int `json:"loki_choices,omitempty"`
	RankCutTies int            `json:"rank_cut_ties,omitempty"`
	// Pipeline errors, counted apart (runs where Loki's recorded answer is a pipeline error and the proxy answers 400):
	// PipelineErrorPaired the runs whose complete answer equals the recorded primary's, PipelineErrorFirstStep those
	// whose named series is a series of Loki's first failing step, PipelineErrorSameSeries those whose complete answer
	// equals Loki's answer naming the same series.
	PipelineErrorRuns       int `json:"pipeline_error_runs,omitempty"`
	PipelineErrorPaired     int `json:"pipeline_error_paired_equal,omitempty"`
	PipelineErrorFirstStep  int `json:"pipeline_error_first_step_member,omitempty"`
	PipelineErrorSameSeries int `json:"pipeline_error_same_series_equal,omitempty"`
	// PlanDiffersByClass counts, by difference class, the plan's runs that differ from Loki.
	PlanDiffersByClass       map[string]int `json:"plan_differs_by_class,omitempty"`
	TranslatorDiffersByClass map[string]int `json:"translator_differs_by_class,omitempty"`
}

type metricSection struct {
	// Queries are the rows compared with Loki (every metric row of the corpus but the excluded ones).
	Queries int `json:"queries"`
	Entries int `json:"entries"`
	// Excluded counts the metric corpus rows not compared with Loki, by reason.
	Excluded map[string]int `json:"excluded"`
	// Compared are the rows compared with Loki; PlanRouted those the plan routes natively for at least one request
	// of the first profile (the plan's answer is held to Loki's); PlanProxyEvaluated those whose template stages the
	// plan declares for the proxy to evaluate (lower.TemplateStagesConstruct), compared through the handler that runs
	// them; PlanDelegated the others, compared through the handler alone, with the plan's delegation reasons. A row of the known-differences set
	// (loki-metric-differential-delegated-known.json) answers otherwise than Loki: an open item.
	Compared              int            `json:"compared"`
	PlanRouted            int            `json:"plan_routed"`
	PlanProxyEvaluated    int            `json:"plan_proxy_evaluated"`
	PlanDelegated         int            `json:"plan_delegated"`
	PlanDelegatedByReason map[string]int `json:"plan_delegated_by_reason"`
	// DelegatedDifferRows are the rows with a run the plan does not answer whose handler answer differs from Loki's.
	DelegatedDifferRows int                                     `json:"delegated_differ_rows"`
	Profiles            map[string]map[string]*metricKindCounts `json:"profiles"`
	// PipelineErrors are the runs where Loki's recorded answer is a pipeline error and the proxy answers 400, each with
	// both raw answers' digests and the three verdicts (the report's "pipeline_errors"; not part of query-plan.json).
	PipelineErrors []pipelineObservation `json:"-"`
}

// TestPlanMatchesLokiOnMetricQueries runs the metric differential over the recorded answers (LVP_RUN_ORACLES=1
// records them first) and holds its counts to the loki_metric_differential section of query-plan.json.
//
// conformance: architecture-syntax-package-layering, semantics/raw-metric-detected-level-stored-value
func TestPlanMatchesLokiOnMetricQueries(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("the metric differential runs every routed metric row on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	scope := metricDiffQueries(t)
	queries := scope.queries
	if len(queries) < 100 && os.Getenv("LVP_METRIC_DIFF_LIMIT") == "" {
		t.Fatalf("%d metric queries the plan routes, expected the curated rows and the capture sample", len(queries))
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		switch mode := os.Getenv("LVP_METRIC_DIFF_RECORD"); {
		case os.Getenv("LVP_LOKI_DIFF_CHECK") == "1":
			recordMetricAnswers(t, metricAnswersPath, queries)
		case mode == "missing":
			recordMissingMetricAnswers(t, metricAnswersPath, queries)
		case mode == "loki":
			recordMetricLokiAnswersAgain(t, metricAnswersPath, queries)
		default:
			recordAllMetricAnswers(t, metricAnswersPath, queries)
		}
	}
	answers := readMetricAnswers(t)
	known := readMetricKnown(t)
	control := os.Getenv("LVP_METRIC_DIFF_LOKI_FROM")
	if control != "" {
		spliceLokiPrimaries(t, answers, readMetricAnswersFrom(t, control))
	}
	if raceDetectorEnabled {
		// A sample for the race detector (every eighth row): its differences must be listed; the counts are held
		// without -race.
		var sample []metricQuery
		for i := 0; i < len(queries); i += 8 {
			sample = append(sample, queries[i])
		}
		_, stale, _, differs, handlerDiffers := runMetricDiff(t, sample, answers)
		delegatedKnown := readMetricDelegatedKnown(t)
		for id, classes := range handlerDiffers {
			for c := range classes {
				if delegatedKnown[id].Classes[c] == "" {
					t.Errorf("the handler differs from Loki on %s: %q, and %s does not list it", id, c, metricDelegatedKnownPath)
				}
			}
		}
		if len(stale) > 0 {
			if len(stale) > 1 {
				t.Logf("every stale answer (LVP_METRIC_DIFF_RERECORD takes the queries after the last \" of \"):\n%s", strings.Join(stale, "\n"))
			}
			t.Fatalf("%d recorded answers are stale (first: %s): record them again with LVP_RUN_ORACLES=1", len(stale), stale[0])
		}
		for id, classes := range differs {
			for c := range classes {
				if known[id].Classes[c] == "" {
					t.Errorf("the plan differs from Loki on %s: %q, and %s names no registry case for it", id, c, metricKnownPath)
				}
			}
		}
		return
	}
	sec, stale, examples, differs, handlerDiffers := runMetricDiff(t, queries, answers)
	sec.Excluded = scope.excluded
	sec.Compared = len(queries)
	sec.PlanRouted = scope.routed
	sec.PlanProxyEvaluated = scope.proxyEvaluated
	sec.PlanDelegated = len(queries) - scope.routed - scope.proxyEvaluated
	sec.PlanDelegatedByReason = scope.delegated
	if len(stale) > 1 {
		t.Logf("every stale answer (LVP_METRIC_DIFF_RERECORD takes the queries after the last \" of \"):\n%s", strings.Join(stale, "\n"))
	}
	if len(stale) > 0 {
		t.Fatalf("%d recorded answers are stale for the current corpus, fixtures, requests or handler (first: %s): record them again with "+
			"LVP_RUN_ORACLES=1 go test ./internal/querycorpus -run '^TestPlanMatchesLokiOnMetricQueries$' (a module cache whose "+
			"VictoriaLogs checksum matches, see test/oraclerun) and commit %s", len(stale), stale[0], metricAnswersPath)
	}
	if len(answers) != len(queries) && os.Getenv("LVP_METRIC_DIFF_LIMIT") == "" {
		t.Errorf("%d recorded answers for %d queries: record them again", len(answers), len(queries))
	}
	reportMetricDiff(t, sec, examples)
	if os.Getenv("LVP_METRIC_DIFF_LIMIT") != "" {
		return
	}
	checkMetricKnown(t, known, differs)
	sec.DelegatedDifferRows = len(handlerDiffers)
	dumpDelegatedDiffers(t, scope, handlerDiffers)
	checkMetricDelegatedKnown(t, readMetricDelegatedKnown(t), handlerDiffers)
	if control != "" {
		// The control holds the known lists only: the paired counts are the other recording's.
		return
	}
	checkMetricSection(t, sec)
}

// metricDelegatedKnown are the rows whose answer the plan does not give and the handler's differs from Loki's: per
// row id, its text, the plan's reason for not routing it (empty when only some requests are delegated), per
// difference class a short reason, and the registry case that holds the row open (a case naming the query, or the
// case of its class). The set may only shrink: an entry is an open item.
type metricDelegatedKnown map[string]struct {
	Query      string            `json:"q"`
	Delegation string            `json:"delegation,omitempty"`
	Classes    map[string]string `json:"classes"`
	Case       string            `json:"case"`
}

func readMetricDelegatedKnown(t *testing.T) metricDelegatedKnown {
	t.Helper()
	k := metricDelegatedKnown{}
	b, err := os.ReadFile(metricDelegatedKnownPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return k
		}
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &k); err != nil {
		t.Fatal(err)
	}
	return k
}

// checkMetricDelegatedKnown holds the handler's differences from Loki on the runs the plan does not answer to the
// known set, both ways: a new difference fails, and so does a listed one that is gone.
func checkMetricDelegatedKnown(t *testing.T, known metricDelegatedKnown, differs map[string]map[string]bool) {
	t.Helper()
	for id, classes := range differs {
		for _, c := range sortedSet(classes) {
			if known[id].Classes[c] == "" {
				t.Errorf("the handler differs from Loki on %s: %q, and %s does not list it (an open item, never a pass)", id, c, metricDelegatedKnownPath)
			}
		}
	}
	for id, k := range known {
		for c := range k.Classes {
			if !differs[id][c] {
				t.Errorf("%s %q is listed as a difference, but the handler no longer shows it: drop it from %s", id, c, metricDelegatedKnownPath)
			}
		}
	}
}

// dumpDelegatedDiffers writes the differing rows (id, text, delegation, classes) to the file LVP_METRIC_DIFF_DELEGATED_DUMP
// names, to write the known set from.
func dumpDelegatedDiffers(t *testing.T, scope metricScope, differs map[string]map[string]bool) {
	t.Helper()
	path := os.Getenv("LVP_METRIC_DIFF_DELEGATED_DUMP")
	if path == "" {
		return
	}
	out := map[string]any{}
	for _, mq := range scope.queries {
		if cl := differs[mq.id]; len(cl) > 0 {
			out[mq.id] = map[string]any{"q": mq.q, "delegation": mq.delegated, "classes": sortedSet(cl)}
		}
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Error(err)
	}
}

// metricExample is one run of a difference class, for the report.
type metricExample struct {
	Profile, Kind, Query, Class, Example string
}

// runMetricDiff replays every query's requests through the handler and compares them with Loki's answers.
func runMetricDiff(t *testing.T, queries []metricQuery, answers map[string]*metricRecord) (metricSection, []string, []metricExample, map[string]map[string]bool, map[string]map[string]bool) {
	t.Helper()
	sec := metricSection{Queries: len(queries), Profiles: map[string]map[string]*metricKindCounts{}}
	for _, prof := range diffProfiles() {
		sec.Profiles[prof.name] = map[string]*metricKindCounts{}
		for _, k := range metricKinds() {
			sec.Profiles[prof.name][k.name] = &metricKindCounts{NotComparable: map[string]int{}, NotPlan: map[string]int{},
				PlanDiffersByClass: map[string]int{}, TranslatorDiffersByClass: map[string]int{}}
		}
	}
	var stale []string
	var examples []metricExample
	differs := map[string]map[string]bool{}
	// handlerDiffers are the runs the plan does not answer (the row or the request is delegated) whose answer, the
	// handler's, differs from Loki's.
	handlerDiffers := map[string]map[string]bool{}
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			stale = append(stale, "inputs of "+mq.q)
			continue
		}
		sec.Entries += len(mq.fix.Entries)
		for _, prof := range diffProfiles() {
			recorded := rec.VL[prof.version]
			for _, mr := range mq.reqs {
				c := sec.Profiles[prof.name][mr.kind]
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					stale = append(stale, mr.kind+" of "+mq.q)
					continue
				}
				if pipelineError(loki) && (loki.FirstStep == nil || loki.HTTP == nil) {
					// A pipeline error is compared only with its first failing step and its complete wire answer.
					stale = append(stale, mr.kind+" pipeline error proof of "+mq.q)
					continue
				}
				if loki.Status == 400 && strings.HasPrefix(loki.Error, "parse error") && loki.HTTP == nil {
					// A parse error recorded without its wire answer: re-record the row (the engine keeps it now).
					c.NotComparable["Loki rejects the query at parse"]++
					continue
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: recorded})
				// One run: its probes are marked deterministic (runMetricHandler), so a run that sends a request the
				// recording lacks is stale, never run again until it matches.
				// The background refresh of the stream label names decides no answer (answerRequests): a run may or may
				// not send it before it ends, so a recording cannot hold it.
				if missing := answerRequests(run.missing); len(missing) > 0 {
					stale = append(stale, fmt.Sprintf("%s %s VictoriaLogs request %s of %s", prof.name, mr.kind, missing[0], mq.q))
					continue
				}
				c.Runs++
				d, how := compareMetricLoki(mq.q, loki, run)
				if len(loki.Choices) > 0 && !pickIndependent(mq.q, loki, run) {
					t.Errorf("%s %s %s: the classes depend on which recorded Loki answer is the primary", prof.name, mr.kind, mq.q)
				}
				if how.pipeline {
					sec.PipelineErrors = append(sec.PipelineErrors, observePipelineError(prof.name, mr, mq, loki, run, how, len(d.classes) == 0))
					c.PipelineErrorRuns++
					if sameCompleteError(loki, run) {
						c.PipelineErrorPaired++
					}
					if how.firstStep {
						c.PipelineErrorFirstStep++
					}
					if how.sameSeriesSame {
						c.PipelineErrorSameSeries++
					}
				}
				if how.choice != "" {
					if c.LokiChoices == nil {
						c.LokiChoices = map[string]int{}
					}
					c.LokiChoices[how.choice]++
				}
				if how.rankTie {
					c.RankCutTies++
				}
				route := mq.routes[prof.name][mr.kind]
				notPlan := ""
				evaluated := false
				switch {
				case route == nil && mq.evaluated[prof.name][mr.kind]:
					evaluated = true
					c.ProxyEvaluatedRuns++
					notPlan = lower.TemplateStagesConstruct
				case route == nil:
					notPlan = "the route rule delegates the request"
				case len(run.sent) == 0:
					// Answered before any request to VictoriaLogs (Loki's resolution limit): the route rule predicts
					// the rejection, and no text decides the answer.
				case !planSent(prof, route, run.sent):
					notPlan = "the handler sends another text than the plan's route"
				}
				// A run the plan does not answer matches Loki's digits exactly: the float tolerance of the plan's
				// runs is not extended to them, a value that differs in the last digits is a difference.
				if notPlan != "" && len(d.classes) == 0 && d.float {
					d.classes = map[string]string{metricLastDigitsClass: "a value equal to Loki's only within a relative 1e-9"}
					d.float = false
				}
				matches := len(d.classes) == 0
				if matches {
					c.TranslatorMatchesLoki++
					if d.float {
						c.FloatTolerance++
					}
				} else {
					for cl := range d.classes {
						c.TranslatorDiffersByClass[cl]++
					}
				}
				if notPlan != "" {
					if !evaluated {
						c.NotPlan[notPlan]++
					}
					if !matches {
						if handlerDiffers[mq.id] == nil {
							handlerDiffers[mq.id] = map[string]bool{}
						}
						for cl, ex := range d.classes {
							handlerDiffers[mq.id][cl] = true
							examples = append(examples, metricExample{"handler " + prof.name, mr.kind, mq.q, cl, ex})
						}
					}
					continue
				}
				c.PlanRuns++
				if matches {
					c.PlanMatchesLoki++
					if lokiEmpty(loki) {
						c.PlanMatchesLokiEmpty++
					}
					continue
				}
				if differs[mq.id] == nil {
					differs[mq.id] = map[string]bool{}
				}
				for cl, ex := range d.classes {
					c.PlanDiffersByClass[cl]++
					differs[mq.id][cl] = true
					examples = append(examples, metricExample{prof.name, mr.kind, mq.q, cl, ex})
				}
			}
		}
	}
	return sec, stale, examples, differs, handlerDiffers
}

// lokiEmpty is whether Loki's answer holds no series: an error, or a result without a series.
func lokiEmpty(a metricLokiAnswer) bool {
	if a.Status != 200 {
		return true
	}
	r, err := decodeMetricBody(a.Body)
	return err != nil || len(r.series) == 0
}

// ---- known differences, the section and the report ----

// metricKnown are the queries where the plan differs from Loki: per query id, its text and, per difference class,
// the registry case that holds it.
type metricKnown map[string]struct {
	Query   string            `json:"q"`
	Classes map[string]string `json:"classes"`
}

func readMetricKnown(t *testing.T) metricKnown {
	t.Helper()
	k := metricKnown{}
	b, err := os.ReadFile(metricKnownPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return k
		}
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &k); err != nil {
		t.Fatal(err)
	}
	return k
}

// checkMetricKnown holds the plan's differences from Loki to the known list, both ways.
func checkMetricKnown(t *testing.T, known metricKnown, differs map[string]map[string]bool) {
	t.Helper()
	for id, classes := range differs {
		for _, c := range sortedSet(classes) {
			if known[id].Classes[c] == "" {
				t.Errorf("the plan differs from Loki on %s: %q, and %s names no registry case for it", id, c, metricKnownPath)
			}
		}
	}
	for id, k := range known {
		for c, caseID := range k.Classes {
			if !differs[id][c] {
				t.Errorf("%s %q (%s) is listed as a difference, but the plan no longer shows it: drop it from %s", id, c, caseID, metricKnownPath)
			}
		}
	}
}

func checkMetricSection(t *testing.T, got metricSection) {
	t.Helper()
	file, readErr := readPlanFile()
	if os.Getenv("LVP_QUERY_PLAN_UPDATE") == "1" {
		// The baseline is the pull request's base section when LVP_PLAN_COVERAGE_BASE names it (the rule
		// TestMetricCoverageAgainstBase holds a pull request to), else the saved section: a re-record that moves a
		// count the wrong way writes nothing.
		var saved metricSection
		_ = json.Unmarshal(file["loki_metric_differential"], &saved)
		if baseline, from := metricUpdateBaseline(t, saved); baseline.Compared > 0 {
			if v := metricCoverageViolations(baseline, got, allowedMetricGrowth(t)); len(v) > 0 {
				t.Fatalf("the re-recorded counts move the wrong way against %s, nothing written (growth of the delegated counts needs %s=<open or documented case id>, named in the pull request body):\n%s",
					from, metricCoverageAllowEnv, strings.Join(v, "\n"))
			}
		}
		writePlanSection(t, file, "loki_metric_differential", got)
		return
	}
	if readErr != nil {
		t.Fatalf("read %s: %v", planPath, readErr)
	}
	var want metricSection
	if err := json.Unmarshal(file["loki_metric_differential"], &want); err != nil {
		t.Fatalf("%s has no readable loki_metric_differential section: %v", planPath, err)
	}
	for name, kinds := range got.Profiles {
		for kind, g := range kinds {
			w := want.Profiles[name][kind]
			if w == nil {
				t.Errorf("%s %s: no recorded counts", name, kind)
				continue
			}
			if g.PlanMatchesLoki < w.PlanMatchesLoki {
				t.Errorf("%s %s: the plan matches Loki on %d runs, %d before", name, kind, g.PlanMatchesLoki, w.PlanMatchesLoki)
			}
		}
	}
	// Compared as written: an empty count map and a missing one are the same counts.
	g, _ := json.MarshalIndent(got, "", "  ")
	if w, _ := json.MarshalIndent(want, "", "  "); string(g) != string(w) {
		t.Errorf("the loki_metric_differential counts changed: run LVP_QUERY_PLAN_UPDATE=1 go test ./internal/querycorpus -run '^TestPlanMatchesLokiOnMetricQueries$' and commit %s\n%s",
			strings.TrimPrefix(planPath, "../../"), g)
	}
}

// reportMetricDiff logs the headline per profile and request kind; LVP_LOKI_METRIC_DIFF_REPORT names a file to write the
// section and the examples to as JSON.
func reportMetricDiff(t *testing.T, sec metricSection, examples []metricExample) {
	t.Helper()
	pct := func(n, of int) string {
		if of == 0 {
			return "-"
		}
		return strconv.FormatFloat(100*float64(n)/float64(of), 'f', 1, 64) + "%"
	}
	for _, prof := range diffProfiles() {
		for _, k := range metricKinds() {
			c := sec.Profiles[prof.name][k.name]
			t.Logf("%s %s: %d runs, plan routes %d, plan matches Loki %d (%s; %d on non-empty answers), translator %d (%s), float tolerance %d, not compared %v, not the plan's %v",
				prof.name, k.name, c.Runs, c.PlanRuns, c.PlanMatchesLoki, pct(c.PlanMatchesLoki, c.PlanRuns), c.PlanMatchesLoki-c.PlanMatchesLokiEmpty, c.TranslatorMatchesLoki,
				pct(c.TranslatorMatchesLoki, c.Runs), c.FloatTolerance, c.NotComparable, c.NotPlan)
			for _, cl := range sortedKeysInt(c.PlanDiffersByClass) {
				t.Logf("  plan differs: %s: %d", cl, c.PlanDiffersByClass[cl])
			}
		}
	}
	if path := os.Getenv("LVP_LOKI_METRIC_DIFF_REPORT"); path != "" {
		sort.SliceStable(examples, func(i, j int) bool { return examples[i].Class < examples[j].Class })
		b, _ := json.MarshalIndent(map[string]any{"section": sec, "examples": examples, "pipeline_errors": sec.PipelineErrors}, "", "  ")
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Error(err)
		}
	}
}
