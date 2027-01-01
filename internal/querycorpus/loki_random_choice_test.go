package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki's random choices in the metric differential.
//
// Loki's engine answers some requests differently when they are asked again over the same data: it names one series of
// its first erroring step in a pipeline error, keeps one of the series tied at a topk or bottomk cut, orders series of
// one value in sort and sort_desc, and sums floats in another order, each by the order of a Go map. The recording holds,
// per request, what makes the comparison independent of the one answer the recording happens to hold (its primary):
//
//   - a pipeline error: the first failing step on the request's own grid (firstStep: the request ending one step
//     earlier answers 200, the request ending at the step answers the pipeline error), the series Loki names when the
//     request ending at that step is asked again and again (they fail at that step and nowhere earlier), and one
//     complete answer per series Loki names for the request itself (status, Content-Type and every byte of the body as
//     Loki's HTTP error writer puts them on the wire). Both sets come from the same number of identical requests, and
//     they must name the same series, or more are asked (exhausting the series of the finite fixture);
//   - a ranking with a cut at the root (a Rank node with a count, read from the plan): Loki's answer to the ranking's
//     operand, which proves a tie (rankTieProven);
//   - float sums: per series and timestamp, the other values Loki gives where its answers differ from the primary only
//     in the last digits (whole answers are no unit here: a range answer sums every step in its own order, so nearly
//     every identical request answers another combination).
//
// A proxy answer is then compared with every answer the recording holds; it matches when it equals one of them to the
// byte (an error) or to the digit (data). A pipeline error is accepted only when the series the proxy names is one of the
// first failing step's series and the proxy's complete answer is byte-equal to Loki's answer naming that same series;
// the paired comparison with the primary, the first-step membership and the same-series equality are counted apart. A
// run that matches none keeps the classes of its nearest Loki answer (fewest classes, then by name), so the classes, and
// the known lists built from them, are the same whichever answer is the primary (checked on every replay).

// metricDrawsDefault is the number of identical requests a recording asks of Loki's engine per request (more for a
// pipeline error whose two sets of series disagree): the series of the differential's fixtures were all named within
// the first 56 of 256 identical requests (2026-12-17).
const metricDrawsDefault = 128

// metricDrawsMax bounds the identical requests of a pipeline error whose two sets of series still disagree.
const metricDrawsMax = 1024

// The kinds of a recorded Loki choice.
const (
	choiceErrorSeries = "error series"
	choiceFloatOrder  = "float order"
)

// metricLokiChoice is another complete answer Loki gives the same request over the same data.
type metricLokiChoice struct {
	Kind   string                      `json:"kind"`
	Status int                         `json:"status"`
	Body   json.RawMessage             `json:"body,omitempty"`
	Error  string                      `json:"error,omitempty"`
	HTTP   *oraclerun.EngineHTTPAnswer `json:"http,omitempty"`
}

func (c metricLokiChoice) answer() metricLokiAnswer {
	return metricLokiAnswer{Status: c.Status, Body: c.Body, Error: c.Error, HTTP: c.HTTP}
}

// metricFirstStep is the first failing step of a request whose Loki answer is a pipeline error.
type metricFirstStep struct {
	// Step is the step's time, in Unix seconds as Loki writes a sample's time.
	Step string `json:"step"`
	// Before is Loki's status for the request ending one step earlier on the same grid (0: the step is the grid's
	// first, or the request is instant).
	Before int `json:"before,omitempty"`
	// Series are the series Loki names for the request ending at Step, over Draws identical requests.
	Series []string `json:"series"`
	Draws  int      `json:"draws"`
}

// metricDraws is the number of identical requests per request (LVP_METRIC_DIFF_DRAWS, default metricDrawsDefault).
func metricDraws() int {
	if n, err := strconv.Atoi(os.Getenv("LVP_METRIC_DIFF_DRAWS")); err == nil && n > 0 {
		return n
	}
	return metricDrawsDefault
}

// pipelineErrorText is the whole text of Loki's pipeline error: the error type, the series, the type again and the
// fixed rest.
var pipelineErrorText = regexp.MustCompile(`(?s)^pipeline error: '([^']*)' for series: '(\{.*?\})'\.\nUse a label filter to intentionally skip this error\. \(e\.g \| __error__!="([^"]*)"\)\.\n(.*)$`)

// namedSeries is the series a pipeline error text names ("" for any other text).
func namedSeries(text string) string {
	if m := pipelineErrorText.FindStringSubmatch(text); m != nil {
		return m[2]
	}
	return ""
}

// pipelineError reports whether a Loki answer is a pipeline error.
func pipelineError(a metricLokiAnswer) bool {
	return a.Status == http.StatusBadRequest && namedSeries(a.Error) != ""
}

// errorSeriesOnly reports two pipeline error texts that differ only in the series they name (and the error type, which
// is the named series' own __error__): the rest of the text is equal.
func errorSeriesOnly(a, b string) bool {
	ma, mb := pipelineErrorText.FindStringSubmatch(a), pipelineErrorText.FindStringSubmatch(b)
	if ma == nil || mb == nil || ma[1] != ma[3] || mb[1] != mb[3] || ma[4] != mb[4] {
		return false
	}
	return strings.Contains(ma[2], `__error__="`+ma[1]+`"`) && strings.Contains(mb[2], `__error__="`+mb[1]+`"`)
}

// sameCompleteError reports a proxy error answer equal to a Loki error answer as written on the wire: the status, the
// Content-Type and every byte of the body.
func sameCompleteError(loki metricLokiAnswer, run metricHandlerRun) bool {
	w := loki.HTTP
	return w != nil && run.status == w.Status && run.header.Get("Content-Type") == w.ContentType && run.body == w.Body
}

// lokiAnswers are the primary and every recorded choice.
func lokiAnswers(loki metricLokiAnswer) []metricLokiAnswer {
	out := []metricLokiAnswer{loki}
	for _, c := range loki.Choices {
		out = append(out, c.answer())
	}
	return out
}

// answerNaming is Loki's recorded answer that names series (nil when none does).
func answerNaming(loki metricLokiAnswer, series string) *metricLokiAnswer {
	for _, a := range lokiAnswers(loki) {
		if namedSeries(a.Error) == series {
			return &a
		}
	}
	return nil
}

// ---- rankings ----

// rankAtRoot is the topk or bottomk at a query's root, read from its parsed tree (nil for any other root): its plan
// is a Rank node with a count, and the operand is the expression it ranks.
func rankAtRoot(q string) *logql.VectorAggregation {
	expr, msg := logql.ValidateLogQLExpr(q)
	if msg != "" || expr == nil {
		return nil
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return nil
	}
	if r, ok := p.Root.(*queryplan.Rank); !ok || r.K <= 0 {
		return nil
	}
	if va, ok := expr.(*logql.VectorAggregation); ok && va.HasParam && (va.Op == logql.VectorTopK || va.Op == logql.VectorBottomK) {
		return va
	}
	return nil
}

// planRankings reads from a query's plan, not its spelling, whether it ranks anywhere with a cut (a topk or bottomk
// Rank node) and whether it sorts (a sort or sort_desc Rank node): `topK(1, ...)` with the Kelvin sign and `TOPK (` are
// rankings like `topk(`. A query with no plan ranks nowhere.
func planRankings(q string) (ranked, sorted bool) {
	expr, msg := logql.ValidateLogQLExpr(q)
	if msg != "" || expr == nil {
		return false, false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false, false
	}
	var walk func(queryplan.Node)
	walk = func(n queryplan.Node) {
		switch v := n.(type) {
		case *queryplan.Rank:
			if v.K > 0 {
				ranked = true
			} else {
				sorted = true
			}
			walk(v.In)
		case *queryplan.VectorAgg:
			walk(v.In)
		case *queryplan.LabelReplace:
			walk(v.In)
		case *queryplan.BinOp:
			walk(v.L)
			walk(v.R)
		}
	}
	walk(p.Root)
	return ranked, sorted
}

// rankGroup is the group of a ranking a series belongs to: the values of the by labels, or every label but the
// without ones.
func rankGroup(g *logql.Grouping, labels map[string]string) string {
	if g == nil {
		return ""
	}
	var b strings.Builder
	if g.Without {
		drop := map[string]bool{}
		for _, l := range g.Labels {
			drop[l] = true
		}
		for _, k := range sortedKeys(labels) {
			if !drop[k] {
				b.WriteString(k + "=" + strconv.Quote(labels[k]) + ",")
			}
		}
		return b.String()
	}
	for _, l := range g.Labels {
		b.WriteString(l + "=" + strconv.Quote(labels[l]) + ",")
	}
	return b.String()
}

// rankTieProven reports an answer of a topk or bottomk at the root that differs from Loki's only in which of the series
// tied at the cut a step keeps, proven against Loki's answer to the ranking's operand: per step and group the same
// values are kept (as a multiset), and every sample either side keeps is a sample of Loki's operand at that step with
// that value. Both kept sets are then rankings of the same operand with the same values, so each is Loki's answer.
func rankTieProven(rank *logql.VectorAggregation, loki metricLokiAnswer, operand json.RawMessage, status int, body string) bool {
	if rank == nil || len(operand) == 0 || loki.Status != http.StatusOK || status != http.StatusOK {
		return false
	}
	l, err1 := decodeMetricBody(loki.Body)
	p, err2 := decodeMetricBody([]byte(body))
	o, err3 := decodeMetricBody(operand)
	if err1 != nil || err2 != nil || err3 != nil || l.resultType != p.resultType {
		return false
	}
	kept := func(r metricResult) (map[string][]string, bool) {
		out := map[string][]string{}
		for key, s := range r.series {
			op, ok := o.series[key]
			if !ok {
				return nil, false
			}
			g := rankGroup(rank.Grouping, s.labels)
			for ts, v := range s.points {
				if op.points[ts] != v {
					return nil, false
				}
				out[ts+"\x00"+g] = append(out[ts+"\x00"+g], v)
			}
		}
		for k := range out {
			sort.Strings(out[k])
		}
		return out, true
	}
	lk, okL := kept(l)
	pk, okP := kept(p)
	if !okL || !okP || len(lk) != len(pk) {
		return false
	}
	for k, lv := range lk {
		if strings.Join(lv, ",") != strings.Join(pk[k], ",") {
			return false
		}
	}
	return true
}

// floatOrderOnly reports two 200 answers with the same series and timestamps whose values differ, and only within the
// float tolerance: another order of a float sum.
func floatOrderOnly(a, b metricLokiAnswer) bool {
	if a.Status != http.StatusOK || b.Status != http.StatusOK {
		return false
	}
	bare := metricLokiAnswer{Status: a.Status, Body: a.Body}
	d := compareOneMetricAnswer(bare, metricHandlerRun{status: b.Status, body: string(b.Body)})
	return len(d.classes) == 0 && d.float
}

// ---- comparison ----

// metricOutcome is how a run compares with Loki's recorded answers.
type metricOutcome struct {
	// paired: the run equals the primary. choice: the kind of the recorded choice it equals. rankTie: it differs from
	// Loki only by a proven tie at the ranking's cut.
	paired  bool
	choice  string
	rankTie bool
	// For a pipeline error both sides answer: the series the proxy names, whether it is a series of the first failing
	// step, and whether the proxy's complete answer equals Loki's answer naming that series.
	pipeline       bool
	firstStep      bool
	sameSeriesSame bool
}

// exactMatch is a comparison with no class and no value equal only within the float tolerance.
func exactMatch(d metricDiff) bool { return len(d.classes) == 0 && !d.float }

// compareMetric holds a run to Loki's recorded answers for the request as compareMetricLoki does, without a ranking's
// tie proof (that reads the query). A pipeline error is Loki's only when the series the proxy names fails at Loki's
// recorded first failing step and the proxy's complete answer is Loki's recorded answer naming that series: a record
// without Loki's random choices and first step holds no pipeline error (record it again with LVP_RUN_ORACLES=1).
// LVP_PIPELINE_PROOF_REPORT names a file each pipeline error's proof is appended to, one JSON line per comparison.
func compareMetric(loki metricLokiAnswer, run metricHandlerRun) metricDiff {
	d, out := compareMetricLoki("", loki, run)
	if out.pipeline {
		notePipelineProof(loki, run, d, out)
	}
	return d
}

var pipelineProofMu sync.Mutex

// notePipelineProof appends a pipeline error's proof to LVP_PIPELINE_PROOF_REPORT: the calling test, the series
// both sides name, and the three properties held apart (the primary's series, a series of the first failing step, the
// complete answer naming the proxy's series).
func notePipelineProof(loki metricLokiAnswer, run metricHandlerRun, d metricDiff, out metricOutcome) {
	path := os.Getenv("LVP_PIPELINE_PROOF_REPORT")
	if path == "" {
		return
	}
	// The test is the first Test function up the stack (the comparison may sit in a shared helper).
	test := ""
	pcs := make([]uintptr, 32)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		f, more := frames.Next()
		if name := f.Function[strings.LastIndex(f.Function, ".")+1:]; strings.HasPrefix(name, "Test") {
			test = name
			break
		}
		if !more {
			break
		}
	}
	line, err := json.Marshal(map[string]any{
		"test": test, "loki_series": namedSeries(loki.Error), "proxy_series": namedSeries(run.body),
		"paired": out.paired, "choice": out.choice, "first_step_member": out.firstStep,
		"same_series_equal": out.sameSeriesSame, "accepted": len(d.classes) == 0,
	})
	if err != nil {
		return
	}
	pipelineProofMu.Lock()
	defer pipelineProofMu.Unlock()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(line, '\n'))
}

// compareMetricLoki compares a run with every answer the recording holds for the request (compareOneMetricAnswer with each):
// the primary, each recorded choice, and for a ranking at the root the tie proof. A run that equals none gets the
// classes of the nearest answer, so its classes do not depend on which answer is the primary.
func compareMetricLoki(q string, loki metricLokiAnswer, run metricHandlerRun) (metricDiff, metricOutcome) {
	var out metricOutcome
	if pipelineError(loki) && run.status == http.StatusBadRequest {
		out.pipeline = true
		series := namedSeries(run.body)
		if loki.FirstStep != nil && series != "" {
			for _, s := range loki.FirstStep.Series {
				if s == series {
					out.firstStep = true
				}
			}
		}
		if a := answerNaming(loki, series); a != nil && series != "" {
			out.sameSeriesSame = sameCompleteError(*a, run)
		}
	}
	// A pipeline error is Loki's only when the series the proxy names fails at Loki's first failing step and its
	// complete answer is Loki's answer naming that series.
	accepted := func(d metricDiff) bool {
		return exactMatch(d) && (!out.pipeline || (out.firstStep && out.sameSeriesSame))
	}
	d := compareOneMetricAnswer(loki, run)
	if accepted(d) {
		if d.floatChoice {
			out.choice = choiceFloatOrder
		} else {
			out.paired = true
		}
		return d, out
	}
	for _, c := range loki.Choices {
		if dc := compareOneMetricAnswer(c.answer(), run); accepted(dc) {
			out.choice = c.Kind
			return dc, out
		}
	}
	if len(d.classes) > 0 && rankTieProven(rankAtRoot(q), loki, loki.Operand, run.status, run.body) {
		out.rankTie = true
		return metricDiff{classes: map[string]string{}}, out
	}
	best := d
	for _, c := range loki.Choices {
		if dc := compareOneMetricAnswer(c.answer(), run); nearer(dc, best) {
			best = dc
		}
	}
	if len(best.classes) == 0 && out.pipeline {
		best = metricDiff{classes: map[string]string{}}
		best.add("writes another error text", "the named series is no series of Loki's first failing step with Loki's answer")
	}
	return best, out
}

// nearer orders comparisons: fewer classes, then a value equal only within the float tolerance after an exact one, then
// the class names.
func nearer(a, b metricDiff) bool {
	if len(a.classes) != len(b.classes) {
		return len(a.classes) < len(b.classes)
	}
	if a.float != b.float {
		return !a.float
	}
	return strings.Join(sortedKeysOf(a.classes), "\x00") < strings.Join(sortedKeysOf(b.classes), "\x00")
}

// withPrimary is loki with the answer at index i of lokiAnswers as the primary and the others as choices.
func withPrimary(loki metricLokiAnswer, i int) metricLokiAnswer {
	if i == 0 {
		return loki
	}
	c := loki.Choices[i-1]
	out := loki
	out.Status, out.Body, out.Error, out.HTTP = c.Status, c.Body, c.Error, c.HTTP
	out.Choices = nil
	for j, a := range lokiAnswers(loki) {
		if j == i {
			continue
		}
		kind := c.Kind
		if j > 0 {
			kind = loki.Choices[j-1].Kind
		}
		out.Choices = append(out.Choices, metricLokiChoice{Kind: kind, Status: a.Status, Body: a.Body, Error: a.Error, HTTP: a.HTTP})
	}
	return out
}

// pickIndependent reports whether a run's classes are the same whichever recorded answer is the primary.
func pickIndependent(q string, loki metricLokiAnswer, run metricHandlerRun) bool {
	d0, _ := compareMetricLoki(q, loki, run)
	for i := 1; i <= len(loki.Choices); i++ {
		d, _ := compareMetricLoki(q, withPrimary(loki, i), run)
		if strings.Join(sortedKeysOf(d.classes), "\x00") != strings.Join(sortedKeysOf(d0.classes), "\x00") || d.float != d0.float {
			return false
		}
	}
	return true
}

// ---- recording ----

// lokiCell is one request of one query of a recording.
type lokiCell struct {
	q   int
	req metricRequest
}

// engineRound asks Loki's engine every request of build (per cell, the requests and their ids), over each query's data.
func engineRound(t *testing.T, queries []metricQuery, cells []lokiCell, build func(c lokiCell, i int) []oraclerun.EngineRequest) map[string]oraclerun.EngineAnswer {
	t.Helper()
	byQuery := map[int][]oraclerun.EngineRequest{}
	var order []int
	for i, c := range cells {
		reqs := build(c, i)
		if len(reqs) == 0 {
			continue
		}
		if c.req.drilldown {
			// The cell's request is Drilldown's: Loki answers it with Drilldown's tag, as the primary recording does.
			for k := range reqs {
				reqs[k].QueryTags = metricDrilldownTags
			}
		}
		if _, ok := byQuery[c.q]; !ok {
			order = append(order, c.q)
		}
		byQuery[c.q] = append(byQuery[c.q], reqs...)
	}
	if len(order) == 0 {
		return map[string]oraclerun.EngineAnswer{}
	}
	sets := make([]oraclerun.EngineDataSet, 0, len(order))
	for _, q := range order {
		sets = append(sets, oraclerun.EngineDataSet{Streams: queries[q].fix.lokiStreams(), Requests: byQuery[q], MaxSeries: queries[q].maxSeries, IngestNames: queries[q].fix.IngestNames})
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), sets)
	if err != nil {
		t.Fatal(err)
	}
	return answers
}

func engineAnswer(a oraclerun.EngineAnswer) metricLokiAnswer {
	return metricLokiAnswer{Status: a.Status, Body: a.Body, Error: a.Error, HTTP: a.HTTP}
}

// sameLokiAnswer is two answers with the same status, error text and body.
func sameLokiAnswer(a, b metricLokiAnswer) bool {
	return a.Status == b.Status && a.Error == b.Error && string(a.Body) == string(b.Body)
}

// answerKey is an answer's identity among identical requests' answers.
func answerKey(a metricLokiAnswer) string {
	k := strconv.Itoa(a.Status) + "\x00" + a.Error + "\x00" + string(a.Body)
	if a.HTTP != nil {
		k += "\x00" + strconv.Itoa(a.HTTP.Status) + "\x00" + a.HTTP.ContentType + "\x00" + a.HTTP.Body
	}
	return k
}

// prefixForm is a range request's form ending at the grid point i steps after its start.
func prefixForm(form url.Values, i int) (url.Values, time.Time, error) {
	start, err := time.Parse(time.RFC3339Nano, form.Get("start"))
	if err != nil {
		return nil, time.Time{}, err
	}
	step, err := stepOf(form.Get("step"))
	if err != nil {
		return nil, time.Time{}, err
	}
	out := url.Values{}
	for k, v := range form {
		out[k] = append([]string(nil), v...)
	}
	end := start.Add(time.Duration(i) * step)
	out.Set("end", end.Format(time.RFC3339Nano))
	return out, end, nil
}

// stepOf reads a step as metricRequests writes it: whole seconds or a duration in milliseconds.
func stepOf(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "ms") {
		return time.ParseDuration(s)
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return time.Duration(n) * time.Second, err
}

// gridSteps is the number of grid points of a range request (the last one is its end).
func gridSteps(form url.Values) (int, error) {
	start, err1 := time.Parse(time.RFC3339Nano, form.Get("start"))
	end, err2 := time.Parse(time.RFC3339Nano, form.Get("end"))
	step, err3 := stepOf(form.Get("step"))
	if err1 != nil || err2 != nil || err3 != nil || step <= 0 {
		return 0, fmt.Errorf("range form %v: %v %v %v", form, err1, err2, err3)
	}
	return int(end.Sub(start)/step) + 1, nil
}

func unixSeconds(t time.Time) string {
	return strconv.FormatFloat(float64(t.UnixMilli())/1000, 'f', -1, 64)
}

// recordLokiChoices completes recs with what makes the comparison independent of Loki's random choices (see the top
// of this file): every request is asked again metricDraws times; a pipeline error gets its first failing step, the
// series Loki names there and one complete answer per series it names; a ranking with a cut at the root gets Loki's
// answer to its operand; other answers that differ only in the last digits of a float are kept as choices. Any other
// difference among identical requests fails the recording: it is no random choice the comparison accepts.
func recordLokiChoices(t *testing.T, queries []metricQuery, recs []*metricRecord, errorsOnly bool) {
	t.Helper()
	draws := metricDraws()
	var cells []lokiCell
	for i, mq := range queries {
		for _, r := range mq.reqs {
			cells = append(cells, lokiCell{i, r})
		}
	}
	primary := func(c lokiCell) metricLokiAnswer { return recs[c.q].Loki[c.req.kind] }
	// errorsOnly (lokiErrorChoices): only the pipeline errors get draws, a first failing step and their complete wire
	// answers; no other answer's draws and no ranking's operand are recorded.
	inScope := func(i int) bool { return !errorsOnly || pipelineError(primary(cells[i])) }
	id := func(i int, tag string, d int) string { return strconv.Itoa(i) + "/" + tag + "/" + strconv.Itoa(d) }
	// distinct answers of every cell's identical requests, by key, in the order first seen.
	type drawn struct {
		keys    []string
		answers map[string]metricLokiAnswer
		n       int
	}
	add := func(dr *drawn, a metricLokiAnswer) {
		if dr.answers == nil {
			dr.answers = map[string]metricLokiAnswer{}
		}
		k := answerKey(a)
		if _, ok := dr.answers[k]; !ok {
			dr.keys = append(dr.keys, k)
			dr.answers[k] = a
		}
		dr.n++
	}
	full := make([]drawn, len(cells))
	// drawRounds asks every cell's request (form at) again until the cell has want answers, at most 16 per cell and
	// round: one engine run per round keeps the answers of a round in memory.
	drawRounds := func(want func(i int) int, have func(i int) int, form func(c lokiCell, i int) (url.Values, bool), collect func(i int, a metricLokiAnswer)) {
		const batch = 16
		for {
			pending := false
			ans := engineRound(t, queries, cells, func(c lokiCell, i int) []oraclerun.EngineRequest {
				n := min(want(i)-have(i), batch)
				if n <= 0 {
					return nil
				}
				f, instant := form(c, i)
				pending = true
				reqs := make([]oraclerun.EngineRequest, 0, n)
				for d := 0; d < n; d++ {
					reqs = append(reqs, oraclerun.EngineRequest{ID: id(i, "draw", d), Instant: instant, Form: f.Encode()})
				}
				return reqs
			})
			if !pending {
				return
			}
			for i := range cells {
				for d := 0; ; d++ {
					a, ok := ans[id(i, "draw", d)]
					if !ok {
						break
					}
					collect(i, engineAnswer(a))
				}
			}
		}
	}
	itself := func(c lokiCell, _ int) (url.Values, bool) { return c.req.form, c.req.instant }
	ask := func(want func(i int) int) {
		drawRounds(want, func(i int) int { return full[i].n }, itself, func(i int, a metricLokiAnswer) { add(&full[i], a) })
	}
	// Every cell: 16 identical requests show whether Loki varies; a pipeline error and a cell that varies get draws.
	const probe = 16
	ask(func(i int) int {
		if !inScope(i) {
			return 0
		}
		return probe
	})
	ask(func(i int) int {
		if !inScope(i) {
			return 0
		}
		if pipelineError(primary(cells[i])) || len(full[i].keys) > 1 || !sameLokiAnswer(full[i].answers[full[i].keys[0]], primary(cells[i])) {
			return draws
		}
		return probe
	})
	// The pipeline errors: the first failing step on the request's grid, by halving the grid points between the
	// request's start and end (the request ending at a grid point fails exactly when a step up to it fails).
	var errCells []int
	for i, c := range cells {
		if pipelineError(primary(c)) {
			errCells = append(errCells, i)
		}
	}
	first := map[int]*metricFirstStep{}
	firstIndex := map[int]int{}
	lo, hi := map[int]int{}, map[int]int{}
	for _, i := range errCells {
		c := cells[i]
		if c.req.instant {
			ts, err := strconv.ParseInt(c.req.form.Get("time"), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			first[i] = &metricFirstStep{Step: strconv.FormatInt(ts, 10)}
			continue
		}
		n, err := gridSteps(c.req.form)
		if err != nil {
			t.Fatal(err)
		}
		lo[i], hi[i] = 0, n-1
	}
	fails := func(a oraclerun.EngineAnswer) bool { return pipelineError(engineAnswer(a)) }
	for {
		active := false
		ans := engineRound(t, queries, cells, func(c lokiCell, i int) []oraclerun.EngineRequest {
			h, ok := hi[i]
			if !ok || lo[i] >= h {
				return nil
			}
			active = true
			form, _, err := prefixForm(c.req.form, (lo[i]+h)/2)
			if err != nil {
				t.Fatal(err)
			}
			return []oraclerun.EngineRequest{{ID: id(i, "half", 0), Form: form.Encode()}}
		})
		if !active {
			break
		}
		for i := range hi {
			a, ok := ans[id(i, "half", 0)]
			if !ok {
				continue
			}
			if mid := (lo[i] + hi[i]) / 2; fails(a) {
				hi[i] = mid
			} else {
				lo[i] = mid + 1
			}
		}
	}
	// The step found: the request ending one step earlier must answer 200, the one ending at the step the error.
	check := engineRound(t, queries, cells, func(c lokiCell, i int) []oraclerun.EngineRequest {
		h, ok := hi[i]
		if !ok {
			return nil
		}
		at, _, err := prefixForm(c.req.form, h)
		if err != nil {
			t.Fatal(err)
		}
		reqs := []oraclerun.EngineRequest{{ID: id(i, "at", 0), Form: at.Encode()}}
		if h > 0 {
			before, _, _ := prefixForm(c.req.form, h-1)
			reqs = append(reqs, oraclerun.EngineRequest{ID: id(i, "before", 0), Form: before.Encode()})
		}
		return reqs
	})
	for i, h := range hi {
		c := cells[i]
		if !fails(check[id(i, "at", 0)]) {
			t.Fatalf("%s %s: the request ending at the first failing grid point %d answers %d %q", queries[c.q].q, c.req.kind, h, check[id(i, "at", 0)].Status, check[id(i, "at", 0)].Error)
		}
		_, end, _ := prefixForm(c.req.form, h)
		fs := &metricFirstStep{Step: unixSeconds(end)}
		if h > 0 {
			b := check[id(i, "before", 0)]
			if b.Status != http.StatusOK {
				t.Fatalf("%s %s: the request ending one step before the first failing step answers %d %q", queries[c.q].q, c.req.kind, b.Status, b.Error)
			}
			fs.Before = b.Status
		}
		first[i] = fs
		firstIndex[i] = h
	}
	// The series Loki names at the first failing step: the request ending there, asked again and again, until its
	// series and the series the request itself names (both from the same number of requests) are the same set.
	stepDraws := map[int]*drawn{}
	for _, i := range errCells {
		stepDraws[i] = &drawn{}
	}
	named := func(dr *drawn) map[string]bool {
		out := map[string]bool{}
		for _, k := range dr.keys {
			out[namedSeries(dr.answers[k].Error)] = true
		}
		return out
	}
	sameSet := func(a, b map[string]bool) bool {
		if len(a) != len(b) {
			return false
		}
		for k := range a {
			if !b[k] {
				return false
			}
		}
		return true
	}
	target := map[int]int{}
	for _, i := range errCells {
		target[i] = draws
	}
	atStep := func(c lokiCell, i int) (url.Values, bool) {
		if c.req.instant {
			return c.req.form, true
		}
		form, _, err := prefixForm(c.req.form, firstIndex[i])
		if err != nil {
			t.Fatal(err)
		}
		return form, false
	}
	for {
		drawRounds(func(i int) int {
			if _, ok := stepDraws[i]; ok {
				return target[i]
			}
			return 0
		}, func(i int) int {
			if dr, ok := stepDraws[i]; ok {
				return dr.n
			}
			return 0
		}, atStep, func(i int, a metricLokiAnswer) {
			if !pipelineError(a) {
				c := cells[i]
				t.Fatalf("%s %s: the request ending at the first failing step answered %d %q", queries[c.q].q, c.req.kind, a.Status, a.Error)
			}
			add(stepDraws[i], a)
		})
		grow := false
		for _, i := range errCells {
			if sameSet(named(stepDraws[i]), named(&full[i])) {
				continue
			}
			if target[i] >= metricDrawsMax {
				c := cells[i]
				t.Errorf("%s %s: after %d identical requests the request names %v and the request ending at its first failing step %v",
					queries[c.q].q, c.req.kind, target[i], sortedSet(named(&full[i])), sortedSet(named(stepDraws[i])))
				continue
			}
			target[i] *= 2
			grow = true
		}
		if !grow {
			break
		}
		ask(func(i int) int {
			if _, ok := stepDraws[i]; ok {
				return target[i]
			}
			return full[i].n
		})
	}
	for _, i := range errCells {
		first[i].Series = sortedSet(named(stepDraws[i]))
		first[i].Draws = stepDraws[i].n
	}
	// The operand of every ranking at the root: a cell whose draws all keep one series may keep another in a later
	// recording or on another platform, and only the operand proves that a tie.
	operandOf := map[int]*logql.VectorAggregation{}
	for i, c := range cells {
		if r := rankAtRoot(queries[c.q].q); r != nil && !errorsOnly {
			operandOf[i] = r
		}
	}
	operands := engineRound(t, queries, cells, func(c lokiCell, i int) []oraclerun.EngineRequest {
		r, ok := operandOf[i]
		if !ok {
			return nil
		}
		form := url.Values{}
		for k, v := range c.req.form {
			form[k] = append([]string(nil), v...)
		}
		form.Set("query", r.Inner.String())
		var reqs []oraclerun.EngineRequest
		for d := 0; d < 4; d++ {
			reqs = append(reqs, oraclerun.EngineRequest{ID: id(i, "operand", d), Instant: c.req.instant, Form: form.Encode()})
		}
		return reqs
	})
	// Every cell's answers: the primary must be one of them, and each other answer a random choice proven here.
	for i, c := range cells {
		mq := queries[c.q]
		p := primary(c)
		dr := full[i]
		var operand json.RawMessage
		if _, ok := operandOf[i]; ok {
			a0 := operands[id(i, "operand", 0)]
			same := a0.Status == http.StatusOK
			for d := 1; d < 4 && same; d++ {
				same = sameLokiAnswer(engineAnswer(operands[id(i, "operand", d)]), engineAnswer(a0))
			}
			if same {
				operand = a0.Body
			}
		}
		// The primary takes its complete wire answer from the identical request that answered it.
		if p.HTTP == nil {
			for _, k := range dr.keys {
				if a := dr.answers[k]; sameLokiAnswer(a, p) {
					p.HTTP = a.HTTP
					break
				}
			}
		}
		var choices []metricLokiChoice
		ranked, sorted := planRankings(mq.q)
		for _, k := range dr.keys {
			a := dr.answers[k]
			if sameLokiAnswer(a, p) {
				continue
			}
			switch {
			case pipelineError(p) && pipelineError(a) && errorSeriesOnly(p.Error, a.Error):
				choices = append(choices, metricLokiChoice{Kind: choiceErrorSeries, Status: a.Status, Body: a.Body, Error: a.Error, HTTP: a.HTTP})
			case ranked && rankTieProven(operandOf[i], p, operand, a.Status, string(a.Body)):
				// A tie at the cut: proven by the operand, which the record keeps; the answer itself is not kept.
			case ranked && operandOf[i] == nil && rankedTieOnly(p, metricHandlerRun{status: a.Status, body: string(a.Body)}):
				// A ranking under a wrapper (label_replace) the operand proof does not reach: the same values kept at
				// every step, another of the samples tied at the cut (the comparisons that read it: rankedTieOnly).
			case mq.plan != nil && (aggregatedUnderCalls(mq.plan) || labelReplacedRange(mq.plan)) && sameSamplesAtEachStep(p, metricHandlerRun{status: a.Status, body: string(a.Body)}):
				// Several series of an aggregation one label set under calls: Loki writes their samples in the order of a
				// Go map (the comparisons that read it: sameSamplesAtEachStep).
			case sorted && p.Status == http.StatusOK && reorderedTie(p.Body, a.Body):
				// A reordered tie of sort or sort_desc: the comparison reads series by their labels.
			case floatOrderOnly(p, a):
				p.FloatValues = addFloatValues(p.FloatValues, p, a)
			case p.Status == http.StatusOK && a.Status == http.StatusOK && sameLogEntries(p.Body, a.Body):
				// A log answer whose streams or entries come in another order: the comparison reads the entries by
				// timestamp and line with their labels (logDiffOf), so the answer itself is not kept.
			default:
				t.Errorf("%s %s: Loki answers identical requests otherwise than by a random choice the comparison accepts: %d %.300q, primary %d %.300q",
					mq.q, c.req.kind, a.Status, string(a.Body)+a.Error, p.Status, string(p.Body)+p.Error)
			}
		}
		p.Choices = choices
		if len(dr.keys) > 1 || len(choices) > 0 {
			p.Draws = dr.n
		}
		if fs, ok := first[i]; ok {
			p.FirstStep = fs
			for _, a := range lokiAnswers(p) {
				if !first[i].has(namedSeries(a.Error)) {
					t.Errorf("%s %s: Loki names %s, not a series of its first failing step %v", mq.q, c.req.kind, namedSeries(a.Error), fs.Series)
				}
				if a.HTTP == nil {
					t.Errorf("%s %s: no complete wire answer for %.120q", mq.q, c.req.kind, a.Error)
				}
			}
		}
		if operand != nil {
			p.Operand = operand
		}
		recs[c.q].Loki[c.req.kind] = p
	}
}

// sameLogEntries reports two log answers with the same entries (timestamp and line), each with the same labels.
func sameLogEntries(a, b []byte) bool {
	ea, err := logAnswerEntries(a)
	if err != nil || len(ea) == 0 {
		return false
	}
	eb, err := logAnswerEntries(b)
	return err == nil && maps.Equal(ea, eb)
}

// has reports a series of the first failing step.
func (f *metricFirstStep) has(series string) bool {
	for _, s := range f.Series {
		if s == series {
			return true
		}
	}
	return false
}

// ---- recordings kept across a new recording ----

// lokiChoiceOnly reports a new Loki answer that differs from the recorded one (a record's primary with its choices,
// first step and operand) only by a random choice the comparison accepts: it equals the primary or a recorded choice,
// or it is a pipeline error naming a series of the recorded first failing step, a tie the recorded operand proves, a
// reordered sort tie, or another float order the recorded choices already show.
func lokiChoiceOnly(q string, recorded, fresh metricLokiAnswer) (string, bool) {
	for _, a := range lokiAnswers(recorded) {
		if sameLokiAnswer(a, fresh) {
			return "", true
		}
	}
	if pipelineError(recorded) && pipelineError(fresh) && recorded.FirstStep != nil && recorded.FirstStep.has(namedSeries(fresh.Error)) &&
		errorSeriesOnly(recorded.Error, fresh.Error) {
		return choiceErrorSeries, true
	}
	if rankTieProven(rankAtRoot(q), recorded, recorded.Operand, fresh.Status, string(fresh.Body)) {
		return "rank tie", true
	}
	if _, sorted := planRankings(q); sorted && recorded.Status == http.StatusOK && reorderedTie(recorded.Body, fresh.Body) {
		return "sort tie", true
	}
	if len(recorded.FloatValues) > 0 && floatOrderOnly(recorded, fresh) {
		return choiceFloatOrder, true
	}
	return "", false
}

// lokiChoiceDifference reports a live record that differs from the committed one only in Loki's random choices: the
// same inputs and VictoriaLogs answers, and Loki's answers held by lokiChoicesHold.
func lokiChoiceDifference(t *testing.T, live, committed *metricRecord) bool {
	t.Helper()
	if live == nil || committed == nil || live.Inputs != committed.Inputs {
		return false
	}
	a, b := live.stored(), committed.stored()
	a.Loki, b.Loki = nil, nil
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb) && lokiChoicesHold(t, live, committed)
}

// lokiChoicesHold reports a live record whose Loki answers are the committed record's up to the random choices it holds:
// per request every live answer is one lokiChoiceOnly accepts, a series it names or a float order it shows is one the
// committed record holds an answer for (the recorded sets are complete), and the first failing step and the ranking's
// operand are the same.
func lokiChoicesHold(t *testing.T, live, committed *metricRecord) bool {
	t.Helper()
	if live == nil || committed == nil || live.Inputs != committed.Inputs || len(live.Loki) != len(committed.Loki) {
		return false
	}
	for kind, l := range live.Loki {
		c, ok := committed.Loki[kind]
		if !ok {
			return false
		}
		for _, x := range lokiAnswers(l) {
			how, ok := lokiChoiceOnly(live.Q, c, x)
			if !ok {
				t.Logf("%s %s: Loki answers %d %.200q, which is no recorded choice", live.Q, kind, x.Status, string(x.Body)+x.Error)
				return false
			}
			if how == choiceFloatOrder && len(floatPointsLacking(c, x, nil)) > 0 {
				t.Logf("%s %s: Loki sums to values the record lacks (%s): record it again (LVP_METRIC_DIFF_RECORD=full)", live.Q, kind, strings.Join(floatPointsLacking(c, x, nil), ", "))
				return false
			}
			if pipelineError(x) && answerNaming(c, namedSeries(x.Error)) == nil {
				t.Logf("%s %s: Loki names %s, which the record holds no answer for: record it again (LVP_METRIC_DIFF_RECORD=full)", live.Q, kind, namedSeries(x.Error))
				return false
			}
		}
		if lacking := floatPointsLacking(c, metricLokiAnswer{}, l.FloatValues); len(lacking) > 0 {
			t.Logf("%s %s: Loki sums to values the record lacks (%s): record it again (LVP_METRIC_DIFF_RECORD=full)", live.Q, kind, strings.Join(lacking, ", "))
			return false
		}
		if (l.FirstStep == nil) != (c.FirstStep == nil) {
			return false
		}
		if l.FirstStep != nil {
			if l.FirstStep.Step != c.FirstStep.Step || l.FirstStep.Before != c.FirstStep.Before {
				return false
			}
			for _, s := range l.FirstStep.Series {
				if !c.FirstStep.has(s) {
					t.Logf("%s %s: Loki names %s at the first failing step, which the record lacks: record it again (LVP_METRIC_DIFF_RECORD=full)", live.Q, kind, s)
					return false
				}
			}
		}
		if len(l.Operand) > 0 && len(c.Operand) > 0 && string(l.Operand) != string(c.Operand) {
			return false
		}
	}
	return true
}

// keepLokiChoices merges a new recording's Loki answers into the committed record's for the same inputs: where the new
// answer is a random choice the committed record accepts, the committed primary stays (with its complete wire answer
// from the new identical requests), and the choices and first-step series are the union of both recordings (each a
// proven random choice). Any other new answer replaces the committed one. It returns how many answers changed.
func keepLokiChoices(t *testing.T, fresh, committed *metricRecord) int {
	t.Helper()
	if committed == nil || committed.Inputs != fresh.Inputs {
		return 0
	}
	changed := 0
	for kind, f := range fresh.Loki {
		c, ok := committed.Loki[kind]
		if !ok {
			continue
		}
		how, ok := lokiChoiceOnly(fresh.Q, f, c)
		if !ok {
			changed++
			t.Logf("Loki answers %s %s otherwise than the committed record: the new answer is kept", fresh.Q, kind)
			continue
		}
		// The committed primary must be an answer the new identical requests gave (its wire answer is theirs), or a
		// 200 answer the new ones prove another random choice of (a tie the operand proves, another order of a sort
		// tie, another float order): those are not kept as choices, so a new recording would otherwise move them.
		var primary *metricLokiAnswer
		for _, a := range lokiAnswers(f) {
			if sameLokiAnswer(a, c) {
				primary = &a
				break
			}
		}
		if primary == nil && c.Status == http.StatusOK && f.Status == http.StatusOK && how != "" && how != choiceErrorSeries {
			primary = &metricLokiAnswer{Status: c.Status, Body: c.Body}
		}
		if primary == nil {
			continue
		}
		merged := f
		merged.Status, merged.Body, merged.Error, merged.HTTP = primary.Status, primary.Body, primary.Error, primary.HTTP
		merged.Choices = nil
		seen := map[string]bool{answerKey(merged): true}
		all := append(lokiAnswers(f), lokiAnswers(c)[1:]...)
		kinds := append([]metricLokiChoice{{}}, f.Choices...)
		kinds = append(kinds, c.Choices...)
		for j, a := range all {
			if a.HTTP == nil && a.Status != http.StatusOK {
				continue
			}
			if seen[answerKey(a)] || sameLokiAnswer(a, merged) {
				continue
			}
			seen[answerKey(a)] = true
			kind := kinds[j].Kind
			if j == 0 {
				switch {
				case pipelineError(a):
					kind = choiceErrorSeries
				default:
					// Another float order is kept as values per point (below), a tie by the operand.
					continue
				}
			}
			merged.Choices = append(merged.Choices, metricLokiChoice{Kind: kind, Status: a.Status, Body: a.Body, Error: a.Error, HTTP: a.HTTP})
		}
		sort.SliceStable(merged.Choices, func(i, j int) bool {
			return answerKey(merged.Choices[i].answer()) < answerKey(merged.Choices[j].answer())
		})
		if f.FirstStep != nil && c.FirstStep != nil {
			fs := *f.FirstStep
			set := map[string]bool{}
			for _, s := range append(append([]string(nil), f.FirstStep.Series...), c.FirstStep.Series...) {
				set[s] = true
			}
			fs.Series = sortedSet(set)
			fs.Draws = f.FirstStep.Draws + c.FirstStep.Draws
			merged.FirstStep = &fs
		}
		// The float values of both recordings, and the new primary's own where it is another float order.
		merged.FloatValues = nil
		for _, src := range []metricLokiAnswer{f, c} {
			for key, points := range src.FloatValues {
				for ts, values := range points {
					for _, v := range values {
						merged.FloatValues = addFloatValue(merged.FloatValues, key, ts, v)
					}
				}
			}
		}
		if !sameLokiAnswer(f, merged) && floatOrderOnly(merged, f) {
			merged.FloatValues = addFloatValues(merged.FloatValues, merged, f)
		}
		if f.Draws > 0 || c.Draws > 0 {
			merged.Draws = f.Draws + c.Draws
		}
		fresh.Loki[kind] = merged
	}
	return changed
}

// metricRecordVersions reports the VictoriaLogs versions a record holds that diffProfiles does not name, and those it
// names that the record lacks.
func metricRecordVersions(r *metricRecord) (stale, missing []string) {
	want := map[string]bool{}
	for _, p := range diffProfiles() {
		want[p.version] = true
	}
	for v := range r.VL {
		if !want[v] {
			stale = append(stale, v)
		}
	}
	for v := range want {
		if _, ok := r.VL[v]; !ok {
			missing = append(missing, v)
		}
	}
	sort.Strings(stale)
	sort.Strings(missing)
	return stale, missing
}

// TestMetricAnswersHoldTheDiffVersions holds the recording to the VictoriaLogs versions of diffProfiles: a record that
// keeps answers of another version (a version bump that recorded only the missing rows) fails, so a bump records every
// row again.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func TestMetricAnswersHoldTheDiffVersions(t *testing.T) {
	recs := readMetricAnswers(t)
	bad := 0
	for _, r := range recs {
		stale, missing := metricRecordVersions(r)
		if len(stale) > 0 || len(missing) > 0 {
			if bad++; bad <= 5 {
				t.Errorf("%s holds VictoriaLogs answers of %v and lacks %v; diffProfiles names %v", r.Q, stale, missing, profileVersions())
			}
		}
	}
	if bad > 0 {
		t.Fatalf("%d of %d records hold other VictoriaLogs versions than diffProfiles: record them again with LVP_RUN_ORACLES=1", bad, len(recs))
	}
}

func profileVersions() []string {
	var out []string
	for _, p := range diffProfiles() {
		out = append(out, p.version)
	}
	return out
}

// spliceLokiPrimaries is the control of the known lists' independence from Loki's random choices
// (LVP_METRIC_DIFF_LOKI_FROM names another recording): each request's primary Loki answer becomes the other recording's
// answer for the same inputs, everything else stays. The replay must then give the same known lists (both are checked
// as usual) whichever recording's pick is the primary. An answer the record does not hold among its choices is
// counted and replaces the primary without the record's choices: it is then compared as it stands.
func spliceLokiPrimaries(t *testing.T, answers, other map[string]*metricRecord) {
	t.Helper()
	spliced, held, floats, lackingPoints, foreign, unproven, otherInputs := 0, 0, 0, 0, 0, 0, 0
	for q, r := range answers {
		o := other[q]
		if o == nil || o.Inputs != r.Inputs {
			otherInputs++
			continue
		}
		for kind, a := range r.Loki {
			x, ok := o.Loki[kind]
			if !ok {
				continue
			}
			spliced++
			found := false
			for i, y := range lokiAnswers(a) {
				if sameLokiAnswer(x, y) {
					r.Loki[kind] = withPrimary(a, i)
					found = true
					break
				}
			}
			if found {
				held++
				continue
			}
			if len(a.Choices) == 0 && floatOrderOnly(a, x) {
				if lacking := floatPointsLacking(a, x, nil); len(lacking) > 0 {
					lackingPoints += len(lacking)
					t.Logf("%s %s: the other recording sums to values this record lacks: %s", q, kind, strings.Join(lacking, ", "))
				}
				// Another float order: the record as it would be had it drawn this answer first, which keeps the
				// values of its own answer for the points where the two differ.
				held++
				values := addFloatValues(nil, x, a)
				for key, points := range a.FloatValues {
					for ts, vs := range points {
						for _, v := range vs {
							values = addFloatValue(values, key, ts, v)
						}
					}
				}
				a.Status, a.Body, a.Error, a.HTTP, a.FloatValues = x.Status, x.Body, x.Error, x.HTTP, values
				r.Loki[kind] = a
				floats++
				continue
			}
			foreign++
			how, proven := lokiChoiceOnly(q, a, x)
			if !proven {
				unproven++
				how = "no proven choice"
			}
			t.Logf("%s %s: the other recording's answer is no answer this record holds (%s): %d %.200q", q, kind, how, x.Status, string(x.Body)+x.Error)
			a.Status, a.Body, a.Error, a.HTTP, a.Choices = x.Status, x.Body, x.Error, x.HTTP, nil
			r.Loki[kind] = a
		}
	}
	t.Logf("control: %d answers taken from the other recording (%d among the record's answers, %d of them another float order; %d not, %d of them no proven choice), %d records of other inputs; %d point values the record lacks",
		spliced, held, floats, foreign, unproven, otherInputs, lackingPoints)
}

// pipelineObservation is one run where Loki's recorded answer is a pipeline error and the proxy answers 400: the
// unrestricted request, the digests of both raw answers (status, Content-Type and body), the series each names, and the
// three verdicts kept apart.
type pipelineObservation struct {
	Profile, Kind, Query, Form string
	LokiDigest, ProxyDigest    string
	LokiSeries, ProxySeries    string
	FirstStep                  string
	FirstStepSeries            int
	Paired, Member, SameSeries bool
	Accepted                   bool
}

func observePipelineError(profile string, mr metricRequest, mq metricQuery, loki metricLokiAnswer, run metricHandlerRun, how metricOutcome, accepted bool) pipelineObservation {
	o := pipelineObservation{Profile: profile, Kind: mr.kind, Query: mq.q, Form: mr.form.Encode(),
		ProxyDigest: shortHash(strconv.Itoa(run.status) + "\x00" + run.header.Get("Content-Type") + "\x00" + run.body),
		LokiSeries:  namedSeries(loki.Error), ProxySeries: namedSeries(run.body),
		Paired: sameCompleteError(loki, run), Member: how.firstStep, SameSeries: how.sameSeriesSame, Accepted: accepted}
	if loki.HTTP != nil {
		o.LokiDigest = shortHash(strconv.Itoa(loki.HTTP.Status) + "\x00" + loki.HTTP.ContentType + "\x00" + loki.HTTP.Body)
	}
	if loki.FirstStep != nil {
		o.FirstStep, o.FirstStepSeries = loki.FirstStep.Step, len(loki.FirstStep.Series)
	}
	return o
}

// addFloatValues adds to values the points of a where its value differs from p's (another order of a float sum).
func addFloatValues(values map[string]map[string][]string, p, a metricLokiAnswer) map[string]map[string][]string {
	pr, err1 := decodeMetricBody(p.Body)
	ar, err2 := decodeMetricBody(a.Body)
	if err1 != nil || err2 != nil {
		return values
	}
	for key, s := range ar.series {
		for ts, v := range s.points {
			if pr.series[key].points[ts] != v {
				values = addFloatValue(values, key, ts, v)
			}
		}
	}
	return values
}

// addFloatValue adds one value of a point, once, keeping the values sorted.
func addFloatValue(values map[string]map[string][]string, key, ts, v string) map[string]map[string][]string {
	if values == nil {
		values = map[string]map[string][]string{}
	}
	if values[key] == nil {
		values[key] = map[string][]string{}
	}
	if !slices.Contains(values[key][ts], v) {
		values[key][ts] = append(values[key][ts], v)
		sort.Strings(values[key][ts])
	}
	return values
}

// floatPointsLacking lists the points (series, timestamp and value) where x, or values, holds a value that is neither
// rec's nor one of its FloatValues: a float order the record has not seen.
func floatPointsLacking(rec, x metricLokiAnswer, values map[string]map[string][]string) []string {
	if len(x.Body) == 0 && len(values) == 0 {
		return nil
	}
	pr, err := decodeMetricBody(rec.Body)
	if err != nil {
		return []string{"an undecodable record"}
	}
	held := func(key, ts, v string) bool {
		return pr.series[key].points[ts] == v || slices.Contains(rec.FloatValues[key][ts], v)
	}
	var out []string
	if len(x.Body) > 0 {
		xr, err := decodeMetricBody(x.Body)
		if err != nil {
			return []string{"an undecodable answer"}
		}
		for key, s := range xr.series {
			for ts, v := range s.points {
				if !held(key, ts, v) {
					out = append(out, fmt.Sprintf("{%s} at %s: %s", key, ts, v))
				}
			}
		}
	}
	for key, points := range values {
		for ts, vs := range points {
			for _, v := range vs {
				if !held(key, ts, v) {
					out = append(out, fmt.Sprintf("{%s} at %s: %s", key, ts, v))
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

// liveDifference names, per side, what a live record changed against the committed one: the inputs, each Loki answer
// (its digest both ways, and whether the comparison proves it a random choice) and each VictoriaLogs answer (digests,
// and requests one side sent the other did not). A digest is of the status, the Content-Type and every body byte.
func liveDifference(live, committed *metricRecord) []string {
	if committed == nil {
		return []string{"  no committed record"}
	}
	var out []string
	if live.Inputs != committed.Inputs {
		out = append(out, fmt.Sprintf("  inputs: live %s, recorded %s", live.Inputs, committed.Inputs))
	}
	digest := func(a metricLokiAnswer) string {
		b, _ := json.Marshal(a)
		return shortHash(string(b))
	}
	for _, kind := range sortedKeysOf(live.Loki) {
		l, c := live.Loki[kind], committed.Loki[kind]
		if digest(l) == digest(c) {
			continue
		}
		how, ok := lokiChoiceOnly(live.Q, c, l)
		verdict := "no proven random choice"
		if ok {
			verdict = "a proven random choice (" + how + ")"
			if how == "" {
				verdict = "a recorded answer"
			}
		}
		out = append(out, fmt.Sprintf("  Loki %s: live %s (%d, body %s), recorded %s (%d, body %s): %s", kind,
			digest(l), l.Status, shortHash(string(l.Body)+l.Error), digest(c), c.Status, shortHash(string(c.Body)+c.Error), verdict))
		if !ok {
			for _, part := range []struct {
				name string
				a, b string
			}{{"first step", fmt.Sprint(l.FirstStep), fmt.Sprint(c.FirstStep)}, {"operand", string(l.Operand), string(c.Operand)}, {"float values", fmt.Sprint(l.FloatValues), fmt.Sprint(c.FloatValues)}} {
				if part.a != part.b {
					out = append(out, fmt.Sprintf("    %s differs: live %s, recorded %s", part.name, shortHash(part.a), shortHash(part.b)))
				}
			}
		}
	}
	for _, version := range sortedKeysOf(committed.VL) {
		lv, cv := live.VL[version], committed.VL[version]
		for _, key := range sortedKeysOf(cv) {
			la, ok := lv[key]
			if !ok {
				out = append(out, fmt.Sprintf("  VictoriaLogs %s: recorded request not sent live: %.200s", version, key))
				continue
			}
			if ca := cv[key]; la.Status != ca.Status || la.Body != ca.Body {
				out = append(out, fmt.Sprintf("  VictoriaLogs %s %.200s: live %d %s, recorded %d %s", version, key,
					la.Status, shortHash(la.Body), ca.Status, shortHash(ca.Body)))
			}
		}
		for _, key := range sortedKeysOf(lv) {
			if _, ok := cv[key]; !ok {
				out = append(out, fmt.Sprintf("  VictoriaLogs %s: live request no record holds: %.200s", version, key))
				if text := live.VLText[version][key]; text != "" {
					out = append(out, fmt.Sprintf("    request %.2000s", text))
				}
			}
		}
	}
	if len(out) == 0 {
		out = append(out, "  no answer differs (the record's layout does)")
	}
	return out
}

// dumpLiveDifference writes both records, whole, to LVP_METRIC_DIFF_DUMP (a directory) when it is set, so a live
// difference can be read byte for byte after the run.
func dumpLiveDifference(t *testing.T, live, committed *metricRecord) {
	dir := os.Getenv("LVP_METRIC_DIFF_DUMP")
	if dir == "" {
		return
	}
	for name, r := range map[string]*metricRecord{"live": live, "recorded": committed} {
		if r == nil {
			continue
		}
		b, err := json.MarshalIndent(r.stored(), "", " ")
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, shortHash(live.Q)+"."+name+".json"), b, 0o644)
		}
		if err != nil {
			t.Logf("dump %s: %v", name, err)
		}
	}
}
