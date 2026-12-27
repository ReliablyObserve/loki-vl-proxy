package querycorpus_test

import (
	"encoding/json"
	"math"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The nests of evaluated levels Loki itself answers otherwise when it is asked again (semantics/stddev-stdvar-nested-
// or-binary): a ranking of raw series with ties at its cut under a stddev or stdvar by labels, and fractional operands
// (rate), whose deviations differ in the last digits with the order the values are folded in. Loki takes both orders
// from a Go map.
//
// One recorded answer is then no reference, and neither is a sample of them: the set of answers Loki can give at a step
// is computed (nestAnswers) from Loki's own recorded answer to the raw operand, over every choice of the tied series
// and every order of the values of each fold (a ranking hands its values on in rank order, so a fold right above one
// has that order alone), with and without the fused multiply-add of arm64. Two things are held:
//
//   - the set is Loki's: every step of every one of nestedRandomDraws requests to Loki's engine is in it;
//   - every step the proxy answers is in it, to the last digit, and on arm64, where the draws were recorded, equals an
//     answer Loki gave.

const (
	nestedRandomAnswersPath = "testdata/nested-evaluated-random-loki-diff.jsonl.gz"
	nestedRandomDraws       = 128
)

// nestedRandomQueries are the shapes, C and R the counts and the rate of the raw series.
var nestedRandomQueries = []struct {
	query string
	ties  bool // the ranking's cut has ties at some step
}{
	{`stddev by (app) (topk(2, C))`, true},
	{`stdvar by (app) (bottomk(2, C))`, true},
	{`sum(stddev by (app) (topk(2, C)))`, true},
	{`count(stdvar by (app) (topk(2, C)))`, true},
	{`stddev by (app) (topk(2, R))`, true},
	{`stddev by (app) (topk(5, R))`, false},
	{`stddev(topk(3, R))`, false},
	{`stdvar(bottomk(4, R))`, true},
	{`sum(sort(stddev by (app) (R)))`, false},
	{`avg(sort_desc(stdvar by (app) (R)))`, false},
	{`sum(topk(3, stddev by (app) (R)))`, false},
	{`sum(stddev by (app) (R))`, false},
	{`max(stdvar by (app) (R))`, false},
	{`sum by (app) (stdvar by (app, env) (R))`, false},
	{`stddev(stddev by (app) (R))`, false},
}

func nestedRandomCorpus(t *testing.T) []metricQuery {
	t.Helper()
	fix := nestedRandomFixture()
	var out []metricQuery
	for _, s := range nestedRandomQueries {
		q := strings.NewReplacer("C", `count_over_time({env="tied"}[5m])`, "R", `rate({env="tied"}[5m])`).Replace(s.query)
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if _, nest := lower.NestedEvaluated(p.Root); !nest {
			t.Fatalf("%s: not a nest the route serves", q)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
	}
	return out
}

// nestedRandomFixture is six streams of three apps, two pairs of them of one line rate each: their counts tie.
func nestedRandomFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"env": "tied", "app": "api", "pod": "a", "service_name": "api"},
		{"env": "tied", "app": "api", "pod": "b", "service_name": "api"},
		{"env": "tied", "app": "web", "pod": "c", "service_name": "web"},
		{"env": "tied", "app": "web", "pod": "d", "service_name": "web"},
		{"env": "tied", "app": "web", "pod": "e", "service_name": "web"},
		{"env": "tied", "app": "db", "pod": "f", "service_name": "db"},
	}}
	periods := []time.Duration{19 * time.Second, 31 * time.Second, 13 * time.Second, 19 * time.Second, 47 * time.Second, 31 * time.Second}
	first := metricEnd.Add(-(metricWindow + 20*time.Minute))
	for s := range f.Streams {
		for i := 0; ; i++ {
			// Half a millisecond past a millisecond, as nestedFixture: no line sits on a window edge.
			at := first.Add(time.Duration(i)*periods[s] + time.Duration(s)*time.Second + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: "tick", Metadata: map[string]string{"detected_level": "info"}})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// ---- the answers Loki can give at a step ----

type nestSample struct {
	labels map[string]string
	value  float64
}

type nestVector []nestSample

// orderedVector is a vector and whether Loki hands its samples on in this order (a ranking's) or in any (a map's).
type orderedVector struct {
	nestVector
	ordered bool
}

// key is the vector as text, its series in label order and their values as Loki writes them.
func (v nestVector) key() string {
	parts := make([]string, len(v))
	for i, s := range v {
		parts[i] = labelsKey(s.labels) + " " + strconv.FormatFloat(s.value, 'f', -1, 64)
	}
	sort.Strings(parts)
	return strings.Join(parts, "\n")
}

// nestAnswers are the vectors Loki can answer for e at a step whose raw operand (the range aggregation) is leaf, by key.
func nestAnswers(t *testing.T, e logql.Expr, leaf nestVector) map[string]orderedVector {
	t.Helper()
	agg, ok := e.(*logql.VectorAggregation)
	if !ok {
		if _, raw := e.(*logql.RangeAggregation); !raw {
			t.Fatalf("nestAnswers does not evaluate %s", e)
		}
		return map[string]orderedVector{leaf.key(): {nestVector: leaf}}
	}
	out := map[string]orderedVector{}
	for _, in := range nestAnswers(t, agg.Inner, leaf) {
		var answers []nestVector
		switch agg.Op {
		case logql.VectorSort, logql.VectorSortDesc:
			answers = rankings(in.nestVector, len(in.nestVector), agg.Op == logql.VectorSortDesc)
		case logql.VectorTopK, logql.VectorBottomK:
			if agg.Grouping != nil {
				t.Fatalf("nestAnswers ranks without a grouping only: %s", e)
			}
			answers = rankings(in.nestVector, int(agg.Param), agg.Op == logql.VectorTopK)
		default:
			answers = foldsOf(t, in, agg)
		}
		for _, a := range answers {
			out[a.key()] = orderedVector{a, ranks(agg.Op)}
		}
	}
	return out
}

// ranks reports the operations that answer their samples in the order of their values.
func ranks(op logql.VectorOp) bool {
	return op == logql.VectorTopK || op == logql.VectorBottomK || op == logql.VectorSort || op == logql.VectorSortDesc
}

// rankings are the k highest (lowest) samples of in, the highest (lowest) first, with every choice of the samples tied
// at the cut.
func rankings(in nestVector, k int, top bool) []nestVector {
	if len(in) == 0 {
		return []nestVector{in}
	}
	k = min(k, len(in))
	sorted := slices.Clone(in)
	sort.SliceStable(sorted, func(i, j int) bool {
		if top {
			return sorted[i].value > sorted[j].value
		}
		return sorted[i].value < sorted[j].value
	})
	var sure, tied nestVector
	for i, s := range sorted {
		switch {
		case s.value == sorted[k-1].value:
			tied = append(tied, s)
		case i < k:
			sure = append(sure, s)
		}
	}
	var out []nestVector
	var choose func(from int, have nestVector)
	choose = func(from int, have nestVector) {
		if len(have) == k {
			out = append(out, slices.Clone(have))
			return
		}
		for i := from; i < len(tied); i++ {
			choose(i+1, append(slices.Clone(have), tied[i]))
		}
	}
	choose(0, sure)
	return out
}

// foldsOf are the answers of the aggregation agg over in: every group's value for every order of its samples, or for
// the one order a ranking hands them on in.
func foldsOf(t *testing.T, in orderedVector, agg *logql.VectorAggregation) []nestVector {
	t.Helper()
	groups, order := map[string][]float64{}, []string{}
	labels := map[string]map[string]string{}
	for _, s := range in.nestVector {
		l := map[string]string{}
		if agg.Grouping != nil {
			if agg.Grouping.Without {
				t.Fatalf("nestAnswers folds by labels only: %s", agg)
			}
			for _, name := range agg.Grouping.Labels {
				if v, ok := s.labels[name]; ok {
					l[name] = v
				}
			}
		}
		k := labelsKey(l)
		if _, ok := groups[k]; !ok {
			order = append(order, k)
			labels[k] = l
		}
		groups[k] = append(groups[k], s.value)
	}
	out := []nestVector{{}}
	for _, k := range order {
		values := map[float64]bool{}
		fold := func(vs []float64) {
			for _, fused := range []bool{false, true} {
				values[foldValues(t, agg.Op, vs, fused)] = true
			}
		}
		if in.ordered {
			fold(groups[k])
		} else {
			permute(groups[k], 0, fold)
		}
		var next []nestVector
		for _, v := range out {
			for value := range values {
				next = append(next, append(slices.Clone(v), nestSample{labels[k], value}))
			}
		}
		out = next
	}
	return out
}

func permute(vs []float64, from int, yield func([]float64)) {
	if from >= len(vs)-1 {
		yield(vs)
		return
	}
	for i := from; i < len(vs); i++ {
		vs[from], vs[i] = vs[i], vs[from]
		permute(vs, from+1, yield)
		vs[from], vs[i] = vs[i], vs[from]
	}
}

// foldValues folds vs in their order; a deviation is the running mean and sum of squares, whose product and sum are
// one rounding when fused. The explicit conversions keep the compiler from fusing the other form.
func foldValues(t *testing.T, op logql.VectorOp, vs []float64, fused bool) float64 {
	t.Helper()
	switch op {
	case logql.VectorCount:
		return float64(len(vs))
	case logql.VectorMax:
		return slices.Max(vs)
	case logql.VectorSum:
		sum := 0.0
		for _, v := range vs {
			sum += v
		}
		return sum
	case logql.VectorAvg:
		mean := vs[0]
		for i, v := range vs[1:] {
			mean += (v - mean) / float64(i+2)
		}
		return mean
	case logql.VectorStddev, logql.VectorStdvar:
		mean, squares := vs[0], 0.0
		for i, v := range vs[1:] {
			delta := v - mean
			mean += delta / float64(i+2)
			if fused {
				squares = math.FMA(delta, v-mean, squares)
			} else {
				squares += float64(delta * (v - mean))
			}
		}
		if op == logql.VectorStdvar {
			return squares / float64(len(vs))
		}
		return math.Sqrt(squares / float64(len(vs)))
	}
	t.Fatalf("nestAnswers does not fold %s", op)
	return 0
}

// ---- answers by step ----

// vectorsByStep are the samples of a metric answer per timestamp.
func vectorsByStep(t *testing.T, body []byte) map[string]nestVector {
	t.Helper()
	r, err := decodeMetricBody(body)
	if err != nil {
		t.Fatalf("%v: %.200s", err, body)
	}
	out := map[string]nestVector{}
	for _, s := range r.series {
		for ts, v := range s.points {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatalf("value %q at %s: %v", v, ts, err)
			}
			out[ts] = append(out[ts], nestSample{s.labels, f})
		}
	}
	return out
}

func rawOperandOf(e logql.Expr) logql.Expr {
	for {
		agg, ok := e.(*logql.VectorAggregation)
		if !ok {
			return e
		}
		e = agg.Inner
	}
}

// nestedRandomRecords asks Loki's engine for the raw operand of every request once and for the request itself
// nestedRandomDraws times, and VictoriaLogs for what the proxy asks it. A record keeps, per request, the operand's
// answer and the distinct answers of each step.
// drawForm is the request of draw d. The first half repeats the request. Loki reads a small map in the order its series
// entered it, from a random place on, and that order is set where the request starts: the second half of a range
// request's draws start earlier, on a grid that holds the request's own steps.
func drawForm(t *testing.T, r metricRequest, d int) url.Values {
	t.Helper()
	if r.instant || d < nestedRandomDraws/2 {
		return r.form
	}
	form := url.Values{}
	for k, v := range r.form {
		form[k] = v
	}
	step := r.route.Step
	if step%time.Minute == 0 {
		step = time.Minute
		form.Set("step", "60")
	}
	start, err := time.Parse(time.RFC3339Nano, r.form.Get("start"))
	if err != nil {
		t.Fatal(err)
	}
	form.Set("start", start.Add(-time.Duration(d%16)*step).Format(time.RFC3339Nano))
	return form
}

func nestedRandomRecords(t *testing.T, queries []metricQuery) []*metricRecord {
	t.Helper()
	recs := make([]*metricRecord, len(queries))
	var cells []lokiCell
	for i, mq := range queries {
		recs[i] = &metricRecord{Q: mq.q, Inputs: mq.inputsHash(), Loki: map[string]metricLokiAnswer{}, VL: map[string]map[string]metricVLAnswer{}}
		for _, r := range mq.reqs {
			cells = append(cells, lokiCell{i, r})
		}
	}
	name := func(i int, tag string, d int) string { return strconv.Itoa(i) + "/" + tag + "/" + strconv.Itoa(d) }
	answers := engineRound(t, queries, cells, func(c lokiCell, i int) []oraclerun.EngineRequest {
		expr, _ := logql.ValidateLogQLExpr(queries[c.q].q)
		operand := url.Values{}
		for k, v := range c.req.form {
			operand[k] = v
		}
		operand.Set("query", rawOperandOf(expr).String())
		reqs := []oraclerun.EngineRequest{{ID: name(i, "operand", 0), Instant: c.req.instant, Form: operand.Encode()}}
		for d := 0; d < nestedRandomDraws; d++ {
			reqs = append(reqs, oraclerun.EngineRequest{ID: name(i, "draw", d), Instant: c.req.instant, Form: drawForm(t, c.req, d).Encode()})
		}
		return reqs
	})
	for i, c := range cells {
		operand := answers[name(i, "operand", 0)]
		if operand.Status != http.StatusOK {
			t.Fatalf("%s %s: Loki answers the operand %d %s", queries[c.q].q, c.req.kind, operand.Status, operand.Error)
		}
		steps, operandSteps := map[string][]string{}, vectorsByStep(t, operand.Body)
		for d := 0; d < nestedRandomDraws; d++ {
			a := answers[name(i, "draw", d)]
			if a.Status != http.StatusOK {
				t.Fatalf("%s %s: Loki answers %d %s", queries[c.q].q, c.req.kind, a.Status, a.Error)
			}
			for ts, v := range vectorsByStep(t, a.Body) {
				if _, asked := operandSteps[ts]; !asked {
					continue // a step of a wider or finer draw (drawForm)
				}
				if k := v.key(); !slices.Contains(steps[ts], k) {
					steps[ts] = append(steps[ts], k)
				}
			}
		}
		for ts := range steps {
			sort.Strings(steps[ts])
		}
		recs[c.q].Loki[c.req.kind] = metricLokiAnswer{Status: http.StatusOK, Operand: operand.Body, Steps: steps, Draws: nestedRandomDraws}
	}
	recordVLAnswers(t, nestedRandomAnswersPath, queries, recs)
	return recs
}

// TestNestedEvaluatedRandomChoicesAreLokis replays the recorded answers through the handlers. A live check
// (LVP_LOKI_DIFF_CHECK=1) draws Loki's answers again and holds them to the same computed sets, and the operands and
// VictoriaLogs' answers to the committed ones.
//
// conformance: semantics/stddev-stdvar-nested-or-binary
func TestNestedEvaluatedRandomChoicesAreLokis(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := nestedRandomCorpus(t)
	answers := map[string]*metricRecord{}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recs := nestedRandomRecords(t, queries)
		if os.Getenv("LVP_LOKI_DIFF_CHECK") == "1" {
			committed := readMetricAnswersFrom(t, nestedRandomAnswersPath)
			for _, r := range recs {
				answers[r.Q] = r
				if !sameButDraws(r, committed[r.Q]) {
					t.Errorf("the oracles answer the operand or the VictoriaLogs requests of %s otherwise than %s records", r.Q, nestedRandomAnswersPath)
				}
			}
		} else {
			writeMetricAnswers(t, nestedRandomAnswersPath, recs)
		}
	}
	if len(answers) == 0 {
		answers = readMetricAnswersFrom(t, nestedRandomAnswersPath)
	}
	var steps, several, drawn int
	undrawn := map[string]int{}
	for i, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		expr, _ := logql.ValidateLogQLExpr(mq.q)
		tied, possible, seen := 0, 0, 0
		for _, mr := range mq.reqs {
			loki := rec.Loki[mr.kind]
			sets := map[string]map[string]orderedVector{}
			for ts, leaf := range vectorsByStep(t, loki.Operand) {
				sets[ts] = nestAnswers(t, expr, leaf)
				if ranked := rankingIn(expr); ranked != nil && len(rankings(leaf, int(ranked.Param), ranked.Op == logql.VectorTopK)) > 1 {
					tied++
				}
				possible += len(sets[ts])
			}
			if len(sets) == 0 || len(loki.Steps) != len(sets) {
				t.Fatalf("%s %s: Loki answers %d steps, its operand %d", mr.kind, mq.q, len(loki.Steps), len(sets))
			}
			for ts, draws := range loki.Steps {
				seen += len(draws)
				if len(draws) > 1 {
					several++
				}
				for _, k := range draws {
					if _, ok := sets[ts][k]; !ok {
						t.Errorf("%s %s at %s: Loki answers what the computed set does not hold:\n%s", mr.kind, mq.q, ts, k)
					}
				}
			}
			for _, prof := range diffProfiles() {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				if run.status != http.StatusOK {
					t.Errorf("%s %s %s: %d %.200s", prof.name, mr.kind, mq.q, run.status, run.body)
					continue
				}
				got := vectorsByStep(t, []byte(run.body))
				if len(got) != len(sets) {
					t.Errorf("%s %s %s: %d steps, Loki %d", prof.name, mr.kind, mq.q, len(got), len(sets))
				}
				for ts, v := range got {
					steps++
					if slices.Contains(loki.Steps[ts], v.key()) {
						drawn++
					}
					if _, ok := sets[ts][v.key()]; !ok {
						t.Errorf("%s %s %s at %s: the proxy answers what Loki cannot:\n%s", prof.name, mr.kind, mq.q, ts, v.key())
					} else if !slices.Contains(loki.Steps[ts], v.key()) {
						undrawn[mq.q]++
						if undrawn[mq.q] <= 2 {
							t.Logf("%s %s %s at %s: a possible answer Loki was not seen to give:\n%s\nLoki gave\n%s", prof.name, mr.kind, mq.q, ts, v.key(), strings.Join(loki.Steps[ts], "\n--\n"))
						}
					}
				}
			}
		}
		if (tied > 0) != nestedRandomQueries[i].ties {
			t.Errorf("%s: %d steps with a tie at the cut, want some: %v", mq.q, tied, nestedRandomQueries[i].ties)
		}
		t.Logf("%s: %d possible step answers, %d of them drawn from Loki, %d steps with a tie at the cut", mq.q, possible, seen, tied)
	}
	t.Logf("%d proxy steps, all possible answers of Loki; %d equal an answer Loki was seen to give; %d recorded steps have more than one", steps, drawn, several)
	t.Logf("steps answered with a possible answer Loki was not seen to give: %v", undrawn)
	// The recordings are drawn on arm64, whose fused multiply-add moves last digits: on another architecture the
	// computed set, which holds both, is the bound.
	if len(undrawn) > 0 && runtime.GOARCH == "arm64" {
		t.Error("the proxy gives an answer Loki was not seen to give")
	}
	if several == 0 {
		t.Error("Loki answered every step one way: the fixture shows no random choice")
	}
}

// rankingIn is the ranking of the raw series in a nest (nil: none).
func rankingIn(e logql.Expr) *logql.VectorAggregation {
	for {
		agg, ok := e.(*logql.VectorAggregation)
		if !ok {
			return nil
		}
		if _, raw := agg.Inner.(*logql.RangeAggregation); raw && (agg.Op == logql.VectorTopK || agg.Op == logql.VectorBottomK) {
			return agg
		}
		e = agg.Inner
	}
}

// sameButDraws reports two records with the same inputs, operands and VictoriaLogs answers.
func sameButDraws(a, b *metricRecord) bool {
	if a == nil || b == nil {
		return false
	}
	text := func(r *metricRecord) string {
		s := r.stored()
		loki := map[string]metricLokiAnswer{}
		for kind, l := range s.Loki {
			l.Steps = nil
			sum, _ := json.Marshal(vectorKeys(l.Operand))
			l.Operand = sum
			loki[kind] = l
		}
		s.Loki = loki
		out, _ := json.Marshal(s)
		return string(out)
	}
	return text(a) == text(b)
}

// vectorKeys are an answer's vectors as text per step, whatever order its series come in.
func vectorKeys(body []byte) map[string]string {
	out := map[string]string{}
	r, err := decodeMetricBody(body)
	if err != nil {
		return out
	}
	for _, k := range sortedKeysOf(r.series) {
		for ts, v := range r.series[k].points {
			out[ts] += k + " " + v + "\n"
		}
	}
	return out
}
