package querycorpus_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

func lokiMatrix(series ...string) json.RawMessage {
	body := `{"status":"success","data":{"resultType":"matrix","result":[`
	for i, s := range series {
		if i > 0 {
			body += ","
		}
		body += s
	}
	return json.RawMessage(body + `]}}`)
}

func lokiSeries(app, values string) string {
	return `{"metric":{"app":"` + app + `"},"values":` + values + `}`
}

func tieRecord(body json.RawMessage, vlBody string, status int) *metricRecord {
	return &metricRecord{
		Q: "topk(1, sum by (app) (count_over_time({a=\"b\"}[5m])))", Inputs: "in",
		Loki: map[string]metricLokiAnswer{"range": {Status: status, Body: body}},
		VL:   map[string]map[string]metricVLAnswer{"v1.54.0": {"k": {Status: 200, Body: vlBody}}},
	}
}

// operandOf is Loki's answer to a ranking's operand: the series a and b with the same values, tied at every step.
func tieOperand() json.RawMessage {
	return lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`), lokiSeries("b", `[[1,"9"],[2,"7"]]`), lokiSeries("c", `[[1,"1"],[2,"1"]]`))
}

// TestLokiChoiceDifferenceAcceptsOnlyProvenRandomChoices holds the live check's rule (lokiChoiceDifference): a live
// record differs from the committed one only by a random choice the committed record proves. A tie at a topk cut is
// proven by Loki's answer to the operand (read from the plan, not the spelling), a reordered sort tie by the samples,
// another series of a pipeline error by the first failing step's series, another float order by a recorded choice.
//
// conformance: semantics/rank-over-binary-operation, quality/pipeline-error-series-chosen-at-random
func TestLokiChoiceDifferenceAcceptsOnlyProvenRandomChoices(t *testing.T) {
	committed := tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
	withOperand := func(r *metricRecord) *metricRecord {
		a := r.Loki["range"]
		a.Operand = tieOperand()
		r.Loki["range"] = a
		return r
	}
	withOperand(committed)
	for _, tc := range []struct {
		name string
		live *metricRecord
		want bool
	}{
		{"the same answer", tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200), true},
		{"another series kept at a tie", tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200), true},
		{"the tie split across series", tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"]]`), lokiSeries("b", `[[2,"7"]]`)), `{"values":[]}`, 200), true},
		{"a series the operand does not tie", tieRecord(lokiMatrix(lokiSeries("c", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200), false},
		{"a different value", tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"8"]]`)), `{"values":[]}`, 200), false},
		{"a missing step", tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"]]`)), `{"values":[]}`, 200), false},
		{"another status", tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 500), false},
		{"another VictoriaLogs answer", tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[1]}`, 200), false},
		{"another label name", tieRecord(json.RawMessage(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"env":"a"},"values":[[1,"9"],[2,"7"]]}]}}`), `{"values":[]}`, 200), false},
	} {
		if got := lokiChoiceDifference(t, tc.live, committed); got != tc.want {
			t.Errorf("%s: lokiChoiceDifference = %v, want %v", tc.name, got, tc.want)
		}
	}
	// Without Loki's answer to the operand no tie is proven.
	bare := tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
	if lokiChoiceDifference(t, tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200), bare) {
		t.Error("a tie without Loki's answer to the operand is not proven")
	}
	// The ranking is read from the plan, not the spelling: a K with the Kelvin sign or keywords in upper case rank too.
	for _, q := range []string{"topK(1, sum by (app) (count_over_time({a=\"b\"}[5m])))", "TOPK (1, SUM BY (app) (COUNT_OVER_TIME({a=\"b\"}[5m])))"} {
		live := tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
		was := withOperand(tieRecord(committed.Loki["range"].Body, `{"values":[]}`, 200))
		live.Q, was.Q = q, q
		if !lokiChoiceDifference(t, live, was) {
			t.Errorf("%s: another series kept at a tie is a tie difference", q)
		}
	}
	unranked := tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
	base := withOperand(tieRecord(committed.Loki["range"].Body, `{"values":[]}`, 200))
	unranked.Q, base.Q = "sum by (app) (rate({a=\"b\"}[5m]))", "sum by (app) (rate({a=\"b\"}[5m]))"
	if lokiChoiceDifference(t, unranked, base) {
		t.Error("only a ranking breaks ties at random")
	}
	// sort and sort_desc return series of one value in any order, never other samples or another value order.
	vector := func(samples ...string) *metricRecord {
		body := `{"status":"success","data":{"resultType":"vector","result":[`
		for i, s := range samples {
			if i > 0 {
				body += ","
			}
			app, value, _ := strings.Cut(s, "=")
			body += `{"metric":{"app":"` + app + `"},"value":[1,"` + value + `"]}`
		}
		r := tieRecord(json.RawMessage(body+`]}}`), `{"values":[]}`, 200)
		r.Q = `sort_desc(max by (app) (count_over_time({a="b"}[5m])))`
		return r
	}
	order := vector("a=9", "b=1", "c=1")
	if !lokiChoiceDifference(t, vector("a=9", "c=1", "b=1"), order) {
		t.Error("another order of equal values is a tie difference")
	}
	for name, live := range map[string]*metricRecord{
		"another value order": vector("b=1", "a=9", "c=1"),
		"another series":      vector("a=9", "d=1", "b=1"),
		"a missing series":    vector("a=9", "b=1"),
	} {
		if lokiChoiceDifference(t, live, order) {
			t.Errorf("%s: not a tie difference", name)
		}
	}
	if lokiChoiceDifference(t, nil, committed) || lokiChoiceDifference(t, committed, nil) {
		t.Error("a missing record is never a tie difference")
	}
	other := tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
	other.Inputs = "changed"
	if lokiChoiceDifference(t, other, committed) {
		t.Error("answers recorded for other inputs are not the committed ones")
	}
	// A pipeline error: another series of the first failing step the record holds an answer for, nothing else.
	errRec := func(series ...string) *metricRecord {
		r := tieRecord(nil, `{"values":[]}`, 400)
		r.Q = `sum by (level) (rate({env="p"} | json [5m]))`
		a := metricLokiAnswer{Status: 400, Error: pipelineText(series[0]), HTTP: pipelineHTTP(series[0])}
		for _, s := range series[1:] {
			a.Choices = append(a.Choices, metricLokiChoice{Kind: choiceErrorSeries, Status: 400, Error: pipelineText(s), HTTP: pipelineHTTP(s)})
		}
		a.FirstStep = &metricFirstStep{Step: "60", Before: 200, Series: []string{seriesA, seriesB}, Draws: 128}
		r.Loki["range"] = a
		return r
	}
	if !lokiChoiceDifference(t, errRec(seriesB), errRec(seriesA, seriesB)) {
		t.Error("another series of the first failing step the record holds is Loki's random choice")
	}
	if lokiChoiceDifference(t, errRec(seriesB), errRec(seriesA)) {
		t.Error("a series the record holds no answer for means the record is incomplete")
	}
	outside := errRec(seriesC)
	outside.Loki["range"].FirstStep.Series = []string{seriesA, seriesB}
	if lokiChoiceDifference(t, outside, errRec(seriesA, seriesB)) {
		t.Error("a series outside the first failing step is no random choice")
	}
	// Another float order: only an order a recorded choice shows.
	sum := func(v string, choices ...string) *metricRecord {
		r := tieRecord(lokiMatrix(lokiSeries("a", `[[1,"`+v+`"]]`)), `{"values":[]}`, 200)
		r.Q = `sum(rate({a="b"}[5m]))`
		a := r.Loki["range"]
		for _, c := range choices {
			a.FloatValues = addFloatValue(a.FloatValues, labelsKey(map[string]string{"app": "a"}), "1.000", c)
		}
		r.Loki["range"] = a
		return r
	}
	if !lokiChoiceDifference(t, sum("0.30000000000000004"), sum("0.3", "0.30000000000000004")) {
		t.Error("a float order the record shows is Loki's random choice")
	}
	if lokiChoiceDifference(t, sum("0.30000000000000004"), sum("0.3", "0.30000000000000007")) {
		t.Error("a float order to a value the record lacks means the record is incomplete")
	}
	if !lokiChoiceDifference(t, sum("0.3", "0.30000000000000004"), sum("0.30000000000000004", "0.3", "0.30000000000000007")) {
		t.Error("a float order to values the record holds is Loki's random choice")
	}
	if lokiChoiceDifference(t, sum("0.3", "0.30000000000000004", "0.30000000000000002"), sum("0.3", "0.30000000000000004")) {
		t.Error("a live recording that saw a value the record lacks means the record is incomplete")
	}
	if lokiChoiceDifference(t, sum("0.30000000000000004"), sum("0.3")) {
		t.Error("a float order of a request Loki is not recorded to vary on is a difference")
	}
	if lokiChoiceDifference(t, sum("0.4"), sum("0.3", "0.30000000000000004")) {
		t.Error("another value is no float order")
	}
	// The comparison: a value Loki itself gave the point is exact; a value only near one is the last digits.
	loki := sum("0.3", "0.30000000000000004").Loki["range"]
	for v, want := range map[string]string{"0.3": "", "0.30000000000000004": "float order", "0.30000000000000007": "near"} {
		d, how := compareMetricLoki(`sum(rate({a="b"}[5m]))`, loki, metricHandlerRun{status: 200, body: string(lokiMatrix(lokiSeries("a", `[[1,"`+v+`"]]`)))})
		switch {
		case want == "near" && (len(d.classes) != 0 || !d.float || how.choice != ""):
			t.Errorf("%s: %+v %+v, want a value equal only within the float tolerance", v, d, how)
		case want != "near" && (!exactMatch(d) || how.choice != want):
			t.Errorf("%s: %+v %+v, want an exact match through %q", v, d, how, want)
		}
	}
}

const (
	seriesA = `{__error__="JSONParserErr", __error_details__="x", app="a", env="p"}`
	seriesB = `{__error__="JSONParserErr", __error_details__="x", app="b", env="p"}`
	seriesC = `{__error__="JSONParserErr", __error_details__="x", app="c", env="p"}`
)

// pipelineText is Loki's pipeline error naming series (a JSON parser error).
func pipelineText(series string) string {
	return "pipeline error: 'JSONParserErr' for series: '" + series + "'.\n" +
		"Use a label filter to intentionally skip this error. (e.g | __error__!=\"JSONParserErr\").\n" +
		"To skip all potential errors you can match empty errors.(e.g __error__=\"\")\n" +
		"The label filter can also be specified after unwrap. (e.g | unwrap latency | __error__=\"\" )\n"
}

func pipelineHTTP(series string) *oraclerun.EngineHTTPAnswer {
	return &oraclerun.EngineHTTPAnswer{Status: 400, ContentType: "text/plain; charset=utf-8", Body: pipelineText(series) + "\n"}
}

// TestCompareMetricLokiAcceptsOnlyLokisAnswerForTheSameSeries holds the comparison's rule for a pipeline error: a proxy
// answer is Loki's only when the series it names is one of Loki's first failing step and its complete answer (status,
// Content-Type, every byte of the body) equals Loki's answer naming that series. Paired equality, first-step membership
// and same-series equality are reported apart, and the classes do not depend on which answer is the primary.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func TestCompareMetricLokiAcceptsOnlyLokisAnswerForTheSameSeries(t *testing.T) {
	q := `sum by (level) (rate({env="p"} | json [5m]))`
	loki := metricLokiAnswer{Status: 400, Error: pipelineText(seriesA), HTTP: pipelineHTTP(seriesA),
		Choices:   []metricLokiChoice{{Kind: choiceErrorSeries, Status: 400, Error: pipelineText(seriesB), HTTP: pipelineHTTP(seriesB)}},
		FirstStep: &metricFirstStep{Step: "60", Before: 200, Series: []string{seriesA, seriesB}, Draws: 128}}
	run := func(series, ct, tail string) metricHandlerRun {
		h := http.Header{}
		h.Set("Content-Type", ct)
		return metricHandlerRun{status: 400, header: h, body: pipelineText(series) + tail}
	}
	const ct = "text/plain; charset=utf-8"
	for _, tc := range []struct {
		name                        string
		run                         metricHandlerRun
		match, paired, member, same bool
	}{
		{"the primary's series and bytes", run(seriesA, ct, "\n"), true, true, true, true},
		{"another series of the first step, Loki's bytes for it", run(seriesB, ct, "\n"), true, false, true, true},
		{"a series outside the first step", run(seriesC, ct, "\n"), false, false, false, false},
		{"the same series, another Content-Type", run(seriesB, "application/json", "\n"), false, false, true, false},
		{"the same series, the body without its last newline", run(seriesB, ct, ""), false, false, true, false},
		{"another status", metricHandlerRun{status: 500, header: http.Header{}, body: pipelineText(seriesA) + "\n"}, false, false, false, false},
	} {
		d, how := compareMetricLoki(q, loki, tc.run)
		if got := len(d.classes) == 0; got != tc.match {
			t.Errorf("%s: match %v, want %v (%v)", tc.name, got, tc.match, d.classes)
		}
		if how.paired != tc.paired || how.firstStep != tc.member || how.sameSeriesSame != tc.same {
			t.Errorf("%s: paired %v first step %v same series %v, want %v %v %v", tc.name, how.paired, how.firstStep, how.sameSeriesSame, tc.paired, tc.member, tc.same)
		}
		if !pickIndependent(q, loki, tc.run) {
			t.Errorf("%s: the classes depend on the primary", tc.name)
		}
	}
	// A series of the first failing step that no recorded answer names is not accepted: Loki's bytes for it are unknown.
	partial := loki
	partial.Choices = nil
	if d, _ := compareMetricLoki(q, partial, run(seriesB, ct, "\n")); len(d.classes) == 0 {
		t.Error("a series without Loki's recorded answer is accepted")
	}
}

// TestRankTieProvenReadsTheOperand holds the tie proof: per step and group the same values kept, every kept sample a
// sample of Loki's operand with that value.
//
// conformance: semantics/topk-bottomk-range-series
func TestRankTieProvenReadsTheOperand(t *testing.T) {
	operand := lokiMatrix(`{"metric":{"app":"a","env":"x"},"values":[[1,"5"],[2,"5"]]}`, `{"metric":{"app":"b","env":"x"},"values":[[1,"5"],[2,"4"]]}`,
		`{"metric":{"app":"c","env":"y"},"values":[[1,"5"],[2,"5"]]}`)
	m := func(series ...string) string { return string(lokiMatrix(series...)) }
	loki := metricLokiAnswer{Status: 200, Body: lokiMatrix(`{"metric":{"app":"a","env":"x"},"values":[[1,"5"],[2,"5"]]}`)}
	for _, tc := range []struct {
		name, q, body string
		want          bool
	}{
		{"another tied series at the first step", `topk(1, sum by (app, env) (rate({a="b"}[5m])))`,
			m(`{"metric":{"app":"b","env":"x"},"values":[[1,"5"]]}`, `{"metric":{"app":"a","env":"x"},"values":[[2,"5"]]}`), true},
		{"a series kept where it is not tied", `topk(1, sum by (app, env) (rate({a="b"}[5m])))`,
			m(`{"metric":{"app":"b","env":"x"},"values":[[1,"5"],[2,"5"]]}`), false},
		{"a series of another group", `topk by (env) (1, sum by (app, env) (rate({a="b"}[5m])))`,
			m(`{"metric":{"app":"c","env":"y"},"values":[[1,"5"],[2,"5"]]}`), false},
		{"not a ranking at the root", `sum(topk(1, sum by (app, env) (rate({a="b"}[5m]))))`,
			m(`{"metric":{"app":"b","env":"x"},"values":[[1,"5"]]}`, `{"metric":{"app":"a","env":"x"},"values":[[2,"5"]]}`), false},
	} {
		if got := rankTieProven(rankAtRoot(tc.q), loki, operand, 200, tc.body); got != tc.want {
			t.Errorf("%s: rankTieProven = %v, want %v", tc.name, got, tc.want)
		}
	}
	if rankTieProven(rankAtRoot(`topk(1, sum by (app, env) (rate({a="b"}[5m])))`), loki, nil, 200, m(`{"metric":{"app":"b","env":"x"},"values":[[1,"5"]]}`)) {
		t.Error("no tie is proven without Loki's answer to the operand")
	}
}

// TestKeepLokiChoicesKeepsTheCommittedAnswerOfAProvenChoice holds what a new recording keeps (keepLokiChoices): where
// Loki's new answer differs from the committed one only by a random choice the record proves (a tie the operand
// proves, another float order), the committed answer stays the primary and the values of both recordings are kept;
// any other difference keeps the new answer and is counted.
//
// conformance: quality/pipeline-error-series-chosen-at-random, semantics/topk-bottomk-range-series
func TestKeepLokiChoicesKeepsTheCommittedAnswerOfAProvenChoice(t *testing.T) {
	ranked := func(app string) *metricRecord {
		r := tieRecord(lokiMatrix(lokiSeries(app, `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
		a := r.Loki["range"]
		a.Operand = tieOperand()
		r.Loki["range"] = a
		return r
	}
	fresh, committed := ranked("b"), ranked("a")
	if n := keepLokiChoices(t, fresh, committed); n != 0 || string(fresh.Loki["range"].Body) != string(committed.Loki["range"].Body) {
		t.Errorf("a tie the operand proves keeps the committed answer: changed %d, body %s", n, fresh.Loki["range"].Body)
	}
	fresh, committed = ranked("c"), ranked("a")
	if n := keepLokiChoices(t, fresh, committed); n != 1 || !strings.Contains(string(fresh.Loki["range"].Body), `"c"`) {
		t.Errorf("a series the operand does not tie keeps the new answer and counts it: changed %d, body %s", n, fresh.Loki["range"].Body)
	}
	key := labelsKey(map[string]string{"app": "a"})
	sum := func(v string, others ...string) *metricRecord {
		r := tieRecord(lokiMatrix(lokiSeries("a", `[[1,"`+v+`"]]`)), `{"values":[]}`, 200)
		r.Q = `sum(rate({a="b"}[5m]))`
		a := r.Loki["range"]
		for _, o := range others {
			a.FloatValues = addFloatValue(a.FloatValues, key, "1.000", o)
		}
		r.Loki["range"] = a
		return r
	}
	fresh, committed = sum("0.30000000000000004", "0.30000000000000007"), sum("0.3", "0.30000000000000004")
	if n := keepLokiChoices(t, fresh, committed); n != 0 || !strings.Contains(string(fresh.Loki["range"].Body), `"0.3"`) {
		t.Errorf("another float order keeps the committed answer: changed %d, body %s", n, fresh.Loki["range"].Body)
	}
	if got := fresh.Loki["range"].FloatValues[key]["1.000"]; strings.Join(got, ",") != "0.30000000000000004,0.30000000000000007" {
		t.Errorf("the values of both recordings are kept: %v", got)
	}
	fresh, committed = sum("0.4", "0.40000000000000002"), sum("0.3", "0.30000000000000004")
	if n := keepLokiChoices(t, fresh, committed); n != 1 || !strings.Contains(string(fresh.Loki["range"].Body), `"0.4"`) {
		t.Errorf("another value keeps the new answer and counts it: changed %d, body %s", n, fresh.Loki["range"].Body)
	}
}

// TestLiveDifferenceNamesTheSideThatMoved holds the live check's report of a difference (liveDifference): it names
// Loki's answers and VictoriaLogs' answers apart, says whether a Loki answer is a proven random choice, and names a
// request only one side sent.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func TestLiveDifferenceNamesTheSideThatMoved(t *testing.T) {
	committed := tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200)
	a := committed.Loki["range"]
	a.Operand = tieOperand()
	committed.Loki["range"] = a
	check := func(name string, live *metricRecord, want ...string) {
		t.Helper()
		got := strings.Join(liveDifference(live, committed), "\n")
		for _, w := range want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: %q lacks %q", name, got, w)
			}
		}
	}
	check("a tie", tieRecord(lokiMatrix(lokiSeries("b", `[[1,"9"],[2,"7"]]`)), `{"values":[]}`, 200), "Loki range", "a proven random choice (rank tie)")
	check("another value", tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"8"]]`)), `{"values":[]}`, 200), "Loki range", "no proven random choice")
	vl := tieRecord(lokiMatrix(lokiSeries("a", `[[1,"9"],[2,"7"]]`)), `{"values":[1]}`, 200)
	vl.Loki["range"] = committed.Loki["range"]
	vl.VL["v1.54.0"]["other"] = metricVLAnswer{Status: 200, Body: "{}"}
	// The live record knows the text of the requests it sent; the report names a request the record lacks by it.
	vl.VLText = map[string]map[string]string{"v1.54.0": {"other": "/select/logsql/query?query=app%3A%3D%22a%22"}}
	check("VictoriaLogs", vl, "VictoriaLogs v1.54.0 k: live 200", "live request no record holds: other", "request /select/logsql/query?query=app%3A%3D%22a%22")
	if got := liveDifference(vl, nil); len(got) != 1 || !strings.Contains(got[0], "no committed record") {
		t.Errorf("no committed record: %q", got)
	}
}
