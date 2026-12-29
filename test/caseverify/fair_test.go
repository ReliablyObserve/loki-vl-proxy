package main

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Every rule that accepts a difference is shown a pair it accepts and real differences it must leave standing.

func matrix(series ...string) Answer {
	return ok(`{"status":"success","data":{"resultType":"matrix","result":[` + strings.Join(series, ",") + `]}}`)
}

func one(labels, value string) string {
	return `{"metric":` + labels + `,"values":[[60,"` + value + `"]]}`
}

func settleQuery(t *testing.T, query string, loki, proxy Answer, answer func(suffix, query string) Answer) (settlement, []string) {
	t.Helper()
	q := url.Values{"query": {query}, "start": {"0"}, "end": {"60"}, "step": {"60"}}
	req := Request{Method: "GET", Path: "/loki/api/v1/query_range", Query: q.Encode()}
	facets := []string{facetStatus, facetLabels, facetValues}
	if !loki.OK() {
		facets = []string{facetStatus, facetError}
	}
	var asked []string
	diffs := CompareWith(facets, loki, proxy, Options{})
	return settle(req, q, diffs, loki, proxy, func(suffix string, extra Request) Answer {
		over, err := url.ParseQuery(extra.Query)
		if err != nil || over.Get("start") != "0" || over.Get("step") != "60" {
			t.Errorf("the extra request is not over the case's window: %s", extra.Query)
		}
		asked = append(asked, suffix+" "+over.Get("query"))
		return answer(suffix, over.Get("query"))
	}), asked
}

func TestTiesAtTheCutAreProvenByLoki(t *testing.T) {
	const query = `topk(2, sum by (app) (count_over_time({env="x"}[1m])))`
	a, b, c, d := `{"app":"a"}`, `{"app":"b"}`, `{"app":"c"}`, `{"app":"d"}`
	operand := matrix(one(a, "9"), one(b, "5"), one(c, "5"), one(d, "4"))
	loki := matrix(one(a, "9"), one(b, "5"))
	for _, tc := range []struct {
		name           string
		proxy, operand Answer
		accepted       bool
		unchecked      bool
	}{
		{name: "another of the tied series", proxy: matrix(one(a, "9"), one(c, "5")), operand: operand, accepted: true},
		{name: "a series Loki has below the cut", proxy: matrix(one(a, "9"), one(d, "5")), operand: operand},
		{name: "a series Loki does not have", proxy: matrix(one(a, "9"), one(`{"app":"z"}`, "5")), operand: operand},
		{name: "another value at the cut", proxy: matrix(one(a, "9"), one(c, "4")), operand: operand},
		{name: "the cut's value in the last digit", proxy: matrix(one(a, "9"), one(c, "5.000000000000001")), operand: operand},
		{name: "another series above the cut", proxy: matrix(one(d, "9"), one(b, "5")), operand: operand},
		{name: "one series less", proxy: matrix(one(a, "9")), operand: operand},
		{name: "Loki cannot be asked", proxy: matrix(one(a, "9"), one(c, "5")), operand: Answer{Err: "no recorded answer"}, unchecked: true},
		{name: "Loki's own choice moved", proxy: matrix(one(a, "9"), one(c, "5")), operand: matrix(one(a, "9"), one(b, "6"), one(c, "5")), unchecked: true},
	} {
		s, _ := settleQuery(t, query, loki, tc.proxy, func(string, string) Answer { return tc.operand })
		if (len(s.left) == 0) != tc.accepted || (len(s.accepted) > 0) != tc.accepted || (s.unchecked != "") != tc.unchecked {
			t.Errorf("%s: left %+v accepted %q unchecked %q", tc.name, s.left, s.accepted, s.unchecked)
		}
	}
	// A ranking with room left has no cut.
	s, asked := settleQuery(t, `topk(5, sum by (app) (count_over_time({env="x"}[1m])))`, loki, matrix(one(a, "9"), one(c, "5")), func(string, string) Answer { return operand })
	if len(s.left) == 0 || len(asked) != 0 {
		t.Errorf("a ranking that is not full: %+v, asked %q", s, asked)
	}
	// The query Loki is asked is the ranked one, without the ranking.
	_, asked = settleQuery(t, query, loki, matrix(one(a, "9"), one(c, "5")), func(string, string) Answer { return operand })
	if len(asked) != 1 || strings.Contains(asked[0], "topk") || !strings.HasPrefix(asked[0], "operand sum by") {
		t.Errorf("asked %q", asked)
	}
}

func TestTiesInsideASumAreTriedAgainstEveryChoice(t *testing.T) {
	const query = `sum by (app) (topk(2, sum by (app, level) (count_over_time({env="x"}[1m]))))`
	operand := matrix(one(`{"app":"a","level":"i"}`, "9"), one(`{"app":"a","level":"e"}`, "5"), one(`{"app":"b","level":"i"}`, "5"), one(`{"app":"c","level":"i"}`, "4"))
	loki := matrix(one(`{"app":"a"}`, "14"))
	for _, tc := range []struct {
		name                string
		query               string
		loki, proxy         Answer
		accepted, unchecked bool
	}{
		{name: "the other choice", query: query, loki: loki, proxy: matrix(one(`{"app":"a"}`, "9"), one(`{"app":"b"}`, "5")), accepted: true},
		{name: "the same total from a series that is not tied", query: query, loki: loki, proxy: matrix(one(`{"app":"a"}`, "9"), one(`{"app":"c"}`, "5"))},
		{name: "another total", query: query, loki: loki, proxy: matrix(one(`{"app":"a"}`, "9"), one(`{"app":"b"}`, "4"))},
		{name: "Loki's own step is no choice", query: query, loki: matrix(one(`{"app":"a"}`, "13")), proxy: matrix(one(`{"app":"a"}`, "9"), one(`{"app":"b"}`, "5")), unchecked: true},
		{name: "another operation over a tie", query: strings.Replace(query, "sum by (app) (topk", "max by (app) (topk", 1), loki: matrix(one(`{"app":"a"}`, "9")), proxy: matrix(one(`{"app":"b"}`, "5")), unchecked: true},
		{name: "no tie at all", query: strings.Replace(query, "topk(2", "topk(1", 1), loki: matrix(one(`{"app":"a"}`, "9")), proxy: matrix(one(`{"app":"b"}`, "9"))},
	} {
		s, _ := settleQuery(t, tc.query, tc.loki, tc.proxy, func(string, string) Answer { return operand })
		if (len(s.left) == 0) != tc.accepted || (s.unchecked != "") != tc.unchecked {
			t.Errorf("%s: left %+v accepted %q unchecked %q", tc.name, s.left, s.accepted, s.unchecked)
		}
	}
}

func TestTheLineAPipelineErrorNamesMustFailInLoki(t *testing.T) {
	const query = `sum by (x) (count_over_time({env="p"} | json | label_format x="{{.app}}" [5m]))`
	fail := func(kind, app, details string) Answer {
		return Answer{Status: 400, Body: `pipeline error: '` + kind + `' for series: '{__error__="` + kind + `", __error_details__="` + details + `", app="` + app + `", x="` + app + `"}'.
Use a label filter to intentionally skip this error.`}
	}
	loki, proxy := fail("JSONParserErr", "a", "bad"), fail("JSONParserErr", "b", "bad")
	for _, tc := range []struct {
		name                string
		proxy, named        Answer
		accepted, unchecked bool
	}{
		{name: "the proxy's line fails in Loki too", proxy: proxy, named: proxy, accepted: true},
		{name: "the proxy's line does not fail in Loki", proxy: proxy, named: matrix()},
		{name: "another error type", proxy: fail("LogfmtParserErr", "b", "bad"), named: proxy},
		{name: "another text after the line", proxy: Answer{Status: 400, Body: strings.Replace(proxy.Body, "intentionally ", "", 1)}, named: proxy},
		{name: "another status", proxy: Answer{Status: 500, Body: proxy.Body}, named: proxy},
		{name: "Loki names the line with other details", proxy: proxy, named: fail("JSONParserErr", "b", "worse"), unchecked: true},
		{name: "Loki cannot be asked", proxy: proxy, named: Answer{Err: "no recorded answer"}, unchecked: true},
	} {
		s, asked := settleQuery(t, query, loki, tc.proxy, func(string, string) Answer { return tc.named })
		if (len(s.left) == 0) != tc.accepted || (s.unchecked != "") != tc.unchecked {
			t.Errorf("%s: left %+v accepted %q unchecked %q", tc.name, s.left, s.accepted, s.unchecked)
		}
		if tc.accepted && !strings.Contains(asked[0], `| label_format x="{{.app}}" | app="b" | x="b" [5m]`) && !strings.Contains(asked[0], `| label_format x="{{.app}}" | app="b" | x="b"[5m]`) {
			t.Errorf("asked %q", asked)
		}
	}
	for query, want := range map[string]string{
		`sum_over_time({a="1"} | logfmt | unwrap v [1m])`:                               `| logfmt | app="b" | unwrap v`,
		`count_over_time({a="1"} | json [1m]) / count_over_time({a="2"} | json [1m])`:   "",
		`label_replace(count_over_time({a="1"} | json [1m]), "x", "$1", "app", "(.*)")`: "",
		`sort(rate({a="1"} | json [1m]))`:                                               `| json | app="b"`,
	} {
		got, why := narrowedTo(query, `{__error__="E", app="b"}`)
		if want == "" && why == "" || !strings.Contains(got, want) {
			t.Errorf("%s narrowed to %q (%s), want %q in it", query, got, why, want)
		}
	}
}

func TestPatternsCompareByTotalAndFromLokisFirstBucket(t *testing.T) {
	pat := func(entries ...string) Answer {
		return ok(`{"status":"success","data":[` + strings.Join(entries, ",") + `]}`)
	}
	e := func(p, samples string) string { return `{"pattern":"` + p + `","samples":[` + samples + `]}` }
	const flat = `[10,1],[20,5],[30,5],[40,1]`
	o := Options{Patterns: true}
	for _, tc := range []struct {
		name        string
		loki, proxy Answer
		differs     bool
		cut         bool
	}{
		{name: "equal totals change places", loki: pat(e("a", flat), e("b", flat)), proxy: pat(e("b", flat), e("a", flat))},
		{name: "a list that is not by total", loki: pat(e("a", `[10,1],[20,9],[30,5],[40,1]`), e("b", flat)), proxy: pat(e("b", flat), e("a", `[10,1],[20,9],[30,5],[40,1]`)), differs: true},
		{name: "another pattern of the same total", loki: pat(e("a", flat), e("b", flat)), proxy: pat(e("a", flat), e("c", flat)), differs: true},
		{name: "Loki mined later", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`)), cut: true},
		{name: "Loki mined later and a common bucket differs", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,6],[50,5],[60,1]`)), differs: true, cut: true},
		{name: "a pattern only the proxy has after the cut", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`), e("b", `[40,2]`)), differs: true, cut: true},
		// The 30-line rule over what Loki mined: a pattern the proxy answers with its 30 lines, fewer than 30 of them from
		// Loki's first bucket on, is one Loki would not answer from the lines it mined.
		{name: "a proxy-only pattern of 30 lines, under 30 after the cut", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`), e("c", `[10,10],[20,10],[30,4],[40,3],[50,3]`)), cut: true},
		{name: "a proxy-only pattern of 30 lines, all before the cut", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`), e("c", `[10,30]`)), cut: true},
		{name: "a proxy-only pattern of 30 lines after the cut", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`), e("c", `[10,10],[30,10],[40,10],[50,10]`)), differs: true, cut: true},
		{name: "a proxy-only pattern under 30 lines in all", loki: pat(e("a", `[30,5],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`), e("c", `[10,20],[40,2]`)), differs: true, cut: true},
		{name: "no cut, a proxy-only pattern of 30 lines", loki: pat(e("a", `[10,4],[20,5],[30,9],[40,5]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5]`), e("c", `[10,20],[20,5],[30,5]`)), differs: true},
		{name: "the proxy lacks the start", loki: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[30,9],[40,5],[50,5],[60,1]`)), differs: true},
		{name: "the proxy lacks the end", loki: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9]`)), differs: true},
		{name: "Loki lacks the end", loki: pat(e("a", `[10,4],[20,5],[30,9]`)), proxy: pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`)), differs: true},
	} {
		if d := CompareWith([]string{facetData}, tc.loki, tc.proxy, o); (len(d) > 0) != tc.differs {
			t.Errorf("%s: %+v", tc.name, d)
		}
		if cut := patternCut(tc.loki, tc.proxy); (cut != "") != tc.cut || tc.cut && !strings.Contains(cut, "after 30,") {
			t.Errorf("%s: the cut-off is given as %q", tc.name, cut)
		}
	}
}

func TestServicesOnlyVictoriaLogsHolds(t *testing.T) {
	vol := func(services ...string) Answer {
		var list []string
		for _, s := range services {
			list = append(list, `{"metric":{"service_name":"`+s+`"},"value":[1,"5"]}`)
		}
		return ok(`{"status":"success","data":{"resultType":"vector","result":[` + strings.Join(list, ",") + `]}}`)
	}
	const path = "/loki/api/v1/index/volume"
	for _, tc := range []struct {
		name, path  string
		loki, proxy Answer
		left        string
		differs     bool
	}{
		{name: "a service of the seed's list", path: path, loki: vol("api"), proxy: vol("api", "otel-worker"), left: "otel-worker"},
		{name: "a name that only looks like one", path: path, loki: vol("api"), proxy: vol("api", "otel-gateway"), differs: true},
		{name: "a service of the list Loki has too", path: path, loki: vol("api", "otel-worker"), proxy: vol("api"), differs: true},
		{name: "a service the proxy lacks beside one of the list", path: path, loki: vol("api", "web"), proxy: vol("api", "otel-worker"), left: "otel-worker", differs: true},
		{name: "another endpoint", path: "/loki/api/v1/query", loki: vol("api"), proxy: vol("api", "otel-worker"), differs: true},
		{name: "label values", path: "/loki/api/v1/label/service_name/values", loki: ok(`{"data":["api"]}`), proxy: ok(`{"data":["api","otel-frontend"]}`), left: "otel-frontend"},
	} {
		got, left := withoutVLOnlyServices(tc.path, tc.loki, tc.proxy)
		if strings.Join(left, ",") != tc.left {
			t.Errorf("%s: left out %q", tc.name, left)
		}
		if d := CompareWith([]string{facetLabels}, tc.loki, got, Options{}); (len(d) > 0) != tc.differs {
			t.Errorf("%s: %+v", tc.name, d)
		}
	}
}

func TestAnInstantQueryIsSentWithATime(t *testing.T) {
	now := time.Unix(1800000000, 0)
	q, _ := Probe{Path: "/loki/api/v1/query", Params: map[string]string{"query": "x"}}.Query(now)
	if q.Get("time") != "1800000000000000000" {
		t.Errorf("time %q", q.Get("time"))
	}
	if q, _ := (Probe{Path: "/loki/api/v1/query", Params: map[string]string{"time": "now-1h"}}).Query(now); q.Get("time") != "1799996400000000000" {
		t.Errorf("the case's own time is %q", q.Get("time"))
	}
	if q, _ := (Probe{Path: "/loki/api/v1/query_range", Params: map[string]string{}}).Query(now); q.Has("time") {
		t.Error("a range query has no time")
	}
	// With one time on both sides the sample time is part of the answer: another one is a difference.
	at := func(ts string) Answer {
		return ok(`{"data":{"resultType":"vector","result":[{"metric":{},"value":[` + ts + `,"1"]}]}}`)
	}
	if d := CompareWith([]string{facetValues}, at("1800000000"), at("1800000000.01"), Options{}); len(d) != 1 {
		t.Errorf("another sample time: %+v", d)
	}
}

func TestCountsReachPastTheEndByANegativeOffset(t *testing.T) {
	now := time.Unix(1800000000, 0)
	for query, past := range map[string]time.Duration{
		`sum(count_over_time({a="b"}[1m] offset -2m)) # shifted`:                               2 * time.Minute,
		`count_over_time({a="b"}[1m] offset -1h30m) / count_over_time({a="b"}[1m] offset -2m)`: 90 * time.Minute,
		`count_over_time({a="b"}[1m] offset 2m)`:                                               0,
		`count_over_time({a="b"}[1m])`:                                                         0,
		`{a="b"} |= "offset -2m"`:                                                              0,
	} {
		s, e := window(url.Values{"query": {query}, "start": {"1799996400"}, "end": {"1800000000"}}, now)
		if s != 1799996400*1e9 || e != 1800000000*1e9+int64(past) {
			t.Errorf("%s: %d to %d", query, s, e)
		}
	}
}

func TestSampleDigitsHaveOneRule(t *testing.T) {
	body := func(v string) Answer {
		return ok(`{"data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[60,"` + v + `"]]}]}}`)
	}
	for _, f := range []string{facetValues, facetData, facetResult, facetBody} {
		d := CompareWith([]string{f}, body("23873.570000000003"), body("23873.57"), Options{})
		if len(d) != 1 || !d[0].LastDigits || d[0].MaxRelDiff == 0 {
			t.Errorf("%s: the last digits: %+v", f, d)
		}
		if d := CompareWith([]string{f}, body("23873.57"), body("23873.58"), Options{}); len(d) != 1 || d[0].LastDigits {
			t.Errorf("%s: more than the last digits: %+v", f, d)
		}
		if d := CompareWith([]string{f}, body("1.0"), body("1"), Options{}); len(d) != 0 {
			t.Errorf("%s: one number written two ways: %+v", f, d)
		}
	}
	r := Result{Expected: "match", Verdict: verdictDiffers, OpenCases: []string{"x"}, Differences: []Difference{{LastDigits: true}}}
	if got := flagOf(r); got != flagLastDigits {
		t.Errorf("flag %q", got)
	}
	r.OpenCases = nil
	if got := flagOf(r); got != flagRegression {
		t.Errorf("last digits that no open case holds: flag %q", got)
	}
	r.OpenCases = []string{"x"}
	r.Differences = append(r.Differences, Difference{Facet: facetLabels})
	if got := flagOf(r); got != flagOpenCase {
		t.Errorf("a difference beside the last digits: flag %q", got)
	}
}

func TestALinkToAnOpenCaseHoldsWhileThatCaseDiffers(t *testing.T) {
	for _, flag := range []string{flagOpenCase, flagLastDigits} {
		linked := Result{Expected: "match", Verdict: verdictDiffers, Flag: flag, OpenCases: []string{"a/open"}}
		for verdict, want := range map[string]string{verdictDiffers: flag, verdictMatches: flagRegression, verdictBlocked: flagRegression, "": flagRegression} {
			cases := map[string]Result{"a/fixed": linked, "a/open": {Expected: "differ", Verdict: verdict}}
			linkOpenCases(cases)
			if got := cases["a/fixed"].Flag; got != want {
				t.Errorf("%s, the open case is %q: flag %q, want %q", flag, verdict, got, want)
			}
		}
	}
}

func TestVariantsAreNamedAsInTheComposeFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v.json")
	if err := os.WriteFile(path, []byte(`[{"name":"e2e-proxy-tail","url":"http://127.0.0.1:1","flags":[]},{"name":"e2e-proxy-underscore","url":"http://127.0.0.1:2","flags":[]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	variants, err := loadVariants(path)
	if err != nil {
		t.Fatal(err)
	}
	p := Probe{ProxyFlags: []string{"-label-values-indexed-cache=false"}}
	ChooseVariant(&p, []string{"-label-values-indexed-cache=true"}, variants)
	if p.Variant != lokiProfileVariant || p.Blocked != "" {
		t.Errorf("variant %q blocked %q", p.Variant, p.Blocked)
	}
}

func TestPatternsCutBelowTheMinimumAreNamed(t *testing.T) {
	pat := func(entries ...string) Answer {
		return ok(`{"status":"success","data":[` + strings.Join(entries, ",") + `]}`)
	}
	e := func(p, samples string) string {
		return `{"pattern":"` + p + `","level":"info","samples":[` + samples + `]}`
	}
	loki := pat(e("a", `[30,5],[40,5],[50,5],[60,1]`))
	proxy := pat(e("a", `[10,4],[20,5],[30,9],[40,5],[50,5],[60,1]`), e("c", `[10,10],[20,10],[30,4],[40,3],[50,3]`))
	cut := patternCut(loki, proxy)
	if !strings.Contains(cut, `{"level":"info","pattern":"c"} (10 of 30 lines)`) || strings.Contains(cut, `"pattern":"a"`) {
		t.Errorf("the left-out pattern is not named alone: %q", cut)
	}
	// A pattern Loki answers is never left out, whatever the proxy holds of it after the cut.
	both := pat(e("a", `[30,5],[40,5],[50,5],[60,1]`), e("c", `[40,1]`))
	if got := cutBelowMinLines(parse(both), parse(proxy)); len(got) != 0 {
		t.Errorf("a pattern Loki has is left out: %+v", got)
	}
	if d := CompareWith([]string{facetData}, both, proxy, Options{Patterns: true}); len(d) == 0 {
		t.Error("a pattern both sides answer with other samples is a difference")
	}
	// Without a cut nothing is left out.
	if got := cutBelowMinLines(parse(proxy), parse(proxy)); got != nil {
		t.Errorf("no cut: %+v", got)
	}
	parse(ok(`{}`)).dropPatterns([]cutPattern{{key: "x"}})
}
