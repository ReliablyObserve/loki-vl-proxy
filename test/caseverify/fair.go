package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/casefixtures"
)

// Some answers of Loki are one of several it may give: the series it keeps among those tied at the cut of a topk,
// the failing line a pipeline error names. Two such answers differ without either being wrong. The rules here accept
// a difference only when Loki itself proves that the proxy's answer is one it may give; that takes one more request
// to Loki, recorded under an id of its own (`<case>#operand`, `<case>#named-line`). A rule that finds a real
// difference leaves it standing, and one that cannot ask Loki says so: such a case is never a match.

// lokiAsk asks Loki one more request of a case, recorded under the case's id and this suffix.
type lokiAsk func(suffix string, req Request) Answer

// settlement is what the rules made of the differences of two answers.
type settlement struct {
	left      []Difference // the differences that stand
	accepted  []string     // why a difference was accepted, one line each
	unchecked string       // why what is left cannot be decided
}

// settle applies the rules to the differences of a case's answers.
func settle(req Request, q url.Values, diffs []Difference, loki, proxy Answer, ask lokiAsk) settlement {
	s := settlement{left: diffs}
	if len(diffs) == 0 {
		return s
	}
	switch {
	case req.Path != "/loki/api/v1/query" && req.Path != "/loki/api/v1/query_range":
	case loki.OK() && proxy.OK():
		settleRanking(&s, req, q, loki, proxy, ask)
	case loki.Status == proxy.Status && len(diffs) == 1 && diffs[0].Facet == facetError:
		settleNamedLine(&s, req, q, loki, proxy, ask)
	}
	return s
}

func (s *settlement) accept(why string) { s.left, s.accepted = nil, append(s.accepted, why) }

// visitNodes calls visit for every pointer of a LogQL tree; the depth bounds a cyclic value.
func visitNodes(v reflect.Value, depth int, visit func(any)) {
	if depth > 64 || !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			visit(v.Interface())
			visitNodes(v.Elem(), depth+1, visit)
		}
	case reflect.Interface:
		if !v.IsNil() {
			visitNodes(v.Elem(), depth+1, visit)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				visitNodes(v.Field(i), depth+1, visit)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			visitNodes(v.Index(i), depth+1, visit)
		}
	}
}

// ---- ties at the cut of a ranking ----

// sampleFacets are the facets a tie at the cut moves: which series an answer holds, and their samples.
var sampleFacets = map[string]bool{facetLabels: true, facetValues: true, facetData: true, facetResult: true,
	facetCount: true, facetTimestamps: true}

// samples are the samples of a metric answer: time -> series -> value as written.
type samples map[string]map[string]string

func rankSpecOf(agg *logql.VectorAggregation) *RankSpec {
	if (agg.Op != logql.VectorTopK && agg.Op != logql.VectorBottomK) || !agg.HasParam || agg.Param < 1 {
		return nil
	}
	return &RankSpec{K: int(agg.Param), Descending: agg.Op == logql.VectorTopK, Grouping: agg.Grouping}
}

// samplesOf reads an answer's samples per ranking group.
func samplesOf(a Answer, spec *RankSpec) (map[string]samples, error) {
	groups, err := decodeRanked(a, spec)
	if err != nil {
		return nil, err
	}
	out := map[string]samples{}
	for g, series := range groups {
		out[g] = samples{}
		for key, points := range series {
			for ts, v := range points {
				if out[g][ts] == nil {
					out[g][ts] = map[string]string{}
				}
				out[g][ts][key] = v
			}
		}
	}
	return out, nil
}

// sameDigits is equality of two sample values with no tolerance: a tie is a tie in every digit.
func sameDigits(a, b string) bool {
	x, errX := strconv.ParseFloat(a, 64)
	y, errY := strconv.ParseFloat(b, 64)
	if errX != nil || errY != nil {
		return a == b
	}
	return x == y || math.IsNaN(x) && math.IsNaN(y)
}

func beats(spec *RankSpec, a, b string) bool {
	x, _ := strconv.ParseFloat(a, 64)
	y, _ := strconv.ParseFloat(b, 64)
	if spec.Descending {
		return x > y
	}
	return x < y
}

// cutOf is the value of a step's last place.
func cutOf(spec *RankSpec, step map[string]string) string {
	cut, first := "", true
	for _, v := range step {
		if first || beats(spec, cut, v) {
			cut, first = v, false
		}
	}
	return cut
}

// settleRanking accepts the differences a tie at the cut of the query's one ranking explains.
func settleRanking(s *settlement, req Request, q url.Values, loki, proxy Answer, ask lokiAsk) {
	for _, d := range s.left {
		if !sampleFacets[d.Facet] {
			return
		}
	}
	if parse(loki).facet(facetResultType, 200) != parse(proxy).facet(facetResultType, 200) {
		return
	}
	expr, err := logql.Parse(q.Get("query"))
	if err != nil {
		return
	}
	var rankings []*logql.VectorAggregation
	visitNodes(reflect.ValueOf(expr), 0, func(n any) {
		if agg, ok := n.(*logql.VectorAggregation); ok && (agg.Op == logql.VectorTopK || agg.Op == logql.VectorBottomK) {
			rankings = append(rankings, agg)
		}
	})
	if len(rankings) != 1 || rankSpecOf(rankings[0]) == nil {
		return
	}
	ranking, spec := rankings[0], rankSpecOf(rankings[0])
	if expr == logql.Expr(ranking) {
		settleOuterRanking(s, req, q, loki, proxy, ranking, spec, ask)
		return
	}
	settleInnerRanking(s, req, q, loki, proxy, expr, ranking, spec, ask)
}

// operandOf asks Loki for what the query ranks, over the same request.
func operandOf(req Request, q url.Values, ranking *logql.VectorAggregation, spec *RankSpec, ask lokiAsk) (map[string]samples, string) {
	over := url.Values{}
	for k, v := range q {
		over[k] = v
	}
	over.Set("query", ranking.Inner.String())
	req.Query = over.Encode()
	a := ask("operand", req)
	if why := unusable("Loki", a); why != "" {
		return nil, "the series the query ranks could not be read: " + strings.TrimSuffix(why, "; ")
	}
	if !a.OK() {
		return nil, fmt.Sprintf("the series the query ranks could not be read: Loki answered %d", a.Status)
	}
	operand, err := samplesOf(a, spec)
	if err != nil {
		return nil, "the series the query ranks could not be read: " + err.Error()
	}
	return operand, ""
}

// settleOuterRanking accepts two answers of a topk or bottomk when, at every step where they differ, the ranked
// values are the same to the last digit, the series above the cut are the same, the ranking is full, and Loki itself
// has every series only the proxy chose at the cut's value.
func settleOuterRanking(s *settlement, req Request, q url.Values, loki, proxy Answer, ranking *logql.VectorAggregation, spec *RankSpec, ask lokiAsk) {
	l, errL := samplesOf(loki, spec)
	p, errP := samplesOf(proxy, spec)
	if errL != nil || errP != nil || len(l) != len(p) {
		return
	}
	type pick struct{ group, ts, series, cut string }
	var ours, theirs []pick
	steps := 0
	for g, lg := range l {
		pg, ok := p[g]
		if !ok || len(lg) != len(pg) {
			return
		}
		for ts, a := range lg {
			b, ok := pg[ts]
			if !ok || len(a) != len(b) {
				return
			}
			if !sameValues(a, b) {
				return
			}
			cut, differs := cutOf(spec, a), false
			for _, side := range []struct {
				this, other map[string]string
				picks       *[]pick
			}{{a, b, &theirs}, {b, a, &ours}} {
				for series, v := range side.this {
					w, held := side.other[series]
					if held && sameDigits(v, w) {
						continue
					}
					if held || !sameDigits(v, cut) || len(a) < spec.K {
						return // another value, a series above the cut, or a ranking with room left: a difference
					}
					differs = true
					*side.picks = append(*side.picks, pick{g, ts, series, cut})
				}
			}
			if differs {
				steps++
			}
		}
	}
	if steps == 0 {
		return
	}
	operand, why := operandOf(req, q, ranking, spec, ask)
	if why != "" {
		s.unchecked = "the ranked values are equal and the series at the cut differ, but " + why
		return
	}
	// Loki's own choice must be at the cut in this second read, or the read says nothing about the first.
	for _, x := range theirs {
		if v, ok := operand[x.group][x.ts][x.series]; !ok || !sameDigits(v, x.cut) {
			s.unchecked = fmt.Sprintf("Loki's own choice %s at %s is not at the cut (%s) when it answers the ranked series alone", x.series, x.ts, x.cut)
			return
		}
	}
	for _, x := range ours {
		v, ok := operand[x.group][x.ts][x.series]
		if !ok || !sameDigits(v, x.cut) {
			if !ok {
				v = "no sample"
			}
			s.left = append(s.left, Difference{Facet: facetRanked, Loki: clip(fmt.Sprintf("t=%s: %s has %s", x.ts, x.series, v)),
				Proxy: clip("ranked among the ties at " + x.cut)})
			return
		}
	}
	s.accept(fmt.Sprintf("ties at the cut of the ranking: at %d step(s) the ranked values are equal to the last digit and only the choice among "+
		"tied series differs; Loki has each of the %d series the proxy chose at the cut's value", steps, len(ours)))
}

// sameValues reports whether two steps hold the same multiset of values, digit for digit.
func sameValues(a, b map[string]string) bool {
	list := func(m map[string]string) []float64 {
		out := make([]float64, 0, len(m))
		for _, v := range m {
			f, _ := strconv.ParseFloat(v, 64)
			out = append(out, f)
		}
		slices.Sort(out)
		return out
	}
	return slices.EqualFunc(list(a), list(b), func(x, y float64) bool { return x == y || math.IsNaN(x) && math.IsNaN(y) })
}

// maxChoices bounds the choices among ties tried for one step.
const maxChoices = 4096

// settleInnerRanking looks at a ranking inside the query. Where the query is a sum over it, every choice Loki may
// make among the ties is tried: the proxy's step is accepted when one of them gives it, and stands when none does.
// Under any other operation a differing step without a tie stands, and one with a tie cannot be decided.
func settleInnerRanking(s *settlement, req Request, q url.Values, loki, proxy Answer, expr logql.Expr, ranking *logql.VectorAggregation, spec *RankSpec, ask lokiAsk) {
	whole := &RankSpec{}
	l, errL := samplesOf(loki, whole)
	p, errP := samplesOf(proxy, whole)
	if errL != nil || errP != nil {
		return
	}
	ls, ps := l[""], p[""]
	times := map[string]bool{}
	for ts := range ls {
		times[ts] = true
	}
	for ts := range ps {
		times[ts] = true
	}
	var differing []string
	for ts := range times {
		if !sameStep(ls[ts], ps[ts]) {
			differing = append(differing, ts)
		}
	}
	if len(differing) == 0 {
		return
	}
	sort.Strings(differing)
	operand, why := operandOf(req, q, ranking, spec, ask)
	if why != "" {
		s.unchecked = "the query holds a ranking, whose ties Loki breaks in no fixed order, but " + why
		return
	}
	sum, _ := expr.(*logql.VectorAggregation)
	if sum != nil && (sum.Op != logql.VectorSum || sum.Inner != logql.Expr(ranking)) {
		sum = nil
	}
	for _, ts := range differing {
		choices, tied := rankedChoices(operand, ts, spec)
		if !tied {
			s.unchecked = ""
			return // no tie at this step: a difference
		}
		if sum == nil || choices == nil {
			s.unchecked = fmt.Sprintf("the ranking inside the query ties at its cut at %s, and which answers Loki may give there cannot be worked out", ts)
			continue
		}
		var lokiOK, proxyOK bool
		for _, c := range choices {
			got := sumBy(c, sum.Grouping)
			lokiOK = lokiOK || sameStep(got, ls[ts])
			proxyOK = proxyOK || sameStep(got, ps[ts])
		}
		if !lokiOK {
			s.unchecked = fmt.Sprintf("no choice among the ties at %s gives Loki's own answer, so the check says nothing about the proxy's", ts)
			continue
		}
		if !proxyOK {
			s.unchecked = ""
			return // no choice among the ties gives the proxy's step: a difference
		}
	}
	if s.unchecked == "" {
		s.accept(fmt.Sprintf("ties at the cut of the ranking inside the sum: at %d step(s) the proxy's sums are those of another choice among the series "+
			"Loki has tied", len(differing)))
	}
}

func sameStep(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || !sameDigits(v, w) {
			return false
		}
	}
	return true
}

// rankedChoices are the sets of series a ranking may keep at ts, one per choice among the ties of every group; tied
// is false when it has no choice. The list is nil when there are more than maxChoices.
func rankedChoices(operand map[string]samples, ts string, spec *RankSpec) (choices []map[string]string, tied bool) {
	choices = []map[string]string{{}}
	for _, steps := range operand {
		step := steps[ts]
		names := make([]string, 0, len(step))
		for n := range step {
			names = append(names, n)
		}
		sort.Slice(names, func(i, j int) bool {
			if sameDigits(step[names[i]], step[names[j]]) {
				return names[i] < names[j]
			}
			return beats(spec, step[names[i]], step[names[j]])
		})
		k := min(spec.K, len(names))
		if k == 0 {
			continue
		}
		cut := step[names[k-1]]
		low := slices.IndexFunc(names, func(n string) bool { return sameDigits(step[n], cut) })
		high := low
		for high < len(names) && sameDigits(step[names[high]], cut) {
			high++
		}
		picks := [][]string{{}}
		if high > k {
			tied = true
			picks = combinations(names[low:high], k-low)
		} else {
			low = k
		}
		if picks == nil || choices == nil || len(choices)*len(picks) > maxChoices {
			choices = nil
			continue
		}
		var next []map[string]string
		for _, c := range choices {
			for _, pick := range picks {
				set := make(map[string]string, len(c)+k)
				for n, v := range c {
					set[n] = v
				}
				for _, n := range append(slices.Clone(names[:low]), pick...) {
					set[n] = step[n]
				}
				next = append(next, set)
			}
		}
		choices = next
	}
	return choices, tied
}

// combinations are the ways to choose n of the names, nil when there are more than maxChoices.
func combinations(names []string, n int) [][]string {
	out := [][]string{{}}
	for i, name := range names {
		var next [][]string
		for _, c := range out {
			if len(c) < n {
				next = append(next, append(slices.Clone(c), name))
			}
			if len(c)+len(names)-i-1 >= n {
				next = append(next, c)
			}
		}
		if out = next; len(out) > maxChoices {
			return nil
		}
	}
	return out
}

// sumBy is Loki's sum over a step's series; the values are added in ascending order, and compare digit for digit, so
// a sum that depends on the order of its terms is no proof.
func sumBy(step map[string]string, g *logql.Grouping) map[string]string {
	terms := map[string][]float64{}
	spec := &RankSpec{Grouping: g}
	for series, v := range step {
		var labels map[string]string
		_ = json.Unmarshal([]byte(series), &labels)
		key := "{}"
		if g != nil {
			// In the spelling of an answer's series keys.
			var kept map[string]string
			_ = json.Unmarshal([]byte(spec.group(labels)), &kept)
			text, _ := json.Marshal(kept)
			key = string(text)
		}
		f, _ := strconv.ParseFloat(v, 64)
		terms[key] = append(terms[key], f)
	}
	out := make(map[string]string, len(terms))
	for key, list := range terms {
		slices.Sort(list)
		total := 0.0
		for _, f := range list {
			total += f
		}
		out[key] = strconv.FormatFloat(total, 'f', -1, 64)
	}
	return out
}

// ---- the failing line a pipeline error names ----

var namedSeries = regexp.MustCompile(`(?s)for series: '(\{.*?\})'\.?(?:\n|$)`)

func errorText(a Answer) string {
	s, _ := parse(a).facet(facetError, a.Status).(string)
	return s
}

// settleNamedLine accepts two pipeline errors that name different lines when the rest of the text is equal and Loki,
// asked for the lines with the labels the proxy names and no others, fails with the proxy's text.
func settleNamedLine(s *settlement, req Request, q url.Values, loki, proxy Answer, ask lokiAsk) {
	lt, pt := errorText(loki), errorText(proxy)
	named := namedSeries.FindStringSubmatch(pt)
	if named == nil || namedSeries.FindString(lt) == "" || maskPipelineSeries(lt) != maskPipelineSeries(pt) {
		return
	}
	narrowed, why := narrowedTo(q.Get("query"), named[1])
	if why != "" {
		s.unchecked = "the errors are equal but for the line they name, and whether the proxy's line fails in Loki cannot be checked: " + why
		return
	}
	over := url.Values{}
	for k, v := range q {
		over[k] = v
	}
	over.Set("query", narrowed)
	req.Query = over.Encode()
	a := ask("named-line", req)
	switch {
	case unusable("Loki", a) != "":
		s.unchecked = "the errors are equal but for the line they name, and whether the proxy's line fails in Loki cannot be checked: " +
			strings.TrimSuffix(unusable("Loki", a), "; ")
	case a.OK():
		s.left[0].Loki = clip("no error for the line the proxy names; its own error: " + lt)
	case a.Status == proxy.Status && errorText(a) == pt:
		s.accept("the error names one of several failing lines: the status, the type and the text around the line are equal, and the line the proxy " +
			"names fails in Loki with the proxy's text")
	default:
		s.unchecked = "the errors are equal but for the line they name; asked for the proxy's line alone, Loki answered another text: " + oneLine(errorText(a), 300)
	}
}

// narrowedTo is the query over only the lines that carry the labels of a series: a label filter for each after the
// last stage of its pipeline, before an unwrap.
func narrowedTo(query, series string) (string, string) {
	expr, err := logql.Parse(query)
	if err != nil {
		return "", "the query does not parse"
	}
	labels, err := logql.ParseLogQuery(series)
	if err != nil || labels.Selector == nil {
		return "", "the series the proxy names does not parse"
	}
	var leaves []*logql.LogQuery
	visitNodes(reflect.ValueOf(expr), 0, func(n any) {
		if leaf, ok := n.(*logql.LogQuery); ok {
			leaves = append(leaves, leaf)
		}
	})
	if len(leaves) != 1 {
		return "", fmt.Sprintf("the query reads lines in %d places", len(leaves))
	}
	var filters []logql.Stage
	for _, m := range labels.Selector.Matchers {
		if strings.HasPrefix(m.Name, "__error") {
			continue
		}
		filters = append(filters, &logql.LabelFilterStage{Raw: m.Name + "=" + strconv.Quote(m.Value)})
	}
	leaf := leaves[0]
	at := slices.IndexFunc(leaf.Pipeline, func(st logql.Stage) bool { _, ok := st.(*logql.UnwrapStage); return ok })
	if at < 0 {
		at = len(leaf.Pipeline)
	}
	leaf.Pipeline = slices.Concat(leaf.Pipeline[:at], filters, leaf.Pipeline[at:])
	out := expr.String()
	if _, err := logql.Parse(out); err != nil {
		return "", "the narrowed query does not parse"
	}
	for _, f := range filters {
		// A label_replace keeps its operand's own text: a filter that is not in the query narrows nothing.
		if !strings.Contains(out, f.String()) {
			return "", "the query's text cannot be narrowed"
		}
	}
	return out, ""
}

// ---- services only VictoriaLogs holds ----

// servicePaths are the endpoints that list services: a service the stack's seed writes to VictoriaLogs alone is on
// the proxy's list and cannot be on Loki's.
var servicePaths = map[string]bool{"/loki/api/v1/index/volume": true, "/loki/api/v1/index/volume_range": true,
	"/loki/api/v1/label/service_name/values": true}

// withoutVLOnlyServices is the proxy's answer without the services of the seed's own list
// (casefixtures.VictoriaLogsOnlyServices), and their names. A service Loki answers too is never left out.
func withoutVLOnlyServices(path string, loki, proxy Answer) (Answer, []string) {
	if !servicePaths[path] || !loki.OK() || !proxy.OK() {
		return proxy, nil
	}
	service := func(item any) string {
		if s, ok := item.(string); ok {
			return s
		}
		s, _ := field(labelsOf(item), "service_name").(string)
		return s
	}
	list := func(doc any) []any {
		if l, ok := field(doc, "data").([]any); ok {
			return l
		}
		l, _ := field(doc, "data", "result").([]any)
		return l
	}
	inLoki := map[string]bool{}
	for _, item := range list(parse(loki).doc) {
		inLoki[service(item)] = true
	}
	var doc map[string]any
	dec := json.NewDecoder(strings.NewReader(proxy.Body))
	dec.UseNumber()
	if dec.Decode(&doc) != nil {
		return proxy, nil
	}
	var kept []any
	var out []string
	for _, item := range list(doc) {
		if name := service(item); slices.Contains(casefixtures.VictoriaLogsOnlyServices, name) && !inLoki[name] {
			out = append(out, name)
			continue
		}
		kept = append(kept, item)
	}
	if len(out) == 0 {
		return proxy, nil
	}
	if data, ok := doc["data"].(map[string]any); ok {
		data["result"] = kept
	} else {
		doc["data"] = kept
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if enc.Encode(doc) != nil {
		return proxy, nil
	}
	proxy.Body = b.String()
	sort.Strings(out)
	return proxy, slices.Compact(out)
}

// ---- the window the line counts cover ----

// readsPast is how far after its evaluation time a query reads: the largest negative offset of its ranges.
func readsPast(query string) time.Duration {
	expr, err := logql.Parse(query)
	if err != nil || expr == nil {
		return 0
	}
	past := time.Duration(0)
	visitNodes(reflect.ValueOf(expr), 0, func(n any) {
		r, ok := n.(*logql.RangeAggregation)
		if !ok {
			return
		}
		if text, negative := strings.CutPrefix(strings.TrimSpace(r.Offset), "-"); negative {
			if d, ok := logql.ParseUnitDuration(strings.TrimSpace(text)); ok {
				past = max(past, d)
			}
		}
	})
	return past
}
