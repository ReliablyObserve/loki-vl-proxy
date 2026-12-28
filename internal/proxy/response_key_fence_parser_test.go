package proxy

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// A fence screen decides from the query text, before any parse, whether a response key carries a version constant.
// The parser accepts spellings the screens must read as well: every keyword in any case (TOPK(, sum WITHOUT,
// | UNWRAP, | KEEP) and any character Go calls white space before the parenthesis of a function keyword
// (sort\v(). These tests parse a query and read the construct a fence guards from the tree, then require the
// fence to fire: a query whose tree holds the construct and whose key lacks the fence would serve a reply cached
// before the behaviour change.

// fenceFacts are the constructs the response key fences guard, read from the parsed tree.
type fenceFacts struct {
	keepBeforeUnwrap  bool // a keep stage before an unwrap stage of one log query
	keep              bool
	ip                bool // an ip() line filter or label filter
	labelFilterStages int
	reservedCase      bool // a matcher or label filter on _time, _stream or _stream_id in another case
	reservedLabel     bool // a matcher or label filter on _time, _stream, _stream_id in any case, or _msg
	keywordSpelling   bool // a label spelled Ip, IP or Label_replace
	presence          bool // a label filter or line filter `!= ""`
	logfmt            bool
	json              bool
	// perStreamSeries is a construct whose series the proxy reads per stream: a without fold, an unwrap, or topk,
	// bottomk, sort, sort_desc or label_replace.
	perStreamSeries bool
	// rankOverBinary is a ranking, stddev or stdvar whose operand is a binary operation.
	rankOverBinary bool
	// rankOverBinaryLabelReplace is such an operand that holds a label_replace call.
	rankOverBinaryLabelReplace bool
	// levelChain is a read that may carry the detected_level chain: a range aggregation, or a stage that names
	// detected_level (a label filter on it, keep or drop of it).
	levelChain bool
	// emptyWithoutOperand is a binary operation with an operand that is a sum, avg, min or max `without ()`.
	emptyWithoutOperand bool
	// labelReplaceRanking is label_replace calls at the root around a chain of rankings and vector aggregations that
	// holds a ranking and no stddev or stdvar.
	labelReplaceRanking bool
}

// labelReplaceAroundRankingExpr reads labelReplaceRanking from the tree.
func labelReplaceAroundRankingExpr(e logqlpkg.Expr) bool {
	under := false
	for {
		o, ok := e.(*logqlpkg.OpaqueMetricExpr)
		if !ok || !strings.EqualFold(o.Func, "label_replace") || !o.Typed || o.Inner == nil {
			break
		}
		e, under = o.Inner, true
	}
	ranked := false
	for {
		v, ok := e.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		switch v.Op {
		case logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
			ranked = true
		case logqlpkg.VectorStddev, logqlpkg.VectorStdvar:
			return false
		}
		e = v.Inner
	}
	return under && ranked
}

// keepsEveryOperandSeries reports a sum, avg, min or max with a `without` clause of no label, read from the tree.
func keepsEveryOperandSeries(e logqlpkg.Expr) bool {
	v, ok := e.(*logqlpkg.VectorAggregation)
	if !ok || v.Grouping == nil || !v.Grouping.Without || len(v.Grouping.Labels) != 0 {
		return false
	}
	switch v.Op {
	case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax:
		return true
	}
	return false
}

func (f *fenceFacts) name(name string, comparison bool) {
	if name == detectedLevelLabel {
		f.levelChain = true
	}
	if !comparison {
		return
	}
	if logsql.ReservedFieldNameOtherCase(name) {
		f.reservedCase = true
	}
	if reservedLabelWord(name) {
		f.reservedLabel = true
	}
}

func (f *fenceFacts) labelName(name string) {
	if name == detectedLevelLabel {
		f.levelChain = true
	}
	// The scanner lower cases a word with strings.ToLower before it looks the word up.
	if lower := strings.ToLower(name); (lower == "ip" && name != "ip") || (lower == "label_replace" && name != "label_replace") {
		f.keywordSpelling = true
	}
}

// comparesLabel reports a label filter expression with a comparison in it.
func comparesLabel(e *logqlpkg.LabelFilterExpr) bool {
	if e == nil {
		return false
	}
	if e.Op == logqlpkg.LabelFilterLeaf {
		return e.Cmp != ""
	}
	return comparesLabel(e.Left) || comparesLabel(e.Right)
}

func (f *fenceFacts) labelFilter(e *logqlpkg.LabelFilterExpr) {
	if e == nil {
		return
	}
	if e.Op == logqlpkg.LabelFilterLeaf {
		f.name(e.Name, true)
		f.labelName(e.Name)
		// A string literal the parser cannot read leaves the leaf's kind empty (the stage is still accepted): read its text.
		if e.Kind == logqlpkg.LabelFilterValueIP || e.Kind == logqlpkg.LabelFilterValueNone && containsFold(e.Leaf, "ip") {
			f.ip = true
		}
		if e.Cmp == "!=" && e.Kind == logqlpkg.LabelFilterValueString && e.Value == "" {
			f.presence = true
		}
		return
	}
	f.labelFilter(e.Left)
	f.labelFilter(e.Right)
}

func (f *fenceFacts) logQuery(lq *logqlpkg.LogQuery) {
	for _, m := range lq.Selector.Matchers {
		f.name(m.Name, true)
		f.labelName(m.Name)
	}
	keepAt := -1
	for i, st := range lq.Pipeline {
		switch s := st.(type) {
		case *logqlpkg.KeepStage:
			f.keep = true
			if keepAt < 0 {
				keepAt = i
			}
			for _, m := range s.Matchers {
				f.name(m.Name, true)
			}
			for _, l := range s.Labels {
				f.labelName(l)
			}
		case *logqlpkg.DropStage:
			for _, m := range s.Matchers {
				f.name(m.Name, true)
			}
			for _, l := range s.Labels {
				f.labelName(l)
			}
		case *logqlpkg.UnwrapStage:
			f.perStreamSeries = true
			if keepAt >= 0 {
				f.keepBeforeUnwrap = true
			}
		case *logqlpkg.LabelFilterStage:
			// A stage with no comparison (`| a`) filters nothing the fence is about.
			if comparesLabel(s.Expr) {
				f.labelFilterStages++
			}
			f.labelFilter(s.Expr)
		case *logqlpkg.LineFilterStage:
			if s.IP {
				f.ip = true
			}
			for _, a := range s.Or {
				if a.IP {
					f.ip = true
				}
			}
			if s.Op == logqlpkg.LineFilterExcludes && s.Value == "" {
				f.presence = true
			}
		case *logqlpkg.ParserStage:
			switch s.Type {
			case logqlpkg.ParserLogfmt:
				f.logfmt = true
			case logqlpkg.ParserJSON:
				f.json = true
			}
		}
	}
}

func (f *fenceFacts) expr(e logqlpkg.Expr) {
	switch e := e.(type) {
	case *logqlpkg.LogQuery:
		f.logQuery(e)
	case *logqlpkg.RangeAggregation:
		f.levelChain = true
		f.expr(e.Inner)
	case *logqlpkg.VectorAggregation:
		switch e.Op {
		case logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
			f.perStreamSeries = true
		}
		if e.Grouping != nil && e.Grouping.Without {
			f.perStreamSeries = true
		}
		if holdsBinaryOperand(e.Inner) {
			switch e.Op {
			case logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc, logqlpkg.VectorStddev, logqlpkg.VectorStdvar:
				f.rankOverBinary = true
				f.rankOverBinaryLabelReplace = f.rankOverBinaryLabelReplace || exprHoldsLabelReplace(e.Inner)
			}
		}
		f.expr(e.Inner)
	case *logqlpkg.BinOpExpr:
		if keepsEveryOperandSeries(e.Left) || keepsEveryOperandSeries(e.Right) {
			f.emptyWithoutOperand = true
		}
		f.expr(e.Left)
		f.expr(e.Right)
	case *logqlpkg.OpaqueMetricExpr:
		if e.Func == "label_replace" {
			f.perStreamSeries = true
		}
		if e.Inner != nil {
			f.expr(e.Inner)
		}
	}
}

// factsOf parses query as the proxy does and reads the facts; ok is false for a query the parser or the validation
// rejects (it has no tree).
func factsOf(query string) (facts fenceFacts, expr logqlpkg.Expr, ok bool) {
	expr, msg := logqlpkg.ValidateLogQLExpr(query)
	if msg != "" || expr == nil {
		return facts, nil, false
	}
	facts.expr(expr)
	facts.labelReplaceRanking = labelReplaceAroundRankingExpr(expr)
	return facts, expr, true
}

// fenceComments are `#` comments to the end of a line, with quote characters a scanner that skips quoted text must
// not read as one.
var fenceComments = []string{"#c\n", "# \"\n", "# `\n", "#'\n", "#\n", "# a=\"b\n"}

var fenceBlanks = []string{" ", "\t", "\n", "\r", "\v", "\f", " ", " ", "\u0085", "　", " ", " "}

// respell rewrites query outside quoted text: random case for words, random white space for blanks and between
// tokens. Every result is a spelling the parser may accept or reject; the tests read the tree of the ones it
// accepts.
func respell(query string, rng *rand.Rand) string {
	var b strings.Builder
	for i := 0; i < len(query); {
		c := query[i]
		switch {
		case c == '"' || c == '`':
			j := skipQuoted(query, i)
			b.WriteString(query[i : j+1])
			i = j + 1
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			j := i + 1
			for j < len(query) && (query[j] == '_' || query[j] == '.' || query[j] >= 'a' && query[j] <= 'z' || query[j] >= 'A' && query[j] <= 'Z' || query[j] >= '0' && query[j] <= '9') {
				j++
			}
			w := query[i:j]
			switch rng.Intn(10) {
			case 0:
				w = strings.ToUpper(w)
			case 3:
				// The letters that lower case to an ASCII k or i read as those letters in a keyword.
				w = strings.NewReplacer("k", "\u212a", "i", "\u0130", "s", "\u017f").Replace(w)
			case 1:
				w = strings.ToTitle(w[:1]) + w[1:]
			case 2:
				bs := []byte(w)
				for k := range bs {
					if rng.Intn(2) == 0 {
						bs[k] ^= 0x20 * byte(boolInt(bs[k] >= 'a' && bs[k] <= 'z' || bs[k] >= 'A' && bs[k] <= 'Z'))
					}
				}
				w = string(bs)
			}
			b.WriteString(w)
			i = j
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			b.WriteString(fenceBlank(rng, 12))
			if rng.Intn(8) == 0 {
				b.WriteString(fenceBlank(rng, 12))
			}
			i++
		case c == '(' || c == '|' || c == '=' || c == '!' || c == ',' || c == ')' || c == '[' || c == '{' || c == '~':
			if rng.Intn(10) == 0 {
				b.WriteString(fenceBlank(rng, 12))
			}
			b.WriteByte(c)
			if rng.Intn(10) == 0 {
				b.WriteString(fenceBlank(rng, 12))
			}
			i++
		default:
			b.WriteByte(c)
			i++
		}
	}
	return b.String()
}

// fenceBlank is a blank: mostly one of the four the lexer skips, and with a 1 in unicodeOdds chance any character Go
// calls white space.
func fenceBlank(rng *rand.Rand, unicodeOdds int) string {
	if rng.Intn(8) == 0 {
		return fenceComments[rng.Intn(len(fenceComments))]
	}
	if rng.Intn(unicodeOdds) == 0 {
		return fenceBlanks[rng.Intn(len(fenceBlanks))]
	}
	return fenceBlanks[rng.Intn(4)]
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// fenceShapeRequest is a query_range request with a window and a step, so Grafana range tokens resolve.
func fenceShapeRequest(query string) *http.Request {
	v := url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {"15"}}
	return httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
}

// conversionCallRE is an unwrap conversion written with no blank around its parenthesis.
var conversionCallRE = regexp.MustCompile(`unwrap\s+(?:bytes|duration_seconds|duration)\([^\s()]+\)`)

// fenceWants is, per fence, whether the parsed tree of query holds the construct the fence guards; nil for a query
// the parser rejects (it has no tree).
func fenceWants(query string) map[string]bool {
	f, expr, ok := factsOf(query)
	if !ok {
		return nil
	}
	r := fenceShapeRequest(query)
	want := map[string]bool{
		"keep-metadata-projection": f.keep,
		"keep-unwrap-identity":     f.keepBeforeUnwrap,
		"ip-label-filter":          f.ip,
		"repeated-label-filters":   f.labelFilterStages >= 2,
		"reserved-field-case":      f.reservedCase,
		"reserved-field-labels":    f.reservedLabel,
		"keyword-label-names":      f.keywordSpelling,
		"stream-level-series":      f.perStreamSeries || f.levelChain,
		"rank-over-binary":         f.rankOverBinary,
		"rank-over-binary-lr":      f.rankOverBinaryLabelReplace,
		"binary-empty-without":     f.emptyWithoutOperand,
		"label-replace-ranking":    f.labelReplaceRanking,
		// An unwrap stage of the tree that the text does not write `| unwrap ` (outside quotes and comments): the
		// printed tree writes each stage so.
		"unwrap-blank-spelling": strings.Count(textOutsideQuotes(expr.String()), "| unwrap ") >
			strings.Count(strings.ToLower(textOutsideQuotes(query)), "| unwrap "),
		// An unwrap conversion of the tree that the text does not write `<conversion>(<label>)` with no blank around its
		// parenthesis: the printed tree writes each conversion so.
		"unwrap-conversion-blank": len(conversionCallRE.FindAllString(strings.ToLower(textOutsideQuotes(expr.String())), -1)) >
			len(conversionCallRE.FindAllString(strings.ToLower(textOutsideQuotes(query)), -1)),
		// Read by fenceGains: the text screen of repeated filters also counts a quoted text that looks like a stage.
		"a-label-filter-stage": f.labelFilterStages >= 1,
	}
	want["unpack-metric"] = metricOverUnpack(expr)
	// A template that calls a function or reads ._line, read from the printed tree's templates.
	want["template-functions"] = treeTemplateChanged(fenceVariablesResolved(query), expr)
	// A log query whose line_format calls a function and whose later line filter has `or` alternatives, read from
	// the tree: the template stages the proxy evaluates with a filter the evaluator now runs whole.
	want["template-line-filters"] = logTemplateThenOrFilter(expr)
	// A log query whose unpack runs before a line_format that calls a function and a later line filter, read from the
	// tree: the evaluator now runs the unpack.
	want["template-unpack-prefix"] = logUnpackThenTemplateFilter(expr)
	// A vector aggregation grouped by a label that the last stage of its range writes with a template that calls a
	// function, read from the tree: the evaluator keeps the group whose label the template wrote empty.
	want["template-empty-labels"] = groupsByTemplateLabel(expr)
	// An unwrap after a label_format that writes one label reference, read from the tree.
	want["unwrap-label-format-template"] = unwrapReadsLabelFormatTemplate(expr)
	want["two-parser-metric"] = metricOverBothParsers(expr)
	// A regexp line filter the outbound regexp guard rewrites, a pattern line filter with two captures, a selector
	// regexp on a reserved name of such a shape, read from the tree.
	want["regexp-exact"] = exprHoldsInexactRegexp(expr)
	// The dynamic unwrap identity is a plan attribute: the screen in front of the plan must let every query through
	// whose plan holds it. The plan is built here from the tree of the query as written, not read from the memo the
	// fence reads (which holds the plan of the keyword lower cased text).
	if plan, err := queryplan.Build(expr, queryplan.Inputs{}); err == nil {
		queryplan.Resolve(plan)
		want["unwrap-dynamic-identity"] = dynamicIdentityAnswer(plan)
		want["unwrap-root-sum-series"] = refRootSumIdentity(plan.Root)
		// The request has a step of 15s: an extraction list's identity at the root over a longer range is fenced.
		if va, ok := plan.Root.(*queryplan.VectorAgg); ok && listedWindowsPlan(plan) {
			if ra, ok := va.In.(*queryplan.RangeAgg); ok && ra.Range > 15*time.Second {
				want["extraction-list-windows"] = true
			}
		}
		want["count-stdvar-series"] = lower.WritesCountVarianceSeries(plan)
		// A listed logfmt read the row evaluator answers (Loki's parser over the list: keys sanitized, invalid UTF-8 empty).
		want["unwrap-list-row"] = lower.ListedLogfmtRowRead(plan)
		// A numeric, duration or bytes equality after a json or logfmt parser, which the plan compares as a number.
		want["numeric-equality"] = lower.WritesNumericEquality(plan)
		// A log query with a stage and a label filter value that holds a \x00, \x01 or \x02 byte, read from the values
		// the parser decoded.
		if sel, ok := plan.Root.(*queryplan.LogSelect); ok {
			want["marker-bytes-label-value"] = !filterOnly(sel) && misreadFilterValue(sel, misreadMarker)
		}
	}
	resolved := resolveGrafanaRangeTemplateTokens(query, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
	// A label_replace call keeps a Grafana range variable through the parser as text it cannot type; the handlers
	// resolve it before they read the query, so the ranking over a binary operand is read from the resolved text too.
	if resolved != query {
		if rf, rexpr, ok := factsOf(resolved); ok {
			want["rank-over-binary"] = want["rank-over-binary"] || rf.rankOverBinary
			want["rank-over-binary-lr"] = want["rank-over-binary-lr"] || rf.rankOverBinaryLabelReplace
			want["binary-empty-without"] = want["binary-empty-without"] || rf.emptyWithoutOperand
			want["label-replace-ranking"] = want["label-replace-ranking"] || rf.labelReplaceRanking
			if plan, err := queryplan.Build(rexpr, queryplan.Inputs{}); err == nil {
				queryplan.Resolve(plan)
				want["unwrap-dynamic-identity"] = want["unwrap-dynamic-identity"] || dynamicIdentityAnswer(plan)
				want["unwrap-root-sum-series"] = want["unwrap-root-sum-series"] || refRootSumIdentity(plan.Root)
				want["count-stdvar-series"] = want["count-stdvar-series"] || lower.WritesCountVarianceSeries(plan)
			}
		}
	}
	if rexpr, err := logqlpkg.Parse(resolved); err == nil {
		want["ordered-json-vector"] = containsOrderedJSONVectorExpr(rexpr)
		want["mixed-parser-metric"] = containsMixedParserMetric(rexpr)
		want["ordered-json-evaluator"] = refOrderedJSONEvaluatorMetric(rexpr)
		want["ordered-logfmt-evaluator"] = refOrderedLogfmtEvaluatorMetric(rexpr)
	}
	// A label filter after a json or logfmt parser on a name the default translation reads from a dotted field: the
	// plan's answer changed (semantics/otel-name-label-filter-after-parser).
	if plan, err := queryplan.Build(expr, queryplan.Inputs{}); err == nil {
		queryplan.Resolve(plan)
		want["otel-label-after-parser"] = lower.WritesStoredDottedLabel(plan, lower.Profile{Label: NewLabelTranslator(LabelStyleUnderscores, nil).ToVL})
	}
	if spec, ok := parseBareParserMetricCompatSpec(resolved); ok && strings.Contains(spec.baseQuery, "| json") {
		want["bare-json-metric"] = true
	}
	if ra, ok := ungroupedSumRange(resolved); ok && ra.Op == logqlpkg.RangeCountOverTime && f.logfmt && f.presence {
		if lq, ok := ra.Inner.(*logqlpkg.LogQuery); ok {
			for _, st := range lq.Pipeline {
				if p, ok := st.(*logqlpkg.ParserStage); ok && p.Type == logqlpkg.ParserLogfmt {
					want["logfmt-presence"] = true
				}
			}
		}
	}
	return want
}

// fenceMisses lists the fences a query's tree requires and its key lacks.
func fenceMisses(query string) []string {
	var miss []string
	for name, want := range fenceWants(query) {
		if want && name != "a-label-filter-stage" && !fenceFires(name, query) {
			miss = append(miss, name)
		}
	}
	sort.Strings(miss)
	return miss
}

var fenceSpellingBases = []string{
	`sum(rate({app="a"} |= "k" | unpack | drop x [5m]))`,
	`sum(count_over_time({app="a"} | json | logfmt [5m]))`, "bytes_rate({app=\"a\"} |\tLOGFMT | JSON [5m])",
	`rate_counter({app="a"} | json | logfmt # c
| unwrap n [5m])`, `label_replace(quantile_over_time(0.9, {app="a"} | logfmt | json | unwrap n [5m]), "a", "", "", "")`,
	"rate({app=\"a\"} |\tunwrap n [5m])", "sum(max_over_time({app=\"a\"} | json |\r\nunwrap  bytes(n) [5m]))",
	`sum_over_time({app="a"} |  unwrap n [5m]) / sum_over_time({app="a"} | unwrap n [5m])`,
	`{app="a"} | json | unwrap n | keep a`,
	`{app="a"} | decolorize | keep a, b | json | line_format "{{.a}}"`,
	`{app="a"} | json | _time > 5s | _msg = "x" | _stream != "y"`,
	`sum by (a) (count_over_time({app="a"} | json | _TIME = "x" [5m]))`,
	`{app="a"} | json | drop level="x" | keep _stream_id = "z"`,
	`{app="a"} != ip("1.2.3.4") or ip("5.6.7.8")`,
	`{app="a"} |~ "error\\b" or "x" != "y" !~ ".+timeout.+"`,
	"sum(count_over_time({app=\"a\"} |~ `(GET|POST).+api.+` |> \"a <_>b <_>\" [5m]))",
	"{A=\"0\"}\t|\tJSON \t|a!=# `\n0",
	"{A=\"0\"}# \"\n|Json|\nA!=# \"\n0",
	`{namespace="prod"} | label_format a=` + "`{{.b}}`" + ` | a="" |= "a" or ip("1.1.1.1")`,
	`{app="a"} | json | a=~"x" | b!~"y" | c>=1 | d<2 | e==3 | f!=4`,
	`sum by (x) (avg by (y) (max by (z) (count_over_time({app="a"} | json [5m]))))`,
	`bottomk(2, sum by (x) (count_over_time({app="a"} | json [5m])))`,
	`topk(2, count_over_time({app="a"} | json [5m]))`,
	`count_over_time({app="a"} | json | drop __error__ [5m])`,
	`sum(count_over_time({app="a"} | logfmt | a="b" | msg != "" [5m]))`,
	`{app="a"} | json | line_format "{{ . }}" | label_format a=b | unpack | pattern "<x>" | regexp "(?P<x>.)"`,

	`{app="a"} | keep level`,
	`{app="a"} | json | keep level, msg | unwrap n`,
	`sum by (x) (sum_over_time({app="a"} | json | keep x | unwrap n [5m]))`,
	`label_replace(first_over_time({app="a"} | json | keep x, n | unwrap n [5m]), "b", "$1", "x", "(.*)")`,
	`label_replace(topk(2, sum by (x) (count_over_time({app="a"}[5m]))), "b", "$1", "x", "(.*)")`,
	`label_replace(label_replace(sort_desc(sum by (x) (rate({app="a"}[5m]))), "b", "$1", "x", "(.*)"), "c", "", "", "")`,
	`label_replace(sum(bottomk(1, count_over_time({app="a"}[5m]))), "b", "y", "", "")`,
	`label_replace(topk(2, stddev by (x) (count_over_time({app="a"}[5m]))), "b", "$1", "x", "(.*)")`,
	`{app="a"} | status = ip("10.0.0.0/8")`,
	`{app="a"} |= ip("10.0.0.1")`,
	`{app="a"} | json | a="b" | c="d"`,
	`{app="a"} | json | (a="b") | (c="d")`,
	`{_TIME="a"}`,
	`{app="a"} | _TIME >= 5s`,
	`{app="a"} | _Stream_Id = "x"`,
	`{app="a"} | _msg = "x"`,
	`{Ip="a"}`,
	`{app="a"} | drop Label_replace`,
	`topk(3, sum by (x) (count_over_time({app="a"} | json x="x" [5m])))`,
	`sum by (x) (sum by (y) (count_over_time({app="a"} | json [5m])))`,
	`sum without (x) (count_over_time({app="a"} | json [5m])) / sum(count_over_time({app="a"} | json [5m]))`,
	`bottomk(2, max by (x) (count_over_time({app="a"} | json | drop __error__ [5m])))`,
	`sum(count_over_time({app="a"} | json [5m] offset 1h))`,
	`sum by (level) (count_over_time({app="a"} | json [$__auto]))`,
	`quantile_over_time(0.9, {app="a"} | json | unwrap d [5m])`,
	`sum(count_over_time({app="a"} | logfmt | msg != "" [5m]))`,
	`sum(count_over_time({app="a"} | logfmt | msg != "" [$__auto]))`,
	`sum(count_over_time({app="a"} | logfmt | msg != ` + "``" + ` [5m]))`,
	`sum(rate({app="a"} | json | keep level | status = ip("1.2.3.4") | b = "x" [5m]))`,
	`sum without (pod) (rate({app="a"} | json [1m]))`,
	`sort(rate({app="a"} | json [1m]))`,
	`sort_desc (sum by (x) (rate({app="a"}[1m])))`,
	`label_replace(rate({app="a"}[1m]), "x", "$1", "pod", "(.*)")`,
	`sum by (x) (avg_over_time({app="a"} | json | unwrap n [5m]))`,
	`max(stddev_over_time({app="a"} | logfmt | unwrap n [5m]))`,
	`min by (x) (min_over_time({app="a"} | json | unwrap n [5m])) / sum(max_over_time({app="a"} | json | unwrap n [5m]))`,
	`topk(2, sum by (x) (rate({app="a"}[1m])) / sum by (x) (rate({app="b"}[1m])))`,
	`sort_desc(sum by (x) (count_over_time({app="a"}[1m])) > bool 3)`,
	`sum(bottomk(1, sum by (x) (rate({app="a"}[1m])) and sum by (x) (rate({app="b"}[1m]))))`,
	`stddev by (x) (sum by (x, y) (rate({app="a"}[1m])) * 2) + 1`,
	`topk(2, label_replace(sum by (x) (rate({app="a"}[1m])), "y", "x-$1", "x", "(.*)") * 2)`,
	`sum without () (count_over_time({app="a"} | json [5m])) / 2`,
	`max without () (rate({app="a"}[5m])) > on(app) group_left sum by (app) (rate({app="a"}[5m]))`,
	`topk(1, label_replace(rate({app="a"}[$__interval]) * 2, "p", "x-$1", "p", "(.*)"))`,
	`sort(label_replace(rate({app="a"}[${__range}]), "p", "$1", "p", "(.*)") / 2)`,
	`label_replace(sum without () (count_over_time({app="a"}[$__auto])) / 2, "p", "$1", "p", "(.*)")`,
	`label_replace(sum by (x) (avg_over_time({app="a"} | json | unwrap n [$__range])), "p", "$1", "p", "(.*)")`,
	`label_replace(count by (x) (stdvar_over_time({app="a"} | unwrap n [$__interval])), "p", "$1", "p", "(.*)")`,
	// A label filter value with the translator's marker bytes, before a parser (semantics/translator-reads-marker-bytes-in-quoted-value).
	`{app="a"} | o="\x02\x00\x02" | json | K_extracted!~"p|q"`, "{app=\"a\"} | o=`\x02b\x02` | logfmt",
}

// TestResponseKeyFencesFireOnEverySpelling re-spells each base query many ways and requires every fence whose
// construct the parsed tree holds to fire.
//
// conformance: cache-response-key-versions
func TestResponseKeyFencesFireOnEverySpelling(t *testing.T) {
	// These tests check the fences against the parser, not the translation: their spellings stay out of the query corpus.
	t.Cleanup(querycorpus.PauseRecording())
	rng := rand.New(rand.NewSource(1))
	seen := map[string]string{}
	accepted, withFacts := 0, 0
	for _, base := range fenceSpellingBases {
		for i := 0; i < 4000; i++ {
			q := base
			if i > 0 {
				q = respell(base, rng)
			}
			if f, _, ok := factsOf(q); ok {
				accepted++
				if f.keep || f.ip || f.json {
					withFacts++
				}
			}
			for _, m := range fenceMisses(q) {
				if _, dup := seen[m+"|"+base]; !dup {
					seen[m+"|"+base] = q
				}
			}
		}
	}
	t.Logf("%d accepted spellings, %d with a construct", accepted, withFacts)
	for k, q := range seen {
		t.Errorf("fence %s did not fire for %q (%q)", k, q, fmt.Sprintf("%+q", q))
	}
}

// hasCommentQuote reports a `#` followed, on its line, by a quote character. The older screens read such a quote as the
// start of quoted text and fenced (or missed) what follows it by accident; the screens now skip the comment's quotes,
// so those queries may change key once. It is a text test: a `#` inside a string counts too.
func hasCommentQuote(query string) bool {
	for i := 0; i < len(query); i++ {
		if query[i] != '#' {
			continue
		}
		line := query[i:]
		if end := strings.IndexByte(line, '\n'); end >= 0 {
			line = line[:end]
		}
		if strings.ContainsAny(line, "\"`") {
			return true
		}
	}
	return false
}

// fenceScreens is the pure text screens, by fence name, with the frozen older screen of each.
var fenceScreens = []struct {
	name string
	old  func(string) bool
	now  func(string) string
}{
	{"ordered-json-evaluator", func(string) bool { return false }, orderedJSONEvaluatorResponseKeyVersion},
	{"keep-metadata-projection", refKeepMetadata, keepMetadataProjectionResponseKeyVersion},
	{"keep-unwrap-identity", refKeepUnwrap, keepUnwrapIdentityResponseKeyVersion},
	{"ip-label-filter", refIP, ipLabelFilterResponseKeyVersion},
	{"repeated-label-filters", refRepeatedLabelFilter, repeatedLabelFilterResponseKeyVersion},
	{"reserved-field-case", refReservedCase, reservedFieldCaseResponseKeyVersion},
	{"reserved-field-labels", refReservedLabel, reservedFieldLabelResponseKeyVersion},
	{"keyword-label-names", refKeywordLabel, keywordLabelResponseKeyVersion},
	{"stream-level-series", refStreamLevelSeries, streamLevelSeriesResponseKeyVersion},
	// New with the plan serving an unwrap written with other blanks: no older screen fired it.
	{"unwrap-blank-spelling", func(string) bool { return false }, unwrapBlankSpellingResponseKeyVersion},
	// New with the plan serving an unwrap conversion written with a blank around its parenthesis.
	{"unwrap-conversion-blank", func(string) bool { return false }, unwrapConversionBlankResponseKeyVersion},
}

// fenceLosses lists the fences an older binary's screen fired for that the screen now lacks: a response key it wrote
// would no longer be reachable. It reads every query, the ones the parser rejects too (the compat edge looks its cache
// up before it validates), except a query with a quote in a comment: a one-time cache miss, see hasCommentQuote.
func fenceLosses(query string) []string {
	if hasCommentQuote(query) {
		return nil
	}
	var lost []string
	for _, sc := range fenceScreens {
		if sc.old(query) && sc.now(query) == "" {
			lost = append(lost, sc.name)
		}
	}
	// The three screens that parse after a text prefilter: the prefilter alone must keep every query it let through.
	check := func(name string, old bool, now bool) {
		if old && !now {
			lost = append(lost, name)
		}
	}
	check("ordered-json-vector prefilter", refOrderedJSONCandidate(query), orderedJSONVectorFenceCandidate(query, spelledOtherwise(query)))
	check("bare-json-metric prefilter", refBareJSONText(query), containsFold(query, "json"))
	check("logfmt-presence prefilter", refLogfmtPresenceText(query), containsFold(query, "logfmt") && emptyStringComparisonIn(query))
	q := dynamicQuery(query)
	check("unwrap-dynamic-identity prefilter", refDynamicIdentityScreen(q), dynamicIdentityFenceScreen(q, strings.Contains(q, "\u0130")))
	return lost
}

// fenceGains lists the fences the screens fire for now that their older form did not, and that the parsed tree of the
// query does not justify. A query the parser rejects has no tree and holds no gain to justify. The screens are text
// screens, a superset of the construct (`_time!0` fires the reserved field label fence), so this reads the
// corpus of real queries, not the fuzzer's.
func fenceGains(query string) []string {
	want := fenceWants(query)
	if want == nil || strings.Contains(query, "#") {
		// The words of a comment are read like any other (as the older screens read them), so a screen can fire on
		// a word in a comment that holds no construct of the tree.
		return nil
	}
	var unjustified []string
	for _, sc := range fenceScreens {
		// The keep and unwrap fence is a text screen by design: a query whose keep decides nothing is fenced too, so
		// a keep stage is the construct it answers to.
		justified := want[sc.name] || sc.name == "keep-unwrap-identity" && want["keep-metadata-projection"] ||
			sc.name == "repeated-label-filters" && want["a-label-filter-stage"]
		if !sc.old(query) && sc.now(query) != "" && !justified {
			unjustified = append(unjustified, sc.name)
		}
	}
	return unjustified
}

// TestResponseKeyFencesKeepTheirOldKeys requires every screen to fire on every query its older form fired on, over
// the corpus the key tests use: the queries clients send in the spelling they send them.
//
// conformance: cache-response-key-versions
func TestResponseKeyFencesKeepTheirOldKeys(t *testing.T) {
	// These tests check the fences against the parser, not the translation: their spellings stay out of the query corpus.
	t.Cleanup(querycorpus.PauseRecording())
	seen := map[string]bool{}
	var corpus []string
	add := func(qs ...string) {
		for _, q := range qs {
			if !seen[q] {
				seen[q] = true
				corpus = append(corpus, q)
			}
		}
	}
	add(fenceSyntheticQueries...)
	add(fenceSpellingBases...)
	for _, path := range []string{"../../bench/ab/shapes.json", "../../test/e2e-compat/query-semantics-matrix.json"} {
		for _, s := range jsonStrings(t, path) {
			if strings.Contains(s, "{") {
				add(s)
			}
		}
	}
	add(fenceCorpusYAMLQueries(t)...)
	if len(corpus) < 300 {
		t.Fatalf("query corpus has %d entries", len(corpus))
	}
	changed := 0
	for _, q := range corpus {
		if lost := fenceLosses(q); len(lost) > 0 {
			t.Errorf("%q: fences %v fired before and do not now", q, lost)
		}
		if gain := fenceGains(q); len(gain) > 0 {
			t.Errorf("%q: fences %v fire now and the parsed tree does not hold their construct", q, gain)
		}
		for _, sc := range fenceScreens {
			if !sc.old(q) && sc.now(q) != "" {
				changed++
				break
			}
		}
		if miss := fenceMisses(q); len(miss) > 0 {
			t.Errorf("%q: fences %v do not fire for the construct in the tree", q, miss)
		}
		if emptyWithoutOverFires(q) {
			t.Errorf("%q: the binary empty without fence fires and the parsed tree holds no such operand", q)
		}
		if labelReplaceRankingOverFires(q) {
			t.Errorf("%q: the label_replace ranking fence fires and the parsed tree holds no label_replace around a ranking", q)
		}
	}
	t.Logf("%d of %d corpus queries carry a fence their older screens did not fire, each justified by its parsed tree", changed, len(corpus))
}

// FuzzResponseKeyFencesMatchParsedTree checks every response key fence against the parsed tree: a query whose tree
// holds the construct a fence guards must fire it, whatever the case of its keywords, the white space and comments
// between its tokens, the letters of its names. The seeds are the fence corpus queries re-spelled (seed 0 is the
// query as written); the fuzzer mutates the text and the spelling seed. A query must also keep every fence its older
// screen fired.
//
// conformance: cache-response-key-versions
func FuzzResponseKeyFencesMatchParsedTree(f *testing.F) {
	// These tests check the fences against the parser, not the translation: their spellings stay out of the query corpus.
	f.Cleanup(querycorpus.PauseRecording())
	f.Add("{A=\"0\"}\t|\tJSON \t|a!=# `\n0", uint64(0))
	for i, q := range fenceSpellingBases {
		f.Add(q, uint64(0))
		f.Add(q, uint64(i+1))
	}
	for _, q := range fenceSyntheticQueries {
		f.Add(q, uint64(7))
	}
	f.Fuzz(func(t *testing.T, query string, seed uint64) {
		if len(query) > 2048 {
			t.Skip()
		}
		if seed != 0 {
			query = respell(query, rand.New(rand.NewSource(int64(seed))))
		}
		if miss := fenceMisses(query); len(miss) > 0 {
			t.Fatalf("%+q: fences %v do not fire for the construct in the parsed tree", query, miss)
		}
		if lost := fenceLosses(query); len(lost) > 0 {
			t.Fatalf("%+q: fences %v fired before and do not now", query, lost)
		}
		if emptyWithoutOverFires(query) {
			t.Fatalf("%+q: the binary empty without fence fires and the parsed tree holds no such operand", query)
		}
		if labelReplaceRankingOverFires(query) {
			t.Fatalf("%+q: the label_replace ranking fence fires and the parsed tree holds no label_replace around a ranking", query)
		}
	})
}

// labelReplaceRankingOverFires reports a query the validation accepts whose range key carries the label_replace
// ranking fence while its parsed tree holds no label_replace around a ranking: the fence is new, and must fire nowhere
// else. A query the validation rejects is answered before any cache is read.
func labelReplaceRankingOverFires(query string) bool {
	want := fenceWants(query)
	return want != nil && strings.Contains(rankOverBinaryFence(query), labelReplaceRankingResponseVersion) && !want["label-replace-ranking"]
}

// emptyWithoutOverFires reports a query whose key carries the binary empty without fence while its parsed tree holds
// no binary operation with a sum, avg, min or max `without ()` operand: the fence is new, so no older screen states
// where it fired, and it must fire nowhere else (no other query's key changes).
func emptyWithoutOverFires(query string) bool {
	return emptyWithoutOperandResponseKeyVersion(query) != "" && !fenceWants(query)["binary-empty-without"]
}

// refRootSumIdentity reports a sum over time at n or in an operand of a binary operation under it whose plan alone
// is a root dynamic identity (lower.RootDynamicUnwrapIdentity): the answers semantics/unwrap-bare-root-sum-series
// changed. It reads the identity of the range aggregation as a plan of its own, not the walker the fence reads.
func refRootSumIdentity(n queryplan.Node) bool {
	switch n := n.(type) {
	case *queryplan.RangeAgg:
		if n.Op != logqlpkg.RangeSumOverTime {
			return false
		}
		if lower.RootDynamicUnwrapIdentity(&queryplan.Plan{Root: n}) {
			return true
		}
		if n.In == nil || n.By != nil || len(n.In.Stages) != 2 {
			return false
		}
		parser, _ := n.In.Stages[0].(*queryplan.Parse)
		unwrap, ok := n.In.Stages[1].(*queryplan.Unwrap)
		if !ok || parser == nil || parser.Strict || parser.KeepEmpty ||
			parser.Type != logqlpkg.ParserJSON && parser.Type != logqlpkg.ParserLogfmt {
			return false
		}
		listed := false
		for _, field := range parser.Fields {
			if field.Name != field.Expression || !lower.UnwrapPlainLabelName(field.Name) || field.Name[0] == '_' {
				return false
			}
			listed = listed || field.Name == unwrap.Label
		}
		return listed
	case *queryplan.BinOp:
		return refRootSumIdentity(n.L) || refRootSumIdentity(n.R)
	case *queryplan.Rank:
		return refRootSumIdentity(n.In)
	case *queryplan.LabelReplace:
		return refRootSumIdentity(n.In)
	}
	return false
}

// refOrderedLogfmtEvaluatorMetric reports a tree the ordered evaluator answers over `| logfmt` alone (a plan whose
// parser is logfmt), under the wrappers the fence reads: the answers semantics/ordered-logfmt-escaped-quote changed.
func refOrderedLogfmtEvaluatorMetric(expr logqlpkg.Expr) bool {
	if plan, ok := compileOrderedJSONMetricExpr(expr); ok && plan.parser == "logfmt" {
		return true
	}
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		return refOrderedLogfmtEvaluatorMetric(n.Inner)
	case *logqlpkg.BinOpExpr:
		return refOrderedLogfmtEvaluatorMetric(n.Left) || refOrderedLogfmtEvaluatorMetric(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Func == "label_replace" && refOrderedLogfmtEvaluatorMetric(n.Inner)
	}
	return false
}

// The reference compiles an evaluator from independently parsed input. Its
// allocations are intentional test work, not part of the production key path.
func refOrderedJSONEvaluatorMetric(expr logqlpkg.Expr) bool {
	candidate := expr
	switch n := expr.(type) {
	case *logqlpkg.RangeAggregation:
		rangeCopy := *n
		rangeCopy.Offset, rangeCopy.OffsetDuration = "", 0
		candidate = &rangeCopy
	case *logqlpkg.VectorAggregation:
		if ra, ok := n.Inner.(*logqlpkg.RangeAggregation); ok {
			rangeCopy, vectorCopy := *ra, *n
			rangeCopy.Offset, rangeCopy.OffsetDuration = "", 0
			vectorCopy.Inner = &rangeCopy
			candidate = &vectorCopy
		}
	}
	if plan, ok := compileOrderedJSONMetricExpr(candidate); ok && plan.parser == "json" {
		return true
	}
	if n, ok := expr.(*logqlpkg.VectorAggregation); ok && n.Op == logqlpkg.VectorSum {
		if _, directRange := n.Inner.(*logqlpkg.RangeAggregation); directRange {
			// A written sum supplies the range's hints; an unsupported sum
			// must not be reinterpreted as an independently owned bare range.
			return false
		}
	}
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		return refOrderedJSONEvaluatorMetric(n.Inner)
	case *logqlpkg.BinOpExpr:
		return refOrderedJSONEvaluatorMetric(n.Left) || refOrderedJSONEvaluatorMetric(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Func == "label_replace" && refOrderedJSONEvaluatorMetric(n.Inner)
	default:
		return false
	}
}

// fenceFires reports whether the named fence is in the response key chain of query (a query_range request).
func fenceFires(name, query string) bool {
	r := fenceShapeRequest(query)
	return map[string]func() string{
		"keep-metadata-projection": func() string { return keepMetadataProjectionResponseKeyVersion(query) },
		"keep-unwrap-identity":     func() string { return keepUnwrapIdentityResponseKeyVersion(query) },
		"ip-label-filter":          func() string { return ipLabelFilterResponseKeyVersion(query) },
		"repeated-label-filters":   func() string { return repeatedLabelFilterResponseKeyVersion(query) },
		"reserved-field-case":      func() string { return reservedFieldCaseResponseKeyVersion(query) },
		"reserved-field-labels":    func() string { return reservedFieldLabelResponseKeyVersion(query) },
		"keyword-label-names":      func() string { return keywordLabelResponseKeyVersion(query) },
		"mixed-parser-metric": func() string {
			if strings.Contains(responseKeyFences(r, query, responseKeyCompatQuery), mixedParserMetricResponseVersion) {
				return mixedParserMetricResponseVersion
			}
			return ""
		},
		"ordered-json-vector":     func() string { return orderedJSONVectorResponseKeyVersion(r, query) },
		"bare-json-metric":        func() string { return bareJSONMetricResponseKeyVersion(r, query) },
		"ordered-json-evaluator":  func() string { return orderedJSONEvaluatorResponseKeyVersion(query) },
		"logfmt-presence":         func() string { return logfmtPresenceResponseKeyVersion(r, query) },
		"stream-level-series":     func() string { return streamLevelSeriesResponseKeyVersion(query) },
		"unwrap-dynamic-identity": func() string { return dynamicUnwrapIdentityResponseKeyVersion(query) },
		"unwrap-list-conversion":  func() string { return unwrapListConversionResponseKeyVersion(query, spelledOtherwise(query)) },
		"unwrap-root-sum-series":  func() string { return rootSumIdentityResponseKeyVersion(query) },
		"unwrap-list-row": func() string {
			return listedLogfmtRowResponseKeyVersion(query, spelledOtherwise(query), containsWord(query, "logfmt", spelledOtherwise(query)))
		},
		"rank-over-binary": func() string {
			return rankOverBinaryFence(query)
		},
		"rank-over-binary-lr": func() string {
			return rankOverBinaryLabelReplaceFence(query)
		},
		"label-replace-ranking": func() string {
			if strings.Contains(rankOverBinaryFence(query), labelReplaceRankingResponseVersion) {
				return labelReplaceRankingResponseVersion
			}
			return ""
		},
		"binary-empty-without":     func() string { return emptyWithoutOperandResponseKeyVersion(query) },
		"unpack-metric":            func() string { return unpackMetricResponseKeyVersion(query, spelledOtherwise(query)) },
		"two-parser-metric":        func() string { return twoParserFence(query) },
		"unwrap-blank-spelling":    func() string { return unwrapBlankSpellingResponseKeyVersion(query) },
		"unwrap-conversion-blank":  func() string { return unwrapConversionBlankResponseKeyVersion(query) },
		"extraction-list-windows":  func() string { return listedWindowsResponseKeyVersion(r, query) },
		"count-stdvar-series":      func() string { return countVarianceResponseKeyVersion(query) },
		"regexp-exact":             func() string { return regexpExactResponseKeyVersion(query) },
		"marker-bytes-label-value": func() string { return markerBytesLabelValueResponseKeyVersion(query) },
		"numeric-equality":         func() string { return numericEqualityResponseKeyVersion(query) },
		"level-after-stage":        func() string { return levelAfterStageResponseKeyVersion(query) },
		"otel-label-after-parser": func() string {
			other := spelledOtherwise(query)
			return otelLabelAfterParserResponseKeyVersion(query, containsWord(query, "json", other), containsWord(query, "logfmt", other))
		},
		"ordered-logfmt-evaluator": func() string {
			return orderedLogfmtEvaluatorResponseKeyVersion(query, containsWord(query, "logfmt", spelledOtherwise(query)))
		},
		"template-functions":           func() string { return templateFunctionResponseKeyVersion(query) },
		"template-line-filters":        func() string { return templateLineFiltersResponseKeyVersion(query) },
		"unwrap-label-format-template": func() string { return unwrapLabelFormatTemplateResponseKeyVersion(query) },
		"template-unpack-prefix":       func() string { return templateUnpackPrefixResponseKeyVersion(query) },
		"template-empty-labels":        func() string { return templateEmptyLabelsResponseKeyVersion(query) },
	}[name]() != ""
}

// TestResponseKeyFencesFireOnTheSpellingsTheParserReads pins one query per spelling class a fence screen missed:
// keywords in any case, a letter that lower cases to an ASCII one (U+212A, U+0130), `#` comments between tokens (with
// quote characters in them), a grouped label filter, an empty back-quoted string, names with non-ASCII letters. Each
// row parses to a tree that holds the construct (checked by the row's facts) and must carry the fence; the rows after
// them are queries that must not.
//
// conformance: cache-response-key-versions
func TestResponseKeyFencesFireOnTheSpellingsTheParserReads(t *testing.T) {
	// These tests check the fences against the parser, not the translation: their spellings stay out of the query corpus.
	t.Cleanup(querycorpus.PauseRecording())
	for _, tc := range []struct {
		fence, query string
		want         bool
	}{
		{"template-functions", `{a="b"} | line_format "{{ default \"-\" .y }}"`, true},
		{"template-functions", `{a="b"} | LINE_FORMAT "{{ default \"-\" .y }}"`, true},
		{"template-functions", "{a=\"b\"} | # c\n Line_Format \"{{ default 0 .y }}\"", true},
		{"template-functions", `{a="b"} | line_format "{{ d\u0065fault 0 .y }}"`, true},
		{"template-functions", `{a="b"} | line_format "[{{ ._line }}]"`, true},
		{"template-functions", `{a="b"} | LABEL_FORMAT x="{{ default \"-\" .y }}"`, true},
		{"template-functions", `sum by (x) (count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m]))`, true},
		{"template-functions", `{a="b"} | Label_Format x="{{ .y | upper }}"`, true},
		{"template-functions", `{a="b"} | line_format "{{ .y | upper }}" |= "A"`, true},
		{"template-functions", `{a="b"} | line_format "{{ __line__ | trunc 3 }}"`, false},
		{"template-functions", `sum(count_over_time({a="b"} | line_format "{{ .y | upper }}" [1m]))`, false},
		{"template-functions", `{a="b"} | line_format "{{ .a }}"`, false},
		{"template-functions", `{a="b"} | label_format x="{{ .y }}", z=y`, false},
		{"template-functions", `{a="b"} |= "{{ default 0 .a }} _format"`, false},
		{"template-line-filters", `{a="b"} | line_format "{{ .y | upper }}" |= "A" or "B"`, true},
		{"template-line-filters", `{a="b"} | LINE_FORMAT "{{ .y | upper }}" |= "A" OR "B"`, true},
		{"template-line-filters", "{a=\"b\"} | line_format \"{{ .y | upper }}\" # c \"\n |~ \"A\" Or \"B\"", true},
		{"template-line-filters", `{a="b"} | Line_Format "{{ .y | trunc 3 }}" != "A" or "B"`, true},
		{"template-line-filters", `sum by (x) (count_over_time({a="b"} | label_format x="{{ .y | upper }}" |= "A" or "B" [1m]))`, true},
		{"template-line-filters", `count_over_time({a="b"} | logfmt | label_format foo=bar |= "A" or "B" [1m])`, true},
		{"template-line-filters", `sum by (x) (count_over_time({a="b"} | label_format x="{{ .y | upper }}" |= "A" or "B" [1m])) / sum by (x) (count_over_time({a="b"}[1m]))`, true},
		{"unwrap-label-format-template", `avg by (level) (first_over_time({a="b"} | json | label_format code="{{.status}}" | unwrap duration_ms [5m]))`, true},
		{"unwrap-label-format-template", `AVG BY (level) (FIRST_OVER_TIME({a="b"} | JSON | LABEL_FORMAT code="{{ .status }}" | UNWRAP duration_ms [5m]))`, true},
		{"unwrap-label-format-template", "sum(sum_over_time({a=\"b\"} | logfmt # c \"\n | Label_Format code=\"{{- .status -}}\" | unwrap n [1m])) / 2", true},
		{"unwrap-label-format-template", `avg by (level) (first_over_time({a="b"} | json | label_format code=status | unwrap duration_ms [5m]))`, false},
		{"unwrap-label-format-template", `avg by (level) (first_over_time({a="b"} | json | unwrap duration_ms | label_format code="{{.status}}" [5m]))`, false},
		{"unwrap-label-format-template", `count_over_time({a="b"} | json | label_format code="{{.status}}" [5m])`, false},
		// The numeric equality filter's conversion check reads no pipeline with a label_format (numericEqualityPipeline).
		{"unwrap-label-format-template", `count_over_time({a="b"} | json | label_format code="{{.status}}" | n == 2 [5m])`, false},
		// A label_format with one label reference and no function: the native route answers it.
		{"template-unpack-prefix", `{a="b"} | unpack | line_format "{{ .y | upper }}" |= "A"`, true},
		{"template-unpack-prefix", `{a="b"} | UNPACK | Line_Format "{{ .y | upper }}" != "A"`, true},
		{"template-unpack-prefix", "{a=\"b\"} | unpack # c \"\n | label_format x=\"{{ .y | trim }}\" !> \"<_> <_>\"", true},
		{"template-unpack-prefix", `sum by (a) (count_over_time({a="b"} | unpack | label_format a="{{ .y | trim }}" [1m]))`, true},
		{"template-unpack-prefix", `{a="b"} | json | line_format "{{ .y | upper }}" |= "A"`, false},
		{"template-unpack-prefix", `{a="b"} | line_format "{{ .y | upper }}" |= "A" | unpack`, false},
		{"template-unpack-prefix", `{a="b"} | unpack | line_format "{{ .y }}" |= "A"`, false},
		{"template-empty-labels", `sum by (x) (count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m]))`, true},
		{"template-empty-labels", "SUM BY (x) (COUNT_OVER_TIME({a=\"b\"} | # c \"\n Label_Format x=\"{{ .y | upper }}\" [1m]))", true},
		{"template-empty-labels", `sum without (a) (count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m]))`, true},
		{"template-empty-labels", `topk(1, sum by (x) (count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m])))`, true},
		{"template-empty-labels", `label_replace(count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m]), "z", "$1", "x", "(.*)")`, true},
		{"template-empty-labels", `count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m]) / count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m])`, true},
		{"template-empty-labels", `count_over_time({a="b"} | logfmt --keep-empty [1m]) / count_over_time({a="b"} | logfmt --keep-empty [1m])`, true},
		{"template-empty-labels", `sum(sum_over_time({a="b"} | json | label_format x="{{ mulf .y 2 }}" | unwrap x [1m]))`, true},
		{"template-empty-labels", "SUM(RATE({a=\"b\"} | json # c\n | Label_Format x=\"{{ mulf .y 2 }}\" | UNWRAP x [1m]))", true},
		{"template-empty-labels", `max(sum_over_time({a="b"} | json | label_format x="{{ mulf .y 2 }}" | unwrap x [1m]))`, false},
		{"template-empty-labels", `sum(max_over_time({a="b"} | json | label_format x="{{ mulf .y 2 }}" | unwrap x [1m]))`, false},
		{"template-empty-labels", `sum(sum_over_time({a="b"} | json | unwrap x [1m]))`, false},
		{"template-empty-labels", `count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m])`, false},
		{"template-empty-labels", `count_over_time({a="b"} | label_format x="{{ .y | upper }}" [1m]) * 2`, false},
		{"template-empty-labels", `sum by (x) (count_over_time({a="b"} | logfmt --keep-empty [1m]))`, false},
		{"template-empty-labels", `sum by (x) (count_over_time({a="b"} | json [1m]))`, false},
		{"template-empty-labels", `{a="b"} | label_format x="{{ .y | upper }}"`, false},
		{"template-line-filters", `sum by (foo) (rate({a="b"} | label_format foo="{{ .y }}" |~ "A" or "B" [1m]))`, false},
		{"template-line-filters", `{a="b"} | line_format "{{ .y | upper }}" |> "<_>A"`, false},
		{"template-line-filters", `{a="b"} |= "A" or "B" | line_format "{{ .y | upper }}"`, false},
		{"template-line-filters", `{a="b"} | json |= "A" or "B"`, false},
		{"template-line-filters", `sum(count_over_time({a="b"} | label_format x="{{ .y | upper }}" |= "A" or "B" [1m]))`, false},
		{"ordered-json-evaluator", `sum by(k)(count_over_time({a="b"}|json|drop __error__,__error_details__|k!=""[1m]))`, true},
		{"ordered-json-evaluator", "SUM BY(k)(COUNT_OVER_TIME({a=\"b\"}| # parser\n JSON|DROP __error__,__error_details__|k!=\"\"[1m]))", true},
		{"ordered-json-evaluator", `sum by(k)(rate({a="b"}|JSON[1m] offset 1h))`, true},
		{"ordered-json-evaluator", `label_replace(max(sum by(k)(rate({a="b"}|json|logfmt[1m]))),"copy","$1","k","(.*)")`, true},
		{"ordered-json-evaluator", `count_over_time({a="b"}|logfmt|json|keep k[1m])`, true},
		{"ordered-json-evaluator", `sum by(k)(rate({a="b"}|logfmt[1m]))`, false},
		{"ordered-json-evaluator", `{a="b"}|json`, false},
		{"ordered-json-evaluator", `sum by(k)(sum_over_time({a="b"}|json|unwrap n[1m]))`, false},
		{"ordered-json-evaluator", `sum by(k)(count_over_time({a="b"}|json k="k"[1m]))`, false},
		{"keep-metadata-projection", `{a="b"} | keep level`, true},
		{"keep-metadata-projection", `{a="b"} | KEEP level`, true},
		{"keep-metadata-projection", `{a="b"} | Keep level`, true},
		{"keep-metadata-projection", `{a="b"} |keep level`, true},
		{"keep-metadata-projection", "{a=\"b\"} |\n\t# comment\n keep level", true},
		{"keep-metadata-projection", "{a=\"b\"} | keep#c\nlevel", true},
		{"keep-metadata-projection", "{a=\"b\"} | Keep level", true},
		{"keep-metadata-projection", `{a="b"} | keeper="x"`, false},
		{"keep-metadata-projection", `{a="b"} | json | drop keep`, false},
		{"keep-metadata-projection", `{a="b"} |= "keep"`, false},
		{"unwrap-list-row", `sum by (app) (avg_over_time({a="b"} | logfmt d="duration_ms" | unwrap d [5m]))`, true},
		{"unwrap-list-row", `SUM BY (app) (AVG_OVER_TIME({a="b"} | LOGFMT d="duration_ms" | UNWRAP d [5m]))`, true},
		{"unwrap-list-row", "sum by (app) (max_over_t\u0130me({a=\"b\"} | # c\n Logfmt msg | Unwrap duration_ms [5m]))", true},
		{"unwrap-list-row", `max_over_time({a="b"} |= "x" | logfmt d="duration_ms", msg | unwrap d [5m])`, true},
		{"unwrap-list-row", `max_over_time({a="b"} | logfmt d="duration_ms" | unwrap d [5m] offset 1m)`, true},
		{"unwrap-list-row", `label_replace(max_over_time({a="b"} | logfmt d="duration_ms" | unwrap d [5m]), "x", "$1", "a", "(.*)")`, true},
		{"unwrap-list-row", `max_over_time({a="b"} | logfmt d="duration_ms" | unwrap d [5m]) * 2`, true},
		{"unwrap-list-row", `max_over_time({a="b"} | logfmt d="duration_ms" | unwrap d [5m])`, true},
		{"unwrap-list-row", `Avg_Over_Time({a="b"} | Logfmt duration_ms | Unwrap duration_ms [5m])`, true},
		{"unwrap-list-row", `max_over_time({a="b"} | logfmt duration_ms | unwrap duration_ms [5m])`, false},
		{"unwrap-list-row", `avg_over_time({a="b"} | logfmt duration_ms | unwrap duration_ms [5m] offset 1m)`, false},
		{"unwrap-list-row", `avg_over_time({a="b"} | logfmt | unwrap duration_ms [5m])`, false},
		{"unwrap-list-row", `sum by (app) (max_over_time({a="b"} | logfmt duration_ms, route | unwrap duration_ms [5m]))`, false},
		{"unwrap-list-row", `sum by (app) (max_over_time({a="b"} | json d="duration_ms" | unwrap d [5m]))`, false},
		{"unwrap-list-row", `sum by (app) (max_over_time({a="b"} | logfmt --strict d="duration_ms" | unwrap d [5m]))`, false},
		{"keep-unwrap-identity", `sum(sum_over_time({a="b"} | json | KEEP x | UNWRAP n [5m]))`, true},
		{"keep-unwrap-identity", `sum(sum_over_time({a="b"} | json | Keep x | Unwrap n [5m]))`, true},
		{"keep-unwrap-identity", `sum(sum_over_time({a="b"} | json | keep x | unwrap n [5m]))`, true},
		{"keep-unwrap-identity", `sum(sum_over_time({a="b"} | json | unwrap n [5m]))`, false},
		{"keep-unwrap-identity", `{a="b"} | json | keep x`, false},
		{"otel-label-after-parser", `{a="b"} | logfmt | host_id="h"`, true},
		{"otel-label-after-parser", "SUM BY (host_id) (COUNT_OVER_TIME({a=\"b\"} | # parser\n LOGFMT | DROP __error__ | host_id!=\"\" [1m]))", true},
		{"otel-label-after-parser", `{a="b"} | JSON | (k8s_pod_name=~"p.*" or x="y")`, true},
		{"otel-label-after-parser", `{a="b"} | host_id="h" | logfmt`, false},
		{"otel-label-after-parser", `{a="b"} | logfmt | caller="c"`, false},
		{"otel-label-after-parser", `{a="b"} | logfmt | service_name="s"`, false},
		{"unwrap-root-sum-series", `sum_over_time({a="b"} | json | unwrap n [5m])`, true},
		{"unwrap-root-sum-series", `SUM_OVER_TIME({a="b"} | LOGFMT | UNWRAP n [5m])`, true},
		{"unwrap-root-sum-series", "sum_over_t\u0130me({a=\"b\"} | json | unwrap n [5m])", true},
		{"unwrap-root-sum-series", "sum_over_time({a=\"b\"} | # parser\n json | unwrap n [5m]) * 2", true},
		{"unwrap-root-sum-series", `vector(1) + sum_over_time({a="b"} | json | __error__="" | unwrap n [5m])`, true},
		{"unwrap-root-sum-series", `sum(sum_over_time({a="b"} | json | unwrap n [5m]))`, false},
		{"unwrap-root-sum-series", `sum_over_time({a="b"} | json | unwrap n [5m]) by (a)`, false},
		{"unwrap-root-sum-series", `avg_over_time({a="b"} | json | unwrap n [5m])`, false},
		{"unwrap-root-sum-series", `sum_over_time({a="b"} | unwrap n [5m])`, false},
		{"unwrap-root-sum-series", `sum_over_time({a="b"} | json n="n",method | unwrap n [5m])`, true},
		{"unwrap-root-sum-series", `topk(2, sum_over_time({a="b"} | logfmt method,n | unwrap n [5m]))`, true},
		{"unwrap-root-sum-series", `sum_over_time({a="b"} | json a="x" | unwrap n [5m])`, false},
		{"unwrap-root-sum-series", `topk(2, sum_over_time({a="b"} | json | unwrap n [5m]))`, true},
		{"unwrap-root-sum-series", `sort_desc(label_replace(sum_over_time({a="b"} | json | unwrap n [5m]), "x", "$1", "a", "(.*)"))`, true},
		{"unwrap-root-sum-series", `topk(2, avg_over_time({a="b"} | json | unwrap n [5m]))`, false},
		{"unwrap-root-sum-series", `topk(2, sum(sum_over_time({a="b"} | json | unwrap n [5m])))`, false},
		{"ordered-logfmt-evaluator", `sum by (detected_level) (count_over_time({a="b"} | logfmt | ID="ab\"cd" [1m]))`, true},
		{"ordered-logfmt-evaluator", "SUM BY (level, detected_level) (COUNT_OVER_TIME({a=\"b\"} | # parser\n LOGFMT | ID=\"v\" [1m]))", true},
		{"ordered-logfmt-evaluator", `sum by (detected_level) (rate({a="b"} | logfmt | drop __error__, __error_details__ | ID="v" [1m]))`, true},
		{"ordered-logfmt-evaluator", `sum by (detected_level) (count_over_time({a="b"} | json | logfmt | ID="v" [1m]))`, false},
		{"ordered-logfmt-evaluator", `sum by (level) (count_over_time({a="b"} | logfmt | ID="v" [1m]))`, false},
		{"ordered-logfmt-evaluator", `{a="b"} | logfmt | detected_level="x"`, false},
		{"level-after-stage", `{a="b"} | json | detected_level="x"`, true},
		{"level-after-stage", `{a="b"} | LOGFMT | detected_level="x"`, true},
		{"level-after-stage", "{a=\"b\"} | Drop level # c\n | detected_level!=\"x\"", true},
		{"level-after-stage", `{a="b"} | decolorize | detected_level="x"`, true},
		{"level-after-stage", `sum by (detected_level) (count_over_time({a="b"} | Json | detected_level="x" [1m]))`, true},
		{"level-after-stage", `{a="b"} | detected_level="x"`, true},
		{"level-after-stage", `sum by (a) (count_over_time({a="b"} |= "| detected" [1m])) `, false},
		{"level-after-stage", `{a="b"} | json | level="x"`, false},
		{"level-after-stage", `sum by (detected_level) (count_over_time({a="b"}[1m]))`, false},
		{"ip-label-filter", `{a="b"} | x = ip("10.0.0.0/8")`, true},
		{"ip-label-filter", `{a="b"} | x = IP("10.0.0.0/8")`, true},
		{"ip-label-filter", `{a="b"} | x != Ip ("10.0.0.0/8")`, true},
		{"ip-label-filter", `{a="b"} |= iP("10.0.0.1")`, true},
		{"ip-label-filter", `{namespace="prod"} | label_format a=` + "`{{.b}}`" + ` | a="" |= "a" or ip("1.1.1.1")`, true},
		{"ip-label-filter", `{a="b"} |= "a" or ip("10.0.0.1")`, true},
		{"ip-label-filter", "{a=\"b\"} |= \"a\" OR # `\n İP (\"10.0.0.1\")", true},
		{"ip-label-filter", `{a="b"} != "a" or ip("10.0.0.1") or "b"`, true},
		{"ip-label-filter", `{a="b"} |= "a" or ip("10.0.0.1") or "b"`, false},
		{"ip-label-filter", `{a="b"} |= "a" or ip("10.0.0.1") or ip("10.0.0.2")`, true},
		{"ip-label-filter", `{a="b"} |= "or ip(\"10.0.0.1\")"`, false},
		{"ip-label-filter", "{a=\"b\"} |= \"a\" # or ip(\"10.0.0.1\")", false},
		{"ip-label-filter", `{a="b"} != IP("10.0.0.1") or ip("10.0.0.2")`, true},
		{"ip-label-filter", "{a=\"b\"} | x = #c\nip(\"10.0.0.1\")", true},
		{"ip-label-filter", "{a=\"b\"} | x #c\n= ip(\"10.0.0.1\")", true},
		{"ip-label-filter", "{a=\"b\"} |= İp(\"10.0.0.1\")", true},
		{"ip-label-filter", "{a=\"b\"} | é = IP(\"10.0.0.1\")", true},
		{"ip-label-filter", `{a="b"} | x = zip("10.0.0.1")`, false},
		{"ip-label-filter", `{a="b"} |= "IP(10.0.0.1)"`, false},
		{"ip-label-filter", `sum by (IP) (count_over_time({a="b"}[5m]))`, false},
		{"repeated-label-filters", `{a="b"} | json | x="1" | y="2"`, true},
		{"repeated-label-filters", `{a="b"} | json | (x="1") | (y="2")`, true},
		{"repeated-label-filters", "{a=\"b\"} | json |#c\nx=\"1\" |# \"\n y>2", true},
		{"repeated-label-filters", "{a=\"b\"} | json | é=\"1\" | ü!=\"2\"", true},
		{"repeated-label-filters", `{a="b"} | json | x="1" | y`, false},
		{"repeated-label-filters", `{a="b"} | json | x="1" and y="2"`, false},
		{"repeated-label-filters", `{a="b"} | json | x="1"`, false},
		{"reserved-field-case", `{_TIME="x"}`, true},
		{"reserved-field-case", "{a=\"b\"} | _TIME #c\n>= 5s", true},
		{"reserved-field-case", "{a=\"b\"} # \"\n | _STREAM_ID = \"x\"", true},
		{"reserved-field-case", "{a=\"b\"} | _TİME > 5s", true},
		{"reserved-field-case", `{a="b"} | _time > 5s`, false},
		{"reserved-field-labels", `{_msg="x"}`, true},
		{"reserved-field-labels", "{a=\"b\"} # `\n | _Stream != \"x\"", true},
		{"reserved-field-labels", "{a=\"b\"} | _TİME > 5s", true},
		{"reserved-field-labels", `{a="b"} |= "_msg = x"`, false},
		{"keyword-label-names", `{Ip="a"}`, true},
		{"keyword-label-names", "{a=\"b\"} # \"\n | drop Json", true},
		{"keyword-label-names", "{a=\"b\"} | drop Keep", true},
		{"keyword-label-names", "{a=\"b\"} | drop éKeep", false},
		{"keyword-label-names", `{a="b"} | json | unwrap n`, false},
		{"keyword-label-names", `{a="b"} | JSON | UNWRAP n`, false},
		{"mixed-parser-metric", `max(sum by (x) (count_over_time({a="b"} | JSON x="[\"x\"]" | LOGFMT | drop __error__, __error_details__ | x!="" [5m])))`, true},
		{"mixed-parser-metric", "sum by (x) (count_over_time({a=\"b\"} | json | Keep x | # parser\n logfmt [5m])) + 1", true},
		{"mixed-parser-metric", `count_over_time({a="b"} | logfmt | json | keep x [5m])`, true},
		// The ungrouped sums with a filter after both parsers (semantics/two-parsers-keep-one); without one Loki runs
		// no parser and the plan writes none (semantics/ungrouped-sum-skips-parsers).
		{"mixed-parser-metric", `sum(count_over_time({a="b"} | json | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`, true},
		{"mixed-parser-metric", `SUM BY () (RATE({a="b"} | JSON | LOGFMT | caller="x" [1m]))`, true},
		{"mixed-parser-metric", `sum(count_over_time({a="b"} | json | logfmt | drop __error__, __error_details__ [1m]))`, false},
		{"mixed-parser-metric", `sum without (a) (count_over_time({a="b"} | json | logfmt | caller!="" [1m]))`, false},
		// A label filter before the parsers reads no parsed label (DL4): the sum keeps its route of before.
		{"mixed-parser-metric", `sum(count_over_time({a="b"} | detected_level="info" | json | logfmt | drop __error__, __error_details__ [1h]))`, false},
		{"mixed-parser-metric", `count_over_time({a="b"} | logfmt --strict | json | keep x [5m])`, false},
		{"mixed-parser-metric", `sort_desc(sum by (x) (count_over_time({a="b"} | logfmt | json [5m])))`, true},
		{"mixed-parser-metric", `sort(label_replace(sum by (x)(rate({a="b"} | json | logfmt [5m])), "copy", "$1", "x", "(.+)"))`, false},
		{"mixed-parser-metric", `sort(label_replace(sum by (x)(rate({a="b"} | json | logfmt [5m])) + 1, "copy", "$1", "x", "(.+)"))`, true},
		{"mixed-parser-metric", `label_replace(sort(sum by (x)(rate({a="b"} | json | logfmt [5m]))), "copy", "$1", "x", "(.+)")`, true},
		{"mixed-parser-metric", `1 + sum by (x) (count_over_time({a="b"} | LOGFMT | JSON [5m]))`, true},
		{"mixed-parser-metric", `sum by (x) (count_over_time({a="| logfmt"} | json [5m]))`, false},
		{"mixed-parser-metric", `sum by (x) (count_over_time({a="b"} | logfmt --strict | json [5m]))`, false},
		{"mixed-parser-metric", `{a="b"} | json | logfmt`, false},
		{"ordered-json-vector", `bottomk(2, sum by (x) (count_over_time({a="b"} | json [5m])))`, true},
		{"ordered-json-vector", `BOTTOMK(2, SUM BY (x) (COUNT_OVER_TIME({a="b"} | JSON [5m])))`, true},
		{"ordered-json-vector", `sum by (x) (sum by (y) (count_over_time({a="b"} | json [5m])))`, true},
		{"ordered-json-vector", `SUM BY (x) (Sum By (y) (Count_Over_Time({a="b"} | JSON [5m])))`, true},
		{"ordered-json-vector", `sum by (x) (count_over_time({a="b"} | json [5m]))`, false},
		{"bare-json-metric", `count_over_time({a="b"} | json | drop __error__ [5m])`, true},
		{"bare-json-metric", `COUNT_OVER_TIME({a="b"} | JSON | drop __error__ [5m])`, true},
		{"bare-json-metric", `count_over_time({a="b"} |JSON| drop __error__ [5m])`, true},
		{"bare-json-metric", `count_over_time({a="b"} | logfmt [5m])`, false},
		{"logfmt-presence", `sum(count_over_time({a="b"} | logfmt | msg != "" [5m]))`, true},
		{"logfmt-presence", "sum(count_over_time({a=\"b\"} | logfmt | msg != `` [5m]))", true},
		{"logfmt-presence", `SUM(COUNT_OVER_TIME({a="b"} | LOGFMT | msg != "" [5m]))`, true},
		{"logfmt-presence", "sum(count_over_time({a=\"b\"} | logfmt | msg !=#c\n \"\" [5m]))", true},
		{"logfmt-presence", `sum(count_over_time({a="b"} | logfmt | msg != "x" [5m]))`, false},
		{"stream-level-series", `TOPK(2, count_over_time({a="b"} | json [5m]))`, true},
		{"stream-level-series", "top\u212a(2, count_over_time({a=\"b\"} | json [5m]))", true},
		{"stream-level-series", "bottom\u212a(2, count_over_time({a=\"b\"} | json [5m]))", true},
		{"stream-level-series", "Sort_Desc\t(rate({a=\"b\"} | json [1m]))", true},
		// Every range aggregation may read the detected_level chain, and so may a stage naming detected_level.
		{"stream-level-series", `sum by (pod) (rate({a="b"}[1m]))`, true},
		{"stream-level-series", "sum by (pod) (rate({a=\"b\"} #sort\n[1m]))", true},
		{"stream-level-series", `{a="b"} | detected_level="error"`, true},
		{"stream-level-series", `{a="b"} | json | keep detected_level`, true},
		{"stream-level-series", `{a="b"} | json | level="error"`, false},
		{"stream-level-series", `{a="b"} | regexp "(?P<n>[0-9]+)"`, false},
		{"stream-level-series", `{a="b"} | s=` + "`a detected_level b`", false},
		{"stream-level-series", `{a="b"} | detected_level_extracted="error"`, false},
		{"unwrap-dynamic-identity", `sum by (x) (avg_over_time({a="b"} | json | unwrap n [5m]))`, true},
		{"unwrap-dynamic-identity", `SUM BY (x) (AVG_OVER_TIME({a="b"} | JSON | UNWRAP n [5m]))`, true},
		{"unwrap-dynamic-identity", "sum by (x) (avg_over_t\u0130me({a=\"b\"} | json | unwrap n [5m]))", true},
		{"unwrap-dynamic-identity", "MAX(MAX_OVER_T\u0130ME({a=\"b\"} | LOGFMT | UNWRAP n [5m]))", true},
		{"unwrap-dynamic-identity", `sum by (x) (avg_over_time({a="b"} | json | keep x | unwrap n [5m]))`, false},
		{"unwrap-conversion-blank", `sum by (x) (max_over_time({a="b"} | unwrap bytes (n) [5m]))`, true},
		{"unwrap-conversion-blank", `sum by (x) (max_over_time({a="b"} | unwrap bytes( n ) [5m]))`, true},
		{"unwrap-conversion-blank", "sum by (x) (max_over_time({a=\"b\"} | unwrap # c\nbytes (n) [5m]))", true},
		{"unwrap-conversion-blank", "max_over_time({a=\"b\"} | unwrap DURATION_SECONDS\t(n) [5m])", true},
		{"unwrap-conversion-blank", `max_over_time({a="b"} | UNWRAP Duration (n) [5m])`, true},
		{"unwrap-conversion-blank", `max_over_time({a="b"} | unwrap BYTES(n) [5m])`, false},
		{"unwrap-conversion-blank", `max_over_time({a="b"} | unwrap n [5m])`, false},
		{"unwrap-dynamic-identity", `sum by (x) (avg_over_time({a="b"} | unwrap n [5m]))`, false},
		{"binary-empty-without", `sum without () (count_over_time({a="b"}[5m])) / 2`, true},
		{"binary-empty-without", `SUM WITHOUT () (count_over_time({a="b"}[5m])) / 2`, true},
		// U+0130 lower cases to the i of without: Loki reads the word as without (recorded Loki answers,
		// internal/logql/testdata/keyword-fold-runes-loki.jsonl.gz).
		{"binary-empty-without", "sum w\u0130thout () (count_over_time({a=\"b\"}[5m])) / 2", true},
		{"binary-empty-without", "2 * Avg(rate({a=\"b\"}[5m])) Without#c\n()", true},
		{"binary-empty-without", `sum(sum without () (count_over_time({a="b"}[5m])) / 2)`, true},
		{"binary-empty-without", `label_replace(max without () (rate({a="b"}[5m])) > 1, "x", "$1", "a", "(.*)")`, true},
		{"binary-empty-without", `sum without () (count_over_time({a="b"}[5m]))`, false},
		{"binary-empty-without", `count without () (count_over_time({a="b"}[5m])) / 2`, false},
		{"binary-empty-without", `sum without (pod) (count_over_time({a="b"}[5m])) / 2`, false},
		{"binary-empty-without", `sum by (a) (sum without () (count_over_time({a="b"}[5m]))) / 2`, false},
		{"extraction-list-windows", `sum(stdvar_over_time({a="b"} | logfmt n | unwrap n [5m]))`, true},
		{"extraction-list-windows", `SUM BY (x) (MAX_OVER_TIME({a="b"} | JSON n, m | UNWRAP n [5m]))`, true},
		{"extraction-list-windows", "avg(avg_over_t\u0130me({a=\"b\"} | logfmt n, m | unwrap n [1m]))", true},
		{"extraction-list-windows", `sum(stdvar_over_time({a="b"} | logfmt n | unwrap n [10s]))`, false},
		{"extraction-list-windows", `sum(stdvar_over_time({a="b"} | logfmt | unwrap n [5m]))`, false},
		{"extraction-list-windows", `sum(stdvar_over_time({a="b"} | json a="n" | unwrap a [5m]))`, false},
		{"extraction-list-windows", `count by (x) (max_over_time({a="b"} | logfmt n | unwrap n [5m]))`, false},
		{"extraction-list-windows", `sum(stdvar_over_time({a="b"} | logfmt n | unwrap n [5m])) * 2`, false},
		{"count-stdvar-series", `count by (x) (stdvar_over_time({a="b"} | unwrap n [5m]))`, true},
		{"count-stdvar-series", `COUNT BY (x) (STDVAR_OVER_TIME({a="b"} | LOGFMT | UNWRAP n [5m]))`, true},
		{"count-stdvar-series", "count by (x) (stdvar_over_t\u0130me({a=\"b\"} | json | unwrap n [5m]))", true},
		{"count-stdvar-series", "Count By (x) (Stdvar_Over_Time({a=\"b\"} |#c\n unwrap n [5m]))", true},
		{"count-stdvar-series", `count by (x) (stdvar_over_time({a="b"} | unwrap n [5m])) / 2`, true},
		{"count-stdvar-series", `topk(1, count by (x) (stdvar_over_time({a="b"} | unwrap n [5m])))`, true},
		{"count-stdvar-series", `count by (x) (stddev_over_time({a="b"} | unwrap n [5m]))`, false},
		{"count-stdvar-series", `sum by (x) (stdvar_over_time({a="b"} | unwrap n [5m]))`, false},
		{"count-stdvar-series", `count(stdvar_over_time({a="b"} | unwrap n [5m]))`, false},
		{"count-stdvar-series", `count without (x) (stdvar_over_time({a="b"} | unwrap n [5m]))`, false},
		{"count-stdvar-series", `count by (x) (count_over_time({a="b"} |= "stdvar_over_time unwrap" [5m]))`, false},
		{"marker-bytes-label-value", `{app="x"} | o="\x02\x00\x02" | json | K_extracted!~"p|q"`, true},
		{"marker-bytes-label-value", "{app=\"x\"} | o=`\x02b\x02` | logfmt", true},
		{"marker-bytes-label-value", `{app="x"} | o="\u0002" | JSON`, true},
		{"marker-bytes-label-value", `{app="x"} | o!="a\002b" | json | k="v"`, true},
		{"marker-bytes-label-value", "{app=\"x\"} |#c\n o=\"\\x01\" | Json", true},
		{"marker-bytes-label-value", `({app="x"} | o="\U00000001" | json)`, true},
		{"marker-bytes-label-value", `{app="x"} | o="\x02\x00\x02"`, false},
		{"numeric-equality", `{app="x"} | json | status = 200`, true},
		{"numeric-equality", `{app="x"} | JSON | status == 2e2`, true},
		{"numeric-equality", `sum(count_over_time({app="x"} | logfmt | d != 5s [5m]))`, true},
		{"numeric-equality", `{app="x"} | Logfmt | size = 1KB`, true},
		{"numeric-equality", "{app=\"x\"} |#c\n json | status=200", true},
		{"numeric-equality", "{A=\"0\"}\t|\tJSON \t|a!=# `\n0", true},
		{"numeric-equality", "{A=\"0\"}# \"\n|Json|\nA!=# \"\n0", true},
		{"numeric-equality", "{app=\"x\"} | json | status =# \"\n200", true},
		{"numeric-equality", "{app=\"x\"} | JSON | status ==# `\n2e2", true},
		{"numeric-equality", "{app=\"x\"} | logfmt | duration !=# `\n5s", true},
		{"numeric-equality", "{app=\"x\"} | logfmt | size =# \"\n1KB", true},
		{"numeric-equality", "{app=\"x\"} | json | status =# `\n\"200\"", false},
		{"numeric-equality", "{app=\"x\"} | json | status ># `\n200", true},
		{"numeric-equality", "{app=\"x\"} | LOGFMT | b <=#c\n\t5KB", true},
		// A duration ordering keeps main's text (owner decision 2026-12-03): no fence, main's cached answers stand.
		{"numeric-equality", "{app=\"x\"} | LOGFMT | d <=#c\n\t5s", false},
		{"numeric-equality", "{app=\"x\"} | json | status >= \"200\"", false},
		{"numeric-equality", `{app="x"} | json | status_code > 200`, true},
		{"numeric-equality", `{app="x"} | json | status_extracted > 200`, false},
		{"numeric-equality", `{app="x"} | json | status > 200 or status < 100`, false},
		{"numeric-equality", "{app=\"x\"} | json | status =# ` 200", false},
		{"numeric-equality", `{app="x"} | json | status > 200`, true},
		{"numeric-equality", `sum(rate({app="x"} | logfmt | size<1KB [5m]))`, true},
		{"numeric-equality", `{app="x"} | json | status = "200"`, false},
		{"numeric-equality", `{app="x"} | status = 200 | json`, false},
		{"marker-bytes-label-value", `{app="x"} |~ "\\x02\\d+" | json | o="\\x01"`, false},
		{"marker-bytes-label-value", `{app="x"} | o="\x03" | json`, false},
		{"marker-bytes-label-value", `{app="x"} |= "\x02" | json`, false},
		{"marker-bytes-label-value", `count_over_time({app="x"} | o="\x02" | json [5m])`, false},
		// Longer than the plan memo holds: the plan is built for the fence, uncached.
		{"unwrap-dynamic-identity", `SUM BY (x) (AVG_OVER_TIME({a="b"} |= "` + strings.Repeat("x", validationCacheMaxQueryBytes) + `" | JSON | UNWRAP n [5m]))`, true},
		{"rank-over-binary", `topk(2, sum by (x) (rate({a="b"}[1m])) / sum by (x) (rate({a="c"}[1m])))`, true},
		{"rank-over-binary", `TOPK(2, SUM BY (x) (RATE({a="b"}[1m])) / SUM BY (x) (RATE({a="c"}[1m])))`, true},
		{"rank-over-binary", "top\u212a(2, sum by (x) (rate({a=\"b\"}[1m])) > bool 1)", true},
		{"rank-over-binary", "Sort_Desc\t(sum by (x) (rate({a=\"b\"}[1m])) and #c\n sum by (x) (rate({a=\"c\"}[1m])))", true},
		{"rank-over-binary", `sum(bottomk(1, (sum by (x) (rate({a="b"}[1m])) - 1)))`, true},
		{"rank-over-binary", `stdvar(sum by (x) (rate({a="b"}[1m])) * 2) / 3`, true},
		{"rank-over-binary", `STDDEV BY (x) (SUM BY (x, y) (RATE({a="b"}[1m])) / 2)`, true},
		{"rank-over-binary", "StdVar\t(sum by (x) (rate({a=\"b\"}[1m])) * 2)", true},
		{"rank-over-binary", `stddev(stddev_over_time({a="b"} | unwrap n [1m]))`, false},
		{"rank-over-binary", `label_replace(sort(sum by (x) (rate({a="b"}[1m])) unless sum by (x) (rate({a="c"}[1m]))), "y", "$1", "x", "(.*)")`, true},
		{"rank-over-binary", `topk(2, sum by (x) (rate({a="b"}[1m]) / rate({a="c"}[1m])))`, true},
		{"rank-over-binary", `sort(label_replace(sum by (x) (rate({a="b"}[1m])) > 1, "y", "$1", "x", "(.*)"))`, true},
		{"rank-over-binary", `topk(2, sum by (x) (rate({a="b"}[1m]))) / sum by (x) (rate({a="c"}[1m]))`, false},
		{"rank-over-binary", `sort(rate({a="b"}[1m]))`, false},
		{"rank-over-binary", `sum by (x) (rate({a="b"}[1m])) / sum by (x) (rate({a="c"}[1m]))`, false},
		{"rank-over-binary", `stddev(rate({a="b"}[1m]))`, false},
		{"rank-over-binary", `sum(rate({a="b"}[1m]) / 2)`, false},
		{"rank-over-binary-lr", `topk(1, label_replace(rate({a="b"}[1m]), "p", "x-$1", "p", "(.*)") * 2)`, true},
		{"rank-over-binary-lr", `TOPK(1, LABEL_REPLACE(rate({a="b"}[1m]) * 2, "p", "x-$1", "p", "(.*)"))`, true},
		{"rank-over-binary-lr", "StdDev\t(label_replace(rate({a=\"b\"}[1m]), \"p\", \"$1\", \"p\", \"(.*)\") / #c\n 2)", true},
		{"rank-over-binary-lr", `sort(sum by (p) (label_replace(rate({a="b"}[1m]), "p", "$1", "p", "(.*)")) > 1)`, true},
		{"rank-over-binary-lr", `label_replace(topk(1, rate({a="b"}[1m]) * 2), "p", "$1", "p", "(.*)")`, false},
		{"rank-over-binary-lr", `topk(1, label_replace(rate({a="b"}[1m]), "p", "$1", "p", "(.*)"))`, false},
		{"rank-over-binary-lr", `topk(1, rate({a="b"}[1m]) * 2)`, false},
		// A Grafana range variable in label_replace's first argument is text the parser cannot type; the handlers
		// resolve it first, so these read as the `[1m]` rows above.
		{"rank-over-binary-lr", `topk(1, label_replace(rate({a="b"}[$__interval]), "p", "x-$1", "p", "(.*)") * 2)`, true},
		{"rank-over-binary-lr", `TOPK(1, LABEL_REPLACE(rate({a="b"}[$__auto]), "p", "x-$1", "p", "(.*)") * 2)`, true},
		{"rank-over-binary-lr", `stddev(label_replace(rate({a="b"}[${__rate_interval}]), "p", "$1", "p", "(.*)") / 2)`, true},
		{"rank-over-binary-lr", `sort(label_replace(rate({a="b"}[$__range]) * 2, "p", "$1", "p", "(.*)"))`, true},
		{"rank-over-binary", `sort(label_replace(rate({a="b"}[$__range]) * 2, "p", "$1", "p", "(.*)"))`, true},
		{"rank-over-binary", `topk(1, label_replace(rate({a="b"}[$__interval]), "p", "$1", "p", "(.*)") * 2)`, true},
		{"rank-over-binary-lr", `topk(1, label_replace(rate({a="b"}[$__interval]), "p", "$1", "p", "(.*)"))`, false},
		{"rank-over-binary", `topk(1, label_replace(rate({a="b"}[$__interval]), "p", "$1", "p", "(.*)"))`, false},
		{"rank-over-binary-lr", `topk(1, rate({a="b"}[$__interval]) * 2)`, false},
		// The plan-reading fences read what a label_replace call with a variable wraps, as the handlers do.
		{"binary-empty-without", `label_replace(sum without () (count_over_time({a="b"}[$__interval])) / 2, "x", "$1", "a", "(.*)")`, true},
		{"binary-empty-without", `label_replace(sum without (pod) (count_over_time({a="b"}[$__interval])) / 2, "x", "$1", "a", "(.*)")`, false},
		{"unwrap-dynamic-identity", `label_replace(sum by (x) (avg_over_time({a="b"} | json | unwrap n [$__range])), "x", "$1", "a", "(.*)")`, true},
		{"unwrap-dynamic-identity", `label_replace(sum by (x) (avg_over_time({a="b"} | json | keep x | unwrap n [$__range])), "x", "$1", "a", "(.*)")`, false},
		{"count-stdvar-series", `label_replace(count by (x) (stdvar_over_time({a="b"} | unwrap n [$__auto])), "x", "$1", "a", "(.*)")`, true},
		{"count-stdvar-series", `label_replace(sum by (x) (stdvar_over_time({a="b"} | unwrap n [$__auto])), "x", "$1", "a", "(.*)")`, false},
		// The parser keeps a label_replace call whose range it cannot read as text, and Loki rejects the query (the
		// fuzz finding of FuzzResponseKeyFencesMatchParsedTree, kept as a seed): the tree still holds the call.
		{"rank-over-binary-lr", `topk(2, label_replace(rate({a="b"}[$0]), "p", "x", "p", "(.*)") % 1)`, true},
		// label_replace calls around a ranking, in the spellings the parser reads; not around another expression, under
		// a ranking, or nested with a stddev.
		{"label-replace-ranking", `label_replace(TOPK(2, sum by (x) (count_over_time({a="b"}[5m]))), "c", "$1", "x", "(.*)")`, true},
		{"label-replace-ranking", "label_replace(sort_desc\t(sum by (x) (rate({a=\"b\"}[5m]))), \"c\", \"$1\", \"x\", \"(.*)\")", true},
		{"label-replace-ranking", "label_replace(#c\nBottomK(1, count_over_time({a=\"b\"}[5m])), \"c\", \"y\", \"\", \"\")", true},
		{"label-replace-ranking", `label_replace(label_replace(max(topk(2, count_over_time({a="b"}[$__interval]))), "c", "y", "", ""), "d", "$1", "c", "(.*)")`, true},
		{"label-replace-ranking", `label_replace(sum by (x) (count_over_time({a="b"}[5m])), "c", "$1", "x", "(.*)")`, false},
		{"label-replace-ranking", `topk(2, label_replace(sum by (x) (count_over_time({a="b"}[5m])), "c", "$1", "x", "(.*)"))`, false},
		{"label-replace-ranking", `label_replace(stddev(topk(2, count_over_time({a="b"}[5m]))), "c", "$1", "x", "(.*)")`, false},
		{"label-replace-ranking", `label_replace(topk(2, count_over_time({a="b"}[5m])) / 2, "c", "$1", "x", "(.*)")`, false},
	} {
		if got := fenceFires(tc.fence, tc.query); got != tc.want {
			t.Errorf("%s: %+q fires %v, want %v", tc.fence, tc.query, got, tc.want)
		}
		// A row that must fire also parses to a tree that holds the construct (the fence rows the parser rejects,
		// keyword-label-names and the like, are the exception: they have no tree).
		if tc.want && tc.fence != "keyword-label-names" {
			if _, _, ok := factsOf(tc.query); !ok {
				t.Errorf("%s: %+q does not parse; a row must read as the parser reads it", tc.fence, tc.query)
			}
		}
	}
}

// TestResponseKeyFenceScreensDoNotAllocate keeps the screens that never allocated allocation free, on a firing and a
// clean query each.
//
// conformance: cache-response-key-versions
func TestResponseKeyFenceScreensDoNotAllocate(t *testing.T) {
	// These tests check the fences against the parser, not the translation: their spellings stay out of the query corpus.
	t.Cleanup(querycorpus.PauseRecording())
	for _, query := range []string{
		`{app="a",env=~"p.*"} | json | status="500" |= "error"`,
		`{app="a"} | json | KEEP level | UNWRAP n | x = IP("1.2.3.4") | y = "z" | _TIME > 5s`,
		"{app=\"a\"} # \"\n | json | (x=\"1\") | (y=\"2\") | Keep a",
		`sum by (x) (sum_over_time({app="a"} | json | keep x | unwrap n [5m]))`,
		// The ip() screen reads these from the memoised tree: a label named by a character that starts no token, and
		// a query with the letters ip and no ip() call.
		`{app="a"} | json | A="x" ;=ip("1.2.3.4")`,
		`{app="zipkin"} |= "error"`,
	} {
		for name, screen := range map[string]func(string) string{
			"keep":     keepMetadataProjectionResponseKeyVersion,
			"unwrap":   keepUnwrapIdentityResponseKeyVersion,
			"ip":       ipLabelFilterResponseKeyVersion,
			"repeated": repeatedLabelFilterResponseKeyVersion,
			"case":     reservedFieldCaseResponseKeyVersion,
			"label":    reservedFieldLabelResponseKeyVersion,
			"keyword":  keywordLabelResponseKeyVersion,
			"empty-without": func(q string) string {
				if emptyWithoutClauseIn(q) {
					return emptyWithoutOperandResponseVersion
				}
				return ""
			},
		} {
			if allocs := testing.AllocsPerRun(50, func() { _ = screen(query) }); allocs != 0 {
				t.Errorf("%s screen of %q allocates %v times", name, query, allocs)
			}
		}
	}
}

// textOutsideQuotes is s with the content of its quoted and backquoted strings and its comments left out: the text a
// response key fence reads as words.
func textOutsideQuotes(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"', '`':
			i = skipQuoted(s, i)
			b.WriteString(`""`)
		case '#':
			i = skipComment(s, i) - 1
			b.WriteByte('\n')
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func TestNumericEqualityScreenCommentsAndOlderMatches(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{"{A=\"0\"}\t|\tJSON \t|a!=# `\n0", true},
		{"{app=\"#\"} | json | a =# `\n0", true},
		{"{app=`#`} | json | a =# \"\n0", true},
		{"{app=\"= 200\"}", true}, // Keep the older conservative screen's quoted matches.
		{"# =\v200", true},        // Keep its comment and vertical-tab matches too.
		{"{app=\"x\"} | json | a =#" + strings.Repeat(" =# ", 16384) + "\n\"0\"", false},
		{"{app=\"x\"} | json | a =#" + strings.Repeat(" =# ", 16384) + "\n0", true},
	} {
		if got := equalityBeforeNumber(tc.query); got != tc.want {
			t.Errorf("screen of %q = %t, want %t", tc.query, got, tc.want)
		}
		if allocs := quietAllocsPerRun(10, func() { _ = equalityBeforeNumber(tc.query) }); allocs != 0 {
			t.Errorf("screen allocates %v times", allocs)
		}
	}
}

// quietAllocsPerRun is the allocation count of f with the noise of the rest of the process taken out.
// testing.AllocsPerRun counts every allocation the process makes while f runs, including those of goroutines an
// earlier test of the same binary left running, and that noise only ever adds to the count. The lowest of a few
// rounds is therefore f's own count: a function that allocates every call shows it in every round.
func quietAllocsPerRun(runs int, f func()) float64 {
	least := testing.AllocsPerRun(runs, f)
	for round := 1; round < 8 && least != 0; round++ {
		if n := testing.AllocsPerRun(runs, f); n < least {
			least = n
		}
	}
	return least
}

func BenchmarkNumericEqualityCommentScreen(b *testing.B) {
	for _, n := range []int{1024, 16384} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			query := "{app=\"x\"} | json | a =#" + strings.Repeat(" =# ", n) + "\n\"0\""
			b.SetBytes(int64(len(query)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if equalityBeforeNumber(query) {
					b.Fatal("quoted number is not a numeric equality")
				}
			}
		})
	}
}

// An unwrap written with other blanks than one space on each side of `| unwrap` is served from the plan with the
// spaced spelling's answer, where the string translator failed it or read no unwrap, so its response key carries the
// unwrap blank spelling fence; a query whose every unwrap is written `| unwrap ` keeps its key.
//
// conformance: cache-response-key-versions, semantics/translator-reads-only-space-between-tokens
func TestUnwrapBlankSpellingFence(t *testing.T) {
	for q, want := range map[string]bool{
		"rate({app=\"a\"} |\tunwrap n [5m])":                                           true,
		"max_over_time({A=\"0\"} | unwrap\rA [1m])":                                    true,
		"max_over_time({A=\"0\"}| unwrap\nA [1m])":                                     true,
		`sum_over_time({app="a"} |  unwrap n [5m])`:                                    true,
		`sum_over_time({app="a"} |unwrap n [5m])`:                                      true,
		"sum_over_time({app=\"a\"} | # c\n unwrap n [5m])":                             true,
		`sum(rate({app="a"} | unwrap n [5m])) / sum(rate({app="b"} |  unwrap n [5m]))`: true,
		`sum_over_time({app="a"} | UNWRAP n [5m])`:                                     false,
		`sum_over_time({app="a"} | unwrap n [5m])`:                                     false,
		`sum_over_time({app="a"} | unwrap  n [5m])`:                                    false,
		`quantile_over_time(0.9, {app="a"} | json | unwrap duration(d) [5m]) by (a)`:   false,
		`sum(rate({app="a"} | unwrap n [5m])) / sum(rate({app="b"} | unwrap m [5m]))`:  false,
		`count_over_time({app="a"} |= "x\tunwrap" [5m])`:                               false,
		"count_over_time({app=\"a\"} |= `|\tunwrap` [5m])":                             false,
		`count_over_time({app="a", unwrapped="1"} [5m])`:                               false,
		`rate({app="a"}[5m])`:                                                          false,
	} {
		if got := unwrapBlankSpellingResponseKeyVersion(q) != ""; got != want {
			t.Errorf("%q: fence %v, want %v", q, got, want)
		}
		if keys := responseKeyFences(fenceShapeRequest(q), q, responseKeyCompatQueryRange); strings.Contains(keys, unwrapBlankSpellingResponseVersion) != want {
			t.Errorf("%q: compat key fences %q", q, keys)
		}
	}
}

// An unwrap conversion written with a blank before or inside its parenthesis is served from the plan, which reads the
// conversion from the tree, where the string translator read the call as the label's name: its response key carries
// the unwrap conversion blank fence; a query whose every conversion is written `bytes(n)` keeps its key.
//
// conformance: cache-response-key-versions, semantics/blank-before-call-parenthesis-read-unlike-loki
func TestUnwrapConversionBlankFence(t *testing.T) {
	for q, want := range map[string]bool{
		`sum_over_time({app="a"} | unwrap bytes (n) [5m])`:                                     true,
		`sum_over_time({app="a"} | unwrap bytes( n ) [5m])`:                                    true,
		`sum_over_time({app="a"} | unwrap bytes(n ) [5m])`:                                     true,
		"sum by (p) (max_over_time({app=\"a\"} | logfmt | unwrap duration_seconds\t(d) [5m]))": true,
		`sum_over_time({app="a"} | unwrap DURATION (n) [5m])`:                                  true,
		`sum_over_time({app="a"} | unwrap bytes(n) [5m])`:                                      false,
		`sum_over_time({app="a"} | unwrap duration_seconds(n) [5m])`:                           false,
		`sum_over_time({app="a"} | unwrap n [5m])`:                                             false,
		`sum_over_time({app="a"} |= "unwrap bytes (n)" | unwrap n [5m])`:                       false,
		`rate({app="a"}[5m])`: false,
	} {
		if got := unwrapConversionBlankResponseKeyVersion(q) != ""; got != want {
			t.Errorf("%q: fence %v, want %v", q, got, want)
		}
		if keys := responseKeyFences(fenceShapeRequest(q), q, responseKeyCompatQueryRange); strings.Contains(keys, unwrapConversionBlankResponseVersion) != want {
			t.Errorf("%q: compat key fences %q", q, keys)
		}
	}
}

// exprHoldsLabelReplace reports a label_replace call anywhere in e.
func exprHoldsLabelReplace(e logqlpkg.Expr) bool {
	switch e := e.(type) {
	case *logqlpkg.VectorAggregation:
		return exprHoldsLabelReplace(e.Inner)
	case *logqlpkg.BinOpExpr:
		return exprHoldsLabelReplace(e.Left) || exprHoldsLabelReplace(e.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return e.Func == "label_replace" || e.Inner != nil && exprHoldsLabelReplace(e.Inner)
	}
	return false
}

// BenchmarkRankOverBinaryFence times the rank over binary fences (the range site's and the instant site's label_replace
// fence) on a query that is no ranking (the text screen turns it away), a ranking that holds no binary operation, a
// ranking over a binary operation with a typed label_replace, and the same with a Grafana range variable, which the
// fence resolves before it reads the plan.
func BenchmarkRankOverBinaryFence(b *testing.B) {
	for _, tc := range []struct{ name, query string }{
		{"no-ranking", `sum by (a) (rate({app="a"}[5m]))`},
		{"ranking-no-binary", `topk(2, sum by (a) (rate({app="a"}[5m])))`},
		{"binary-label-replace", `topk(1, label_replace(rate({app="a"}[1m]), "p", "x-$1", "p", "(.*)") * 2)`},
		{"binary-label-replace-variable", `topk(1, label_replace(rate({app="a"}[$__interval]), "p", "x-$1", "p", "(.*)") * 2)`},
		{"label-replace-ranking", `label_replace(topk(2, sum by (a) (rate({app="a"}[5m]))), "p", "x-$1", "a", "(.*)")`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = rankOverBinaryFence(tc.query)
				_ = rankOverBinaryLabelReplaceFence(tc.query)
			}
		})
	}
}

// metricOverUnpack reports a range aggregation anywhere in the tree whose log query holds an unpack stage.
func metricOverUnpack(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		return metricOverUnpack(n.Inner)
	case *logqlpkg.BinOpExpr:
		return metricOverUnpack(n.Left) || metricOverUnpack(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Inner != nil && metricOverUnpack(n.Inner)
	case *logqlpkg.RangeAggregation:
		lq, ok := n.Inner.(*logqlpkg.LogQuery)
		if !ok {
			return false
		}
		for _, stage := range lq.Pipeline {
			if p, ok := stage.(*logqlpkg.ParserStage); ok && p.Type == logqlpkg.ParserUnpack {
				return true
			}
		}
	}
	return false
}

// metricOverBothParsers reports a range aggregation anywhere in the tree whose log query holds both a json and a
// logfmt stage.
func metricOverBothParsers(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		return metricOverBothParsers(n.Inner)
	case *logqlpkg.BinOpExpr:
		return metricOverBothParsers(n.Left) || metricOverBothParsers(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Inner != nil && metricOverBothParsers(n.Inner)
	case *logqlpkg.RangeAggregation:
		lq, ok := n.Inner.(*logqlpkg.LogQuery)
		return ok && pipelineHasParserStageOf(lq.Pipeline, true, false) && pipelineHasParserStageOf(lq.Pipeline, false, true)
	}
	return false
}

// treeTemplateChanged is, read from the tree with the typed templates, whether a line_format template or a
// label_format value calls default or reads ._line, or a template's output is refused where VictoriaLogs would print
// it: what the template-functions fence guards.
func treeTemplateChanged(query string, e logqlpkg.Expr) bool {
	var walk func(e logqlpkg.Expr) bool
	walk = func(e logqlpkg.Expr) bool {
		changed := func(text string) bool {
			t := logqlpkg.ParseLineTemplate(text)
			if t == nil {
				return false
			}
			for _, f := range t.Fields {
				if f == "_line" {
					return true
				}
			}
			for _, f := range t.Funcs {
				if f == "default" {
					return true
				}
			}
			return false
		}
		switch v := e.(type) {
		case *logqlpkg.LogQuery:
			for _, stage := range v.Pipeline {
				switch s := stage.(type) {
				case *logqlpkg.LineFormatStage:
					if changed(s.Template) {
						return true
					}
				case *logqlpkg.LabelFormatStage:
					for _, f := range s.Formats {
						if !f.Rename && changed(f.Value) {
							return true
						}
					}
				}
			}
		case *logqlpkg.RangeAggregation:
			return walk(v.Inner)
		case *logqlpkg.VectorAggregation:
			return walk(v.Inner)
		case *logqlpkg.BinOpExpr:
			return walk(v.Left) || walk(v.Right)
		case *logqlpkg.OpaqueMetricExpr:
			return v.Inner != nil && walk(v.Inner)
		}
		return false
	}
	if walk(e) {
		return true
	}
	// The refused class reads the query as the handlers do: a log query without the line_format the proxy renders.
	if lq, ok := e.(*logqlpkg.LogQuery); ok {
		if stripped, ok := stripUnreadLineFormat(query, lq.Pipeline); ok {
			if se, err := logqlpkg.Parse(stripped); err == nil {
				return templateOutputReaches(se, keepAll)
			}
		}
	}
	return templateOutputReaches(e, keepAll)
}

// groupsByTemplateLabel is whether e is a vector aggregation by a label that the last stage of the range under it, a
// label_format, writes with a template that calls a function.
func groupsByTemplateLabel(e logqlpkg.Expr) bool {
	va, ok := e.(*logqlpkg.VectorAggregation)
	if !ok || va.Grouping == nil || va.Grouping.Without {
		return false
	}
	ra, ok := va.Inner.(*logqlpkg.RangeAggregation)
	if !ok {
		return false
	}
	q, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok || len(q.Pipeline) == 0 {
		return false
	}
	lf, ok := q.Pipeline[len(q.Pipeline)-1].(*logqlpkg.LabelFormatStage)
	if !ok {
		return false
	}
	for _, f := range lf.Formats {
		t := logqlpkg.ParseLineTemplate(f.Value)
		if !f.Rename && t != nil && len(t.Funcs) > 0 && slices.Contains(va.Grouping.Labels, f.Name) {
			return true
		}
	}
	return false
}

// logTemplateThenOrFilter is whether a log query's pipeline holds a line_format whose template calls a function and,
// after it, a line filter with `or` alternatives.
func logUnpackThenTemplateFilter(e logqlpkg.Expr) bool {
	q, ok := e.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	unpack, template := false, false
	for _, stage := range q.Pipeline {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			unpack = unpack || s.Type == logqlpkg.ParserUnpack
		case *logqlpkg.LineFormatStage:
			if t := logqlpkg.ParseLineTemplate(s.Template); unpack && t != nil && len(t.Funcs) > 0 {
				template = true
			}
		case *logqlpkg.LineFilterStage:
			if template {
				return true
			}
		}
	}
	return false
}

func logTemplateThenOrFilter(e logqlpkg.Expr) bool {
	q, ok := e.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	template := false
	for _, stage := range q.Pipeline {
		switch s := stage.(type) {
		case *logqlpkg.LineFormatStage:
			if t := logqlpkg.ParseLineTemplate(s.Template); t != nil && len(t.Funcs) > 0 {
				template = true
			}
		case *logqlpkg.LineFilterStage:
			if template && len(s.Or) > 0 {
				return true
			}
		}
	}
	return false
}
