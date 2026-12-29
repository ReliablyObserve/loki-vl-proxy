package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

var (
	vectorLiteralRE = regexp.MustCompile(`^\s*vector\(\s*([^)]+?)\s*\)\s*$`)
)

// unwrapEmptySumWithout preserves every series for an explicit sum without().
// Its grouping keeps all labels except __name__. An absent grouping or by()
// instead reduces all labels. Evaluate the operand once, retaining the number
// of wrappers because removing empty labels can merge groups on a later pass.
func unwrapEmptySumWithout(query string) (logqlpkg.Expr, int) {
	expr, err := parseLogQLExpr(noFlowCtx, query)
	if err != nil {
		return nil, 0
	}
	count := 0
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok || agg.Op != logqlpkg.VectorSum || agg.Grouping == nil || !agg.Grouping.Without || len(agg.Grouping.Labels) != 0 {
			break
		}
		expr = agg.Inner
		count++
	}
	if count == 0 {
		return nil, 0
	}
	return expr, count
}

// evaluateConstantInstantQuery answers an instant query of constants, which has
// no data behind it. vector(n), and a binary operation of two of them, is a
// vector of one sample with no labels; a
// literal, or a binary operation of literals, is a scalar, whose
// sample time is integer milliseconds (see constantInstantMillis).
func evaluateConstantInstantQuery(expr, timeParam string) ([]byte, bool) {
	parsed, err := parseLogQLExpr(noFlowCtx, strings.TrimSpace(expr))
	if err != nil {
		return nil, false
	}
	value, isVector, ok := binaryConstantValue(parsed, 0)
	if !ok {
		return nil, false
	}
	if isVector {
		return buildConstantVectorResponse(timeParam, value), true
	}
	result, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "scalar",
			"result":     []interface{}{constantInstantMillis(timeParam), strconv.FormatFloat(value, 'f', -1, 64)},
		},
	})
	return result, true
}

// constantInstantSeconds is the evaluation time as a vector sample time: seconds
// with millisecond precision, not the nanoseconds the request carries.
func constantInstantSeconds(timeParam string) float64 {
	return float64(constantInstantMillis(timeParam)) / 1e3
}

// constantInstantMillis is the evaluation time as a scalar sample time. Loki
// answers it as integer milliseconds, not seconds: the millisecond timestamp of
// the scalar goes to model.TimeFromUnix, which reads seconds, so
// model.Time.String prints the millisecond count.
func constantInstantMillis(timeParam string) int64 {
	return parseInstantVectorTime(timeParam) / int64(time.Millisecond)
}

func buildConstantVectorResponse(timeParam string, value float64) []byte {
	result, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "vector",
			"result": []map[string]interface{}{
				{
					"metric": map[string]string{},
					"value":  []interface{}{constantInstantSeconds(timeParam), strconv.FormatFloat(value, 'f', -1, 64)},
				},
			},
			"stats": map[string]interface{}{},
		},
	})
	return result
}

func parseInstantVectorTime(timeParam string) int64 {
	if timeParam == "" {
		return time.Now().UnixNano()
	}
	if t, err := time.Parse(time.RFC3339Nano, timeParam); err == nil {
		return t.UnixNano()
	}
	if i, err := strconv.ParseInt(timeParam, 10, 64); err == nil {
		if i < 1_000_000_000_000 {
			return i * int64(time.Second)
		}
		return i
	}
	if f, err := strconv.ParseFloat(timeParam, 64); err == nil {
		if f < 1_000_000_000_000 {
			return lokiFloatSecondsToNanos(f)
		}
		return int64(f)
	}
	return time.Now().UnixNano()
}

type instantMetricPostAgg struct {
	name  string
	inner string
	k     int
	// group is the by()/without() clause of topk and bottomk: k series are kept
	// per group (nil: one group).
	group *logqlpkg.Grouping
	// grouping is the by/without clause of a stddev or stdvar; nil aggregates
	// every series into one.
	grouping *logqlpkg.Grouping
	// outer folds the ranked samples from the innermost layer outward.
	outer *instantMetricPostAgg
	text  string
}

// parseStddevStdvarQuery recognises stddev and stdvar over a vector with a
// `by`/`without` clause in either position, which Loki folds across the series
// of each group. The operand
// is sliced from the query as written, the way the translator reads it.
func parseStddevStdvarQuery(logql string) (instantMetricPostAgg, bool) {
	expr, err := parseLogQLExpr(noFlowCtx, logql)
	if err != nil {
		return instantMetricPostAgg{}, false
	}
	agg, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || (agg.Op != logqlpkg.VectorStddev && agg.Op != logqlpkg.VectorStdvar) {
		return instantMetricPostAgg{}, false
	}
	// Fully enclosing parentheses do not change the aggregation, and the operand is the text the clause leaves
	// (logqlpkg.SeriesFoldOperand, which the lowering's screen reads too).
	inner, ok := logqlpkg.SeriesFoldOperand(logql, string(agg.Op))
	if !ok {
		return instantMetricPostAgg{}, false
	}
	return instantMetricPostAgg{name: string(agg.Op), inner: inner, grouping: agg.Grouping}, true
}

// foldedGroupsKey marks a stddev or stdvar whose operand's series are folded
// into groups by the proxy: Loki counts max_query_series on that answer,
// so the operand's own answer is bounded by
// foldedGroupsSeriesCeiling instead and the limit applies to the groups.
type foldedGroupsKey struct{}

// foldedGroupsSeriesCeiling bounds the series of a folded operand; a tenant
// limit above it keeps its own.
const foldedGroupsSeriesCeiling = 20000

// foldAcrossSeries marks r as the request of a stddev or stdvar fold: the
// manual range evaluator stops counting its series (as for foldUngroupedSum, the
// raw-row budget still bounds the memory) and the stats readers count up to
// foldedGroupsSeriesCeiling.
func foldAcrossSeries(r *http.Request, postAgg instantMetricPostAgg) *http.Request {
	if postAgg.name != "stddev" && postAgg.name != "stdvar" {
		return r
	}
	ctx := context.WithValue(r.Context(), foldedSumKey{}, true)
	return r.WithContext(context.WithValue(ctx, foldedGroupsKey{}, true))
}

// markReducedOperand marks the operand request of a post-aggregation whose answer the proxy reduces itself: a stddev
// or stdvar fold (foldAcrossSeries), or a topk or bottomk at the root of a grouped vector aggregation (rankingRoot),
// whose operand is read under the raw-row budget (withReducedOperandBudget) and whose ranked answer capReducedAnswer
// holds to the tenant's limit.
func (p *Proxy) markReducedOperand(r *http.Request, postAgg instantMetricPostAgg, parsedInner logqlpkg.Expr) *http.Request {
	r = foldAcrossSeries(r, postAgg)
	if rankingRoot(postAgg, parsedInner) {
		r = p.withReducedOperandBudget(r)
	}
	return r
}

// capReducedAnswer applies the tenant's series limit to the answer of a post-aggregation that read its operand under
// the raw-row budget: a `without` fold (foldWithout) or a ranking at the root (rankingRoot). The folded, or ranked,
// answer is the answer of the whole query (a range ranking's holds every series ranked at some step), where Loki
// counts max_query_series; any other answer is returned as it is, its operand's route having applied the limit.
func (p *Proxy) capReducedAnswer(ctx context.Context, body []byte, foldWithout bool, postAgg instantMetricPostAgg, parsedInner logqlpkg.Expr) ([]byte, error) {
	if !foldWithout && !rankingRoot(postAgg, parsedInner) {
		return body, nil
	}
	return p.capWithoutFold(ctx, body)
}

// withDeviationBuilderFold marks the operand request of a stddev or stdvar of Loki's structured-metadata series
// (-structured-metadata-series-identity) over one range aggregation, whose series the bucket matrix builder folds
// into the groups as it builds them (matrixFold.deviation, applyMatrixStddevAgg's fold): the operand holds a series
// per line, whose matrix passed the buffered bound before the fold of the encoded answer could run. The answer is the
// groups', which capFoldedGroups holds to the tenant's series limit. Without the flag, r is unchanged and fold nil.
// An operand whose answer is read back otherwise (a `without` fold, a binary operand, a label_replace) stays a series
// per stream.
func withDeviationBuilderFold(r *http.Request, postAgg instantMetricPostAgg, operand logqlpkg.Expr, without []string, binaryOperand bool, replaces []physical.LabelReplace) (*http.Request, *matrixFold) {
	readBack := len(without) > 0 || binaryOperand || len(replaces) > 0
	if postAgg.name != "stddev" && postAgg.name != "stdvar" || postAgg.outer != nil || readBack || metadataSeriesOf(r.Context()) == nil {
		return r, nil
	}
	if ra, ok := operand.(*logqlpkg.RangeAggregation); !ok || ra.Grouping != nil {
		return r, nil
	}
	ctx, fold := withMatrixFold(r.Context(), nil)
	fold.deviation, fold.grouping = postAgg.name, postAgg.grouping
	return r.WithContext(ctx), fold
}

// capFoldedGroups applies the tenant's series limit to the groups a stddev or
// stdvar answers, Loki's error for a plain client and the busiest series with
// its warning for Logs Drilldown. It reports false after writing the error.
func (p *Proxy) capFoldedGroups(w http.ResponseWriter, r *http.Request, body []byte, postAgg instantMetricPostAgg, limit int) ([]byte, bool) {
	if postAgg.name != "stddev" && postAgg.name != "stdvar" {
		return body, true
	}
	capped, err := capSeriesToLimit(r.Context(), body, limit)
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return nil, false
	}
	return capped, true
}

var (
	postAggParserStageRE = logqlpkg.ParserStageTextRE
	postAggFirstByRE     = regexp.MustCompile(`\| stats by \(([^)]*)\)`)
	postAggMathAliasRE   = regexp.MustCompile(`\| math [^|]* as (\w+)`)
)

// translatePostAggOperand translates the operand of a post-aggregation. The
// operand of a stddev or stdvar `by` a parsed label is translated as the
// series-level form the vector aggregations count, min, max and avg use, whose
// first stats pipe groups by the listed labels and the series identity; the
// final stats pipe is dropped, as the fold across the series is the proxy's.
// What is left must answer one metric per series, the shape of a bare range
// aggregation, which the manual range evaluator knows: the alias of a function
// no math pipe reads is removed, and a rate's math pipe (a second metric in a
// stats_query answer) is followed by a series-level stats over its result, the
// shape of a grouped rate.
func (p *Proxy) translatePostAggOperand(ctx context.Context, postAgg instantMetricPostAgg) (string, error) {
	return postAggOperandText(postAgg, func(q string) (string, error) { return p.translateQueryWithContext(ctx, q) })
}

// translateRankedOperand is translatePostAggOperand for the operand parsed, followed by the live shadow of the whole
// query (-translate-shadow-sample), which sees the operand's request as sent. An operand that holds a binary operation
// (holdsBinaryOperand) is evaluated operand by operand by the binary route, each range vector with its own offset as
// Loki evaluates it, so the one time shift the whole operand's translation needs (extractLogQLOffset: offsets on some
// range vectors only, or different ones) decides nothing: its text is then empty and no request is shadowed. Any
// other failure is the answer.
func (p *Proxy) translateRankedOperand(ctx context.Context, originalQuery string, postAgg instantMetricPostAgg, parsedInner logqlpkg.Expr) (string, error) {
	text, err := p.translatePostAggOperand(ctx, postAgg)
	if _, offsets := asType[*offsetError](err); offsets && holdsBinaryOperand(parsedInner) {
		return "", nil
	}
	if err == nil {
		p.shadowProxyEvaluated(ctx, originalQuery, postAgg, text)
	}
	return text, err
}

// postAggOperandText is translatePostAggOperand with the translation of a query as a parameter: the text the proxy
// sends to VictoriaLogs for the operand of postAgg (PostAggregationPhysical reads it with another translation).
func postAggOperandText(postAgg instantMetricPostAgg, translate func(string) (string, error)) (string, error) {
	if text, rewritten := postAggTranslatedText(postAgg); rewritten {
		translated, err := translate(text)
		if i := strings.LastIndex(translated, " | stats "); err == nil && i > 0 && strings.Count(translated, "| stats ") > 1 {
			operand := translated[:i]
			first := strings.Index(operand, "| stats ")
			by := postAggFirstByRE.FindStringSubmatch(operand[first:])
			math := postAggMathAliasRE.FindAllStringSubmatch(operand[first:], -1)
			switch {
			case len(math) == 0:
				return strings.TrimSuffix(operand, " as __lvp_inner"), nil
			case by != nil:
				return operand + " | stats by (" + by[1] + ") sum(" + math[len(math)-1][1] + ")", nil
			}
		}
	}
	return translate(postAgg.inner)
}

// postAggTranslatedText is the text postAggOperandText translates first for postAgg: for a stddev or stdvar by labels
// of an operand with a parser, its series-level max by form (rewritten), else the operand.
func postAggTranslatedText(postAgg instantMetricPostAgg) (text string, rewritten bool) {
	if g := postAgg.grouping; g != nil && !g.Without && len(g.Labels) > 0 && postAggParserStageRE.MatchString(postAgg.inner) {
		return "max by (" + strings.Join(g.Labels, ", ") + ") (" + postAgg.inner + ")", true
	}
	return postAgg.inner, false
}

func parseInstantMetricPostAggQuery(logql string) (instantMetricPostAgg, bool) {
	logql = strings.TrimSpace(logql)
	if strings.HasPrefix(logql, "label_replace") {
		if _, ok := rankingUnderLabelReplace(logql); !ok {
			return instantMetricPostAgg{}, false
		}
		return parseInstantMetricPostAggQuery(stripLabelTransforms(logql))
	}
	if postAgg, ok := parseAggregationOverRanking(logql); ok {
		return postAgg, true
	}
	for _, name := range []string{"sort_desc", "sort"} {
		prefix := name + "("
		if !strings.HasPrefix(logql, prefix) || !strings.HasSuffix(logql, ")") {
			continue
		}
		inner := strings.TrimSpace(logql[len(prefix) : len(logql)-1])
		if inner == "" {
			return instantMetricPostAgg{}, false
		}
		return instantMetricPostAgg{name: name, inner: inner}, true
	}
	// stddev/stdvar as outer aggregations over a metric
	// (e.g., stddev by (app) (count_over_time({...}[5m]))). The values to fold
	// are the inner query's, one per Loki series, which VictoriaLogs computes
	// with native stats; it has no stdvar, and its stddev (v1.49+) would leave
	// the sliding-window evaluator, which reads the first stats pipe, without
	// the fold. The proxy executes the inner query then applies the aggregation
	// across the returned series of each group.
	if postAgg, ok := parseStddevStdvarQuery(logql); ok {
		return postAgg, true
	}
	if postAgg, ok := parseTopKPostAgg(logql); ok {
		return postAgg, true
	}
	// A query the typed parser reads is not topk here (a binary expression
	// around it, say); only one it rejects keeps the textual split, and only
	// when the name's own parenthesis is the last character.
	if _, err := parseLogQLExpr(noFlowCtx, logql); err == nil {
		return instantMetricPostAgg{}, false
	}
	for _, name := range []string{"topk", "bottomk"} {
		prefix := name + "("
		if !strings.HasPrefix(logql, prefix) || closingParen(logql, len(prefix)-1) != len(logql)-1 {
			continue
		}
		args := strings.TrimSpace(logql[len(prefix) : len(logql)-1])
		comma := topLevelCommaIndex(args)
		if comma <= 0 {
			return instantMetricPostAgg{}, false
		}
		k, err := strconv.Atoi(strings.TrimSpace(args[:comma]))
		if err != nil || k <= 0 {
			return instantMetricPostAgg{}, false
		}
		inner := strings.TrimSpace(args[comma+1:])
		if inner == "" {
			return instantMetricPostAgg{}, false
		}
		return instantMetricPostAgg{name: name, inner: inner, k: k}, true
	}
	return instantMetricPostAgg{}, false
}

// rankingUnderLabelReplace reads label_replace calls at the root of a query around a ranking the route evaluates as
// one (semantics/label-replace-around-ranking-and-vector): Loki rewrites the labels of the series the ranking answers,
// so the route evaluates the expression under the calls as the query it is (parseInstantMetricPostAggQuery) and the
// handlers apply the calls to its answer (relabelEvaluated), innermost first, the order Loki applies them in. The
// calls and the expression are read from the query's plan: a chain of rankings and of the sum, avg, min, max and
// count the route folds above them, with no stddev or stdvar (a nest of levels the route does not evaluate as one,
// semantics/stddev-stdvar-nested-or-binary). Any other expression under the calls keeps its own route. A query that
// does not start with label_replace or names no ranking reads no plan.
func rankingUnderLabelReplace(logql string) ([]physical.LabelReplace, bool) {
	logql = strings.TrimSpace(logql)
	if !strings.HasPrefix(logql, "label_replace") ||
		!strings.Contains(logql, "topk") && !strings.Contains(logql, "bottomk") && !strings.Contains(logql, "sort") {
		return nil, false
	}
	plan := resolvedPlan(logql)
	if plan == nil {
		return nil, false
	}
	specs, operand := lower.LabelReplaces(plan.Root)
	if len(specs) == 0 || !rankingChain(operand) {
		return nil, false
	}
	return specs, true
}

// rankingChain reports a chain of vector aggregations and rankings that holds a ranking and no stddev or stdvar.
func rankingChain(n queryplan.Node) bool {
	ranked := false
	for {
		switch v := n.(type) {
		case *queryplan.Rank:
			ranked, n = true, v.In
			continue
		case *queryplan.VectorAgg:
			if v.Op == logqlpkg.VectorStddev || v.Op == logqlpkg.VectorStdvar {
				return false
			}
			n = v.In
			continue
		}
		return ranked
	}
}

// parseTopKPostAgg splits topk and bottomk in every spelling Loki's grammar
// accepts: `topk(k, expr)`, `topk (k,
// expr)`, `topk by (l) (k, expr)`, `topk without (l) (k, expr)` and
// `topk(k, expr) by (l)`. The by()/without() clause ranks k series per group
// of its labels (Loki keeps one heap per grouping key). The inner expression is the source text, not a
// reserialised AST.
func parseTopKPostAgg(logql string) (instantMetricPostAgg, bool) {
	for _, name := range []string{"topk", "bottomk"} {
		args, ok := aggregationArgs(logql, name)
		if !ok {
			continue
		}
		comma := topLevelCommaIndex(args)
		parsed, err := parseLogQLExpr(noFlowCtx, strings.TrimSpace(logql))
		va, ok := parsed.(*logqlpkg.VectorAggregation)
		if err != nil || !ok || comma <= 0 || !va.HasParam || int(va.Param) <= 0 {
			return instantMetricPostAgg{}, false
		}
		inner := strings.TrimSpace(args[comma+1:])
		if inner == "" {
			return instantMetricPostAgg{}, false
		}
		return instantMetricPostAgg{name: name, inner: inner, k: int(va.Param), group: va.Grouping}, true
	}
	return instantMetricPostAgg{}, false
}

// aggregationArgs is logqlpkg.AggregationArgs.
func aggregationArgs(logql, name string) (string, bool) { return logqlpkg.AggregationArgs(logql, name) }

// parseAggregationOverRanking reads an aggregation chain whose innermost
// ranking layer (topk, bottomk, sort or sort_desc) sits under other vector
// aggregations: `sum(topk(3, x))`, `max by (app) (bottomk(2, x))`,
// `topk(2, topk(3, x))`, `topk(3, sort(x))`. Loki evaluates each layer on the
// vector of one step, so the
// ranking layer is the post-aggregation the proxy runs on VictoriaLogs' series
// and the layers above it fold what survived. A query with the ranking layer
// outermost, or without one, keeps its own route.
func parseAggregationOverRanking(logql string) (instantMetricPostAgg, bool) {
	lower := strings.ToLower(logql)
	if !strings.Contains(lower, "topk") && !strings.Contains(lower, "bottomk") && !strings.Contains(lower, "sort") {
		return instantMetricPostAgg{}, false
	}
	expr, err := parseLogQLExpr(noFlowCtx, logql)
	if err != nil {
		return instantMetricPostAgg{}, false
	}
	var layers []*logqlpkg.VectorAggregation
	for node := expr; ; {
		va, ok := node.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		layers = append(layers, va)
		node = va.Inner
	}
	ranking := -1
	for i, va := range layers {
		switch va.Op {
		case logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
			ranking = i
		}
	}
	if ranking < 1 {
		return instantMetricPostAgg{}, false
	}
	text := unwrapParens(logql)
	var outer *instantMetricPostAgg
	for _, va := range layers[:ranking] {
		switch va.Op {
		case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount,
			logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
		default:
			// stddev and stdvar keep their own route.
			return instantMetricPostAgg{}, false
		}
		args, ok := aggregationArgs(text, string(va.Op))
		if !ok {
			return instantMetricPostAgg{}, false
		}
		if comma := topLevelCommaIndex(args); va.HasParam && comma > 0 {
			args = args[comma+1:]
		}
		text = unwrapParens(args)
		outer = &instantMetricPostAgg{name: string(va.Op), k: int(va.Param), group: va.Grouping, outer: outer}
	}
	name := string(layers[ranking].Op)
	postAgg, ok := parseTopKPostAgg(text)
	if name == "sort" || name == "sort_desc" {
		var args string
		args, ok = aggregationArgs(text, name)
		postAgg = instantMetricPostAgg{name: name, inner: strings.TrimSpace(args)}
	}
	if !ok || postAgg.name != name || postAgg.inner == "" {
		return instantMetricPostAgg{}, false
	}
	postAgg.outer, postAgg.text = outer, text
	return postAgg, true
}

// unwrapParens is logqlpkg.UnwrapParens.
func unwrapParens(s string) string { return logqlpkg.UnwrapParens(s) }

// closingParen is logqlpkg.ClosingParen.
func closingParen(s string, open int) int { return logqlpkg.ClosingParen(s, open) }

// topKCompare orders two sample values for topk, bottomk, sort and sort_desc:
// negative when a ranks before b, positive after, zero when they tie. NaN ranks
// last in both directions, as in Loki's heaps (a NaN is the lowest of both the
// ascending and the descending heap, and a full heap lets any number displace
// a NaN root), so it never blocks a number.
func topKCompare(a, b float64, descending bool) int {
	switch aNaN, bNaN := math.IsNaN(a), math.IsNaN(b); {
	case aNaN && bNaN, a == b:
		return 0
	case aNaN:
		return 1
	case bNaN:
		return -1
	case (a > b) == descending:
		return -1
	}
	return 1
}

// topKGroupKey identifies the group a series is ranked in: the values of the
// by() labels, or every label but the without() ones and __name__. Without a
// clause all series are one group.
func topKGroupKey(group *logqlpkg.Grouping, metric map[string]string) string {
	if group == nil || (!group.Without && len(group.Labels) == 0) {
		return ""
	}
	kept := make(map[string]string, len(metric))
	if group.Without {
		for name, value := range metric {
			kept[name] = value
		}
		delete(kept, "__name__")
		for _, name := range group.Labels {
			delete(kept, name)
		}
	} else {
		for _, name := range group.Labels {
			kept[name] = metric[name]
		}
	}
	return canonicalLabelsKey(kept)
}

// topLevelCommaIndex is logqlpkg.TopLevelCommaIndex.
func topLevelCommaIndex(s string) int { return logqlpkg.TopLevelCommaIndex(s) }

func preserveMetricStreamIdentity(originalLogQL, translatedLogsQL string, withoutLabels []string) string {
	// A grouped stats text keeps its grouping whether it decodes or not: the cheap test goes first, so the text is
	// parsed only when the answer depends on it.
	if strings.Contains(translatedLogsQL, "| stats by (") || !isStatsQuery(translatedLogsQL) {
		return translatedLogsQL
	}
	// A label_replace around the metric does not change which
	// series it yields: the identity is that of the expression under it.
	metric := stripLabelTransforms(originalLogQL)
	if len(withoutLabels) > 0 || isBareMetricFunctionQuery(strings.TrimSpace(metric)) {
		return addStatsByStreamClause(translatedLogsQL, logqlpkg.ParserCaptureLabels(metric), metricCaptureSets(metric))
	}
	return translatedLogsQL
}

func isBareMetricFunctionQuery(logql string) bool {
	for _, prefix := range []string{
		"rate(",
		"rate_counter(",
		"count_over_time(",
		"bytes_over_time(",
		"bytes_rate(",
		"sum_over_time(",
		"avg_over_time(",
		"max_over_time(",
		"min_over_time(",
		"first_over_time(",
		"last_over_time(",
		"stddev_over_time(",
		"stdvar_over_time(",
		"absent_over_time(",
		"quantile_over_time(",
	} {
		if strings.HasPrefix(logql, prefix) {
			return true
		}
	}
	return false
}

// addStatsByStreamClause groups a bare metric query by the series identity
// Loki gives it: the stream, its level and the detected_level Loki derives for
// every entry, and every label a `| regexp` or `| pattern` stage extracted
// (captureLabels), which Loki counts as part of the series.
func addStatsByStreamClause(logsqlQuery string, captureLabels []string, sets []translate.CaptureSet) string {
	idx := strings.Index(logsqlQuery, "| stats ")
	if idx < 0 {
		return logsqlQuery
	}
	statsStart := idx + len("| stats ")
	group := "_stream, level"
	for _, label := range captureLabels {
		group += ", " + quoteLogsQLIdent(label)
	}
	// A capture a regexp or pattern stage sets: its marker joins the grouping (translate.LabelsWithCaptureMarkers,
	// from the query's typed capture sets).
	for _, marker := range translate.LabelsWithCaptureMarkers(sets, captureLabels)[len(captureLabels):] {
		group += ", " + quoteLogsQLIdent(marker)
	}
	grouped := logsqlQuery[:statsStart] + "by (" + group + ") " + logsqlQuery[statsStart:]
	if strings.Contains(withoutDerivedLevelChain(logsqlQuery), "| unpack_json") {
		// The evaluators that answer a bare | json metric read its labels from
		// the rows.
		return grouped
	}
	return translator.ApplyStreamIdentityDetectedLevel(grouped, nil)
}

func (p *Proxy) handleInstantMetricPostAggregation(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, postAgg instantMetricPostAgg) {
	relabel, r, ok := p.rankingRelabel(w, r, "query", start, false, originalQuery)
	if !ok {
		return
	}
	p.answerInstantMetricPostAggregation(w, r, start, originalQuery, postAgg, relabel)
}

// rankingRoot reports a topk or bottomk that is the top layer of the query over a grouped vector aggregation
// (rankedVectorOperand): it keeps k series (per group) of an operand whose series the proxy's vector-aggregation
// routes would otherwise count against max_query_series, where Loki counts the series of the ranked answer (registry
// limits/series-limit-error). The operand is read under the raw-row budget (withReducedOperandBudget) and the
// tenant's limit is applied to the ranked answer (capWithoutFold). A sort keeps every series, a ranking under other
// layers is theirs to fold (withFoldedSeries), and a ranking over any other operand (a range aggregation, a log
// query) keeps the route that serves it natively, with its limit.
func rankingRoot(postAgg instantMetricPostAgg, parsedInner logqlpkg.Expr) bool {
	return postAgg.outer == nil && (postAgg.name == "topk" || postAgg.name == "bottomk") && rankedVectorOperand(parsedInner)
}

// rankedVectorOperand reports an operand of a root ranking that is a grouped vector aggregation (sum by (id) (...)),
// the same under label_replace, or a binary expression with such an aggregation on a side (sum by (id) (...) > 0),
// whose operands the binary routes evaluate under the same budget.
func rankedVectorOperand(e logqlpkg.Expr) bool {
	switch x := e.(type) {
	case *logqlpkg.VectorAggregation:
		return x.Grouping != nil
	case *logqlpkg.BinOpExpr:
		return rankedVectorOperand(x.Left) || rankedVectorOperand(x.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return x.Func == "label_replace" && x.Inner != nil && rankedVectorOperand(x.Inner)
	}
	return false
}

// rankingRelabel reads the label_replace calls around a ranking of query (rankingUnderLabelReplace) for the
// post-aggregation handlers, with the request the ranking under them is evaluated with. A regexp that does not compile
// is Loki's 400, answered before any VictoriaLogs request (recorded as endpoint's request unless silent), and ok is
// false. An instant ranking is evaluated as the query it is under the calls (the routes below read the request's
// query); a range ranking hands its operand to the routes itself.
func (p *Proxy) rankingRelabel(w http.ResponseWriter, r *http.Request, endpoint string, start time.Time, silent bool, query string) (labelTransforms, *http.Request, bool) {
	specs, relabelled := rankingUnderLabelReplace(query)
	if !relabelled {
		return labelTransforms{}, r, true
	}
	relabel, regexErr := newLabelTransforms(specs)
	if regexErr != nil {
		status := p.fail(w, r, regexErr)
		if !silent {
			p.recordRangeRequest(r.Context(), endpoint, unwrapRecordedStatus(r.Context(), status), time.Since(start))
		}
		return labelTransforms{}, r, false
	}
	if endpoint == "query" {
		r = cloneMetricQueryRequest(r, stripLabelTransforms(query))
	}
	return relabel, r, true
}

// answerInstantMetricPostAggregation is handleInstantMetricPostAggregation with the label_replace calls around the
// ranking read (rankingRelabel), applied to the answer last.
func (p *Proxy) answerInstantMetricPostAggregation(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, postAgg instantMetricPostAgg, relabel labelTransforms) {
	// The capture sets of the query's regexp and pattern stages, for the stats readers (captureSetsFrom).
	r = r.WithContext(withCaptureSets(r.Context(), metricCaptureSets(originalQuery)))
	// Parse the inner LogQL expression to drive routing via typed AST.
	parsedInner, _ := parseLogQLExpr(r.Context(), postAgg.inner)

	translatedInner, err := p.translateRankedOperand(r.Context(), originalQuery, postAgg, parsedInner)
	if err != nil {
		status := p.fail(w, r, queryRefusal(err))
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	translatedInner, markerOp, withoutLabels, labelReplaced := splitPostProcessing(translatedInner)
	var replaces []physical.LabelReplace
	if labelReplaced {
		replaces = planLabelReplaces(postAgg.inner)
	}
	withoutOp, foldWithout := withoutFoldOp(markerOp, originalQuery)
	transforms, regexErr := newLabelTransforms(replaces)
	if regexErr != nil {
		status := p.fail(w, r, regexErr)
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	translatedInner = preserveMetricStreamIdentity(postAgg.inner, translatedInner, withoutLabels)
	innerStats, innerIsStats := translator.DecodeStats(translatedInner)

	r = p.withRequestScope(r)
	if holdsBinaryOperand(parsedInner) {
		// The operands of a binary expression fold and are limited on their own.
		withoutLabels = nil
	}
	foldWithout = foldWithout && len(withoutLabels) > 0
	if foldWithout {
		r = p.withWithoutFold(r)
	}
	seriesLimit := p.resolvedMaxStatsQuerySeries(r.Context())
	r = p.markReducedOperand(r, postAgg, parsedInner)
	if postAgg.outer != nil {
		// The stats handlers read the query from the request: hand them the
		// operand of the ranking layer, which is ranked below once its
		// without() labels are merged, and leave the series limit to the
		// answer of the whole query.
		r = withFoldedSeries(r)
		_ = r.ParseForm()
		r.Form.Set("query", postAgg.inner)
	}

	bw := &bufferedResponseWriter{header: make(http.Header)}
	sc := &statusCapture{ResponseWriter: bw, code: 200}

	var dispatched bool
	if binOp, ok := parsedInner.(*logqlpkg.BinOpExpr); ok {
		leftLogsql, leftErr := p.translateQueryWithContext(r.Context(), binOp.Left.String())
		rightLogsql, rightErr := p.translateQueryWithContext(r.Context(), binOp.Right.String())
		if leftErr != nil {
			status := p.fail(w, r, queryRefusal(leftErr))
			p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
			return
		}
		if rightErr != nil {
			status := p.fail(w, r, queryRefusal(rightErr))
			p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
			return
		}
		left, leftErr := binaryOperand(leftLogsql)
		right, rightErr := binaryOperand(rightLogsql)
		if err := errors.Join(leftErr, rightErr); err != nil {
			status := p.fail(w, r, proxyFailure(err))
			p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
			return
		}
		p.proxyBinaryMetricQueryVM(sc, r, binOp.Op, left, right, binOpExprToVMInfo(binOp))
		dispatched = true
	} else {
		// A binary operation under aggregations or a label_replace: the operand is a query of its own.
		dispatched = p.serveWrappedBinaryOperand(sc, r, parsedInner, "vector")
	}
	if dispatched {
		// The operands apply their own label_replace calls.
		transforms = labelTransforms{}
	}

	if bin, isBin := binaryOfStats(innerStats, innerIsStats); !dispatched && isBin {
		// The operand is a stats query and a number (stdvar_over_time, the
		// deviation squared), answered as the instant route answers it.
		if scalarStats, ok := scalarStatsBinaryOf(bin); ok {
			p.proxyScalarStatsBinary(sc, cloneMetricQueryRequest(r, postAgg.inner), scalarStats, "vector")
		} else {
			p.writeErr(sc, r.Context(), notServed("binary-marker", nil))
		}
		dispatched = true
	}

	if !dispatched {
		if innerIsStats {
			statsR := r
			if foldWithout || postAgg.name == "stddev" || postAgg.name == "stdvar" {
				// The ranking wraps the folded series: the stats query must not apply
				// it to the per-stream rows, which hold a different set than the fold.
				// A wrapped stddev/stdvar also needs the operand as the request's
				// query so instant stats compatibility reads its original window.
				statsR = cloneMetricQueryRequest(r, postAgg.inner)
			}
			p.proxyStatsQuery(sc, statsR, innerStats)
		} else {
			status := p.fail(w, r, notServed("instant-aggregation-target", nil))
			p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
			return
		}
	}

	if len(withoutLabels) > 0 {
		bw.body = applyWithoutChain(bw.body, withoutLabels, originalQuery, withoutOp)
	}
	if sc.code < http.StatusBadRequest {
		bw.body = transforms.apply(bw.body)
	}

	if sc.code >= http.StatusBadRequest {
		copyHeaders(w.Header(), bw.Header())
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(sc.code)
		_, _ = w.Write(bw.body)
		elapsed := time.Since(start)
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), sc.code), elapsed)
		p.queryTracker.Record("query", originalQuery, elapsed, true)
		return
	}

	result, capErr := p.capReducedAnswer(r.Context(), applyInstantVectorPostAggregation(bw.body, postAgg), foldWithout, postAgg, parsedInner)
	if capErr != nil {
		p.writeErr(w, r.Context(), capErr)
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), http.StatusBadRequest), time.Since(start))
		return
	}
	result, ok := p.capFoldedGroups(w, r, result, postAgg, seriesLimit)
	if !ok {
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), http.StatusBadRequest), time.Since(start))
		return
	}
	result, ok = p.applyOuterPostAggregation(w, r, "query", start, result, postAgg.outer, false)
	if !ok {
		return
	}
	result = relabelEvaluated(result, relabel, true, postAgg)
	copyHeaders(w.Header(), bw.Header())
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	_, _ = w.Write(result)
	elapsed := time.Since(start)
	p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), http.StatusOK), elapsed)
	p.queryTracker.Record("query", originalQuery, elapsed, false)
}

// handleRangeMetricPostAggregation handles topk/bottomk/sort at /query_range by
// fetching the full matrix from VL and ranking at each evaluation timestamp.
func (p *Proxy) handleRangeMetricPostAggregation(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, postAgg instantMetricPostAgg) {
	r = r.WithContext(withCaptureSets(r.Context(), metricCaptureSets(originalQuery)))
	// A range the settled steps cache evaluates is recorded with its request.
	relabel, r, ok := p.rankingRelabel(w, r, "query_range", start, queryStepsSilent(r.Context()), originalQuery)
	if !ok {
		return
	}
	p.answerRangeMetricPostAggregation(w, r, start, originalQuery, postAgg, relabel)
}

// answerRangeMetricPostAggregation is handleRangeMetricPostAggregation with the label_replace calls around the
// ranking read (rankingRelabel), applied to the answer last.
func (p *Proxy) answerRangeMetricPostAggregation(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, postAgg instantMetricPostAgg, relabel labelTransforms) {
	silent := queryStepsSilent(r.Context())
	parsedInner, _ := parseLogQLExpr(r.Context(), postAgg.inner)
	translatedInner, err := p.translateRankedOperand(r.Context(), originalQuery, postAgg, parsedInner)
	if err != nil {
		status := p.fail(w, r, queryRefusal(err))
		if code := unwrapRecordedStatus(r.Context(), status); !silent {
			p.recordRangeRequest(r.Context(), "query_range", code, time.Since(start))
		}
		return
	}
	translatedInner, markerOp, withoutLabels, labelReplaced := splitPostProcessing(translatedInner)
	var replaces []physical.LabelReplace
	if labelReplaced {
		replaces = planLabelReplaces(postAgg.inner)
	}
	withoutOp, foldWithout := withoutFoldOp(markerOp, originalQuery)
	transforms, regexErr := newLabelTransforms(replaces)
	if regexErr != nil {
		status := p.fail(w, r, regexErr)
		p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	translatedInner = preserveMetricStreamIdentity(postAgg.inner, translatedInner, withoutLabels)
	innerStats, innerIsStats := translator.DecodeStats(translatedInner)

	r = p.withRequestScope(r)
	binaryOperand := holdsBinaryOperand(parsedInner)
	if binaryOperand {
		// The operands of a binary expression fold on their own.
		withoutLabels = nil
	}
	foldWithout = foldWithout && len(withoutLabels) > 0
	if foldWithout {
		r = p.withWithoutFold(r)
	}
	seriesLimit := p.resolvedMaxStatsQuerySeries(r.Context())
	r = p.markReducedOperand(r, postAgg, parsedInner)
	r, builtDeviation := withDeviationBuilderFold(r, postAgg, parsedInner, withoutLabels, binaryOperand, replaces)

	// proxyStatsQueryRange reads r.FormValue("query") as originalLogql for the stats
	// compat layer. If the outer sort/topk wrapper is still in r.Form, parseOriginalRangeMetricSpec
	// extracts "sort" as the function name and normalizeManualMetricFunction returns "",
	// causing handleStatsCompatRange to fall through to the direct path with an empty result.
	// Clone the request and replace "query" with the unwrapped inner expression so the
	// stats compat layer can correctly identify the inner metric function.
	innerR := r.Clone(r.Context())
	if postAgg.outer != nil {
		innerR = withFoldedSeries(innerR)
	}
	_ = innerR.ParseForm()
	innerR.Form.Set("query", postAgg.inner)

	bw := &bufferedResponseWriter{header: make(http.Header)}
	sc := &statusCapture{ResponseWriter: bw, code: 200}
	// Ranking needs the complete trailing window at each evaluation point.
	// Native VL buckets are timestamped at their left edge; ranking those
	// directly can select the next window's winner and omit the first point.
	// The manual range adapter still uses VL pre-aggregation when available.
	if p.serveRangeBinaryOperand(sc, innerR, parsedInner) {
		// A binary operand (or one under aggregations or a label_replace) is
		// evaluated operand by operand: the translation of the whole operation
		// is the marker of its operands' queries, never a query VictoriaLogs
		// can read. The operands apply their own label_replace calls.
		transforms = labelTransforms{}
	} else if bin, isBin := binaryOfStats(innerStats, innerIsStats); isBin {
		// The operand is a stats query and a number (stdvar_over_time, the
		// deviation squared), answered as the range route answers it.
		if scalarStats, ok := scalarStatsBinaryOf(bin); ok {
			p.proxyScalarStatsBinary(sc, innerR, scalarStats, "matrix")
		} else {
			p.writeErr(sc, r.Context(), notServed("binary-marker", nil))
		}
	} else if !p.proxyRankedTopKRange(sc, innerR, innerStats, postAgg) {
		p.proxyStatsQueryRange(sc, innerR, innerStats)
	}

	if len(withoutLabels) > 0 {
		bw.body = applyWithoutChain(bw.body, withoutLabels, originalQuery, withoutOp)
	}
	// Loki ranks the samples a label_replace leaves apart (two series that end
	// with one label set stay two samples) and files the survivors under one
	// series afterwards: without a grouping
	// topk and bottomk rank first, then the transform runs on what they kept.
	rankFirst := (postAgg.name == "topk" || postAgg.name == "bottomk") && postAgg.group == nil
	if sc.code < http.StatusBadRequest && !rankFirst {
		bw.body = transforms.apply(bw.body)
	}

	if sc.code >= http.StatusBadRequest {
		copyHeaders(w.Header(), bw.Header())
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(sc.code)
		_, _ = w.Write(bw.body)
		elapsed := time.Since(start)
		if code := unwrapRecordedStatus(r.Context(), sc.code); !silent {
			p.recordRangeRequest(r.Context(), "query_range", code, elapsed)
			p.queryTracker.Record("query_range", originalQuery, elapsed, true)
		}
		return
	}

	result, mixedSort := postAgg.rankUnfoldedOperand(bw.body, builtDeviation, parsedInner, binaryOperand, rankFirst, transforms)
	result, capErr := p.capReducedAnswer(r.Context(), result, foldWithout, postAgg, parsedInner)
	if capErr != nil {
		p.writeErr(w, r.Context(), capErr)
		if code := unwrapRecordedStatus(r.Context(), http.StatusBadRequest); !silent {
			p.recordRangeRequest(r.Context(), "query_range", code, time.Since(start))
		}
		return
	}
	result, ok := p.capFoldedGroups(w, r, result, postAgg, seriesLimit)
	if !ok {
		if code := unwrapRecordedStatus(r.Context(), http.StatusBadRequest); !silent {
			p.recordRangeRequest(r.Context(), "query_range", code, time.Since(start))
		}
		return
	}
	result, ok = p.applyOuterPostAggregation(w, r, "query_range", start, result, postAgg.outer, true)
	if !ok {
		return
	}
	result = relabelEvaluated(result, relabel, false, postAgg)
	// The calls above can rewrite labels: Loki orders a sorted mixed operand by the final label sets.
	if mixedSort {
		result = sortSeriesByLabels(result, false)
	}
	copyHeaders(w.Header(), bw.Header())
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	_, _ = w.Write(result)
	elapsed := time.Since(start)
	if code := unwrapRecordedStatus(r.Context(), http.StatusOK); !silent {
		p.recordRangeRequest(r.Context(), "query_range", code, elapsed)
		p.queryTracker.Record("query_range", originalQuery, elapsed, false)
	}
}

// rankUnfoldedOperand is rankRangeOperand, unless the bucket matrix builder folded the operand already
// (withDeviationBuilderFold): its answer is the stddev's or stdvar's.
func (postAgg instantMetricPostAgg) rankUnfoldedOperand(body []byte, built *matrixFold, parsedInner logqlpkg.Expr, binaryOperand, rankFirst bool, transforms labelTransforms) ([]byte, bool) {
	if built != nil && built.folded {
		return body, false
	}
	return postAgg.rankRangeOperand(body, parsedInner, binaryOperand, rankFirst, transforms)
}

// rankRangeOperand applies the per-step aggregation and deferred label transforms.
// It reports whether the final matrix needs label-set ordering after the outer folds.
func (postAgg instantMetricPostAgg) rankRangeOperand(body []byte, parsedInner logqlpkg.Expr, binaryOperand, rankFirst bool, transforms labelTransforms) ([]byte, bool) {
	// For a sorted mixed operand, Loki orders a range by its final label sets.
	// Its instant value ordering does not rank or remove matrix series.
	mixedSort := binaryOperand && (postAgg.name == "sort" || postAgg.name == "sort_desc") && containsMixedParserMetric(parsedInner)
	result := body
	switch {
	case mixedSort:
	case postAgg.name == "sort" || postAgg.name == "sort_desc":
		// sort and sort_desc rank the elements of a step's vector, so they never reorder a range answer's series.
		result = keepMatrixSeriesOrder(result)
	default:
		result = applyMatrixPostAggregation(result, postAgg)
	}
	if rankFirst {
		result = transforms.apply(result)
	}
	return result, mixedSort
}

func (p *Proxy) proxyRankedTopKRange(sc *statusCapture, innerR *http.Request, stats physical.VLStats, postAgg instantMetricPostAgg) bool {
	if postAgg.name != "topk" && postAgg.name != "bottomk" {
		return false
	}
	spec, ok := statsSpecOf(stats)
	orig, hasOrig := parseOriginalRangeMetricSpec(postAgg.inner)
	if !ok || !hasOrig || orig.Window <= 0 {
		return false
	}
	if combinesStreamSeries(postAgg.inner, spec.GroupBy) {
		// The stats route answers the combining level in one stats_query_range read. It reads the full
		// detected_level chain without the presence probe (pruneLevelChain): the probe only narrows the chain to the
		// fields and keys the window holds, and a narrowed read whose witness flags a row reads the full chain again,
		// so the full chain is the answer the narrowed read gives. Skipping it keeps this route at one VictoriaLogs
		// read, as the ranked rows read was.
		full := innerR.WithContext(context.WithValue(innerR.Context(), levelFullChainKey{}, true))
		p.proxyStatsQueryRange(sc, full, stats)
		return true
	}
	fn := normalizeManualMetricFunction(spec, orig)
	switch fn {
	case "rate", "bytes_rate", "count_over_time", "bytes_over_time":
		spec.OrigGroupBy = parseOriginalByLabels(postAgg.inner)
		// Rank every series per step from VictoriaLogs window stats
		// instead of truncating to the busiest series first.
		rankedR := innerR.WithContext(withRangeTopK(innerR.Context(), postAgg.k, postAgg.name == "topk", postAgg.group))
		return p.proxyManualRangeMetricRange(sc, rankedR, spec, orig, fn)
	}
	return false
}

// combinesStreamSeries reports a ranked operand that is a max whose stats count each stream first (groupBy holds
// _stream): it combines the streams' series in a stats pipe of its own, which the window stats of the ranked route do
// not read. The stats route answers the operand with that level, and the ranking runs on its series.
func combinesStreamSeries(operand string, groupBy []string) bool {
	if !slices.Contains(groupBy, "_stream") {
		return false
	}
	expr, ok := sharedLogQLExpr(strings.TrimSpace(operand))
	if !ok {
		return false
	}
	agg, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || agg.Grouping != nil && agg.Grouping.Without {
		return false
	}
	// A max picks one stream's series per group. A sum adds the streams' series up: the ranked route reads an
	// ungrouped one as the sum of every stream (isSumAllLogRange), and one by labels groups its stats by them. The
	// other operations are left to the route as they were, with no recorded row to hold a change.
	return agg.Op == logqlpkg.VectorMax
}

// applyMatrixPostAggregation applies topk/bottomk/sort/stddev/stdvar to a matrix result.
func applyMatrixPostAggregation(body []byte, postAgg instantMetricPostAgg) []byte {
	if postAgg.name == "stddev" || postAgg.name == "stdvar" {
		return applyMatrixStddevAgg(body, postAgg.name, postAgg.grouping)
	}
	return applyMatrixSortTopkAgg(body, postAgg)
}

// applyOuterPostAggregation applies the aggregations written around the
// ranking layer to its answer, layer by layer from the innermost, and limits
// the series of the final answer: Loki counts max_query_series on the result of
// the whole query (registry limits/series-limit-error), not on the vector a
// layer below hands up. It writes the error and reports false when the limit
// is exceeded.
func (p *Proxy) applyOuterPostAggregation(w http.ResponseWriter, r *http.Request, endpoint string, start time.Time, body []byte, outer *instantMetricPostAgg, matrix bool) ([]byte, bool) {
	if outer == nil {
		return body, true
	}
	for layer := outer; layer != nil; layer = layer.outer {
		switch {
		case layer.name == "sum" || layer.name == "avg" || layer.name == "min" || layer.name == "max" || layer.name == "count":
			body = applyWithoutGrouping(body, foldExcludeLabels(body, layer.group), layer.name, layer.group != nil && layer.group.Without)
		case matrix:
			body = applyMatrixSortTopkAgg(body, *layer)
		default:
			body = applyInstantSortTopkAgg(body, *layer)
		}
	}
	// The request was marked for the layer below (withFoldedSeries): this is the answer of the whole query.
	ctx := finalSeriesLimitContext(r.Context())
	capped, err := capSeriesToLimit(ctx, body, p.resolvedMaxStatsQuerySeries(ctx))
	if err != nil {
		p.writeErr(w, r.Context(), err)
		p.recordRangeRequest(r.Context(), endpoint, unwrapRecordedStatus(r.Context(), http.StatusBadRequest), time.Since(start))
		return nil, false
	}
	return capped, true
}

// relabelEvaluated applies the label_replace calls around an evaluated ranking (rankingUnderLabelReplace) to its
// answer. A range answer's series are ordered by label set (sortSeriesByLabels), as the label_replace route orders
// them after its calls; an instant answer keeps the ranking's order when a ranking is the top layer (Loki writes the
// samples as the ranking answers them) and is ordered by label set under an aggregation. An answer without calls is
// returned as it is.
//
// Series the calls give one label set are one series of a range answer, which holds each of their samples: at a step
// where several were ranked, Loki writes them in the order its ranking answers them, the highest first for topk and
// sort_desc, the lowest first for bottomk and sort (rankOrder), and so does the merged series here. An answer whose
// calls merged no series is not read again.
func relabelEvaluated(body []byte, relabel labelTransforms, instant bool, postAgg instantMetricPostAgg) []byte {
	if len(relabel.replaces) == 0 {
		return body
	}
	descending, ranked := rankOrder(postAgg)
	series := bytes.Count(body, seriesLabelsKey)
	body = sortSeriesByLabels(relabel.apply(body), instant && ranked)
	if ranked && !instant && bytes.Count(body, seriesLabelsKey) < series {
		body = orderSamplesAtEachStep(body, descending)
	}
	return body
}

// seriesLabelsKey is the key of a series' labels in an answer: a quote in a label is escaped, so it is never this text.
var seriesLabelsKey = []byte(`"metric":`)

// rankOrder is the order of the samples of one step in the answer of the top layer of postAgg, when it is a ranking:
// descending for topk and sort_desc, ascending for bottomk and sort. ranked is false under another layer (an
// aggregation's groups come in no order of their own).
func rankOrder(postAgg instantMetricPostAgg) (descending, ranked bool) {
	top := &postAgg
	for top.outer != nil {
		top = top.outer
	}
	switch top.name {
	case "topk", "sort_desc":
		return true, true
	case "bottomk", "sort":
		return false, true
	}
	return false, false
}

// orderSamplesAtEachStep orders the samples a series of a matrix answer holds at one timestamp by value (topKCompare,
// NaN last), keeping the order of the timestamps. A series with one sample per timestamp, and any other answer, is
// left as it is.
func orderSamplesAtEachStep(body []byte, descending bool) []byte {
	var top, data map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil || json.Unmarshal(top["data"], &data) != nil {
		return body
	}
	var resultType string
	var series []map[string]json.RawMessage
	if json.Unmarshal(data["resultType"], &resultType) != nil || resultType != "matrix" || json.Unmarshal(data["result"], &series) != nil {
		return body
	}
	changed := false
	for _, s := range series {
		var points [][2]any
		if json.Unmarshal(s["values"], &points) != nil {
			continue
		}
		dup := false
		for i := 1; i < len(points) && !dup; i++ {
			a, _ := sampleTimeSeconds(points[i-1][0])
			b, _ := sampleTimeSeconds(points[i][0])
			dup = a == b
		}
		if !dup {
			continue
		}
		value := func(p [2]any) float64 {
			text, _ := p[1].(string)
			v, err := strconv.ParseFloat(text, 64)
			if err != nil {
				return math.NaN()
			}
			return v
		}
		sort.SliceStable(points, func(i, j int) bool {
			ti, _ := sampleTimeSeconds(points[i][0])
			tj, _ := sampleTimeSeconds(points[j][0])
			if ti != tj {
				return ti < tj
			}
			return topKCompare(value(points[i]), value(points[j]), descending) < 0
		})
		s["values"], _ = json.Marshal(points)
		changed = true
	}
	if !changed {
		return body
	}
	data["result"], _ = json.Marshal(series)
	top["data"], _ = json.Marshal(data)
	out, err := json.Marshal(top)
	if err != nil {
		return body
	}
	return out
}

// foldExcludeLabels lists the labels applyWithoutGrouping drops to fold the
// series of body as the aggregation with grouping g does: all of them without
// a clause, the listed ones and __name__ for without(), and every label but
// the listed ones for by().
func foldExcludeLabels(body []byte, g *logqlpkg.Grouping) []string {
	switch {
	case g == nil || (!g.Without && len(g.Labels) == 0):
		return []string{withoutAllLabels}
	case g.Without:
		return append(append([]string{}, g.Labels...), "__name__")
	}
	keep := make(map[string]bool, len(g.Labels))
	for _, name := range g.Labels {
		keep[name] = true
	}
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	_ = json.Unmarshal(body, &resp)
	seen := map[string]bool{}
	var drop []string
	for _, series := range resp.Data.Result {
		for name := range series.Metric {
			if !keep[name] && !seen[name] {
				seen[name] = true
				drop = append(drop, name)
			}
		}
	}
	return drop
}

// stddevAccumulator folds the values of one group the way Loki does: seeded with the first
// value, then Welford's update; the population variance is m2/n, the standard
// deviation its square root, 0 for a group of one value.
type stddevAccumulator struct{ mean, m2, n float64 }

func (a *stddevAccumulator) add(v float64) {
	a.n++
	if a.n == 1 {
		a.mean = v
		return
	}
	delta := v - a.mean
	a.mean += delta / a.n
	a.m2 += delta * (v - a.mean)
}

func (a *stddevAccumulator) result(funcName string) float64 {
	if funcName == "stdvar" {
		return a.m2 / a.n
	}
	return math.Sqrt(a.m2 / a.n)
}

// stddevGroupLabels returns the labels of the group a series falls into: `by`
// keeps the listed labels the series has, `without` drops them, no grouping
// keeps none (__name__ is never kept).
func stddevGroupLabels(metric map[string]string, g *logqlpkg.Grouping) map[string]string {
	out := map[string]string{}
	if g == nil {
		return out
	}
	if !g.Without {
		for _, name := range g.Labels {
			if v, ok := metric[name]; ok && v != "" {
				out[name] = v
			}
		}
		return out
	}
	for name, v := range metric {
		if name != "__name__" && v != "" {
			out[name] = v
		}
	}
	for _, name := range g.Labels {
		delete(out, name)
	}
	return out
}

// stddevGroups holds the accumulators of the groups at each time, in the
// order of the groups' label sets.
type stddevGroups struct {
	grouping *logqlpkg.Grouping
	labels   map[string]map[string]string
	acc      map[string]map[float64]*stddevAccumulator
}

func newStddevGroups(g *logqlpkg.Grouping) *stddevGroups {
	return &stddevGroups{grouping: g, labels: map[string]map[string]string{}, acc: map[string]map[float64]*stddevAccumulator{}}
}

func (g *stddevGroups) add(metric map[string]string, ts, v float64) {
	group := g.group(metric)
	group[ts] = g.cell(group, ts, v)
}

// addSeries adds every point of one series to its group, in time order, as add does point by point: the group is
// found once (the bucket matrix builder's fold, matrix_fold_sink.go).
func (g *stddevGroups) addSeries(metric map[string]string, points []typedPoint) {
	if len(points) == 0 {
		return
	}
	group := g.group(metric)
	for _, point := range points {
		group[point.ts] = g.cell(group, point.ts, point.v)
	}
}

// group is the accumulators of the group metric falls into, created empty.
func (g *stddevGroups) group(metric map[string]string) map[float64]*stddevAccumulator {
	labels := stddevGroupLabels(metric, g.grouping)
	key := binaryLabelKey(labels)
	if g.acc[key] == nil {
		g.labels[key] = labels
		g.acc[key] = map[float64]*stddevAccumulator{}
	}
	return g.acc[key]
}

// cell adds v to the group's accumulator at ts.
func (g *stddevGroups) cell(group map[float64]*stddevAccumulator, ts, v float64) *stddevAccumulator {
	acc := group[ts]
	if acc == nil {
		acc = &stddevAccumulator{}
	}
	acc.add(v)
	return acc
}

type stddevSeries struct {
	labels map[string]string
	points [][]any // (time, value) in time order
}

// series returns the groups ordered by label set.
func (g *stddevGroups) series(funcName string) []stddevSeries {
	keys := make([]string, 0, len(g.acc))
	for key := range g.acc {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]stddevSeries, 0, len(keys))
	for _, key := range keys {
		times := make([]float64, 0, len(g.acc[key]))
		for ts := range g.acc[key] {
			times = append(times, ts)
		}
		sort.Float64s(times)
		points := make([][]any, 0, len(times))
		for _, ts := range times {
			points = append(points, []any{ts, strconv.FormatFloat(g.acc[key][ts].result(funcName), 'f', -1, 64)})
		}
		out = append(out, stddevSeries{g.labels[key], points})
	}
	return out
}

// applyMatrixStddevAgg computes population stddev/stdvar across the series of
// each group at each timestamp, one series per group (Loki answers a group only
// at the steps where one of its series has a point). An answer with no
// resultType holds no rows and is an empty matrix.
func applyMatrixStddevAgg(body []byte, funcName string, grouping *logqlpkg.Grouping) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" || (resp.Data.ResultType != "matrix" && resp.Data.ResultType != "") {
		return body
	}
	groups := newStddevGroups(grouping)
	for _, s := range resp.Data.Result {
		for _, v := range s.Values {
			if len(v) < 2 {
				continue
			}
			ts, errT := parseFloat(v[0])
			val, errV := parseFloat(v[1])
			if errT == nil && errV == nil {
				groups.add(s.Metric, ts, val)
			}
		}
	}
	out, err := groups.encode(funcName)
	if err != nil {
		return body
	}
	return out
}

// encode is the matrix answer of the groups: one series per group, in the order of their label sets.
func (g *stddevGroups) encode(funcName string) ([]byte, error) {
	result := make([]map[string]any, 0)
	for _, s := range g.series(funcName) {
		result = append(result, map[string]any{"metric": s.labels, "values": s.points})
	}
	return json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}})
}

// applyMatrixSortTopkAgg applies topk/bottomk/sort to a matrix (query_range) result.
// topk/bottomk use per-step selection; sort orders series by their last value.
func applyMatrixSortTopkAgg(body []byte, postAgg instantMetricPostAgg) []byte {
	if postAgg.name == "topk" || postAgg.name == "bottomk" {
		return applyTopKToMatrix(body, postAgg.k, postAgg.name == "topk", postAgg.group)
	}
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]interface{} `json:"metric"`
				Values [][]interface{}        `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" || resp.Data.ResultType != "matrix" {
		return body
	}

	// Rank by last value of each series
	type ranked struct {
		idx  int
		last float64
	}
	ranks := make([]ranked, len(resp.Data.Result))
	for i, s := range resp.Data.Result {
		ranks[i].idx = i
		if len(s.Values) > 0 {
			last := s.Values[len(s.Values)-1]
			if len(last) >= 2 {
				if v, err := parseFloat(last[1]); err == nil {
					ranks[i].last = v
				}
			}
		}
	}

	sort.SliceStable(ranks, func(i, j int) bool {
		li, lj := ranks[i].last, ranks[j].last
		switch postAgg.name {
		case "sort", "bottomk": // ascending
			if li == lj {
				return ranks[i].idx < ranks[j].idx
			}
			return li < lj
		default: // topk, sort_desc — descending
			if li == lj {
				return ranks[i].idx < ranks[j].idx
			}
			return li > lj
		}
	})

	// sort/sort_desc return all series reordered.
	resultCount := len(ranks)

	// Pre-allocate with safe maximum size to avoid CodeQL taint analysis issues
	// with user-provided allocation sizes. Use a fixed-size allocation and populate
	// only the needed elements.
	const preallocSize = 10000
	selected := make([]struct {
		Metric map[string]interface{} `json:"metric"`
		Values [][]interface{}        `json:"values"`
	}, preallocSize)

	if resultCount > len(selected) {
		resultCount = len(selected)
	}
	for i := 0; i < resultCount; i++ {
		selected[i] = resp.Data.Result[ranks[i].idx]
	}
	resp.Data.Result = selected[:resultCount]

	out, err := json.Marshal(resp)
	if err != nil {
		return body
	}
	return out
}

// keepMatrixSeriesOrder writes a matrix answer's series in the order they come, each with its labels in key order, as
// the answer of every other range query is written. The samples are passed on as they are written.
func keepMatrixSeriesOrder(body []byte) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]interface{} `json:"metric"`
				Values json.RawMessage        `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" || resp.Data.ResultType != "matrix" {
		return body
	}
	out, err := json.Marshal(resp)
	if err != nil {
		return body
	}
	return out
}

func parseFloat(v interface{}) (float64, error) {
	switch t := v.(type) {
	case float64:
		return t, nil
	case string:
		return strconv.ParseFloat(t, 64)
	default:
		return 0, fmt.Errorf("not a number")
	}
}

func applyInstantVectorPostAggregation(body []byte, postAgg instantMetricPostAgg) []byte {
	if postAgg.name == "stddev" || postAgg.name == "stdvar" {
		return applyInstantStddevAgg(body, postAgg.name, postAgg.grouping)
	}
	return applyInstantSortTopkAgg(body, postAgg)
}

// applyInstantStddevAgg computes population stddev/stdvar across the series of
// each group in an instant vector, one sample per group. An answer with no
// resultType holds no rows and is an empty vector.
func applyInstantStddevAgg(body []byte, funcName string, grouping *logqlpkg.Grouping) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" || (resp.Data.ResultType != "vector" && resp.Data.ResultType != "") {
		return body
	}
	groups := newStddevGroups(grouping)
	for _, s := range resp.Data.Result {
		if len(s.Value) < 2 {
			continue
		}
		ts, errT := parseFloat(s.Value[0])
		val, errV := parseFloat(s.Value[1])
		if errT == nil && errV == nil {
			groups.add(s.Metric, ts, val)
		}
	}
	// Loki aggregates an empty input vector into an empty vector.
	result := make([]map[string]any, 0)
	for _, g := range groups.series(funcName) {
		result = append(result, map[string]any{"metric": g.labels, "value": g.points[0]})
	}
	out, err := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
	if err != nil {
		return body
	}
	return out
}

func applyInstantSortTopkAgg(body []byte, postAgg instantMetricPostAgg) []byte {
	var resp struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]interface{} `json:"metric"`
				Value  []interface{}          `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Status != "success" || resp.Data.ResultType != "vector" {
		return body
	}

	descending := postAgg.name != "sort" && postAgg.name != "bottomk"
	sort.SliceStable(resp.Data.Result, func(i, j int) bool {
		if c := topKCompare(vectorPointValue(resp.Data.Result[i].Value), vectorPointValue(resp.Data.Result[j].Value), descending); c != 0 {
			return c < 0
		}
		return metricKey(resp.Data.Result[i].Metric) < metricKey(resp.Data.Result[j].Metric)
	})

	if postAgg.name == "topk" || postAgg.name == "bottomk" {
		// The sort above ranks the whole vector; keep k of every group.
		kept, seen := resp.Data.Result[:0], map[string]int{}
		for _, sample := range resp.Data.Result {
			metric := make(map[string]string, len(sample.Metric))
			for name, value := range sample.Metric {
				metric[name] = fmt.Sprint(value)
			}
			group := topKGroupKey(postAgg.group, metric)
			if seen[group]++; seen[group] <= postAgg.k {
				kept = append(kept, sample)
			}
		}
		resp.Data.Result = kept
	}

	out, err := json.Marshal(resp)
	if err != nil {
		return body
	}
	return out
}

func vectorPointValue(value []interface{}) float64 {
	if len(value) < 2 {
		return 0
	}
	switch raw := value[1].(type) {
	case string:
		parsed, _ := strconv.ParseFloat(raw, 64)
		return parsed
	case float64:
		return raw
	default:
		return 0
	}
}

func applyConstantBinaryOp(left, right float64, op string) (float64, bool) {
	switch op {
	case "+":
		return left + right, true
	case "-":
		return left - right, true
	case "*":
		return left * right, true
	case "/":
		if right == 0 {
			return 0, false
		}
		return left / right, true
	default:
		return 0, false
	}
}

// isStatsQuery reports whether a translated query is a stats query (translator.DecodeStats), for the paths that
// still rewrite the query as text before reading it.
func isStatsQuery(logsqlQuery string) bool {
	_, ok := translator.DecodeStats(logsqlQuery)
	return ok
}
