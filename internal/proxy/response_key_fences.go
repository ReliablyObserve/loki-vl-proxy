package proxy

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// responseKeySite names the response key a fence chain is appended to. The
// sites share the fences but not their order or their set, and the order is
// part of every cached key.
type responseKeySite uint8

const (
	// responseKeyCompatQuery is the compat edge key of an instant query.
	responseKeyCompatQuery responseKeySite = iota
	// responseKeyCompatQueryRange is the compat edge key of query_range, the
	// one compat key that carries the logfmt presence fence (last).
	responseKeyCompatQueryRange
	// responseKeyInnerQueryRange is queryRangeCacheKey, whose chain always
	// carries the logfmt presence fence, right after the JSON ones.
	responseKeyInnerQueryRange
	// responseKeyLogWindowShape feeds the log window fragment fingerprint,
	// which only the keep projection, keyword label, reserved field case, reserved
	// field label, marker byte and numeric equality fences reach. It reads no request.
	responseKeyLogWindowShape
)

// responseKeyFences returns the version fences appended to the response cache
// key of query at site: one constant per predicate that fires on the query,
// concatenated in the order the site has always used, so an answer cached
// before a semantics fix is never served. r supplies the start, end and step
// that resolve Grafana range tokens; it may be nil at responseKeyLogWindowShape.
// The line version and the endpoint forms stay with the key builders.
func responseKeyFences(r *http.Request, query string, site responseKeySite) string {
	return responseKeyFencesForMode(r, query, site, true)
}

func responseKeyFencesForMode(r *http.Request, query string, site responseKeySite, lowering bool) string {
	// The screens share three reads of the query: whether any word can be spelled other than in lower case ASCII,
	// whether it holds a keep stage, and its words.
	words := scanFenceWords(query)
	keep := keepStageIn(query)
	if site == responseKeyLogWindowShape {
		var b fenceChain
		if keep {
			b.add(keepMetadataProjectionResponseVersion)
		}
		b.add(dropReadResponseKeyVersion(query, spelledOtherwise(query)))
		b.add(keywordLabelFromScan(query, words))
		if words.reservedCase {
			b.add(reservedFieldCaseResponseVersion)
		}
		if words.reservedLabel {
			b.add(reservedFieldLabelResponseVersion)
		}
		b.add(markerBytesFence(query, words.markerQuoted))
		b.add(numericEqualityResponseKeyVersion(query))
		b.add(levelAfterStageResponseKeyVersion(query))
		jsonWord := containsWord(query, "json", spelledOtherwise(query))
		b.add(jsonLineErrorLabelsResponseKeyVersion(query, jsonWord))
		b.add(otelLabelAfterParserResponseKeyVersion(query, jsonWord, containsWord(query, "logfmt", spelledOtherwise(query))))
		b.add(storedSpellingResponseKeyVersion(query))
		b.add(regexpExactResponseKeyVersion(query))
		return b.String()
	}
	other := spelledOtherwise(query)
	// The json and logfmt words are read once for the fences that read them.
	jsonWord, logfmtWord := containsWord(query, "json", other), containsWord(query, "logfmt", other)
	var b fenceChain
	b.add(orderedJSONVectorFence(r, query, other, jsonWord))
	b.add(bareJSONMetricFence(r, query, jsonWord))
	b.add(sentParserFlagsFence(r, logfmtWord))
	b.add(logfmtFirstWinsFence(r, logfmtWord))
	if site == responseKeyInnerQueryRange {
		b.add(logfmtPresenceFence(r, query, logfmtWord))
	}
	b.add(detectedLevelMutationResponseKeyVersion(query))
	b.add(levelAfterStageResponseKeyVersion(query))
	if keep {
		b.add(keepMetadataProjectionResponseVersion)
	}
	b.add(dropReadResponseKeyVersion(query, other))
	if ipFilterIn(query, other) {
		b.add(ipLabelFilterResponseVersion)
	}
	if repeatedLabelFilterStages(query) {
		b.add(repeatedLabelFilterResponseVersion)
	}
	b.add(keywordLabelFromScan(query, words))
	if words.reservedCase {
		b.add(reservedFieldCaseResponseVersion)
	}
	if words.reservedLabel {
		b.add(reservedFieldLabelResponseVersion)
	}
	b.add(markerBytesFence(query, words.markerQuoted))
	if jsonWord || logfmtWord {
		b.add(numericEqualityAfterParser(query))
	}
	if keep && containsWord(query, "unwrap", other) {
		b.add(keepUnwrapIdentityResponseVersion)
		if containsWord(query, "label_replace", other) {
			b.add(keepUnwrapIdentityLabelReplaceResponseVersion)
		}
	}
	b.add(dynamicIdentityModeFence(query, lowering))
	b.add(unwrapListConversionResponseKeyVersion(query, other))
	streamLevel, ranked := streamLevelSeriesScan(query)
	if streamLevel || levelChainReadIn(query) {
		b.add(streamLevelSeriesResponseVersion)
	}
	b.add(unwrapBlankSpellingResponseKeyVersion(query))
	b.add(unwrapConversionBlankResponseKeyVersion(query))
	b.add(emptyWithoutOperandResponseKeyVersion(query))
	if site != responseKeyCompatQuery {
		b.add(listedWindowsResponseKeyVersion(r, query))
	}
	b.add(countVarianceResponseKeyVersion(query))
	if site == responseKeyCompatQueryRange {
		b.add(logfmtPresenceFence(r, query, logfmtWord))
	}
	if site == responseKeyCompatQueryRange || site == responseKeyInnerQueryRange {
		// Only the range handler's answers of a ranking over a binary operation changed.
		b.add(rankOverBinaryResponseKeyVersion(query, ranked || words.stddev))
	}
	if site == responseKeyCompatQuery {
		// An instant ranking over a binary operand that holds a label_replace applies it once now.
		b.add(rankOverBinaryLabelReplaceResponseKeyVersion(query, ranked || words.stddev))
	}
	b.add(unpackMetricResponseKeyVersion(query, other))
	b.add(twoParserMetricResponseKeyVersion(jsonWord, logfmtWord, query, other))
	if jsonWord || logfmtWord {
		b.add(skippedParsersResponseKeyVersion(query))
	}
	if site == responseKeyCompatQuery || site == responseKeyCompatQueryRange {
		// The compat edge looks its cache up before the handler validates the query.
		b.add(runeResponseKeyVersion(query))
	}
	if jsonWord {
		appendOrderedMetricFences(&b, query, logfmtWord)
	}
	b.add(jsonLineErrorLabelsResponseKeyVersion(query, jsonWord))
	b.add(otelLabelAfterParserResponseKeyVersion(query, jsonWord, logfmtWord))
	b.add(storedSpellingResponseKeyVersion(query))
	b.add(orderedLogfmtEvaluatorResponseKeyVersion(query, logfmtWord))
	b.add(rootSumIdentityAfterParserVersion(query, jsonWord, logfmtWord))
	b.add(bareLevelCountFence(query, logfmtWord))
	b.add(templateFunctionResponseKeyVersion(query))
	b.add(templateLineFiltersResponseKeyVersion(query))
	b.add(unwrapLabelFormatTemplateResponseKeyVersion(query))
	b.add(templateUnpackPrefixResponseKeyVersion(query))
	b.add(templateEmptyLabelsResponseKeyVersion(query))
	b.add(regexpExactResponseKeyVersion(query))
	// The listed logfmt row fence (semantics/unwrap-extraction-list-grouped-and-wide) ends the metric chains.
	b.add(listedLogfmtRowResponseKeyVersion(query, other, logfmtWord))
	// A log query's range answer read in windows (semantics/query-range-window-last-nanosecond): the range sites.
	b.add(windowBoundsSiteFence(r, query, site))
	return b.String()
}

// templateFunctionResponseVersion fences a query whose answer this change moves (registry
// semantics/line-format-template-functions, templateAnswerChanged): a template that calls default (any type now) or
// reads `._line` (a label now), and a template whose output VictoriaLogs would print as text where the answer reads it
// (Loki's 500 now). Answers cached before carry the earlier lines and labels; a template main could not render was
// answered 400 and never cached, and one main rendered the same way keeps its key.
const templateFunctionResponseVersion = "@template-functions-v1:"

// templateFunctionResponseKeyVersion reads the memoised parsed tree of a query with `_format` in any letter case (the
// keywords are read in any case and cannot be escaped, so no other spelling holds a template).
func templateFunctionResponseKeyVersion(query string) string {
	if !containsFormatKeyword(query) || !queryTemplateFacts(fenceVariablesResolved(query)).answerChanged {
		return ""
	}
	return templateFunctionResponseVersion
}

// templateLineFiltersResponseVersion fences a query whose template stages the proxy evaluates and that holds a line
// filter with `or` alternatives (registry semantics/template-metric-internal-error): the evaluator ran only the first
// alternative of such a filter after the split before the plan declared it, so an answer cached before counts other
// lines. A query with a pattern filter after the split was answered 500 before and never cached.
const templateLineFiltersResponseVersion = "@template-line-filters-v1:"

// templateLineFiltersResponseKeyVersion reads the memoised parsed tree, as templateFunctionResponseKeyVersion does.
func templateLineFiltersResponseKeyVersion(query string) string {
	if !containsFormatKeyword(query) {
		return ""
	}
	facts := queryTemplateFacts(fenceVariablesResolved(query))
	if !facts.orLineFilter || !facts.answerChanged {
		return ""
	}
	return templateLineFiltersResponseVersion
}

// templateUnpackPrefixResponseVersion fences a query whose unpack runs before a template that calls a function
// (registry semantics/template-prefix-unpack-error-labels): VictoriaLogs ran that unpack before the plan split at it,
// and the lines it failed on lacked Loki's error labels, so an answer cached before holds them in other streams.
const templateUnpackPrefixResponseVersion = "@template-unpack-prefix-v1:"

// templateUnpackPrefixResponseKeyVersion reads the memoised parsed tree, as templateFunctionResponseKeyVersion does.
func templateUnpackPrefixResponseKeyVersion(query string) string {
	if !containsFormatKeyword(query) {
		return ""
	}
	facts := queryTemplateFacts(fenceVariablesResolved(query))
	if !facts.unpackBeforeTemplate || !facts.answerChanged {
		return ""
	}
	return templateUnpackPrefixResponseVersion
}

// templateEmptyLabelsResponseVersion fences a metric query whose template stages the proxy evaluates and that groups
// the series by labels, relabels them or joins two vectors (a vector aggregation with by or without, label_replace, a
// binary operation; registry semantics/template-empty-label-grouping): the evaluator dropped a label a stage wrote
// empty before it grouped, where Loki's sum by writes it (`{m=""}`), its sum without keeps the group apart, and
// label_replace and a binary operation write the result without it, so an answer cached before groups those entries
// otherwise.
// A sum directly over sum_over_time or rate of an unwrapped label is fenced with or without a grouping: the evaluator
// added the sums of the inner series, where Loki adds the samples in the order of their time, so an answer cached
// before can hold other last digits (registry semantics/template-unwrap-sum-sample-order).
const templateEmptyLabelsResponseVersion = "@template-empty-labels-v1:"

// templateEmptyLabelsResponseKeyVersion reads the memoised parsed tree, as templateFunctionResponseKeyVersion does. A
// binary operation over a `logfmt --keep-empty` operand is fenced too: its operands hold the empty labels the stage
// wrote, which the result now drops as Loki's does.
func templateEmptyLabelsResponseKeyVersion(query string) string {
	if containsFormatKeyword(query) {
		if facts := queryTemplateFacts(fenceVariablesResolved(query)); facts.groupsLabels && facts.answerChanged {
			return templateEmptyLabelsResponseVersion
		}
	}
	if !strings.Contains(query, "keep-empty") {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && exprJoinsKeepEmptyLogfmt(expr) {
		return templateEmptyLabelsResponseVersion
	}
	return ""
}

// exprJoinsKeepEmptyLogfmt is whether e holds a binary operation between two metric expressions, one of which reads a
// `logfmt --keep-empty` stage.
func exprJoinsKeepEmptyLogfmt(e logqlpkg.Expr) bool {
	switch v := e.(type) {
	case *logqlpkg.VectorAggregation:
		return exprJoinsKeepEmptyLogfmt(v.Inner)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && exprJoinsKeepEmptyLogfmt(v.Inner)
	case *logqlpkg.BinOpExpr:
		_, leftScalar := v.Left.(*logqlpkg.LiteralExpr)
		_, rightScalar := v.Right.(*logqlpkg.LiteralExpr)
		if !leftScalar && !rightScalar && (exprReadsKeepEmptyLogfmt(v.Left) || exprReadsKeepEmptyLogfmt(v.Right)) {
			return true
		}
		return exprJoinsKeepEmptyLogfmt(v.Left) || exprJoinsKeepEmptyLogfmt(v.Right)
	}
	return false
}

// exprReadsKeepEmptyLogfmt is whether a log query of e holds a `logfmt --keep-empty` stage.
func exprReadsKeepEmptyLogfmt(e logqlpkg.Expr) bool {
	switch v := e.(type) {
	case *logqlpkg.LogQuery:
		return templateKeepsEmpty(v.Pipeline)
	case *logqlpkg.RangeAggregation:
		return exprReadsKeepEmptyLogfmt(v.Inner)
	case *logqlpkg.VectorAggregation:
		return exprReadsKeepEmptyLogfmt(v.Inner)
	case *logqlpkg.OpaqueMetricExpr:
		return v.Inner != nil && exprReadsKeepEmptyLogfmt(v.Inner)
	case *logqlpkg.BinOpExpr:
		return exprReadsKeepEmptyLogfmt(v.Left) || exprReadsKeepEmptyLogfmt(v.Right)
	}
	return false
}

// unwrapLabelFormatTemplateResponseVersion fences a metric over an unwrapped label whose label_format before the unwrap
// writes a template of one label reference (registry semantics/average-first-by-level): the unwrap conversion check
// wrote no label where the label read is missing, and now writes it empty as Loki's series do, so an answer cached
// before groups those series apart from Loki.
const unwrapLabelFormatTemplateResponseVersion = "@unwrap-label-format-template-v1:"

// unwrapLabelFormatTemplateResponseKeyVersion reads the memoised parsed tree of a query with `_format` in any letter
// case, as templateFunctionResponseKeyVersion does, and allocates nothing.
func unwrapLabelFormatTemplateResponseKeyVersion(query string) string {
	if !containsFormatKeyword(query) {
		return ""
	}
	expr, ok := sharedLogQLExpr(fenceVariablesResolved(query))
	if !ok || !unwrapReadsLabelFormatTemplate(expr) {
		return ""
	}
	return unwrapLabelFormatTemplateResponseVersion
}

// unwrapReadsLabelFormatTemplate is whether a range aggregation of e unwraps a label after a label_format that writes
// a template of one label reference ({{.name}}, what the unwrap conversion check reproduces).
func unwrapReadsLabelFormatTemplate(e logqlpkg.Expr) bool {
	switch n := e.(type) {
	case *logqlpkg.RangeAggregation:
		q, ok := n.Inner.(*logqlpkg.LogQuery)
		if !ok {
			return false
		}
		template := false
		for _, stage := range q.Pipeline {
			switch s := stage.(type) {
			case *logqlpkg.LabelFormatStage:
				for _, f := range s.Formats {
					template = template || !f.Rename && unwrapLabelFormatRefRE.MatchString(f.Value)
				}
			case *logqlpkg.UnwrapStage:
				return template
			}
		}
	case *logqlpkg.VectorAggregation:
		return unwrapReadsLabelFormatTemplate(n.Inner)
	case *logqlpkg.BinOpExpr:
		return unwrapReadsLabelFormatTemplate(n.Left) || unwrapReadsLabelFormatTemplate(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Inner != nil && unwrapReadsLabelFormatTemplate(n.Inner)
	}
	return false
}

// jsonLineErrorLabelsResponseKeyVersion fences a log query whose | json stage now marks the lines it cannot parse
// (logParseErrorLabels): its answers cached before carry no error labels.
func jsonLineErrorLabelsResponseKeyVersion(query string, jsonWord bool) string {
	if !jsonWord || logQueryJSONLineErrors(query).kind == jsonLineErrorNone {
		return ""
	}
	return jsonLineErrorLabelsResponseVersion
}

func appendOrderedMetricFences(b *fenceChain, query string, logfmtWord bool) {
	expr, ok := sharedLogQLExpr(fenceVariablesResolved(query))
	if !ok {
		return
	}
	if logfmtWord && containsMixedParserMetric(expr) {
		b.add(mixedParserMetricResponseVersion)
	}
	if containsOrderedJSONEvaluatorMetric(expr) {
		b.add(orderedJSONEvaluatorResponseVersion)
	}
}

// ipFilterInTree reports an ip() line filter, line filter alternative or label filter in the parsed tree of query,
// for the spellings the text screens of ipFilterIn do not fence: a label whose name is one character that starts no
// token (a control character, one of $&;?\~, a char literal, a non-ASCII character that is no letter), which
// Loki's lexer and the parser read as a name, after another filter of the stage (`A="x" ;=ip("10.0.0.0/8")`). The
// tree is the memoised one the handler reads (sharedLogQLExpr); a query the parser rejects has none. ipFilterIn
// calls it only for a query in which a screen met an ip( it did not fence.
func ipFilterInTree(query string) bool {
	expr, ok := sharedLogQLExpr(fenceVariablesResolved(query))
	return ok && exprHoldsIPFilter(expr)
}

func exprHoldsIPFilter(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.LogQuery:
		for _, stage := range n.Pipeline {
			switch s := stage.(type) {
			case *logqlpkg.LineFilterStage:
				if s.IP || slices.ContainsFunc(s.Or, func(a logqlpkg.LineFilterAlt) bool { return a.IP }) {
					return true
				}
			case *logqlpkg.LabelFilterStage:
				if labelFilterHoldsIP(s.Expr) {
					return true
				}
			}
		}
		return false
	case *logqlpkg.RangeAggregation:
		return exprHoldsIPFilter(n.Inner)
	case *logqlpkg.VectorAggregation:
		return exprHoldsIPFilter(n.Inner)
	case *logqlpkg.BinOpExpr:
		return exprHoldsIPFilter(n.Left) || exprHoldsIPFilter(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Inner != nil && exprHoldsIPFilter(n.Inner)
	}
	return false
}

// labelFilterHoldsIP reports an ip() leaf of a label filter, and a leaf whose string literal the parser could not
// read (its kind is none) with ip in its text in any case: the stage is accepted as written.
func labelFilterHoldsIP(e *logqlpkg.LabelFilterExpr) bool {
	if e == nil {
		return false
	}
	if e.Op == logqlpkg.LabelFilterLeaf {
		return e.Kind == logqlpkg.LabelFilterValueIP || e.Kind == logqlpkg.LabelFilterValueNone && containsFold(e.Leaf, "ip")
	}
	return labelFilterHoldsIP(e.Left) || labelFilterHoldsIP(e.Right)
}

// mixedParserMetricResponseVersion fences the answers of a metric the mixed json and logfmt evaluator owns
// (mixedMetricStages). v2: an ungrouped sum with a label filter after both parsers is one of them (it dropped one
// parser before), and a line's key that sanitizes to __error__ no longer stands in for the parsers' error
// (semantics/two-parsers-keep-one).
const mixedParserMetricResponseVersion = "@ordered-mixed-parser-metric-v2:"

// v3 excludes successful replies that missed a JSON error behind a window-phase filter.
const orderedJSONEvaluatorResponseVersion = "@ordered-json-evaluator-v3:"

// The ordered row evaluator changed both projected-value handling and required
// JSON label hints. Simple grouped JSON is neither a bare metric nor a nested
// vector, so its fence must cover the evaluator family directly. The steps
// cache inherits this token through queryStepsBaseKey's queryRangeCacheKey.
func orderedJSONEvaluatorResponseKeyVersion(query string) string {
	if !containsWord(query, "json", spelledOtherwise(query)) {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && containsOrderedJSONEvaluatorMetric(expr) {
		return orderedJSONEvaluatorResponseVersion
	}
	return ""
}

// Read cached typed admission facts only: compiling a physical plan here would
// allocate maps, stages and regexps on every warm response-cache lookup.
func containsOrderedJSONEvaluatorMetric(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		if ra, ok := n.Inner.(*logqlpkg.RangeAggregation); ok && n.Op == logqlpkg.VectorSum {
			return orderedJSONEvaluatorRange(n.Grouping, false, ra)
		}
		return containsOrderedJSONEvaluatorMetric(n.Inner)
	case *logqlpkg.BinOpExpr:
		return containsOrderedJSONEvaluatorMetric(n.Left) || containsOrderedJSONEvaluatorMetric(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Func == "label_replace" && containsOrderedJSONEvaluatorMetric(n.Inner)
	case *logqlpkg.RangeAggregation:
		return orderedJSONEvaluatorRange(nil, true, n)
	default:
		return false
	}
}

func orderedJSONEvaluatorRange(group *logqlpkg.Grouping, bare bool, ra *logqlpkg.RangeAggregation) bool {
	if ra.Grouping != nil || ra.RangeDuration <= 0 {
		return false
	}
	switch ra.Op {
	case logqlpkg.RangeCountOverTime, logqlpkg.RangeRate, logqlpkg.RangeBytesOverTime, logqlpkg.RangeBytesRate:
	default:
		return false
	}
	log, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	jsonSeen, logfmtSeen, explicit := false, false, false
	for _, stage := range log.Pipeline {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			switch s.Type {
			case logqlpkg.ParserJSON:
				jsonSeen = true
				if orderedJSONProjectionKey(s) != "" {
					explicit = true
				} else if s.Param != "" {
					return false
				}
			case logqlpkg.ParserLogfmt:
				if s.Param != "" {
					return false
				}
				logfmtSeen = true
			default:
				return false
			}
		case *logqlpkg.LabelFilterStage:
			if _, ok := lower.OrderedLabelFilterExpr(s); !ok {
				return false
			}
		case *logqlpkg.LineFilterStage:
			if s.IP {
				return false
			}
			switch s.Op {
			case logqlpkg.LineFilterContains, logqlpkg.LineFilterExcludes, logqlpkg.LineFilterMatchRe, logqlpkg.LineFilterExcludeRe:
			default:
				return false
			}
		case *logqlpkg.DropStage, *logqlpkg.KeepStage:
		default:
			return false
		}
	}
	if !jsonSeen {
		return false
	}
	if logfmtSeen {
		return mixedMetricStages(group, bare, log.Pipeline, queryplan.ParserSemantics(log.Pipeline))
	}
	return !explicit
}

// The original range with a trailing keep and an explicitly grouped sum
// produce different Loki parser hints. Both identities reach the same row
// evaluator and keep their own response keys, including before offset handling.
func mixedMetricRange(group *logqlpkg.Grouping, bare bool, ra *logqlpkg.RangeAggregation) bool {
	if ra.Grouping != nil || ra.RangeDuration <= 0 {
		return false
	}
	switch ra.Op {
	case logqlpkg.RangeCountOverTime, logqlpkg.RangeRate, logqlpkg.RangeBytesOverTime, logqlpkg.RangeBytesRate:
	default:
		return false
	}
	log, ok := ra.Inner.(*logqlpkg.LogQuery)
	return ok && mixedMetricStages(group, bare, log.Pipeline, queryplan.ParserSemantics(log.Pipeline))
}

// Follow the leaves evaluated by the ordered vector chain and the existing
// operand and outer label_replace handlers. Ranking a transformed binary
// dispatches the operand through its own HTTP handler.
func containsMixedParserMetric(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.BinOpExpr:
		return containsMixedParserMetric(n.Left) || containsMixedParserMetric(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Func == "label_replace" && containsMixedParserMetric(n.Inner)
	case *logqlpkg.RangeAggregation:
		return mixedMetricRange(nil, true, n)
	case *logqlpkg.VectorAggregation:
		if ra, ok := n.Inner.(*logqlpkg.RangeAggregation); ok && n.Op == logqlpkg.VectorSum {
			return mixedMetricRange(n.Grouping, false, ra)
		}
		_, transformed := n.Inner.(*logqlpkg.OpaqueMetricExpr)
		switch n.Op {
		case logqlpkg.VectorSum, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorAvg, logqlpkg.VectorCount:
			return !transformed && containsMixedParserMetric(n.Inner)
		case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
			if !orderedJSONRankSupported(n) {
				return false
			}
		case logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
		default:
			return false
		}
		// A ranking dispatches a transformed binary through its own query
		// handler. A transform over a direct range has no such recursive route.
		return (!transformed || holdsBinaryOperand(n.Inner)) && containsMixedParserMetric(n.Inner)
	default:
		return false
	}
}

// fenceVariablesResolved is query with its Grafana range variables (`[$__interval]`, `[$__auto]`, `[$__range]`,
// `${__rate_interval}`) resolved, as the handlers read it, for the fences that read the query's plan. The parser keeps a
// label_replace call whose first argument holds a variable as text it cannot type, and the handlers resolve the
// variable before they answer (resolveGrafanaRangeTemplateTokens), so the call is a typed one there, with whatever
// the call wraps (a binary operation, an aggregation of an unwrap, a `without ()` operand); the plan of the
// unresolved text holds an opaque node and hides all of it. What the tree holds does not depend on the length a
// variable resolves to, so the request's window and step are not read. A query with no variable (a `$1`
// replacement reference is none) is returned as it is, without a read of its text beyond one scan.
func fenceVariablesResolved(query string) string {
	for i := 0; i < len(query); i++ {
		j := strings.IndexByte(query[i:], '$')
		if j < 0 {
			return query
		}
		i += j
		if i+1 < len(query) && (query[i+1] == '_' || query[i+1] == '{') {
			return resolveGrafanaRangeTemplateTokens(query, "", "", "")
		}
	}
	return query
}

// fenceChain concatenates the fences that fire; one fence (or none) is
// returned as its constant, without building a string.
type fenceChain struct {
	one string
	n   int
	b   strings.Builder
}

func (c *fenceChain) add(s string) {
	if s == "" {
		return
	}
	switch c.n {
	case 0:
		c.one = s
	case 1:
		c.b.Grow(len(c.one) + len(s))
		c.b.WriteString(c.one)
		c.b.WriteString(s)
	default:
		c.b.WriteString(s)
	}
	c.n++
}

func (c *fenceChain) String() string {
	if c.n <= 1 {
		return c.one
	}
	return c.b.String()
}

// keepUnwrapIdentityResponseVersion fences the answers cached before a keep before an unwrap decided the series of
// the range function (semantics/keep-before-unwrap-series-identity): a series per stream, or per line, then.
const keepUnwrapIdentityResponseVersion = "@keep-unwrap-identity-v1:"

// keepUnwrapIdentityLabelReplaceResponseVersion fences, on top, the answers cached before the same identity was read
// under label_replace calls at the root (semantics/keep-before-unwrap-identity-in-operands): they kept the stream's
// series. A query with a keep and an unwrap that names label_replace carries it (a text screen: a call elsewhere in the
// query is fenced too, one more cache miss), so no other keep and unwrap query's key changes.
const keepUnwrapIdentityLabelReplaceResponseVersion = "@keep-unwrap-identity-label-replace-v1:"

// keepUnwrapIdentityResponseKeyVersion is the fence of a query that holds a keep stage and an unwrap: a text screen,
// so a query whose keep decides nothing is fenced too (one more cache miss), and no other query's key changes.
func keepUnwrapIdentityResponseKeyVersion(query string) string {
	other := spelledOtherwise(query)
	if keepStageIn(query) && containsWord(query, "unwrap", other) {
		if containsWord(query, "label_replace", other) {
			return keepUnwrapIdentityResponseVersion + keepUnwrapIdentityLabelReplaceResponseVersion
		}
		return keepUnwrapIdentityResponseVersion
	}
	return ""
}

// streamLevelSeriesResponseVersion fences the answers cached before every metric series built from one stream took
// detected_level from the stream's level fields, normalised (semantics/without-fold-stream-detected-level: they said
// unknown on the per-stream stats reads; semantics/detected-level-one-value-per-stream: the bare-parser stats read,
// the raw-row reads and the stats answers relabelled by stream copied the stored level, ERROR or Debug, and ignored
// severity, LEVEL and lvl; VictoriaLogs' detected_level chain read the level fields stored on a row before the
// stream's, so a stream labelled severity="error" whose lines carry structured metadata level="debug" said debug on
// every chain-served query, and a `| detected_level` filter kept those rows by that value). v1 named only the first
// change, v2 (never released) the first two. v4: a series read per stream from a stream without a level label carried
// no detected_level, where Loki gives its lines' level (semantics/detected-level-stream-stats-without-level). v5: the
// bare-parser raw-row read named a series with the level a parser stage wrote into the row from the line, where Loki
// keeps the detected_level stored with it (semantics/raw-metric-detected-level-stored-value); and a log range function
// over one bare `| logfmt` (operands included) was answered per stream, where Loki's series hold every key the parser
// extracts (semantics/ungrouped-logfmt-count-drops-parsed-labels, logfmt_identity_route.go).
const streamLevelSeriesResponseVersion = "@stream-level-series-v5:"

// streamLevelSeriesResponseKeyVersion is the fence of a query whose VictoriaLogs read may carry the detected_level
// chain (levelChainReadIn: any metric query, any query naming detected_level), and of a
// query that may build its series per stream on a proxy-side path: a without fold, an unwrap function, topk,
// bottomk, sort, sort_desc or label_replace over a range function (every metric query with a parser stage, whose
// series the raw-row and bare-parser reads build, holds a range too). One fence for both changes, so a key carries one
// constant and no chain is built. A text screen, so a query that builds no such series is fenced too (one more cache
// miss). Past the range check it jumps between the rare bytes the words hold (a log query has no parenthesis and
// returns at once): k for topk and bottomk, w for without and unwrap, and the name before each ( for sort, sort_desc
// and label_replace. The parser reads keywords in any case and any Unicode blank before a parenthesis (TOPK, sum
// WITHOUT, sort\v(), so the screen does too: it also jumps to K and W, compares the words case-folded, and reads a
// Kelvin sign as the k of topk and bottomk and U+0130 as the i of without (the letters outside ASCII that lower case
// into these words).
func streamLevelSeriesResponseKeyVersion(query string) string {
	if levelChainReadIn(query) {
		return streamLevelSeriesResponseVersion
	}
	if fires, _ := streamLevelSeriesScan(query); fires {
		return streamLevelSeriesResponseVersion
	}
	return ""
}

// streamLevelSeriesScan is the scan of streamLevelSeriesResponseKeyVersion: fires is the fence, and ranked reports a
// topk, bottomk, sort or sort_desc word, which the ranking over a binary operation fence reads
// (rankOverBinaryResponseKeyVersion), so neither fence scans the query again. It reads the words only: a caller fences
// a query levelChainReadIn reports too.
func streamLevelSeriesScan(query string) (fires, ranked bool) {
	if strings.IndexByte(query, '(') < 0 {
		return false, false
	}
	for _, c := range [...]byte{'k', 'K'} {
		for s, i := query, strings.IndexByte(query, c); i >= 0; i = strings.IndexByte(s, c) {
			if i >= 3 && strings.EqualFold(s[i-3:i+1], "topk") || i >= 6 && strings.EqualFold(s[i-6:i+1], "bottomk") {
				return true, true
			}
			s = s[i+1:]
		}
	}
	// The Kelvin sign (U+212A) lower cases to k, so the parser reads topK and bottomK as topk and bottomk.
	if strings.Contains(query, "\u212a") && (containsFold(query, "topk") || containsFold(query, "bottomk")) {
		return true, true
	}
	labelReplace := false
	for s, i := query, strings.IndexByte(query, '('); i >= 0; i = strings.IndexByte(s, '(') {
		name := trimRightBlanks(s[:i])
		s = s[i+1:]
		if name == "" {
			continue
		}
		// Each name ends in an ASCII letter of its word in any case: the last byte picks the one check that can match.
		switch name[len(name)-1] | 0x20 {
		case 't', 'c':
			if hasSuffixFold(name, "sort") || hasSuffixFold(name, "sort_desc") {
				return true, true
			}
		case 'y':
			// sort and sort_desc also take a grouping before their parenthesis (sort by (app) (…)).
			if ranked := groupedRankingName(name); hasSuffixFold(ranked, "sort") || hasSuffixFold(ranked, "sort_desc") {
				return true, true
			}
		case 'e':
			labelReplace = labelReplace || hasSuffixFold(name, "label_replace")
		}
	}
	if labelReplace {
		return true, false
	}
	for _, c := range [...]byte{'w', 'W'} {
		for s, i := query, strings.IndexByte(query, c); i >= 0; i = strings.IndexByte(s, c) {
			if hasFoldPrefix(s[i:], "without") || i >= 2 && i+4 <= len(s) && strings.EqualFold(s[i-2:i+4], "unwrap") {
				return true, false
			}
			s = s[i+1:]
		}
	}
	return false, false
}

// levelChainReadIn reports a query whose VictoriaLogs read may carry the detected_level chain: a [ outside quoted
// text (the range of a range aggregation, which every metric query holds) or the name detected_level outside quoted
// text (a label filter, keep or drop on it). A comment is read like any other text, as the other screens read it.
func levelChainReadIn(query string) bool {
	if strings.IndexByte(query, '[') < 0 && !strings.Contains(query, detectedLevelLabel) {
		return false
	}
	commentEnd := 0
	for i := 0; i < len(query); {
		switch c := query[i]; {
		case (c == '"' || c == '`') && i >= commentEnd:
			i = skipQuoted(query, i) + 1
		case c == '#' && i >= commentEnd:
			commentEnd = skipComment(query, i)
			i++
		case c == '[':
			return true
		case c == 'd' && strings.HasPrefix(query[i:], detectedLevelLabel) && !fenceNameByteBefore(query, i) && identEnd(query, i) == i+len(detectedLevelLabel):
			return true
		default:
			i++
		}
	}
	return false
}

// groupedRankingName returns what comes before a trailing `by` keyword (a whole word, any case, blanks the parser
// skips before it), or "" when name does not end with one.
func groupedRankingName(name string) string {
	if !hasSuffixFold(name, "by") {
		return ""
	}
	rest := name[:len(name)-2]
	trimmed := trimRightBlanks(rest)
	if len(trimmed) == len(rest) {
		return "" // no blank before by: part of a longer word
	}
	return trimmed
}

// dynamicUnwrapIdentityResponseVersion fences the answers cached before the series of a range function over an
// unwrapped label after a json or logfmt parser were the stream and every parsed label
// (semantics/unwrap-per-series-identity-raw-rows): a series per stream, or per line, then. v2: the spellings with a
// label filter or a drop after the parser under a label the lowering resolves (`| json | unwrap duration_ms |
// __error__=""`) are served from the lowering too; v1 keys of those were answered with the stream's series. v3: a root
// identity over a range longer than the step reads the series hash too (the window evaluator merges each series'
// buckets, the series that lie in one bucket folded in VictoriaLogs), so its answers cached under v2 with the stream's
// series are not served. v4: lines that hold the same keys in another order are one series (the hash reads the
// fields sorted by name, set_stream_fields, where pack_json followed the line's key order), so answers cached under v3
// with such a series split in two are not served. first_over_time and last_over_time joined the identity under v4:
// their keys did not carry the fence before, so their answers cached with the stream's series are not served. v5: a
// range longer than the step reads a flagged row again without the identity written ahead of the gate
// (lower.UnwrapLookupBase), so a line Loki fails to convert answers Loki's error there; answers cached under v4 as a
// 200 for such data are not served. v6: a
// line holding two keys Loki names alike (k.q and k_q) is named by the first of them in line order, where the raw
// evaluator kept either (map order), so answers cached under v5 with the other key's value are not served.
const dynamicUnwrapIdentityResponseVersion = "@unwrap-dynamic-identity-v6:"

// During a rolling change, a peer with lowering disabled can cache a
// successful response grouped by stream instead of by parsed labels.
func dynamicIdentityModeFence(query string, lowering bool) string {
	version := dynamicUnwrapIdentityResponseKeyVersion(query)
	if version != "" && !lowering {
		return dynamicUnwrapIdentityResponseVersion + "@lowering-off-v2:"
	}
	return version
}

// dynamicUnwrapIdentityResponseKeyVersion is the fence of a query whose plan has that identity
// at its root or in an operand of a binary operation, a ranking or a
// label_replace, which the handlers evaluate as the operand alone, so their answers changed too. It is read from the
// query's shared plan after a text screen (dynamicIdentityFenceScreen), so no other query's key changes.
// responseKeyFencesForMode separates the two lowering modes for these queries at every step.
func dynamicUnwrapIdentityResponseKeyVersion(query string) string {
	query = dynamicQuery(query)
	// dynamicQuery lower cased every keyword spelled with an ASCII upper case letter. It leaves a word with U+0130,
	// which lower cases to i (avg_over_tİme): the one letter outside ASCII that lower cases into the screen's words,
	// none of which holds a k (U+212A).
	if !dynamicIdentityFenceScreen(query, strings.Contains(query, "\u0130")) {
		return ""
	}
	// The variables are resolved after the screen: it reads words a variable does not hold.
	if dynamicIdentityAnswer(resolvedPlan(fenceVariablesResolved(query))) {
		return dynamicUnwrapIdentityResponseVersion
	}
	return ""
}

// unwrapListConversionResponseVersion fences the answers cached before a line Loki fails to convert, after a json or
// logfmt parser that names its keys (`| logfmt duration_ms | unwrap duration_ms`), answered Loki's error: a 200 cached
// for such data is not served after the upgrade (semantics/unwrap-extraction-list-conversion-error).
const unwrapListConversionResponseVersion = "@unwrap-list-conversion-v1:"

// unwrapListConversionResponseKeyVersion is the fence of a query whose plan unwraps a label after such a parser at any
// depth (lower.UnwrapAfterExtractionList), read from the query's shared plan after a text screen of the words every
// such query holds (unwrap and a json or logfmt parser): no other query's key changes. It does not read the
// -query-plan-lowering flag or the request: the conversion check runs with it on and off, on every request kind.
func unwrapListConversionResponseKeyVersion(query string, other bool) string {
	if !containsWord(query, "unwrap", other) || !containsWord(query, "json", other) && !containsWord(query, "logfmt", other) {
		return ""
	}
	if plan := resolvedPlan(fenceVariablesResolved(query)); plan != nil && lower.UnwrapAfterExtractionList(plan) {
		return unwrapListConversionResponseVersion
	}
	return ""
}

// listedLogfmtRowResponseVersion fences the answers cached before the listed logfmt row read answered a logfmt list
// before an unwrap as Loki's parser reads it (keys sanitized as label names, a value that is not valid UTF-8 written
// empty, parser hints), under a vector aggregation, a ranking or a label_replace, with an offset, or with two or more
// keys (a conversion error answered 200, a label the list leaves out made samples): such an answer is not served after
// the upgrade (semantics/unwrap-extraction-list-grouped-and-wide).
const listedLogfmtRowResponseVersion = "@unwrap-list-row-v1:"

// listedLogfmtRowResponseKeyVersion is the fence of a query whose plan holds such a read at any depth
// (lower.ListedLogfmtRowRead), read from the query's shared plan after a text screen of the words every such query
// holds (logfmt, read once for the chain, and unwrap): no other query's key changes; a plain key the stats path
// answers keeps its key.
func listedLogfmtRowResponseKeyVersion(query string, other, logfmtWord bool) string {
	if !logfmtWord || !containsWord(query, "unwrap", other) {
		return ""
	}
	if plan := resolvedPlan(fenceVariablesResolved(query)); plan != nil && lower.ListedLogfmtRowRead(plan) {
		return listedLogfmtRowResponseVersion
	}
	return ""
}

func dynamicIdentityAnswer(plan *queryplan.Plan) bool {
	return plan != nil && (lower.WritesDynamicUnwrapIdentity(plan) || hasRootIdentityOperand(plan.Root))
}

// WritesDynamicUnwrapIdentity covers vector aggregations. The handlers also
// evaluate bare ranges on their own, including operands of composite queries.
func hasRootIdentityOperand(node queryplan.Node) bool {
	switch n := node.(type) {
	case *queryplan.RangeAgg:
		return lower.RootDynamicUnwrapIdentity(&queryplan.Plan{Root: n})
	case *queryplan.Rank:
		return hasRootIdentityOperand(n.In)
	case *queryplan.LabelReplace:
		return hasRootIdentityOperand(n.In)
	case *queryplan.BinOp:
		return hasRootIdentityOperand(n.L) || hasRootIdentityOperand(n.R)
	case *queryplan.VectorAgg:
		if _, direct := n.In.(*queryplan.RangeAgg); !direct {
			return hasRootIdentityOperand(n.In)
		}
	}
	return false
}

// trimRightBlanks drops the blanks the LogQL parser skips (unicode.IsSpace) from the end of s.
func trimRightBlanks(s string) string {
	for len(s) > 0 {
		r, size := utf8.DecodeLastRuneInString(s)
		if !unicode.IsSpace(r) {
			break
		}
		s = s[:len(s)-size]
	}
	return s
}

func hasSuffixFold(s, suffix string) bool {
	return len(s) >= len(suffix) && strings.EqualFold(s[len(s)-len(suffix):], suffix)
}

// dynamicIdentityFenceScreen is the text screen of the fence: the words every plan with a dynamic identity holds, in
// any position (an unwrap, a json or logfmt parser and a function taken per series), in every spelling the parser
// reads (containsWord). The plan decides.
func dynamicIdentityFenceScreen(query string, other bool) bool {
	if !containsWord(query, "unwrap", other) || !containsWord(query, "json", other) && !containsWord(query, "logfmt", other) {
		return false
	}
	if containsWord(query, "sum_over_time", other) {
		return true
	}
	for _, fn := range dynamicIdentityFuncs {
		if containsWord(query, fn, other) {
			return true
		}
	}
	return false
}

// dropReadResponseVersion fences the answers cached before a stage after a drop stopped reading the value the drop
// removed (semantics/drop-matcher-later-stage-reads-dropped-value).
const dropReadResponseVersion = "@drop-later-read-v1:"

// dropReadResponseKeyVersion is the fence of a query whose plan blanks a dropped field a later stage reads
// (lower.WritesDropBlank); a query without the word drop is not planned.
func dropReadResponseKeyVersion(query string, other bool) string {
	if !containsWord(query, "drop", other) {
		return ""
	}
	if plan := resolvedPlan(strings.TrimSpace(query)); plan != nil && lower.WritesDropBlank(plan) {
		return dropReadResponseVersion
	}
	return ""
}

// sentParserFlagsFence keys an answer to a query whose handler text left out its logfmt flags with the query as sent
// (sentParserFlagsText), length-prefixed: the identity route reads the lines with the flags (logfmtIdentityStageOf),
// so that answer is never the one of the same query without them. logfmtWord is whether the query holds the word
// logfmt.
func sentParserFlagsFence(r *http.Request, logfmtWord bool) string {
	if r == nil || !logfmtWord {
		return ""
	}
	sent := sentParserFlagsText(r.Context())
	if sent == "" {
		return ""
	}
	return ":lfpf" + strconv.Itoa(len(sent)) + ":" + sent
}
