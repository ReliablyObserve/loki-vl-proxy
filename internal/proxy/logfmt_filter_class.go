package proxy

import (
	"context"
	"net/http"
	"regexp/syntax"
	"strings"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The logfmt filter class counts `sum by (detected_level) (count_over_time({...} | logfmt | K!="" [w]))` (and K="v",
// K=~"re", rate, bytes_over_time, bytes_rate) natively in VictoriaLogs. Loki runs its logfmt decoder on every line
// and keeps the line when the key's value passes the filter; VictoriaLogs' unpack_logfmt reads the key the same way
// on every line made of plain tokens, and differently on a few shapes. The class does not ask a probe whether the
// window holds such a line (a regexp over every line's whole grammar, which costs as much as the count): the same
// scan that counts the clean rows marks the rows it may read differently (logfmtDirtyFilter), counts them per bucket,
// and the exact row evaluator reads only those rows, only from the buckets that hold one.
//
// A row is dirty when:
//   - the key is a stored field of the row, or a stored field of its mapped spelling (Loki reads the stored label
//     before the parsed key, which it renames name_extracted);
//   - the line opens with whitespace;
//   - the key is underscored and the line holds a word its sanitized spelling starts with (`req.tag=`, `req-tag=`):
//     Loki writes the label for the sanitized key, VictoriaLogs' unpack reads the key itself;
//   - the line holds the key as a word and one of: the line opens with `{` (Loki's decoder reads a JSON line its own
//     way); the unpacked value is empty on a line that holds a control character or a quoted value followed by another
//     character than a space (Loki reads on where VictoriaLogs stops); the unpacked value holds a quote, an
//     apostrophe, `=`, a backslash or a control character; the line holds an apostrophe or a backquote
//     (VictoriaLogs unquotes 'x' and `x`, Loki does not); the key's word appears twice (Loki keeps the first
//     non-empty value, VictoriaLogs the last); a quoted value after `=` is never closed (Loki stops there,
//     VictoriaLogs reads on from the next space).
//
// The guards are held to Loki's recorded answers for every line of the table over VictoriaLogs v1.49 and v1.54
// (TestLogfmtFilterClassGuardsMatchRecordedLoki): every line the class calls clean has Loki's keep and value.
//
// conformance: semantics/logfmt-filter-native-guards
const logfmtGuardPrefix = "__vlg_"

// logfmtFilterClass is the key, its value field and the plan's filter on it.
type logfmtFilterClass struct {
	key string
	// stored are the fields the key is stored under besides its own name (a mapped spelling).
	stored []string
	// cond is the plan's filter on the unpacked value field (logfmtGuardPrefix + key).
	cond translator.DropCondition
}

func (c logfmtFilterClass) valueField() string { return logfmtGuardPrefix + c.key }

// logfmtFilterClassOf admits the plan: one bare `| logfmt` stage and one string filter on a parsed key, grouped by
// detected_level alone, no line filter before the parser, no derived-level filter.
func (plan *orderedJSONMetricPlan) logfmtFilterClassOf(stored map[string]string) (logfmtFilterClass, bool) {
	if !plan.logfmtFilterPlanShape() {
		return logfmtFilterClass{}, false
	}
	first, second := plan.stages[0], plan.stages[1]
	if !first.parser || !first.logfmt || first.unpack || first.line != nil || second.parser || second.filter == nil || second.line != nil || len(second.fields) != 0 {
		return logfmtFilterClass{}, false
	}
	filter := plan.pushdownFilters[0]
	key := filter.Field
	if !presenceKeyOK(key) || filter.Matches("") {
		return logfmtFilterClass{}, false
	}
	if _, ip := filter.IPFilter(key); ip {
		return logfmtFilterClass{}, false
	}
	c := logfmtFilterClass{key: key}
	switch {
	case filter.Op == "=" && presenceEqualValue.MatchString(filter.Value):
	case filter.Op == "!=" && filter.Value == "":
	case filter.Op == "=~" && logfmtRegexpUTF8Safe(filter.Value):
	default:
		return logfmtFilterClass{}, false
	}
	cond, err := translator.NewLabelFilterCondition(c.valueField(), filter.Op, filter.Value)
	if err != nil {
		return logfmtFilterClass{}, false
	}
	c.cond = cond
	if vl, ok := stored[key]; ok {
		c.stored = append(c.stored, vl)
	}
	return c, true
}

// logfmtFilterPlanShape admits the plan's outline: the parser, the grouping, the function and the absence of the
// features the class does not answer (mixed parsers, a derived-level filter, a line filter before the parser).
func (plan *orderedJSONMetricPlan) logfmtFilterPlanShape() bool {
	if plan.parser != "logfmt" || plan.mixedParsers || plan.validOnly || !plan.pushdown || !plan.aggregated || !plan.derivesLevel ||
		plan.preserveError || plan.mixedErrorsCanSurvive || len(plan.preLevelFilters) != 0 || plan.fetchQuery != plan.selector ||
		plan.grouping == nil || plan.grouping.Without || len(plan.grouping.Labels) != 1 || plan.grouping.Labels[0] != detectedLevelLabel ||
		len(plan.unpackFields) != 0 || len(plan.pushdownFilters) != 1 || len(plan.stages) != 2 || !presenceFunction(plan.function) {
		return false
	}
	return true
}

// logfmtRegexpUTF8Safe reports whether a regexp reads a space and the replacement character alike, so a value with
// an invalid UTF-8 byte (Loki's decoder replaces it with a space, VictoriaLogs reads the byte as U+FFFD) passes it in
// both or in neither. A regexp that names either, or a class that holds one and not the other, is left to the row
// evaluator.
func logfmtRegexpUTF8Safe(pattern string) bool {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return false
	}
	return logfmtRegexpNodeUTF8Safe(re)
}

func logfmtRegexpNodeUTF8Safe(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpLiteral:
		for _, r := range re.Rune {
			if r == ' ' || r == utf8.RuneError {
				return false
			}
			if re.Flags&syntax.FoldCase != 0 && (r > utf8.RuneSelf || r == 'K') {
				return false
			}
		}
		return true
	case syntax.OpCharClass:
		var space, replacement bool
		for i := 0; i+1 < len(re.Rune); i += 2 {
			lo, hi := re.Rune[i], re.Rune[i+1]
			space = space || lo <= ' ' && ' ' <= hi
			replacement = replacement || lo <= utf8.RuneError && utf8.RuneError <= hi
		}
		return space == replacement
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL, syntax.OpEmptyMatch, syntax.OpBeginText, syntax.OpEndText:
		return true
	case syntax.OpStar, syntax.OpPlus, syntax.OpQuest, syntax.OpRepeat, syntax.OpConcat, syntax.OpAlternate, syntax.OpCapture:
		for _, sub := range re.Sub {
			if !logfmtRegexpNodeUTF8Safe(sub) {
				return false
			}
		}
		return true
	}
	return false
}

// Spellings of the open-quote guards without a negated class holding the Kelvin sign (vlNotInRunFast, vlNotInLast).
var (
	logfmtQuotedThenText   = `="` + vlNotInRunFast(`"\\`, `\\.`) + `"` + vlNotInLast(` `)
	logfmtOpenQuote        = `="` + vlNotInRunFast(`"`, "") + `$`
	logfmtOpenEscapedQuote = `\\"` + vlNotInRunFast(`"`, "") + `$`
)

// logfmtGuard is one part of the dirty-row filter, named for the guard tests.
type logfmtGuard struct {
	name   string
	filter logsql.FilterExpr
}

// logfmtDirtyGuards are the parts of the dirty-row filter: the line guards, which make a row dirty alone, and the
// word guards, which do when the line also holds the key's word. The cheap message tests come first (VictoriaLogs
// stops an OR at the first test that holds and an AND at the first that fails).
func logfmtDirtyGuards(c logfmtFilterClass) (line, word []logfmtGuard) {
	stored := logsql.AnyOf{logsql.FieldFilter{Field: c.key, Op: logsql.FieldOpAny}}
	for _, name := range c.stored {
		stored = append(stored, logsql.FieldFilter{Field: quoteLogsQLIdent(name), Op: logsql.FieldOpAny})
	}
	line = []logfmtGuard{
		{name: "stored key", filter: stored},
		{name: "whitespace", filter: logsql.AnyOf{
			presenceMsg(logsql.FieldOpExactPrefix, " "),
			presenceMsg(logsql.FieldOpExactPrefix, "\t"),
			presenceMsg(logsql.FieldOpExactPrefix, "\n"),
			presenceMsg(logsql.FieldOpExactPrefix, "\r"),
		}},
	}
	if alias := logfmtAliasWords(c.key); len(alias) != 0 {
		line = append(line, logfmtGuard{name: "alias word", filter: alias})
	}
	value := c.valueField()
	word = []logfmtGuard{
		{name: "json line", filter: presenceJSONLine()},
		{name: "empty value", filter: logsql.AllOf{logsql.FieldFilter{Field: value, Op: logsql.FieldOpEmpty}, logsql.AnyOf{
			presenceMsg(logsql.FieldOpRegexp, `[\x00-\x1f]`),
			presenceMsg(logsql.FieldOpRegexp, logfmtQuotedThenText),
		}}},
		{name: "value text", filter: logsql.FieldFilter{Field: value, Op: logsql.FieldOpRegexp, Value: `[\x00-\x1f"'=\\]`}},
		// VictoriaLogs' unpack_logfmt unquotes a value in apostrophes or backquotes, Loki's decoder keeps them.
		{name: "single quote", filter: presenceMsg(logsql.FieldOpRegexp, "['`]")},
		{name: "duplicate word", filter: logsql.Sequence{Field: "_msg", Parts: []string{c.key, c.key}}},
		{name: "open quote", filter: logsql.AnyOf{
			presenceMsg(logsql.FieldOpRegexp, logfmtOpenQuote), presenceMsg(logsql.FieldOpRegexp, logfmtOpenEscapedQuote),
		}},
	}
	return line, word
}

// logfmtAliasWords are the words an underscored key's other spellings start with (`req.tag`, `req-tag`): a line
// holding one is read by the row evaluator. A key without an underscore has no other spelling.
func logfmtAliasWords(key string) logsql.AnyOf {
	parts := strings.Split(key, "_")
	if len(parts) < 2 {
		return nil
	}
	alias := logsql.AnyOf{}
	for i := 1; i < len(parts); i++ {
		alias = append(alias, presenceMsg(logsql.FieldOpPhrase, strings.Join(parts[:i], "_")))
	}
	return alias
}

// logfmtDirtyFilter selects the rows the native count may read differently from Loki.
func (c logfmtFilterClass) dirtyFilter() logsql.FilterExpr {
	line, word := logfmtDirtyGuards(c)
	out := logsql.AnyOf{}
	for _, g := range line {
		out = append(out, g.filter)
	}
	any := logsql.AnyOf{}
	for _, g := range word {
		any = append(any, g.filter)
	}
	return append(out, logsql.AllOf{presenceMsg(logsql.FieldOpPhrase, c.key), any})
}

// prefilter keeps the lines that can hold the key: it as a stored field, the key's word, or a word one of its other
// spellings starts with. A line without any of them has no value for the key in either parser.
func (c logfmtFilterClass) prefilter() string {
	any := logsql.AnyOf{logsql.FieldFilter{Field: c.key, Op: logsql.FieldOpAny}}
	for _, name := range c.stored {
		any = append(any, logsql.FieldFilter{Field: quoteLogsQLIdent(name), Op: logsql.FieldOpAny})
	}
	any = append(any, presenceMsg(logsql.FieldOpPhrase, c.key))
	any = append(any, logfmtAliasWords(c.key)...)
	return appendMixedClassPipes("", []logsql.Pipe{logsql.PipeFilter{Expr: any}})
}

// unpackPipe reads the key under the class's prefix, so a stored field of the key's name stays as stored.
func (c logfmtFilterClass) unpackPipe() string {
	return " " + logsql.PipeUnpackLogfmt{Fields: []string{c.key}, ResultPrefix: logfmtGuardPrefix}.String()
}

// marker sets the raw-row mark on the dirty rows.
func (c logfmtFilterClass) marker() string {
	return " " + logsql.PipeFormat{Template: "1", ResultField: jsonRawField, If: c.dirtyFilter()}.String()
}

// rowQuery reads the dirty rows as stored: the prefix field is deleted after the filter.
func (c logfmtFilterClass) rowQuery(base string) string {
	return appendMixedClassPipes(base+c.prefilter()+c.unpackPipe(), []logsql.Pipe{
		logsql.PipeFilter{Expr: c.dirtyFilter()},
		logsql.PipeDelete{Labels: []string{c.valueField()}},
	})
}

// logfmtFilterClassFor admits a plan to the class for this request: the backend and the label mapping must read the
// key under its own name. A Logs Drilldown request is admitted too: the class's answer meets the series limit once
// its raw rows are in (finishOrderedJSONStats), as the request's limit mode keeps or fails it.
func (p *Proxy) logfmtFilterClassFor(ctx context.Context, plan *orderedJSONMetricPlan, instant bool) (logfmtFilterClass, bool) {
	if instant || p.labelTranslator == nil || len(p.labelTranslator.vlToLoki) != 0 || p.jsonLineKeysActive() {
		return logfmtFilterClass{}, false
	}
	stored := p.storedPushdownFields(p.labelsFor(ctx), plan.unpackKeys())
	class, ok := plan.logfmtFilterClassOf(stored)
	if !ok {
		return logfmtFilterClass{}, false
	}
	// Both forms of the class, the native count and the dirty rows, fit the backend's query length limit.
	if !classQueriesFit(class.marker(), class.rowQuery("*")) {
		return logfmtFilterClass{}, false
	}
	return class, true
}

// logfmtFilterDrilldownResponseVersion fences the Logs Drilldown range answers of a logfmt sum grouped by
// detected_level, which the bare native count gave for the class's shape before such a request took the class's route
// (semantics/logfmt-filter-native-guards). It is on the range sites only (the class answers no instant request),
// through the response key on the exact and compatibility caches and their copies on cache peers.
const logfmtFilterDrilldownResponseVersion = "@logfmt-filter-drilldown-v1:"

// logfmtFilterDrilldownFence is the fence of a Logs Drilldown range request whose parsed tree holds a sum grouped by
// detected_level over a range over `| logfmt` without `| json` (the class's shape, also inside a transform, a ranking
// or a binary operation). It fires on more than the changed answers (a Drilldown logfmt volume outside the class's
// shape), which costs such a request one cold miss; other clients' keys and the instant sites' keys do not change.
func logfmtFilterDrilldownFence(r *http.Request, query string, logfmtWord bool, site responseKeySite) string {
	if !logfmtWord || site != responseKeyCompatQueryRange && site != responseKeyInnerQueryRange || r == nil || !isGrafanaDrilldownRequest(r) ||
		!strings.Contains(query, detectedLevelLabel) {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && holdsLogfmtLevelVolume(expr) {
		return logfmtFilterDrilldownResponseVersion
	}
	return ""
}

// logfmtFilterGuardsResponseVersion fences the range answers of the class's shape for every request but a Logs
// Drilldown one (which has its own fence). The class's guards marked only an apostrophe value as read differently, so
// where the full parse-risk probe ran out of time the stats counted a backquoted value VictoriaLogs unquotes and Loki
// keeps (semantics/logfmt-filter-native-guards). It is on the range sites only, last on their chains.
const logfmtFilterGuardsResponseVersion = "@logfmt-filter-guards-v1:"

// logfmtFilterGuardsFence is the fence of a range request other than Logs Drilldown's whose parsed tree holds the
// class's shape (holdsLogfmtLevelVolume). Like the Drilldown fence it fires on more than the changed answers, which
// costs such a request one cold miss.
func logfmtFilterGuardsFence(r *http.Request, query string, logfmtWord bool, site responseKeySite) string {
	if !logfmtWord || site != responseKeyCompatQueryRange && site != responseKeyInnerQueryRange || r != nil && isGrafanaDrilldownRequest(r) ||
		!strings.Contains(query, detectedLevelLabel) {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && holdsLogfmtLevelVolume(expr) {
		return logfmtFilterGuardsResponseVersion
	}
	return ""
}

// holdsLogfmtLevelVolume reports whether the tree holds a sum by detected_level (not without) of a range aggregation
// over a log query with a logfmt parser and no json parser, under vector aggregations, binary operations and typed
// calls (label_replace).
func holdsLogfmtLevelVolume(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		if n.Op == logqlpkg.VectorSum && n.Grouping != nil && !n.Grouping.Without && containsString(n.Grouping.Labels, detectedLevelLabel) {
			if ra, ok := n.Inner.(*logqlpkg.RangeAggregation); ok {
				lq, ok := ra.Inner.(*logqlpkg.LogQuery)
				return ok && pipelineHasParserStageOf(lq.Pipeline, false, true) && !pipelineHasParserStageOf(lq.Pipeline, true, false)
			}
		}
		return holdsLogfmtLevelVolume(n.Inner)
	case *logqlpkg.BinOpExpr:
		return holdsLogfmtLevelVolume(n.Left) || holdsLogfmtLevelVolume(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Inner != nil && holdsLogfmtLevelVolume(n.Inner)
	}
	return false
}

// counted is the counted condition of the class's stats: the clean rows that pass the filter.
func (c logfmtFilterClass) counted() string { return logsQLLabelCondition(c.cond) }

// guardedPlan is the plan with the class attached, for the stats pushdown.
func (plan *orderedJSONMetricPlan) withLogfmtGuard(c logfmtFilterClass) *orderedJSONMetricPlan {
	guarded := *plan
	guarded.logfmtGuard = &c
	return &guarded
}
