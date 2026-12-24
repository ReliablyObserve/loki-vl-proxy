package lower

import (
	"slices"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// vectorAgg lowers sum, count, min, max and avg, with or without a by or without clause, over a range aggregation
// that rangeAgg lowers (count_over_time, bytes_over_time, absent_over_time, rate, bytes_rate). The string translator
// writes the log query of the metric row (metricLogQuery), then the stats of the aggregation:
//
//   - sum reads the rows (or the per-series rate) of the whole group, so the stats group by the labels of the
//     clause and nothing else; a rate is first counted per series (the inner labels) and divided by the range's
//     seconds;
//   - count, min, max and avg read one value per Loki series, so an inner stats keeps the series identity (the
//     stream and its stored level, and the detected_level the chain derives) next to the labels of the clause, and
//     the outer stats aggregates those values (a rate divides them first, except under count, which only counts);
//   - a without clause writes no grouping: the proxy folds the series itself, and the lowering returns the Fold
//     the string translator's marker decodes to, over a stats that keeps a row per series (for count, min, max and
//     avg the inner grouping, for a sum of a rate the stream and its level).
//
// The labels of the clause go through the label function (translate.NormalizeByLabels); service_name and
// detected_level are derived per row: a stats that groups by one gets the pipes that derive it before the first
// pipe of the log query (translate.ServiceNameGroupingPipes, and the chain, in front of them), and a stats that
// groups by both the stream and its level also groups by detected_level, as the translator rewrites it.
//
// A vector aggregation over other ones is nestedVectorAgg's. Everything else is left to the string translator under
// a construct name:
//   - stddev and stdvar, and any aggregation over a ranking, stddev or stdvar: the proxy evaluates them, so they
//     are lowered as levels (evaluated) when they are the query or a label_replace around it, and left to the
//     translator as the operand of a binary operation, which the proxy runs as a request of its own;
//   - an operand that is not a range aggregation (a ranking, a binary), one rangeAgg leaves
//     out (unwrap functions, parsers, drop and keep, a range-level grouping), and the cases it names there;
//   - a without clause with no label (the string translator reads `without ()` as no clause, and the handlers
//     serve that reading; a binary operation's operand lowers it as Loki does, see binOperand and
//     vectorAggKeepAll), a grouping label the label function turns into nothing, and a query whose text the
//     translator would read as a clause or a stats pipe (a quoted `without`, `| stats`).
func vectorAgg(va *queryplan.VectorAgg, prof Profile) (physical.Op, error) {
	if prof.spent() {
		return nil, ErrBudgetExhausted
	}
	return vectorAggClauses(va, prof, false)
}

// vectorAggKeepAll is vectorAgg for a caller that lowers an empty `without ()` clause as Loki reads it: the clause
// removes no label, so the fold keeps every series. The same builder writes it as writes a clause with a label,
// with a fold of no labels (physical.Fold). The handlers and the route rule still read the clause as none, which
// is why vectorAgg, the route and the other callers keep delegating it (semantics/binary-operand-without-empty-
// collapses is the defect on the proxy's side).
func vectorAggKeepAll(va *queryplan.VectorAgg, prof Profile) (physical.Op, error) {
	return vectorAggClauses(va, prof, true)
}

// vectorAggClauses is vectorAgg; keepEmpty lowers an empty `without ()` clause (vectorAggKeepAll).
func vectorAggClauses(va *queryplan.VectorAgg, prof Profile, keepEmpty bool) (physical.Op, error) {
	if _, nested := va.In.(*queryplan.VectorAgg); nested {
		return nestedVectorAgg(va, prof)
	}
	ra, ok := va.In.(*queryplan.RangeAgg)
	if !ok {
		return nil, &NotLoweredError{Construct: "VectorAgg operand"}
	}
	src := ra.In
	if unwrapStage(ra.In) != nil {
		if ra.Op != logql.RangeAbsentOverTime {
			return unwrapVector(va, ra, prof)
		}
		// absent_over_time reads no unwrapped value: the aggregation is the same over the query without the stage.
		stripped, err := withoutUnwrap(ra, "VectorAgg")
		if err != nil {
			return nil, err
		}
		ra = stripped
	}
	return vectorAggOver(va, ra, src, prof, keepEmpty)
}

// vectorAggOver is vectorAgg over the range aggregation ra, the operand of va. src is the log query as the client
// wrote it, which holds the unwrap stage that ra does not (the translator reads the series from the whole text).
func vectorAggOver(va *queryplan.VectorAgg, ra *queryplan.RangeAgg, src *queryplan.LogSelect, prof Profile, keepEmpty bool) (physical.Op, error) {
	b, err := buildVectorAggClauses(va, ra, src, prof, keepEmpty)
	if err != nil {
		return nil, err
	}
	return b.op(string(va.Op), prof), nil
}

// builtVector is a vector aggregation over a range aggregation, lowered up to its stats: the log query of the
// metric row, the stats pipes, and the clause of a without (which the proxy folds).
type builtVector struct {
	log metricLog
	// keys are the pipes that resolve the labels of the first stats pipe, each after a blank.
	keys    string
	stats   []logsql.Pipe
	without bool
	raw     []string
}

// buildVectorAgg is the lowering of va over ra: everything vectorAggOver writes except the final text, which a
// nest of aggregations (nestedVectorAgg) extends with the stats of its outer levels first. The route rule and the
// parsed-label operand build through it, and read an empty `without ()` clause as the handlers do (none): it is
// delegated there.
func buildVectorAgg(va *queryplan.VectorAgg, ra *queryplan.RangeAgg, src *queryplan.LogSelect, prof Profile) (builtVector, error) {
	return buildVectorAggClauses(va, ra, src, prof, false)
}

// buildVectorAggClauses is buildVectorAgg; keepEmpty builds an empty `without ()` clause as a fold of no labels over
// the rows of the series (the clause removes no label, so every series stays its own).
func buildVectorAggClauses(va *queryplan.VectorAgg, ra *queryplan.RangeAgg, src *queryplan.LogSelect, prof Profile, keepEmpty bool) (builtVector, error) {
	switch va.Op {
	case logql.VectorSum, logql.VectorCount, logql.VectorMin, logql.VectorMax, logql.VectorAvg:
	default:
		return builtVector{}, &NotLoweredError{Construct: "VectorAgg " + string(va.Op)}
	}
	// A sum with no clause adds up every series of a count, a rate or an absence check, so it reads nothing an unpack
	// splits the series by: it is lowered over an unpack where the range aggregation under it is (unpackRangeFor).
	// src still holds the stages as the client wrote them, an unwrap included.
	ra, src, unparsed, err := sumOverUnpack(va, ra, src)
	if err != nil {
		return builtVector{}, err
	}
	// The series' __error_details__ is summed away: a drop of __error__ alone reads as a drop of both error labels.
	prof.errorDetailsSummedAway = errorDetailsSummedAway(va)
	prof.keepStoredFields = sumKeepsStoredFields(va)
	if ra.By != nil {
		return builtVector{}, &NotLoweredError{Construct: "VectorAgg grouping"}
	}
	fn, ok := translate.RangeRowFunc(ra.Op)
	if !ok {
		return builtVector{}, &NotLoweredError{Construct: "VectorAgg unwrap"}
	}
	rate := ra.Op == logql.RangeRate || ra.Op == logql.RangeBytesRate
	seconds := 0.0
	if rate {
		// The translator reads the range's seconds from its text and writes none for a range of no length.
		if seconds = ra.Range.Seconds(); seconds <= 0 {
			return builtVector{}, &NotLoweredError{Construct: "VectorAgg range"}
		}
	}
	var labelBuf [6]string
	labels, raw, without, err := vectorClauseOf(va, prof, labelBuf[:0], keepEmpty)
	if err != nil {
		return builtVector{}, err
	}
	log, err := metricLogQuery(ra.In, prof, "VectorAgg")
	if err != nil {
		return builtVector{}, err
	}
	if unparsed {
		// A rate's series are the stream's, as over the unpack the query has: the sum adds them up whatever they are.
		log.parser = true
	}
	// The series identity of count, min, max, avg and rate comes from the parsers the translator finds in the text
	// (a quoted `| json` drops the level from it), and a rate reads the unwrapped label there.
	if readsUnwrapOrParser(ra.In, log, rate, !log.parser) {
		return builtVector{}, errVectorQuotedClause
	}
	identity := seriesIdentity(log.parser)
	seriesLevel := rate || va.Op != logql.VectorSum
	if seriesLevel {
		ident, err := seriesIdent(src, log.parser, without, false, "VectorAgg", prof)
		if err != nil {
			return builtVector{}, err
		}
		if ident != nil {
			identity = ident
		}
	}
	// The translator reads a clause and a stats pipe out of the text of the query, quoted strings included.
	if without || len(labels) > 0 {
		if textReadAsClause(log) {
			return builtVector{}, &NotLoweredError{Construct: "VectorAgg quoted clause"}
		}
	}
	// Stripping a without clause, the translator also folds every run of blanks in the query into one.
	if without && (textHas(log, "  ") || selectionHas(ra.In, "  ")) {
		return builtVector{}, &NotLoweredError{Construct: "VectorAgg quoted clause"}
	}
	stats := withCaptureMarkerKeys(vectorStats(va.Op, fn, rate, seconds, labels, without, identity), log.captureSets)
	keys, err := vectorKeyPipes(stats, fn, log, rate && va.Op == logql.VectorSum && len(labels) > 0, seriesLevel || len(labels) > 0)
	if err != nil {
		return builtVector{}, err
	}
	// A rate summed by labels is built through the path that resolves them again, which finds the copy pipes of
	// the log query and of the pipes that resolved them.
	stats = rateVectorPipes(stats, va.Op, labels, log, log.holdsCopy() || keys.copies)
	return builtVector{log: log, keys: keys.text, stats: stats, without: without, raw: raw}, nil
}

// sumOverUnpack is the range aggregation a sum with no clause lowers over an unpack (sumReadsNoSeries): ra and src as
// they are with no unpack, except over the bare json and logfmt parsers bareParsersSkipped allows, which are skipped
// like an unpack; for a count followed by drops and keeps only, or a rate followed by drops only, the copy
// with no stage from the unpack on (unpackSkipped, unparsed set: the sum reads only how many lines each window holds,
// which neither the unpack, the drops nor the keeps change); otherwise the copy unpackRangeFor writes, or the
// construct it delegates (keepsAfterRate).
func sumOverUnpack(va *queryplan.VectorAgg, ra *queryplan.RangeAgg, src *queryplan.LogSelect) (*queryplan.RangeAgg, *queryplan.LogSelect, bool, error) {
	if !sumReadsNoSeries(va, ra) || unwrapStage(src) != nil {
		return ra, src, false, nil
	}
	at, err := unpackLowered(ra, "VectorAgg")
	switch {
	case err != nil:
		return nil, nil, false, err
	case at < 0:
		// No unpack: a count or a rate over bare json and logfmt parsers skips them the same way
		// (semantics/ungrouped-sum-skips-parsers).
		if at = bareParsersSkipped(ra); at < 0 {
			return ra, src, false, nil
		}
	case ra.Op == logql.RangeAbsentOverTime || keepsAfterRate(ra, at):
		if ra, err = unpackRangeFor(ra, "VectorAgg"); err != nil {
			return nil, nil, false, err
		}
		return ra, ra.In, false, nil
	}
	ra = unpackSkipped(ra, at)
	return ra, ra.In, true, nil
}

// sumReadsNoSeries reports a sum with no by or without clause, or an empty by clause (`sum by () (…)`, one series as
// in Loki), of a count, a rate or an absence check: one number over every line, however the lines split into series.
// An empty without clause keeps every series and is not one.
func sumReadsNoSeries(va *queryplan.VectorAgg, ra *queryplan.RangeAgg) bool {
	return va.Op == logql.VectorSum && (va.By == nil || !va.By.Without && len(va.By.Labels) == 0) &&
		(ra.Op == logql.RangeCountOverTime || ra.Op == logql.RangeRate || ra.Op == logql.RangeAbsentOverTime)
}

// vectorClauseOf is vectorClause, reading an empty `without ()` clause as a fold of no labels when keepEmpty is set:
// a clause that removes no label keeps every series, and its stats are those of any other without clause (the proxy
// folds the series, none of the labels is named).
func vectorClauseOf(va *queryplan.VectorAgg, prof Profile, buf []string, keepEmpty bool) (labels, raw []string, without bool, err error) {
	if g := va.By; keepEmpty && g != nil && g.Without && len(g.Labels) == 0 {
		return nil, nil, true, nil
	}
	return vectorClause(va, prof, buf)
}

// vectorKeyPipes are the pipes that resolve the labels of the first of the stats pipes: the translator does that
// where it builds the pipe with the grouping in hand (a rate, count, min, max and avg), or inserts the clause into
// a sum (addByClause); site says it does. again says the rate's final stats resolves them once more.
func vectorKeyPipes(stats []logsql.Pipe, fn logsql.StatsFunc, log metricLog, again, site bool) (keyed, error) {
	if !site {
		return keyed{}, nil
	}
	var byBuf [8]string
	return log.keyPipes(firstBy(byBuf[:0], stats), fn, statArg(fn), "VectorAgg", again)
}

// op is the physical operator of the stats of b: the query, and for a without clause the fold of the series rows
// by the operator foldOp (the aggregation at the top of the query), which the proxy runs itself.
func (b builtVector) op(foldOp string, prof Profile) physical.Op {
	op := physical.Op(physical.VLQuery{Text: b.text(prof, b.stats)})
	if b.without {
		op = physical.Fold{Levels: []physical.FoldLevel{{Op: foldOp, Labels: b.raw, Without: true}}, In: op}
	}
	return op
}

// text is the query of b written with pipes in place of its stats: the derived-label pipes in front are the ones
// the stats of b need (the text the proxy cuts a parsed-label operand from holds them, parsedLabelOperand).
func (b builtVector) text(prof Profile, pipes []logsql.Pipe) string {
	chain, service := "", ""
	needChain, needService := b.derives()
	if needChain {
		chain = translate.RateDetectedLevelChain()
	}
	if needService {
		service = translate.ServiceNameGroupingPipes(prof.Caps)
	}
	return b.log.text(chain, service, b.keys, pipes...)
}

// derives reports whether the stats of b group by a label the query derives in front of them: detected_level (the
// level chain) and service_name.
func (b builtVector) derives() (chain, service bool) {
	for _, p := range b.stats {
		if st, ok := p.(logsql.PipeStats); ok {
			chain = chain || groupsBy(st, translate.DetectedLevelLabel)
			service = service || groupsBy(st, "service_name")
		}
	}
	return chain, service
}

// vectorStats are the stats pipes of the aggregation over the rows of a range function fn (a rate divides by
// seconds). labels are the grouping labels as VictoriaLogs names them, without whether the clause is a without
// (which groups by none: the proxy folds the series). identity is what tells a series apart (seriesIdentity).
func vectorStats(op logql.VectorOp, fn logsql.StatsFunc, rate bool, seconds float64, labels []string, without bool, identity []string) []logsql.Pipe {
	const inner, rated = "__lvp_inner", "__lvp_rate"
	stats := statsPipe
	outerBy := func(fallback []string) []string {
		switch {
		case len(labels) > 0:
			return labels
		case without:
			return fallback
		}
		return nil
	}
	if op == logql.VectorSum {
		if !rate {
			return []logsql.Pipe{stats(labels, fn, "")}
		}
		by := labels
		if len(by) == 0 {
			by = identity
		}
		pipes := []logsql.Pipe{stats(by, fn, inner), translate.RateDivision(seconds)}
		// A sum of the rate of every series, folded by the proxy under without, keeps the stream and its level.
		outer := labels
		if without {
			outer = identity
		}
		return append(pipes, stats(outer, logsql.Sum{Field: rated}, ""))
	}
	// count, min, max and avg read one value per series.
	by := translate.JoinByLabels(labels, identity)
	pipes := []logsql.Pipe{stats(by, fn, inner)}
	var f logsql.StatsFunc
	switch op {
	case logql.VectorCount:
		f = logsql.Count{}
	case logql.VectorMin:
		f = logsql.Min{Field: inner}
	case logql.VectorMax:
		f = logsql.Max{Field: inner}
	default:
		f = logsql.Avg{Field: inner}
	}
	if rate && op != logql.VectorCount {
		pipes = append(pipes, translate.RateDivision(seconds))
		switch op {
		case logql.VectorMin:
			f = logsql.Min{Field: rated}
		case logql.VectorMax:
			f = logsql.Max{Field: rated}
		default:
			f = logsql.Avg{Field: rated}
		}
	}
	return append(pipes, stats(outerBy(by), f, ""))
}

// statsPipe is a stats pipe of f over by; the stream and its level also group by detected_level, as the translator
// rewrites every stats pipe that names both.
func statsPipe(by []string, f logsql.StatsFunc, alias string) logsql.PipeStats {
	// One allocation holds the keys and the function of a pipe that groups by one label (or none).
	var keys []logsql.GroupKey
	var funcs []logsql.StatsFuncAlias
	switch {
	case len(by) == 0:
		funcs = make([]logsql.StatsFuncAlias, 1)
	case len(by) < len(statsParts{}.keys):
		parts := new(statsParts)
		keys, funcs = parts.keys[:len(by)], parts.funcs[:]
	default:
		keys, funcs = make([]logsql.GroupKey, len(by), len(by)+1), make([]logsql.StatsFuncAlias, 1)
	}
	funcs[0] = logsql.StatsFuncAlias{Func: f, Alias: alias}
	for i, field := range by {
		keys[i] = logsql.GroupKey{Field: field}
	}
	if hasField(by, "_stream") && hasField(by, "level") && !hasField(by, translate.DetectedLevelLabel) {
		keys = append(keys, logsql.GroupKey{Field: translate.DetectedLevelLabel})
	}
	return logsql.PipeStats{By: keys, Funcs: funcs}
}

// statsParts is the room of a stats pipe statsPipe writes: its key, with one to spare for detected_level, and its
// function.
type statsParts struct {
	keys  [2]logsql.GroupKey
	funcs [1]logsql.StatsFuncAlias
}

// groupsBy reports whether a stats pipe groups by the field.
func groupsBy(st logsql.PipeStats, field string) bool {
	for _, k := range st.By {
		if k.Field == field {
			return true
		}
	}
	return false
}

func hasField(fields []string, f string) bool {
	for _, x := range fields {
		if x == f {
			return true
		}
	}
	return false
}

// textHas reports whether the filters or pipes of the log query contain s.
func textHas(m metricLog, s string) bool {
	return strings.Contains(m.head, s) || strings.Contains(m.restore, s) || strings.Contains(m.pipes, s)
}

// selectionHas reports whether a value the client wrote in the query contains s (anyClientString). The printed
// query may not hold it: a value that is not UTF-8 is written as a filter that matches nothing, a drop of matchers
// writes no pipe, and the translator reads the client's text.
func selectionHas(sel *queryplan.LogSelect, s string) bool {
	return anyClientString(sel, func(v string) bool { return strings.Contains(v, s) })
}

// textReadAsClause reports whether the log query's text holds a stats pipe, which the translator finds by text to
// insert a grouping.
func textReadAsClause(m metricLog) bool { return textHas(m, statsPipePrefix) }

// statsPipePrefix is how a stats pipe starts in the printed query ("| stats "), taken from the typed pipe.
var statsPipePrefix = strings.TrimSuffix(logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}}}}.String(), logsql.Count{}.String())

// withCaptureMarkerKeys appends to the grouping of each stats pipe the markers of sets (the capture sets of the log
// query's regexp and pattern stages, metricLog.captureSets) that name one of its keys, as the translator writes it
// (translate.ByLabelsWithCaptureMarkers): the stats tell a label a regexp or pattern stage set empty from one it
// did not set. Without a set the pipes are returned as they are, nothing read or allocated.
func withCaptureMarkerKeys(stats []logsql.Pipe, sets []translate.CaptureSet) []logsql.Pipe {
	if len(sets) == 0 {
		return stats
	}
	// The keys' names, in room a grouping rarely outgrows.
	var nameBuf [8]string
	for i, p := range stats {
		st, ok := p.(logsql.PipeStats)
		if !ok || len(st.By) == 0 {
			continue
		}
		names := nameBuf[:0]
		for _, k := range st.By {
			names = append(names, k.Field)
		}
		extended := translate.LabelsWithCaptureMarkers(sets, names)
		if len(extended) == len(names) {
			continue
		}
		st.By = withMarkerKeys(st.By, extended[len(names):])
		stats[i] = st
	}
	return stats
}

// withMarkerKeys is keys with the markers appended, ahead of the detected_level the series identity added last
// (statsPipe: a grouping by the stream and its level), as the translator writes a grouping's markers before the
// detected_level its chain appends.
func withMarkerKeys(keys []logsql.GroupKey, markers []string) []logsql.GroupKey {
	n := len(keys)
	if n > 0 && keys[n-1].Field == translate.DetectedLevelLabel && hasKey(keys, "_stream") && hasKey(keys, "level") {
		n--
	}
	out := make([]logsql.GroupKey, 0, len(keys)+len(markers))
	out = append(out, keys[:n]...)
	for _, marker := range markers {
		out = append(out, logsql.GroupKey{Field: marker})
	}
	return append(out, keys[n:]...)
}

func hasKey(keys []logsql.GroupKey, field string) bool {
	return slices.ContainsFunc(keys, func(k logsql.GroupKey) bool { return k.Field == field })
}

// seriesIdentity is what the translator takes to tell the series of a metric apart: the stream and its stored level
// (with the detected_level the chain derives), or the stream alone when the log query has a parser, whose labels
// the translator does not carry.
func seriesIdentity(parser bool) []string {
	if parser {
		return []string{"_stream"}
	}
	return []string{"_stream", "level"}
}
