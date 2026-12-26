// Package lower lowers a logical plan (internal/queryplan) to the physical
// operators the proxy runs (internal/queryplan/physical) under a Profile,
// building the VictoriaLogs filters with the builders it shares with the
// string translator (internal/translate). It sits above them and below the
// translator and the proxy, which it never imports. A construct is lowered natively once its lowering lands, held to
// the string translator's operators by the shadow harness; until then Plan
// answers ErrNotLowered and the proxy uses the string translator.
package lower

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// Profile is what changes the VictoriaLogs query a plan lowers to: the
// capabilities of the VictoriaLogs version, the client-to-VictoriaLogs label
// names, the stream fields, and whether a log query keeps its stored line
// aside for a later line_format. The physical inputs never enter the logical
// plan or its key.
type Profile struct {
	Caps         logsql.Capabilities
	Label        func(string) string
	StreamFields map[string]bool
	KeepLine     bool
	// StreamIdentity writes the series of a range function over an unwrapped label after a json or logfmt parser (no
	// keep) as the string translator does, by the stream and each line, instead of the dynamic identity
	// (WritesDynamicUnwrapIdentity): for a caller that serves the plan's text for a query the identity does not reach,
	// where the text must be the translator's.
	StreamIdentity bool
	// IdentityAhead writes the dynamic identity's series hash before the unwrap gate instead of after it, so the gate
	// ends the pipes before the first stats pipe: the text the window evaluator reads for a range longer than the
	// step, which takes the function per series and per anchored bucket and merges the windows (the proxy's
	// dynamicIdentityWindows). The instant and step-bucket texts keep the hash after the gate.
	IdentityAhead bool
	// RootIdentity writes the series of a range function at the root over an unwrapped label after a json or logfmt
	// parser (avg, stddev, stdvar, first, last over time: RootDynamicUnwrapIdentity) as the stream, its level fields
	// and every parsed label less the unwrapped one, grouped by the canonical value of those fields (__lvp_sid, not
	// hashed: each series is an answer of its own, so the proxy reads its labels back from the value). The text is the
	// one the bare root's bucket merge reads (the proxy's bare_root_bucket_merge.go).
	RootIdentity bool
	// LogfmtFirstWins reads a grouping label of a metric over one `| logfmt` on a line that writes its key twice (in a
	// simple line, FirstWinsPipes) as Loki's reader does, the first non-empty value in line order, after the pipes that
	// fold the spellings in a fixed order. Off (the default) writes the pipes it wrote before.
	LogfmtFirstWins bool
	// AliasField returns the stored field whose stream label a label is under an alias (-field-mapping-label-mode
	// alias and both), "" for any other label, and FieldAlias the alias of such a field: after a parser such a label
	// is read as Loki reads a stream label a parsed key collides with. Nil (the default mode) writes the text the
	// lowering wrote before.
	AliasField, FieldAlias func(string) string
	// aliasReads are the aliases (AliasField) the plan's groupings name (withAliasReads): a metric query keeps the
	// value a stream stores under such a name itself, which a parser overwrites, as it keeps a stream label's.
	aliasReads []string
	// NumericGuardMaxQueryBytes bounds the text of a log query written with the guarded numeric form
	// (-numeric-filter-guard-max-query-bytes); 0 is DefaultNumericGuardMaxQueryBytes.
	NumericGuardMaxQueryBytes int
	// metric says the log query is the one of a metric row (metricLogQuery).
	metric bool
	// numericUnguarded writes a pipeline whose numeric conversion errors the lowering marks without the guarded form,
	// for a query past its guarded text bound (numericGuardTextBytes, logSelectQuery).
	numericUnguarded bool
	// errorDetailsSummedAway says a sum adds the log query's series up without __error_details__
	// (errorDetailsSummedAway): a drop of __error__ alone then answers as a drop of both error labels.
	errorDetailsSummedAway bool
	// keepStoredFields says the log query is read by a sum whose parser's unpack keeps the stored fields
	// (sumKeepsStoredFields).
	keepStoredFields bool
	// ServiceNameStreamLabelOnly writes a positive service_name selector matcher with the stream filter of the
	// streams that can hold its rows (translate.SelectorOptions): the operator's -service-name-stream-label-only.
	ServiceNameStreamLabelOnly bool
	// Budget, when set, is asked at every node the lowering visits whether the caller's time for planning is spent;
	// the lowering then stops with ErrBudgetExhausted. The caller must not read that error as a construct that is
	// not lowered. It changes nothing a lowering writes.
	Budget queryplan.Budget
	// StoredSpellings makes a label filter on a name the label translation leaves as written read every spelling
	// VictoriaLogs can store it under (-label-style=underscores; stored_spellings.go).
	StoredSpellings bool
	// RootMerge says the handlers answer a range function at the root over an unwrapped label after a json or logfmt
	// parser of every key (RootDynamicUnwrapIdentity) from the buckets of its series (the proxy's bucket merge,
	// bare_root_bucket_merge.go), which they do on the Loki-compatible profile (-label-style=underscores,
	// -metadata-field-mode=translated) with the lowering on. StatsSlots are the stats_query_range calls the handlers
	// run at once (-stats-query-range-concurrency) and SeriesLimit the series a metric answer may hold
	// (-max-stats-query-series). Only the route rule reads the three (rootMergeRoute); no lowering changes with them.
	RootMerge               bool
	StatsSlots, SeriesLimit int
}

// spent reports that the profile's budget has run out.
func (prof Profile) spent() bool { return prof.Budget != nil && prof.Budget.Exhausted() }

// ErrBudgetExhausted is the error of a lowering stopped by its Profile's Budget. It is not ErrNotLowered: the
// string translator must not run the work the budget stopped.
var ErrBudgetExhausted = errors.New("lower: planning budget exhausted")

// ErrNotLowered is the error of a plan whose construct has no native lowering
// yet: the proxy answers it with the string translator.
var ErrNotLowered = errors.New("lower: not lowered")

// NotLoweredError names the construct that is not lowered; it is ErrNotLowered.
type NotLoweredError struct {
	Construct string
}

func (e *NotLoweredError) Error() string {
	return fmt.Sprintf("lower: %s is not lowered", e.Construct)
}

// Is reports ErrNotLowered.
func (e *NotLoweredError) Is(target error) bool { return target == ErrNotLowered }

// Plan lowers a resolved logical plan to physical operators under prof. Each
// construct is lowered natively once its lowering lands, and the shadow
// harness holds it to the string translator's operators on the whole corpus
// under every profile (internal/querycorpus TestPlanShadow); until then Plan
// answers ErrNotLowered naming the construct.
func Plan(p *queryplan.Plan, prof Profile) (physical.Op, error) {
	if prof.spent() {
		return nil, ErrBudgetExhausted
	}
	prof = prof.withAliasReads(p.Root)
	switch n := p.Root.(type) {
	case *queryplan.LogSelect:
		if keepsSpelling(n, prof) {
			return nil, &NotLoweredError{Construct: escapedSpellingConstruct}
		}
		text, err := logSelectText(n, prof)
		if err != nil {
			return nil, err
		}
		return physical.VLQuery{Text: text}, nil
	case *queryplan.RangeAgg:
		return rangeAgg(n, prof)
	case *queryplan.VectorAgg:
		if evaluates(n) {
			return evaluated(n, prof)
		}
		return vectorAgg(n, prof)
	case *queryplan.BinOp:
		return binOp(n, prof)
	case *queryplan.LabelReplace:
		return labelReplace(n, prof)
	case *queryplan.Rank:
		return evaluated(n, prof)
	}
	return nil, &NotLoweredError{Construct: Construct(p.Root)}
}

// logSelectText lowers a log query: its stream filter (translate.StreamSelectorFilter, the filter the string
// translator writes; keeping the line aside adds nothing without a line_format), its line filters
// (translate.LineFilter, and translate.PatternLineFilter for |> and !>), its label filters without a parser
// (labelFilter) and its json and logfmt parsers, drops and keeps (stagePipes), in order. A pattern filter that
// needs the extract pipe adds pipes, and so does a parser, a drop of names and a keep; the filters after a pipe
// go into one filter pipe up to the next pipe, as the string translator writes them, except that a label filter
// that is a field filter and directly follows a pipe or a label filter in a filter pipe opens a filter pipe of
// its own (the translator wraps it as it translates it, where a line filter is wrapped once the query is
// assembled). Any other stage, and a label filter after a parser, is not lowered yet.
func logSelectText(sel *queryplan.LogSelect, prof Profile) (string, error) {
	q, _, _, err := logSelectQuery(sel, prof)
	if err != nil {
		return "", err
	}
	return q.String(), nil
}

// PlanLogText is physical.Encode(Plan(p, prof)) for a plan of a log query, written with no operator in between: the
// text of the log query, or Plan's error. A plan that is not a log query answers NotLoweredError.
func PlanLogText(p *queryplan.Plan, prof Profile) (string, error) {
	if prof.spent() {
		return "", ErrBudgetExhausted
	}
	sel, ok := p.Root.(*queryplan.LogSelect)
	if !ok {
		return "", &NotLoweredError{Construct: Construct(p.Root)}
	}
	if keepsSpelling(sel, prof) {
		return "", &NotLoweredError{Construct: escapedSpellingConstruct}
	}
	text, err := logSelectText(sel, prof)
	if err == nil {
		if prof.Caps.ExactRegexps {
			text = logsql.GuardRegexpExact(text)
		} else {
			text = logsql.GuardRegexpNewlines(text)
		}
	}
	return text, err
}

// logSelectQuery is the typed query logSelect prints: a range aggregation appends its stats pipe to it. The bool says
// it holds the pipes that derive detected_level for a filter on it.
// DefaultNumericGuardMaxQueryBytes bounds the text of a log query written with the guarded numeric form: VictoriaLogs refuses a
// query longer than its -search.maxQueryLen (16384 bytes by default) before it reads data, and a request may embed the
// log query in a longer stats query or send it twice. Past it the query is written without the guard
// (numericUnguarded), as a query whose pipeline does not mark conversion errors: it answers instead of failing, with the
// remaining difference of semantics/label-filter-numeric-error-label. About ten comparisons fit, three on a name with an
// underscore (one guard and mark per key it is read from).
// The bound is -numeric-filter-guard-max-query-bytes (Profile.NumericGuardMaxQueryBytes), in the limits registry.
const DefaultNumericGuardMaxQueryBytes = 8192

// numericGuardTextBytes is prof's bound of the guarded form's text.
func numericGuardTextBytes(prof Profile) int {
	if prof.NumericGuardMaxQueryBytes > 0 {
		return prof.NumericGuardMaxQueryBytes
	}
	return DefaultNumericGuardMaxQueryBytes
}

func logSelectQuery(sel *queryplan.LogSelect, prof Profile) (logsql.Query, []translate.CaptureSet, bool, error) {
	q, sets, wrote, guarded, err := logSelectQueryForm(sel, prof)
	if err != nil || !guarded || len(q.String()) <= numericGuardTextBytes(prof) {
		return q, sets, wrote, err
	}
	prof.numericUnguarded = true
	q, sets, wrote, _, err = logSelectQueryForm(sel, prof)
	return q, sets, wrote, err
}

// logSelectQueryForm is logSelectQuery in the form prof asks for; guarded reports a query written with the guarded
// numeric form. The capture sets are those of the query's regexp and pattern stages that carry a marker, in stage
// order (stagePipes): what a stats over the query groups by (withCaptureMarkerKeys), as the string translator reads
// them back from its text (translate.LogsQLCaptureSets).
func logSelectQueryForm(sel *queryplan.LogSelect, prof Profile) (_ logsql.Query, sets []translate.CaptureSet, _, guarded bool, _ error) {
	sel, levels, c := detectedLevelStages(sel, prof)
	if c != "" {
		return logsql.Query{}, nil, false, false, &NotLoweredError{Construct: c}
	}
	defs := definitions(sel)
	var builtBuf [stageBufLen][]logsql.Pipe
	staged, read, restore, sets, err := stagePipes(sel, prof, defs, &builtBuf)
	if err != nil {
		return logsql.Query{}, nil, false, false, err
	}
	// The label filters of a metric row read the field the stored value was put back into, not the copy.
	filterRead := read
	if prof.metric {
		filterRead = nil
	}
	lf, err := labelFilters(sel, prof, filterRead, defs, levels.any)
	if err != nil {
		return logsql.Query{}, nil, false, false, err
	}
	if len(lf.bases) > 0 {
		if staged, err = extractedUnpacks(sel, staged, lf.bases); err != nil {
			return logsql.Query{}, nil, false, false, err
		}
	}
	if prof.keepStoredFields && len(lf.numeric) > 0 {
		// The comparisons are in the guarded form (lf.numeric: not past the guard's byte bound).
		keepStoredUnpacks(sel, staged)
	}
	q := queryParts{pipes: pipeRoom(sel, staged, lf, len(read) > 0, levels.any), room: filterRoom(sel, lf)}
	// A stage that is one comparison on a reserved field keeps only the streams with its tag (reservedGuard).
	q.add(lf.guards...)
	// seq numbers the pattern alternatives that extract, across the query.
	seq := 0
	// afterParser is whether a json or logfmt parser came before: the string translator then gives every label
	// filter that is a field filter a filter pipe of its own, wherever it stands.
	afterParser := false
	// level holds the detected_level filters whose pipes wait for the next stage that is not one (levelStages).
	level := levelWriter{levels: levels}
	for i, st := range sel.Stages {
		if level.write(st, &q) {
			continue
		}
		switch st.(type) {
		case *queryplan.Parse, *queryplan.Drop, *queryplan.Keep, *queryplan.Decolorize, *queryplan.LineFormat, *queryplan.LabelFormat:
			// A parser, a drop, a keep and decolorize are pipes (stagePipes); a drop of matchers and a
			// wildcard pattern write none.
			if len(staged) > 0 && len(staged[i]) > 0 {
				pipes := staged[i]
				if _, ok := st.(*queryplan.Parse); ok {
					afterParser = true
					pipes = level.guard(pipes)
					sets = withoutGuardedMarker(sets, pipes)
				}
				q.pipe(pipes...)
			}
			continue
		}
		if _, ok := st.(*queryplan.LabelFilter); ok {
			lf.write(i, &q, afterParser)
			continue
		}
		lf, ok := st.(*queryplan.LineFilter)
		if !ok {
			return logsql.Query{}, nil, false, false, &NotLoweredError{Construct: "LogSelect pipeline"}
		}
		if lf.Op == logql.LineFilterContainsPat || lf.Op == logql.LineFilterExcludePat {
			values := []string{lf.Value}
			for _, alt := range lf.Or {
				values = append(values, alt.Value)
			}
			fs, ps := translate.PatternLineFilter(values, lf.Op == logql.LineFilterExcludePat, &seq)
			q.add(fs...)
			if len(ps) > 0 {
				q.pipe(ps...)
			}
			q.lastPipe = len(ps) > 0
			continue
		}
		f, ok := translate.LineFilter(lf)
		if !ok {
			return logsql.Query{}, nil, false, false, &NotLoweredError{Construct: "LogSelect line filter"}
		}
		if f != nil {
			q.add(f)
			q.lastPipe = false
		}
	}
	level.flush(&q)
	q.flush()
	q.pipes = append(q.pipes, restore...)
	q.pipes = appendScratchDeletes(q.pipes, lf, len(read) > 0)
	f, err := translate.StreamSelectorFilterOpts(sel.Matchers, prof.Label, prof.StreamFields, logsql.QuoteFieldName,
		translate.SelectorOptions{ServiceNameStreamLabelOnly: prof.ServiceNameStreamLabelOnly})
	if err != nil {
		return logsql.Query{}, nil, false, false, err
	}
	return selectQuery(f, q.filters, q.pipes), sets, level.wrote, len(lf.numericFlags) > 0, nil
}

// withoutGuardedMarker is sets without the set of a regexp stage whose marker is written by a format pipe after an
// extract_regexp pipe the level guard flagged (levelWriter.guard, keep_original_fields): the string translator reads
// its sets back from its text, where the marker pipe counts only right after the quoted regexp
// (translate.LogsQLCaptureSets), so a stats over that text groups by no marker of the stage, and neither does the
// lowering's. pipes are the stage's pipes as written (the stream labels' restore may follow them).
func withoutGuardedMarker(sets []translate.CaptureSet, pipes []logsql.Pipe) []translate.CaptureSet {
	for i := 0; i+1 < len(pipes) && len(sets) > 0; i++ {
		extract, ok := pipes[i].(logsql.PipeExtractRegexp)
		if !ok || !extract.KeepOriginalFields {
			continue
		}
		format, ok := pipes[i+1].(logsql.PipeFormat)
		if !ok || !translate.IsCaptureMarker(format.ResultField) {
			continue
		}
		for j, set := range sets {
			if set.Marker == format.ResultField {
				sets = append(sets[:j:j], sets[j+1:]...)
				break
			}
		}
	}
	return sets
}

// queryParts are the parts of a log query the lowering writes, in the string translator's order: the filters in
// front of the first pipe, the pipes, and the filters after the last pipe, which go into one filter pipe (after).
type queryParts struct {
	// filters starts with the room for the stream selector's filter (selectQuery), so the query's filter is built in
	// one list; room is the capacity it is made with.
	filters, after logsql.AllOf
	room           int
	pipes          []logsql.Pipe
	// lastPipe is whether the last part the string translator holds starts with a pipe: a pipe, or a label
	// filter it wrapped in a filter pipe.
	lastPipe bool
}

// flush puts the filters after the last pipe into a filter pipe.
func (q *queryParts) flush() {
	switch len(q.after) {
	case 0:
	case 1:
		q.pipes = append(q.pipes, logsql.PipeFilter{Expr: q.after[0]})
	default:
		q.pipes = append(q.pipes, logsql.PipeFilter{Expr: q.after})
	}
	q.after = nil
}

// add adds filters where they stand: in front of the first pipe, or after the last one.
func (q *queryParts) add(fs ...logsql.FilterExpr) {
	if len(fs) == 0 {
		return
	}
	if len(q.pipes) == 0 {
		if q.filters == nil {
			q.filters = make(logsql.AllOf, 1, max(q.room, 1+len(fs)))
		}
		q.filters = append(q.filters, fs...)
	} else {
		q.after = append(q.after, fs...)
	}
}

// pipe appends pipes after the filters before them.
func (q *queryParts) pipe(ps ...logsql.Pipe) {
	q.flush()
	q.pipes = append(q.pipes, ps...)
	q.lastPipe = true
}

// own opens a filter pipe of its own for f, which the string translator wraps as it translates it.
func (q *queryParts) own(f logsql.FilterExpr) {
	q.flush()
	q.after = logsql.AllOf{f}
}

// appendScratchDeletes appends the deletes of the scratch fields the query wrote: the tag values its comparisons on
// reserved fields read, the copies of the stream values it read after a parser (read), and the name_extracted
// scratch fields.
func appendScratchDeletes(pipes []logsql.Pipe, lf filterStages, read bool) []logsql.Pipe {
	if len(lf.reserved) > 0 {
		pipes = append(pipes, reservedDelete(lf.reserved))
	}
	if read {
		pipes = append(pipes, translate.StreamValueDelete())
	}
	if len(lf.bases) > 0 {
		pipes = append(pipes, translate.ExtractedDelete())
	}
	if len(lf.numericFlags) > 0 {
		pipes = append(pipes, logsql.PipeDelete{Labels: lf.numericFlags})
	}
	return pipes
}

// pipeRoom is the empty list the pipes of a query go into, with room for the staged pipes, the pipes ahead of a
// label filter, a filter pipe for each line or label filter after the first staged pipe and one more, the deletes
// appendScratchDeletes writes, and a pipe for each stage when the query derives detected_level (levels); nil when
// nothing is staged (no pipe is likely). A query that needs more (a pattern filter that extracts after a pipe) grows
// it.
func pipeRoom(sel *queryplan.LogSelect, staged [][]logsql.Pipe, lf filterStages, read, levels bool) []logsql.Pipe {
	if len(staged) == 0 {
		return nil
	}
	room, first := 1, -1
	for i, ps := range staged {
		room += len(ps)
		if len(ps) > 0 && first < 0 {
			first = i
		}
	}
	for _, ps := range lf.pre {
		room += len(ps)
	}
	for _, stage := range lf.numeric {
		if stage.conversionError != nil {
			room++
		}
		room += len(stage.pipes)
	}
	for _, st := range sel.Stages[first+1:] {
		switch st.(type) {
		case *queryplan.LineFilter, *queryplan.LabelFilter:
			room++
		}
	}
	for _, d := range [...]bool{len(lf.reserved) > 0, read, len(lf.bases) > 0, len(lf.numericFlags) > 0} {
		if d {
			room++
		}
	}
	if levels {
		room += len(sel.Stages)
	}
	return make([]logsql.Pipe, 0, room)
}

// selectQuery is the query of a stream selector's filter f, the filters written in front of the first pipe and
// the pipes. filters[0] is the room for f (queryParts.add); a nil filters holds none.
func selectQuery(f logsql.FilterExpr, filters logsql.AllOf, pipes []logsql.Pipe) logsql.Query {
	q := logsql.Query{Filter: f, Pipes: pipes}
	if len(filters) > 1 {
		// A selector that keeps every row (`{detected_level!="info"}`) is no filter next to the others, as the
		// string translator writes it.
		if _, all := f.(logsql.Wildcard); all {
			q.Filter = filters[1:]
		} else {
			filters[0] = f
			q.Filter = filters
		}
	}
	return q
}

// filterRoom is the capacity of the filters a log query writes in front of its first pipe: the stream selector's,
// the reserved-field guards, and one for each line or label filter stage.
func filterRoom(sel *queryplan.LogSelect, lf filterStages) int {
	room := 1 + len(lf.guards)
	for _, st := range sel.Stages {
		switch st.(type) {
		case *queryplan.LineFilter, *queryplan.LabelFilter:
			room++
		}
	}
	return room
}

// labelFilters builds the filter of each label filter stage of the query, by stage index (nil elsewhere), or
// answers NotLoweredError for a query whose label filters the lowering does not write: a filter on
// detected_level or service_name (the string translator derives them), a value that is not a valid literal, and a
// label that translates to several parsed keys or to no field.
// write adds the label filter of stage i to q: its pre-pipes, the guarded numeric form's guard and error mark, and the
// filter, as a pipe of its own after a pipe or a json or logfmt parser (afterParser) when it is a field filter.
func (lf filterStages) write(i int, q *queryParts, afterParser bool) {
	f := lf.filter(i)
	if len(lf.pre) > 0 && len(lf.pre[i]) > 0 {
		q.pipe(lf.pre[i]...)
	}
	if len(lf.numeric) > 0 && len(lf.numeric[i].pipes) > 0 {
		q.pipe(lf.numeric[i].pipes...)
	}
	if len(lf.numeric) > 0 && lf.numeric[i].conversionError != nil {
		q.pipe(logsql.PipeFormat{Template: "LabelFilterErr", ResultField: "__error__", If: lf.numeric[i].conversionError})
	}
	if (q.lastPipe || afterParser) && translate.IsFieldFilterExpr(f) {
		q.own(f)
	} else {
		q.add(f)
		q.lastPipe = false
	}
}

func labelFilters(sel *queryplan.LogSelect, prof Profile, sv []string, defs stageDefs, levels bool) (filterStages, error) {
	var res filterStages
	lb := leafBuilder{label: prof.Label, caps: prof.Caps, sv: sv, numericErrorMode: !prof.numericUnguarded && numericErrorPipelineUnder(sel.Stages, prof.errorDetailsSummedAway), aliasField: prof.AliasField, spellings: prof.StoredSpellings, existsAll: prof.StoredSpellings && !prof.metric}
	var seenNumericErrors logsql.AnyOf
	trackNumericErrors := lb.numericErrorMode && numericPipelineFiltersError(sel.Stages)
	numericAlreadyFailed := false
	for i, st := range sel.Stages {
		lb.names.note(defs, i)
		if changesLabels(st) {
			lb.staged = true
		}
		if p, ok := st.(*queryplan.Parse); ok {
			lb.parsed = true
			if p.Type == logql.ParserJSON || p.Type == logql.ParserLogfmt {
				lb.keyParsed = true
				lb.keyParsers++
				lb.addJSONAliases(p)
			}
			continue
		}
		lbl, ok := st.(*queryplan.LabelFilter)
		if !ok || (levels && isLevelLeaf(lbl.Expr)) {
			continue
		}
		if lbl.Expr == nil {
			return filterStages{}, &NotLoweredError{Construct: "LogSelect label filter"}
		}
		// The labels a regexp captured are read as they are, not translated.
		stageProf := prof
		stageProf.Label = lb.names.label(prof.Label)
		lb.label = stageProf.Label
		if c := checkLabelFilterExpr(lbl.Expr, stageProf); c != "" {
			return filterStages{}, &NotLoweredError{Construct: c}
		}
		if lb.keyParsed {
			if c := checkParsedLabelFilterExpr(lbl.Expr, sel); c != "" {
				return filterStages{}, &NotLoweredError{Construct: c}
			}
		}
		res.initFilters(len(sel.Stages), lb.numericErrorMode)
		var filter logsql.FilterExpr
		if lb.numericErrorMode && lbl.Expr.Name == "__error__" {
			var clean, failed bool
			filter, clean, failed = numericGeneratedErrorFilter(lbl.Expr, seenNumericErrors, numericAlreadyFailed)
			if clean != failed {
				// A restrictive error filter proves the surviving rows clean
				// or failed. Do not expand all prior predicates again later.
				seenNumericErrors = nil
				numericAlreadyFailed = failed
			}
		} else {
			// A filter on a label a matcher drop before it removes reads the stored value (dropHoistedFilter).
			lb.numericFlag = numericFlagField(i)
			filter = dropHoistedFilter(sel, i, labelFilter(lbl.Expr, &lb), lb.label, prof.metric)
		}
		if lb.bad != "" {
			return filterStages{}, &NotLoweredError{Construct: lb.bad}
		}
		if lb.numericErrorMode {
			res.numeric[i] = numericFilterStage{filter: filter, conversionError: lb.numericError}
			if len(lb.numericGuards) > 0 {
				res.numeric[i].pipes = lb.numericStagePipes()
				res.numericFlags = append(res.numericFlags, lb.numericFlag)
				lb.numericGuards, lb.numericClassifies, lb.numericFields = nil, nil, nil
			}
		} else {
			res.filters[i] = filter
		}
		if len(lb.stageReserved) > 0 {
			if res.pre == nil {
				res.pre = make([][]logsql.Pipe, len(sel.Stages))
			}
			res.pre[i] = reservedStagePipes(res.pre[i], lb.stageReserved)
			lb.stageReserved = lb.stageReserved[:0]
			if g := reservedGuard(lbl.Expr, lb.label); g != nil {
				res.guards = append(res.guards, g)
			}
		}
		if len(lb.stageBases) > 0 {
			if res.pre == nil {
				res.pre = make([][]logsql.Pipe, len(sel.Stages))
			}
			res.pre[i] = translate.ExtractedCoalesce(lb.stageBases, lb.keyParsers, &lb.streamCopied)
			lb.stageBases = lb.stageBases[:0]
		}
		if lb.numericError != nil {
			if trackNumericErrors && !numericAlreadyFailed {
				seenNumericErrors = append(seenNumericErrors, lb.numericError)
			}
			lb.numericError = nil
		}
	}
	res.bases = lb.bases
	res.reserved = lb.reserved
	return res, nil
}

// filterStages are the label filters of a log query, by stage index.
type filterStages struct {
	// filters are the filter of each label filter stage (nil elsewhere).
	filters []logsql.FilterExpr
	// numeric keeps the filter and its marker together, without a separate
	// per-stage pipe slice. Queries without numeric markers keep filters.
	numeric []numericFilterStage
	// pre are the pipes ahead of a stage that filters on name_extracted labels: the value of each from the first
	// parser that extracted it.
	pre [][]logsql.Pipe
	// bases are the labels whose name_extracted rename the filters read; each json or logfmt parser unpacks their
	// keys into scratch fields.
	bases []string
	// reserved are the reserved fields a comparison reads the stream tag of (reservedLeaf), deleted at the end;
	// guards keep the streams with the tag a stage of one such comparison needs (reservedGuard).
	reserved []string
	guards   []logsql.FilterExpr
	// numericFlags are the scratch fields of the numeric comparisons' guards, deleted at the end.
	numericFlags []string
}

type numericFilterStage struct {
	filter, conversionError logsql.FilterExpr
	// pipes flag the rows the stage's comparison reads the long way and then mark among them the rows Loki fails to
	// convert (numericGuardedFilters): every guard first, then every mark (leafBuilder.numericStagePipes).
	pipes []logsql.Pipe
}

func (f *filterStages) initFilters(n int, numeric bool) {
	if f.filters == nil && f.numeric == nil {
		if numeric {
			f.numeric = make([]numericFilterStage, n)
		} else {
			f.filters = make([]logsql.FilterExpr, n)
		}
	}
}

func (f filterStages) filter(i int) logsql.FilterExpr {
	if len(f.numeric) > 0 {
		return f.numeric[i].filter
	}
	return f.filters[i]
}

// checkLabelFilterExpr names the construct of the first leaf the lowering does not write, "" when it writes all.
func checkLabelFilterExpr(e *logql.LabelFilterExpr, prof Profile) string {
	if !e.IsLeaf() {
		if c := checkLabelFilterExpr(e.Left, prof); c != "" {
			return c
		}
		return checkLabelFilterExpr(e.Right, prof)
	}
	if e.Kind == logql.LabelFilterValueNone {
		return "LogSelect label filter value"
	}
	label := translate.SanitizeFieldIdentifier(e.Name)
	switch label {
	case "":
		return "LogSelect label filter name"
	case "detected_level", "service_name":
		return "LogSelect label filter " + label
	case "extract":
		// The string translator reads `extract ="x"` as its own pass-through extract pipe (for queries it
		// translated before), not as a filter.
		return "LogSelect label filter extract name"
	}
	if prof.Label != nil {
		translated := prof.Label(label)
		if strings.Contains(translated, translate.ParsedKeySep) {
			return "LogSelect label filter parsed keys"
		}
		if translate.SanitizeFieldIdentifier(translated) == "" {
			return "LogSelect label filter name"
		}
	}
	if e.Kind == logql.LabelFilterValueIP && !strings.HasSuffix(e.Leaf, `ip("`+e.Value+`")`) {
		return "LogSelect label filter ip form"
	}
	if !translate.KnownLabelFilterCmp(e.Cmp) {
		return "LogSelect label filter operator"
	}
	return ""
}

// leafBuilder builds the filter of a label filter leaf: the label translation and capabilities of the profile,
// and whether a json or logfmt parser came before the stage (the leaf then names a sanitized parsed key). bad is
// the construct of the first leaf it cannot write, "" while it writes all.
type leafBuilder struct {
	// spellings is the profile's StoredSpellings; existsAll makes an existence check after a parser in a log query read
	// every spelling too (a metric keeps the first key, the shape the single-field fast paths read).
	spellings, existsAll bool

	label func(string) string
	caps  logsql.Capabilities
	// parsed is whether a parser of any kind came before the stage; keyParsed whether a json or logfmt parser
	// did (only those name the keys a sanitized label can be stored under).
	parsed, keyParsed bool
	// names are the labels the regexp and pattern stages before the stage define.
	names definedNames
	// aliases are the labels the json stages before the label filter define.
	aliases []jsonAlias
	// sv are the stream labels the query reads after a parser, which the filters read from their scratch copies.
	sv []string
	// keyParsers are the json and logfmt stages before the stage; bases the labels whose name_extracted rename the
	// filters read, stageBases those of the stage; streamCopied is whether _stream was copied aside for them.
	keyParsers   int
	bases        []string
	stageBases   []string
	streamCopied bool
	bad          string
	// staged is whether a stage that can define, rename or remove a label (changesLabels) came before the stage;
	// reserved the reserved fields a comparison read the tag of so far, stageReserved those first read by the stage.
	staged                  bool
	reserved, stageReserved []string
	numericError            logsql.FilterExpr
	numericErrorMode        bool
	// numericFlag is the guard field of the stage being built, numericGuards the guard pipes its comparison wrote, one
	// per field the label is read from (a sanitized name's key alternatives).
	numericFlag   string
	numericGuards []logsql.Pipe
	// numericClassifies are the pipes that mark the flagged rows Loki fails to convert (numericGuardedFilters), one per
	// field, and numericFields those fields.
	numericClassifies []logsql.PipeFormat
	numericFields     []string
	// aliasField is the profile's AliasField.
	aliasField func(string) string
}

// labelFilter is the filter of a label filter stage that checkLabelFilters accepted: the leaf, or the and/or
// tree of leaves in parentheses, each translated like a stand-alone stage (translateLabelFilterExpr).
func labelFilter(e *logql.LabelFilterExpr, lb *leafBuilder) logsql.FilterExpr {
	if e.IsLeaf() {
		return lb.leaf(e)
	}
	var operands []logsql.FilterExpr
	collectLabelFilter(e, e.Op, &operands, lb)
	var tree logsql.FilterExpr
	for i, o := range operands {
		switch {
		case i == 0:
			tree = o
		case e.Op == logql.LabelFilterOr:
			tree = logsql.OrExpr{Left: tree, Right: o, Lower: true}
		default:
			tree = logsql.AndExpr{Left: tree, Right: o, Lower: true}
		}
	}
	return logsql.Group{Expr: tree}
}

// collectLabelFilter flattens a chain of one operator, parenthesizing a leaf that holds a top-level space and a
// nested chain of the other operator (LabelFilterExpr.Render).
func collectLabelFilter(e *logql.LabelFilterExpr, op logql.LabelFilterOp, out *[]logsql.FilterExpr, lb *leafBuilder) {
	switch {
	case e.IsLeaf():
		f := lb.leaf(e)
		if translate.HasTopLevelSpace(f.String()) {
			f = logsql.Group{Expr: f}
		}
		*out = append(*out, f)
	case e.Op != op:
		*out = append(*out, labelFilter(e, lb))
	default:
		collectLabelFilter(e.Left, op, out, lb)
		collectLabelFilter(e.Right, op, out, lb)
	}
}

// leaf is the filter of one leaf: the one translateSingleLabelFilter writes, which names the sanitized keys a
// parser can have produced when a parser came before the stage (parsedLabelFilterLeaf).
func (lb *leafBuilder) leaf(e *logql.LabelFilterExpr) logsql.FilterExpr {
	field, reserved := reservedLeafField(e, lb.label)
	switch {
	case reserved && lb.staged && logsql.ReservedFieldName(field):
		// After a stage a lower-case name may be the stream tag or a key the stage wrote: the translator's.
		if lb.bad == "" {
			lb.bad = reservedAfterStageConstruct
		}
		return logsql.Wildcard{}
	case reserved && !lb.staged:
		return lb.reservedLeaf(field, e)
	case lb.parsed:
		f, c := lb.parsedLeaf(e)
		if c != "" && lb.bad == "" {
			lb.bad = c
		}
		return f
	}
	if keys := lb.storedSpellingKeys(e, field); keys != nil {
		return storedSpellingLeaf(e, keys, lb.caps)
	}
	return fieldFilterLeaf(e, field, lb.caps)
}

// labelFilterLeaf is translateSingleLabelFilter's generic path for one leaf: the label named like the selector
// names it, quoted where LogsQL needs it (logsql.QuoteFieldName), and the filter translate.LabelFilterLeaf builds for
// its value.
func labelFilterLeaf(e *logql.LabelFilterExpr, labelFn func(string) string, caps logsql.Capabilities) logsql.FilterExpr {
	label := translate.SanitizeFieldIdentifier(e.Name)
	if labelFn != nil {
		label = translate.SanitizeFieldIdentifier(labelFn(label))
	}
	return fieldFilterLeaf(e, label, caps)
}

// fieldFilterLeaf is labelFilterLeaf for the field the leaf's label translates to.
func fieldFilterLeaf(e *logql.LabelFilterExpr, label string, caps logsql.Capabilities) logsql.FilterExpr {
	// A dot or a hyphen, a keyword, or a rune VictoriaLogs does not join into a word: quoted.
	label = logsql.QuoteFieldName(label)
	f, _ := translate.LabelFilterLeaf(label, e.Cmp, e.Value, e.Kind == logql.LabelFilterValueIP, caps) // the operator is known
	return f
}

// Construct is the kind of the node at the top of a plan, the unit the shadow
// harness counts delegations by: LogSelect, RangeAgg, VectorAgg, Rank, BinOp,
// LabelReplace, VectorLit, Scalar or Opaque.
func Construct(n queryplan.Node) string {
	switch n.(type) {
	case *queryplan.LogSelect:
		return "LogSelect"
	case *queryplan.RangeAgg:
		return "RangeAgg"
	case *queryplan.VectorAgg:
		return "VectorAgg"
	case *queryplan.Rank:
		return "Rank"
	case *queryplan.BinOp:
		return "BinOp"
	case *queryplan.LabelReplace:
		return "LabelReplace"
	case *queryplan.VectorLit:
		return "VectorLit"
	case *queryplan.Scalar:
		return "Scalar"
	case *queryplan.Opaque:
		return "Opaque"
	}
	return strings.TrimPrefix(fmt.Sprintf("%T", n), "*queryplan.")
}
