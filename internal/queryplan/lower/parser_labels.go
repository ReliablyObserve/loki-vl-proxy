package lower

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The labels a metric query reads out of its parsers. The string translator takes three things from the text of the
// query that the plan has as typed data:
//
//   - the labels a stats pipe groups by or aggregates that a json or logfmt parser produced under their sanitized
//     name (http.method and http-method are both http_method): the pipes ahead of the stats give the label the
//     value of each spelling (keyPipes, translate.ParsedKeyPipesText);
//   - the series of a `without` fold over a parser: the stream plus the labels the parsers name (parsedSeriesLabels);
//   - the series of a rate, and of the one value per series of count, min, max and avg, behind a trailing keep: the
//     labels the keep leaves (trailingKeepLabels).
//
// What the translator decides by searching the printed query for the label (` as <label>` or `<label>` in the text:
// a label the query defines itself) is read from the printed log query the same way (metricLog.has).

// Constructs delegated by this file. The collision rename of a label named under `_extracted` reuses the scratch
// fields a label filter on the same label already computed (the translator finds them by position in its text), and
// a resolved label that a label filter checks for existence has that filter moved behind the key pipes: where the
// first such text is not in the printed pipes (the client's quoted text, or the stream-label restore), the
// translator edits text the lowering does not hold, and the query is left to it. A label filter or a drop after the
// parser, under a label the lowering resolves, is written like any other stage: the lowering costs no more
// allocations than the translator on those shapes (TestParserLabelsLoweringAllocatesNoMoreThanTheTranslator).
const (
	extractedConstruct = " parser extracted label"
	existsConstruct    = " parser label filter"
)

// keyed is the pipes keyPipes writes: the text, each pipe after a blank, and whether one of them is a copy pipe.
type keyed struct {
	text   string
	copies bool
}

// keyPipes are the pipes the string translator writes between the log query and a stats pipe that groups by `by`
// and aggregates arg (the unwrapped label, or the field the stats function reads; "" for none): for every grouping
// label that may be a sanitized parser key, one pipe per other spelling of the key; for a label named under
// `_extracted` the collision-rename pipes; the existence checks on the resolved labels moved behind them; then the
// filter that drops the lines without the aggregated label when it is resolved or a copy pipe defines it. owner is
// the aggregation, for the name of a delegation; again says a second stats pipe that resolves its labels follows
// (the final sum of a rate). The log query is returned without the existence checks the pipes carry on. It reads
// nothing when the log query has no json or logfmt unpack.
func (m metricLog) keyPipes(by []string, fn logsql.StatsFunc, arg, owner string, again bool) (keyed, error) {
	if !m.unpacked() {
		return keyed{}, nil
	}
	// A grouping field that holds an alias's stream label (-field-mapping-label-mode alias and both) reads, on an
	// entry whose stream lacks it, the parsed key of the alias's name, as Loki's label of that name does.
	aliases := m.aliasCoalesce(by)
	// A count of one label behind its existence check keeps the exact key the field breakdown of Grafana Drilldown
	// relies on. A rate sums that count by the same label next, which then resolves it in the middle of the query.
	if _, count := fn.(logsql.Count); count && len(by) == 1 && m.breakdownShape(by[0]) {
		if again && aliases == "" {
			return keyed{}, &NotLoweredError{Construct: owner + existsConstruct}
		}
		if aliases == "" {
			return keyed{}, nil
		}
	}
	var labelBuf [6]string
	labels := labelBuf[:0]
	for _, l := range by {
		labels = m.addResolvable(labels, l)
	}
	labels = m.addResolvable(labels, arg)
	// The aggregated label of a stats function is dropped when empty if a pipe resolved it or a copy defined it.
	filterArg := arg != "" && (slices.Contains(labels, arg) || m.holdsCopy() && m.hasJoined(asPipe, arg, ""))
	if len(labels) == 0 && !filterArg {
		return keyed{text: aliases}, nil
	}
	var b strings.Builder
	b.Grow(len(labels)*192 + 64 + len(aliases))
	b.WriteString(aliases)
	copies := false
	var bases, extracted []string
	for _, l := range labels {
		translate.ParsedKeyPipesText(&b, l)
		if m.firstWins && m.unpacks == 1 && m.logfmtMask == 1 && !strings.HasSuffix(l, translate.ExtractedSuffix) {
			if pipes, ok := FirstWinsPipes(l); ok {
				b.WriteString(pipes)
			}
		}
		if base, ok := strings.CutSuffix(l, translate.ExtractedSuffix); ok && base != "" {
			bases, extracted = append(bases, base), append(extracted, l)
		}
	}
	if len(bases) > 0 {
		var err error
		if copies, err = m.extractedPipes(&b, bases, extracted, owner); err != nil {
			return keyed{}, err
		}
	}
	// An existence check on a resolved label, anywhere in the printed query (a label filter after the parser is
	// delegated above; quoted text can spell one), is moved by the translator behind the key pipes.
	for _, l := range labels {
		if m.hasJoined(existsHead, l, existsTail) {
			return keyed{}, &NotLoweredError{Construct: owner + existsConstruct}
		}
	}
	if filterArg {
		b.WriteString(existsHead)
		b.WriteString(arg)
		b.WriteString(anyTail)
	}
	return keyed{text: b.String(), copies: copies}, nil
}

// aliasCoalesce is the pipes that fill each grouping field holding an alias's stream label from the parsed key of
// the alias's name where the entry's stream lacks the field (Profile FieldAlias); "" without such a field.
func (m metricLog) aliasCoalesce(by []string) string {
	if m.fieldAlias == nil {
		return ""
	}
	var b strings.Builder
	for _, field := range by {
		alias := m.fieldAlias(field)
		if alias == "" {
			continue
		}
		b.WriteByte(' ')
		b.WriteString(logsql.PipeFormat{
			If:          logsql.NotExpr{Expr: logsql.FieldFilter{Field: translate.LogsQLFieldName(field), Op: logsql.FieldOpAny}},
			Template:    "<" + alias + ">",
			ResultField: translate.LogsQLFieldName(field),
		}.String())
	}
	return b.String()
}

// addResolvable appends label to labels when it is a name, not there yet, that the translator resolves.
func (m metricLog) addResolvable(labels []string, label string) []string {
	if label == "" || slices.Contains(labels, label) || !m.resolvable(label) {
		return labels
	}
	return append(labels, label)
}

// asPipe is how a pipe names its result in the printed query.
const asPipe = " as "

// extractedPipes writes the collision-rename pipes of the labels named under `_extracted` (bases are the names
// before the suffix) and reports whether one is a copy pipe. The scratch fields of a filter on the label, and
// quoted text that spells an unpack pipe or more unpacks than are told apart, leave the query to the translator.
func (m metricLog) extractedPipes(b *strings.Builder, bases, labels []string, owner string) (copies bool, err error) {
	for _, base := range bases {
		// A filter on the label scratched it already and deleted the scratch fields after itself: the string
		// translator reuses them, which the lowering writes only for a profile with alias functions, where it
		// unpacks the key again (the translator's answer is not Loki's there).
		if m.hasJoined(asPipe, translate.ExtractedScratch+"_"+base, "") && m.aliasField == nil {
			return false, &NotLoweredError{Construct: owner + extractedConstruct}
		}
	}
	if int(m.unpacks) != m.unpackTexts() || m.unpacks > 8 {
		return false, &NotLoweredError{Construct: owner + extractedConstruct}
	}
	// The unpack pipes the translator finds in its text are the plain ones.
	var logfmt []bool
	for i := uint8(0); i < m.unpacks; i++ {
		if m.bareMask&(1<<i) != 0 {
			logfmt = append(logfmt, m.logfmtMask&(1<<i) != 0)
		}
	}
	var aliases func(string) []string
	if m.aliasField != nil {
		aliases = func(base string) []string { return aliasFieldList(m.aliasField, base) }
	}
	return translate.ExtractedStatsTextAliased(b, logfmt, bases, labels, aliases), nil
}

// The texts keyPipes writes, taken from the typed pipes: the head of a filter pipe (` | filter `) and the tails of
// an existence check (`:!""`) and of a field that has any value (`:*`).
var (
	existsHead = " " + strings.TrimSuffix(logsql.PipeFilter{Expr: logsql.FieldFilter{Field: "x", Op: logsql.FieldOpAny}}.String(), "x:*")
	existsTail = strings.TrimPrefix(logsql.FieldFilter{Field: "x", Op: logsql.FieldOpNotExact}.String(), "x")
	anyTail    = strings.TrimPrefix(logsql.FieldFilter{Field: "x", Op: logsql.FieldOpAny}.String(), "x")
)

// hasJoined reports whether the printed log query holds prefix+mid+suffix, without building it.
func (m metricLog) hasJoined(prefix, mid, suffix string) bool {
	return containsJoined(m.head, prefix, mid, suffix) || containsJoined(m.restore, prefix, mid, suffix) || containsJoined(m.pipes, prefix, mid, suffix)
}

// containsJoined reports whether s holds prefix+mid+suffix (prefix is not empty).
func containsJoined(s, prefix, mid, suffix string) bool {
	for from := 0; ; {
		i := strings.Index(s[from:], prefix)
		if i < 0 {
			return false
		}
		from += i + len(prefix)
		if rest := s[from:]; strings.HasPrefix(rest, mid) && strings.HasPrefix(rest[len(mid):], suffix) {
			return true
		}
	}
}

// deleteErrors are the pipes that delete the error labels, as the translator's Drilldown rewrite reads them.
var deleteErrors = [...]string{
	"",
	" " + logsql.PipeDelete{Labels: []string{"__error__"}}.String(),
	" " + logsql.PipeDelete{Labels: []string{"__error__", "__error_details__"}}.String(),
	" " + logsql.PipeDelete{Labels: []string{"__error__"}}.String() + ",__error_details__",
}

// breakdownShape reports whether the printed log query ends in a json or logfmt unpack (and the delete of the error
// labels), then an existence check on the label, the shape of the field breakdown of Grafana Drilldown, which the
// translator leaves as it is.
func (m metricLog) breakdownShape(label string) bool {
	if label == "" || (label[0] < 'a' || label[0] > 'z') && (label[0] < 'A' || label[0] > 'Z') {
		return false
	}
	rest, ok := strings.CutSuffix(m.pipes, existsHead+label+existsTail)
	if !ok {
		return false
	}
	for _, d := range deleteErrors {
		if r, ok := strings.CutSuffix(rest, d); ok && (strings.HasSuffix(r, bareUnpackJSON) || strings.HasSuffix(r, bareUnpackLogfmt)) {
			return true
		}
	}
	return false
}

// unpackPrefix is how a json or logfmt unpack pipe starts in the printed query ("| unpack_"), taken from the typed pipe.
var unpackPrefix = strings.TrimSuffix(logsql.PipeUnpackJSON{}.String(), "json")

// unpackTexts counts the unpack pipes in the printed log query, quoted text included.
func (m metricLog) unpackTexts() int {
	return strings.Count(m.head, unpackPrefix) + strings.Count(m.restore, unpackPrefix) + strings.Count(m.pipes, unpackPrefix)
}

// copyPipe is how a copy pipe starts in the printed query ("| copy "), taken from the typed pipe.
var copyPipe = strings.TrimSuffix(logsql.PipeCopy{Pairs: [][2]string{{"a", "b"}}}.String(), "a as b")

// holdsCopy reports whether the printed log query holds a copy pipe (a stored stream value, a json expression).
func (m metricLog) holdsCopy() bool { return m.has(copyPipe) }

// resolvable reports whether the translator looks for the label under the other spellings of a parser key: a
// candidate (translate.ParsedLabelCandidate) the printed query does not define itself.
func (m metricLog) resolvable(label string) bool {
	return translate.ParsedLabelCandidate(label) && !m.hasJoined(asPipe, label, "") && !m.hasJoined("<", label, ">")
}

// statArg is the field a stats function reads, the way the translator reads it out of the function's text
// (`sum_len(_msg)`); "" for a function that reads none.
func statArg(fn logsql.StatsFunc) string {
	if f, ok := fn.(logsql.SumLen); ok {
		return f.Field
	}
	return ""
}

// firstBy appends the grouping fields of the first stats pipe of pipes to dst.
func firstBy(dst []string, pipes []logsql.Pipe) []string {
	for _, p := range pipes {
		if st, ok := p.(logsql.PipeStats); ok {
			for _, k := range st.By {
				dst = append(dst, k.Field)
			}
			return dst
		}
	}
	return dst
}

// trailingKeepLabels are the labels a keep stage leaves to tell the series of every sample apart (the series
// identity queryplan.SeriesLabels reads): the keep has no matcher, no parser, label_format or drop follows it, and
// an unwrap after it takes its label out of the sample. Loki deletes every label a keep does not name, so the series
// that keep the same labels are one. Every keep of the query names only plain labels and has no matcher, as the
// string translator reads keeps. unwrapped says the function reads the unwrapped value: for one that does not
// (absent_over_time written with an unwrap) a pipeline with an unwrap stage decides nothing, as before. ok is false
// when the keep decides nothing: the series are then the stream (and its level). A keep that leaves no label (only
// error labels, or only the unwrapped one) leaves none (kept is empty, ok is true).
func trailingKeepLabels(sel *queryplan.LogSelect, unwrapped bool) (kept []string, ok bool) {
	unwrapAfter, keeps := false, false
	for _, st := range sel.Stages {
		if _, isUnwrap := st.(*queryplan.Unwrap); isUnwrap {
			unwrapAfter = true
		}
		k, isKeep := st.(*queryplan.Keep)
		if !isKeep {
			continue
		}
		unwrapAfter, keeps = false, true
		if len(k.Matchers) > 0 {
			return nil, false
		}
		for _, l := range k.Labels {
			if !bareIdentifier(l) {
				return nil, false
			}
		}
	}
	if !keeps || unwrapAfter && !unwrapped {
		return nil, false
	}
	out := queryplan.SeriesLabels(sel.Stages)
	if kept, ok = out.KeptIdentity(); !ok || len(out.Dropped) > 0 {
		return nil, false
	}
	return kept, true
}

// bareIdentifier reports whether s is a label name made of letters, digits and underscores, as the translator reads
// the names of a keep.
func bareIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			return false
		}
	}
	return true
}

var (
	jsonPlainPath = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$`)
	patternName   = regexp.MustCompile(`<([A-Za-z][A-Za-z0-9_]*)>`)
)

// parsedSeriesLabels are the labels the parser stages of the log query add to a Loki series, less the unwrapped
// one, and whether that set is known (translator parsedSeriesLabels). A Loki series is the stream labels plus the
// labels its parsers extracted, so when every parser names the keys it extracts (`| logfmt amount, route`, a
// regexp with named groups, a pattern's captures) the series of a stream is told apart by those labels alone. A
// bare json or logfmt extracts every key of every line, a stage that creates, renames or removes labels
// (label_format, drop, keep, unpack) changes the identity in ways this does not follow, and a name that collides
// with a label the proxy derives (level, detected_level, service_name) or with a label of the stream selector
// (which Loki renames `<key>_extracted`) is read differently: for those the set is not known. The stages after an
// unwrap are not read.
func parsedSeriesLabels(sel *queryplan.LogSelect, unwrap string) (labels []string, ok bool) {
	return appendParsedSeriesLabels(nil, sel, unwrap)
}

// appendParsedSeriesLabels is parsedSeriesLabels appending the labels to dst, which it returns.
func appendParsedSeriesLabels(dst []string, sel *queryplan.LogSelect, unwrap string) (labels []string, ok bool) {
	labels, start := dst, len(dst)
	stages := sel.Stages
	for i, st := range stages {
		var names []string
		switch st := st.(type) {
		case *queryplan.LineFilter:
			// The translator's reading of the text glues a negative line filter to the stage before it.
			if i > 0 && (st.Op == logql.LineFilterExcludes || st.Op == logql.LineFilterExcludeRe || st.Op == logql.LineFilterExcludePat) {
				if _, isParse := stages[i-1].(*queryplan.Parse); isParse {
					return nil, false
				}
			}
			if st.Op == logql.LineFilterExcludePat {
				return nil, false
			}
			continue
		case *queryplan.LineFormat, *queryplan.Decolorize, *queryplan.LabelFilter:
			continue
		case *queryplan.Unwrap:
			return labels, true
		case *queryplan.Parse:
			if st.Type == logql.ParserJSON || st.Type == logql.ParserLogfmt {
				// The names of a list are read from the stage: no slice of them is built.
				if !fieldListKnown(st) {
					return nil, false
				}
				for _, f := range st.Fields {
					if labels, ok = addSeriesLabel(labels, start, f.Name, sel, unwrap); !ok {
						return nil, false
					}
				}
				continue
			}
			var known bool
			if names, known = parserLabels(st); !known {
				return nil, false
			}
		default:
			return nil, false
		}
		for _, name := range names {
			if labels, ok = addSeriesLabel(labels, start, name, sel, unwrap); !ok {
				return nil, false
			}
		}
	}
	return labels, true
}

// addSeriesLabel appends a parsed label to the labels of appendParsedSeriesLabels (those from start on), once; ok is
// false for a name that makes the set unknown.
func addSeriesLabel(labels []string, start int, name string, sel *queryplan.LogSelect, unwrap string) ([]string, bool) {
	switch {
	case name == "" || name == unwrap:
	case name == "level" || name == translate.DetectedLevelLabel || name == "service_name":
		return nil, false
	case selectorHas(sel, name):
		// A parsed key that is also a stream label becomes `<key>_extracted` on Loki: the name the grouping would
		// give the series is not the one Loki gives it.
		return nil, false
	case !slices.Contains(labels[start:], name):
		labels = append(labels, name)
	}
	return labels, true
}

func selectorHas(sel *queryplan.LogSelect, name string) bool {
	for _, m := range sel.Matchers {
		if m.Name == name {
			return true
		}
	}
	return false
}

// fieldListKnown reports a json or logfmt stage whose list names the labels it extracts: false for a bare parser,
// which extracts every key, for a flag, and for an alias the translator does not follow (a logfmt alias, a json path
// with an index or bracket).
func fieldListKnown(st *queryplan.Parse) bool {
	if len(st.Fields) == 0 || st.Strict || st.KeepEmpty {
		return false
	}
	logfmt := st.Type == logql.ParserLogfmt
	for _, f := range st.Fields {
		if !plainIdent(f.Name) {
			return false
		}
		if logfmt && f.Expression != f.Name || logfmt && strings.Contains(st.Param, "=") {
			return false
		}
		if !logfmt && f.Expression != f.Name && !jsonPlainPath.MatchString(f.Expression) {
			return false
		}
	}
	return true
}

// parserLabels are the labels a regexp or pattern parser stage names (its captures); known is false for any other
// stage. A json or logfmt list is read from the stage itself (fieldListKnown, appendParsedSeriesLabels).
func parserLabels(st *queryplan.Parse) (names []string, known bool) {
	switch st.Type {
	case logql.ParserRegexp:
		re, err := regexp.Compile(st.Param)
		if err != nil {
			return nil, false
		}
		return re.SubexpNames(), true
	case logql.ParserPattern:
		for _, m := range patternName.FindAllStringSubmatch(st.Param, -1) {
			names = append(names, m[1])
		}
		return names, true
	}
	return nil, false
}

// seriesIdent are the grouping fields that tell the series of a rate, or the one value per series of count, min,
// max and avg, apart (the translator's seriesIdentityGrouping): the labels a trailing keep leaves, else for a
// `without` fold (fold) over a parser the stream and the labels it names, else the stream and its level (the
// stream alone behind a parser); unwrapped says the function reads the unwrapped value (trailingKeepLabels). owner
// names the delegation of a keep
// that leaves no label (an explicit `by ()`). It returns nil for the default identity (seriesIdentity).
func seriesIdent(sel *queryplan.LogSelect, parser, fold, unwrapped bool, owner string, prof Profile) ([]string, error) {
	if kept, ok := trailingKeepLabels(sel, unwrapped); ok {
		by := translate.NormalizeByLabels(kept, prof.Label)
		if len(kept) == 0 && unwrapStage(sel) != nil {
			// A keep of the unwrapped label alone: one series, the samples of every line.
			return []string{}, nil
		}
		if len(by) == 0 {
			return nil, &NotLoweredError{Construct: owner + " keep identity"}
		}
		return by, nil
	}
	if parser && fold {
		unwrap := ""
		if u := unwrapStage(sel); u != nil {
			unwrap = u.Label
		}
		if labels, ok := parsedSeriesLabels(sel, unwrap); ok {
			return translate.JoinByLabels([]string{"_stream"}, labels), nil
		}
	}
	return nil, nil
}

// groupKeys are the grouping keys of fields.
func groupKeys(fields []string) []logsql.GroupKey {
	keys := make([]logsql.GroupKey, len(fields))
	for i, f := range fields {
		keys[i] = logsql.GroupKey{Field: f}
	}
	return keys
}

// quoteField is a field name as the string translator writes it in a fields list: quoted when it holds a dot or a
// hyphen.
func quoteField(name string) string {
	if strings.ContainsAny(name, ".-") {
		return strconv.Quote(name)
	}
	return name
}
