package lower

import (
	"slices"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The series of a range function over an unwrapped label after a json or logfmt parser with no keep: Loki puts
// every sample in the series of the labels its line ends with, the stream's and every key the parser extracts, less
// the unwrapped one (queryplan.SeriesLabels: a dynamic identity). Two lines are one series when they agree on all of
// those, so the identity is a property of the data, not of the query: a line with a key of its own (a request id)
// is a series of its own, and lines that differ only in the unwrapped value are one.
//
// VictoriaLogs groups by named fields only, so the lowering names the identity: it unpacks the line a second time
// under a prefix of its own, deletes the unwrapped key (every spelling the parser can give the label), writes the
// prefixed fields, the stored level fields and the stream as one canonical value (sorted by name, the empty ones left
// out: set_stream_fields, so lines that hold the same keys in another order are one series, as in Loki) and hashes it. The stats then group by that hash, as they group by
// the labels a keep leaves (keptIdentity): a value per series, then the vector aggregation over the series. The
// string translator groups these by the stream and each line instead, so the proxy serves them from the lowering
// (DynamicUnwrapIdentity).
//
// After an extraction list of plain keys (`| logfmt amount, route`, `| json amount`) the labels a line ends with are
// known from the query: the listed ones (an absent key is an empty value, one series with the lines that hold it
// empty). The stats then group by the stream, its stored level fields and the listed labels as the query's own
// unpack wrote them (listedStored), with no second unpack and no hash: VictoriaLogs reads each line once.

// dynamicSeriesField is the field that holds the hash of a line's parsed labels less the unwrapped one.
const dynamicSeriesField = "__lvp_sid"

// dynamicPrefix is the prefix the second unpack writes the parsed labels under.
const dynamicPrefix = "__lvp_p_"

// dynamicPacked are the fields the series hash reads: the parsed labels, the structured metadata a series holds in
// Loki that VictoriaLogs stores as fields of the row (the level the proxy reads, and detected_level) and the stream,
// so the hash alone names a series.
var dynamicPacked = []string{dynamicPrefix + "*", "level", translate.DetectedLevelLabel, "_stream"}

// dynamicSeries is the series identity of a dynamic identity, as the stats group by it: the hash, which holds the
// stream.
var dynamicSeries = []string{dynamicSeriesField}

// DynamicUnwrapIdentity reports a range function over an unwrapped label under one vector aggregation (sum, max, min
// or avg, by labels or none) whose series are the stream and every label a json or logfmt parser extracts, of every
// key or of an extraction list of plain keys (no keep, no drop, nothing that changes the line or the labels by their
// values): the queries whose series identity the
// lowering writes from the data (the top of this file). The functions are the ones taken per series that the outer
// aggregation then folds: avg, max, min, stddev, stdvar, first and last over time (first and last keep the row of the
// earliest or the latest time per series; quantile_over_time and rate_counter need each series' samples, which
// VictoriaLogs' stats cannot give without a row per series).
func DynamicUnwrapIdentity(p *queryplan.Plan) bool {
	va, ok := p.Root.(*queryplan.VectorAgg)
	if !ok {
		return false
	}
	ra, ok := va.In.(*queryplan.RangeAgg)
	if !ok {
		return false
	}
	_, ok = dynamicIdentity(va, ra)
	return ok
}

// ListedUnwrapIdentity reports a query DynamicUnwrapIdentity names whose parser is an extraction list: its series are
// the stream, its stored level fields and the labels the list names, which the stats group by as fields of the row
// (listedStored), so the window evaluator can merge each series' step buckets on a range longer than the step.
func ListedUnwrapIdentity(p *queryplan.Plan) bool {
	va, ok := p.Root.(*queryplan.VectorAgg)
	if !ok {
		return false
	}
	ra, ok := va.In.(*queryplan.RangeAgg)
	if !ok {
		return false
	}
	parser, ok := dynamicIdentity(va, ra)
	return ok && parser.Fields != nil
}

// DynamicIdentityAhead reports a plan DynamicUnwrapIdentity names of a parser of every key (not an extraction list,
// not a fold of rows: foldsRows) whose series hash the lowering writes before the unwrap gate (Profile IdentityAhead) with the gate still ending the pipes before the first stats pipe, the text the
// window evaluator reads: not an unwrapped label named like a reserved VictoriaLogs field in another case, whose gate
// the lowering writes in the outbound guard's form (logsql.GuardReservedFieldCase), which no gate split reads.
func DynamicIdentityAhead(p *queryplan.Plan) bool {
	if !DynamicUnwrapIdentity(p) || ListedUnwrapIdentity(p) {
		return false
	}
	va := p.Root.(*queryplan.VectorAgg)
	ra := va.In.(*queryplan.RangeAgg)
	if foldsRows(va.Op, ra.Op) {
		// No hash: the aggregation reads the rows of its groups.
		return false
	}
	for _, st := range ra.In.Stages {
		if u, ok := st.(*queryplan.Unwrap); ok {
			return !logsql.ReservedFieldNameOtherCase(u.Label)
		}
	}
	return false
}

// dynamicIdentity is the parser of a query DynamicUnwrapIdentity names, ok false for any other.
func dynamicIdentity(va *queryplan.VectorAgg, ra *queryplan.RangeAgg) (parser *queryplan.Parse, ok bool) {
	switch va.Op {
	case logql.VectorSum, logql.VectorMax, logql.VectorMin, logql.VectorAvg:
	default:
		return nil, false
	}
	if va.By != nil && va.By.Without {
		return nil, false
	}
	return dynamicRangeIdentity(ra)
}

// dynamicRangeIdentity is the parser of a range function whose series are a dynamic identity (the stream and every key
// a json or logfmt parser extracts, or an extraction list's plain keys, less the unwrapped label): the part of
// dynamicIdentity that reads the range aggregation alone. The sum over time is not one: under a vector aggregation the
// sums of the series add up whatever their identity, so its stats group by the aggregation's labels.
func dynamicRangeIdentity(ra *queryplan.RangeAgg) (parser *queryplan.Parse, ok bool) {
	switch ra.Op {
	case logql.RangeAvgOverTime, logql.RangeMaxOverTime, logql.RangeMinOverTime, logql.RangeStddevOverTime,
		logql.RangeStdvarOverTime, logql.RangeFirstOverTime, logql.RangeLastOverTime:
	default:
		return nil, false
	}
	return parsedRangeIdentity(ra)
}

// parsedRangeIdentity is dynamicRangeIdentity without the function: the parser of a range aggregation with no grouping
// whose stages are line and label filters, one json or logfmt parser of every key or of an extraction list of plain
// keys, and the unwrap.
func parsedRangeIdentity(ra *queryplan.RangeAgg) (parser *queryplan.Parse, ok bool) {
	if ra.By != nil || ra.In == nil {
		return nil, false
	}
	var unwrap *queryplan.Unwrap
	for _, st := range ra.In.Stages {
		switch st := st.(type) {
		case *queryplan.LineFilter, *queryplan.LabelFilter:
		case *queryplan.Parse:
			// One parser, of every key or of an extraction list of plain keys: the second unpack reads what it read.
			if parser != nil || st.Param != "" && st.Fields == nil || st.Strict || st.KeepEmpty ||
				st.Type != logql.ParserJSON && st.Type != logql.ParserLogfmt || !plainExtraction(st) {
				return nil, false
			}
			parser = st
		case *queryplan.Unwrap:
			if unwrap != nil || parser == nil {
				return nil, false
			}
			unwrap = st
		default:
			// A keep, a drop, a format, a decolorize: the labels or the line the unpack reads are not the parser's.
			return nil, false
		}
	}
	if unwrap == nil || unwrap.Label == "" {
		return nil, false
	}
	if parser.Fields != nil {
		// An extraction list: Loki's series are the stream and the labels it names (an empty value too), less the
		// unwrapped one (parsedSeriesLabels; a name that is a stream label or a level is read otherwise).
		var buf [8]string
		if _, ok := appendParsedSeriesLabels(buf[:0], ra.In, unwrap.Label); !ok {
			return nil, false
		}
	}
	out := queryplan.SeriesLabels(ra.In.Stages)
	if !out.Dynamic || out.Kept || out.Opaque || len(out.Dropped) > 0 {
		return nil, false
	}
	return parser, true
}

// RootDynamicUnwrapIdentity reports a range function at the root of the plan (no vector aggregation, no range
// grouping) whose series are the dynamic identity of a parser of every key (dynamicRangeIdentity) and whose function
// keeps a partial aggregate per bucket the proxy merges into Loki's windows: sum, avg, stddev, stdvar, first, last, max
// and min over time. An extraction list's identity is not named: it keeps the series the proxy reads for it today. The
// lowering writes the identity as Profile RootIdentity asks.
func RootDynamicUnwrapIdentity(p *queryplan.Plan) bool {
	ra, ok := p.Root.(*queryplan.RangeAgg)
	if !ok {
		return false
	}
	_, ok = rootIdentityParser(ra)
	return ok
}

// PlainSumExtraction reports a JSON or logfmt list of plain keys that includes the unwrapped label.
// Only these lists can be replayed as top-level fields on the conversion check's rejected line.
func PlainSumExtraction(st *queryplan.Parse, label string) bool {
	if st == nil || len(st.Fields) == 0 || st.Strict || st.KeepEmpty ||
		st.Type != logql.ParserJSON && st.Type != logql.ParserLogfmt || !plainExtraction(st) {
		return false
	}
	for _, f := range st.Fields {
		if f.Name == label {
			return true
		}
	}
	return false
}

// listedSumConversion reports a direct list and unwrap for which a cached 200 may now be a conversion error.
func listedSumConversion(ra *queryplan.RangeAgg) bool {
	if ra.In == nil || ra.By != nil || len(ra.In.Stages) != 2 {
		return false
	}
	parser, _ := ra.In.Stages[0].(*queryplan.Parse)
	uw, ok := ra.In.Stages[1].(*queryplan.Unwrap)
	return ok && PlainSumExtraction(parser, uw.Label)
}

// WritesRootSumIdentity reports a sum whose cached answers predate the series identity fix for a full parser
// (issue 2072), a function over an extraction list of plain keys (whose series carry the listed labels, empty for a
// line without the key) or conversion error confirmation for a plain extraction list. A binary operation, a ranking or
// label_replace can expose the same result. Vector aggregations keep their grouped stats.
func WritesRootSumIdentity(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node) bool
	walk = func(n queryplan.Node) bool {
		switch n := n.(type) {
		case *queryplan.RangeAgg:
			parser, ok := rootIdentityParser(n)
			// A list names its labels for every function the merge serves: the series of a line without a listed key
			// carry it empty, which the answers cached before did not.
			return ok && (n.Op == logql.RangeSumOverTime || parser.Fields != nil) || n.Op == logql.RangeSumOverTime && listedSumConversion(n)
		case *queryplan.BinOp:
			return walk(n.L) || walk(n.R)
		case *queryplan.Rank:
			return walk(n.In)
		case *queryplan.LabelReplace:
			return walk(n.In)
		}
		return false
	}
	return walk(p.Root)
}

// RootSumOperand reports the operand of a ranking (topk, bottomk, sort, sort_desc) or a label_replace that is a sum
// over time whose series are the root dynamic identity, under label_replace calls: the handlers evaluate it as a query
// of its own, so it names Loki's series, and the ranking keeps Loki's.
func RootSumOperand(n queryplan.Node) bool {
	for {
		switch v := n.(type) {
		case *queryplan.LabelReplace:
			n = v.In
		case *queryplan.RangeAgg:
			_, ok := rootIdentityParser(v)
			return ok && v.Op == logql.RangeSumOverTime
		default:
			return false
		}
	}
}

// rootIdentityParser is the parser of a range aggregation whose series are a root dynamic identity.
func rootIdentityParser(ra *queryplan.RangeAgg) (*queryplan.Parse, bool) {
	switch ra.Op {
	case logql.RangeSumOverTime, logql.RangeAvgOverTime, logql.RangeStddevOverTime, logql.RangeStdvarOverTime,
		logql.RangeFirstOverTime, logql.RangeLastOverTime, logql.RangeMaxOverTime, logql.RangeMinOverTime:
	default:
		return nil, false
	}
	parser, ok := parsedRangeIdentity(ra)
	if !ok {
		return nil, false
	}
	if parser.Fields != nil {
		// stddev and stdvar over a list keep the evaluator they had: the bucket deviations are not Loki's digits
		// (semantics/unwrap-exact-digits-other-shapes).
		if ra.Op == logql.RangeStddevOverTime || ra.Op == logql.RangeStdvarOverTime {
			return nil, false
		}
		label := unwrapStage(ra.In).Label
		if !listsLabel(parser, label) {
			// The unwrapped label is not one the list extracts: every line fails the conversion, which the handlers answer.
			return nil, false
		}
		if len(parser.Fields) == 1 {
			// A list of the unwrapped label alone leaves the stream and its level fields as the series: the stats
			// read or the listed read the handlers take for it, which names no stored field of the rows
			// (semantics/unwrap-listed-plain-key-long-window).
			return nil, false
		}
	}
	return parser, true
}

// RootListIdentity reports a root identity (RootDynamicUnwrapIdentity) whose parser is an extraction list.
func RootListIdentity(p *queryplan.Plan) bool {
	ra, ok := p.Root.(*queryplan.RangeAgg)
	if !ok {
		return false
	}
	parser, ok := rootIdentityParser(ra)
	return ok && parser.Fields != nil
}

// RootUnwrapLogfmtIdentity reports a root identity (RootDynamicUnwrapIdentity) whose parser is logfmt of every key.
func RootUnwrapLogfmtIdentity(p *queryplan.Plan) bool {
	ra, ok := p.Root.(*queryplan.RangeAgg)
	if !ok {
		return false
	}
	parser, ok := rootIdentityParser(ra)
	return ok && parser.Fields == nil && parser.Type == logql.ParserLogfmt
}

// listsLabel reports an extraction list that names label.
func listsLabel(parser *queryplan.Parse, label string) bool {
	for _, f := range parser.Fields {
		if f.Name == label {
			return true
		}
	}
	return false
}

// dynamicIdentityPipes are the pipes that write the series hash of each row (the top of this file): the line
// unpacked under dynamicPrefix, every spelling of the unwrapped label deleted, the rest packed and hashed. They are
// written as one text from the typed pipes.
func dynamicIdentityPipes(parser *queryplan.Parse, label string) string {
	return dynamicHashPipes(parser, label) + dynamicRenumber
}

// dynamicHashPipes are dynamicIdentityPipes up to the hash: the second unpack, the deletion of every spelling of the
// unwrapped label, the canonical value of the series and the hash.
func dynamicHashPipes(parser *queryplan.Parse, label string) string {
	return dynamicUnpackPipes(parser, label) + dynamicPackHash
}

// dynamicKeyPipes are dynamicHashPipes without the hash: the series field holds the canonical value itself, which
// the proxy reads the labels of a root series back from (Profile RootIdentity).
func dynamicKeyPipes(parser *queryplan.Parse, label string) string {
	return dynamicUnpackPipes(parser, label) + dynamicPackKey
}

// dynamicUnpackPipes are the pipes the identity starts with: the line unpacked a second time under the identity's
// prefix and every spelling of the unwrapped label deleted.
func dynamicUnpackPipes(parser *queryplan.Parse, label string) string {
	unpack := dynamicUnpackJSON
	if parser.Type == logql.ParserLogfmt {
		unpack = dynamicUnpackLogfmt
	}
	if parser.Fields != nil {
		// An extraction list reads the keys it names and no others: a series is the stream and those labels.
		names := make([]string, len(parser.Fields))
		for i, f := range parser.Fields {
			names[i] = f.Name
		}
		if parser.Type == logql.ParserLogfmt {
			unpack = logsql.PipeUnpackLogfmt{From: "_msg", Fields: names, ResultPrefix: dynamicPrefix}.String()
		} else {
			unpack = logsql.PipeUnpackJSON{From: "_msg", Fields: names, ResultPrefix: dynamicPrefix}.String()
		}
	}
	return unpack + " " + dynamicDeleteLabel(label)
}

// dynamicDeleteLabel is the pipe of the identity that deletes every spelling of the unwrapped label under the
// identity's prefix.
func dynamicDeleteLabel(label string) string {
	spellings := translate.ParsedKeyVariants(label)
	deleted := make([]string, len(spellings))
	for i, sp := range spellings {
		deleted[i] = logsql.QuoteFieldName(dynamicPrefix + sp)
	}
	return logsql.PipeDelete{Labels: deleted}.String()
}

// UnwrapLookupBase is base, a read's query up to its unwrap gate, without the series identity the lowering of p
// writes ahead of that gate (Profile IdentityAhead: the window evaluator's reads). The unwrap conversion check reads
// the rows the gate flags from base and reads each one again as stored, by its _stream_id; the identity's
// set_stream_fields blanks _stream_id and the rename moves _stream away, so a flagged row read through it cannot be
// read again and Loki's conversion error was lost (#2210). The identity's pipes only write fields (none filters a row),
// so the base without them flags the same rows. Only the identity's own text is cut, as the lowering wrote it from
// the plan: the whole identity, or, in a folded read's base (SeriesFoldBase, whose prefixed unpack the query's own
// unpack became), the deletion of the unwrapped label and the hash after it. Any other base is returned as it is.
func UnwrapLookupBase(p *queryplan.Plan, base string) string {
	if p == nil || !strings.HasSuffix(base, dynamicPackHash) {
		return base
	}
	out := base
	var walk func(n queryplan.Node) bool
	walk = func(n queryplan.Node) bool {
		switch n := n.(type) {
		case *queryplan.VectorAgg:
			ra, ok := n.In.(*queryplan.RangeAgg)
			if !ok {
				return walk(n.In)
			}
			parser, ok := dynamicIdentity(n, ra)
			if !ok || parser.Fields != nil || foldsRows(n.Op, ra.Op) {
				return false
			}
			label := unwrapStage(ra.In).Label
			if whole := " " + dynamicHashPipes(parser, label); strings.HasSuffix(base, whole) {
				out = strings.TrimSuffix(base, whole)
				return true
			}
			if tail := " " + dynamicDeleteLabel(label) + dynamicPackHash; strings.HasSuffix(base, tail) {
				out = strings.TrimSuffix(base, tail)
				return true
			}
			return false
		case *queryplan.Rank:
			return walk(n.In)
		case *queryplan.LabelReplace:
			return walk(n.In)
		case *queryplan.BinOp:
			return walk(n.L) || walk(n.R)
		}
		return false
	}
	walk(p.Root)
	return out
}

// The fixed pipes of dynamicIdentityPipes: the second unpack of each parser, the canonical value and its hash, and
// the unwrapped value read again as a number. The canonical value is set_stream_fields' (VictoriaLogs v1.49 and
// later): the fields sorted by name, each name="quoted value", the empty ones left out. pack_json wrote the fields in
// the order of the block's columns, which is the order the line's keys come in (unpack_json and unpack_logfmt start a
// block for each sequence of keys), so lines that hold the same keys in another order hashed as two series.
// set_stream_fields writes the value into _stream (and blanks _stream_id), which the rename moves to the series
// field: no pipe after the identity reads _stream or _stream_id (TestDynamicIdentityLeavesNoStreamReader). Keeping
// them in copies and putting them back cost VictoriaLogs 3-19% more per row; this form costs no more than pack_json. After the unpack VictoriaLogs holds the value math wrote as text, and its stats read
// such text with a parser that refuses an infinity and any number longer than 27 characters (1e25, 1e-30, 1e308):
// avg, sum and stddev then answer NaN. The math pipe gives the stats a number again.
var (
	rootSaveStreamID    = logsql.PipeCopy{Pairs: [][2]string{{"_stream_id", "__lvp_stream_id"}}}.String()
	rootRestoreStreamID = logsql.PipeCopy{Pairs: [][2]string{{"__lvp_stream_id", "_stream_id"}}}.String() + " " +
		logsql.PipeDelete{Labels: []string{"__lvp_stream_id"}}.String()
	dynamicUnpackJSON   = logsql.PipeUnpackJSON{From: "_msg", ResultPrefix: dynamicPrefix}.String()
	dynamicUnpackLogfmt = logsql.PipeUnpackLogfmt{From: "_msg", ResultPrefix: dynamicPrefix}.String()
	dynamicPackKey      = " " + logsql.PipeSetStreamFields{Fields: dynamicPacked}.String() + " " +
		logsql.PipeRename{Pairs: [][2]string{{"_stream", dynamicSeriesField}}}.String()
	dynamicPackHash = dynamicPackKey + " " + logsql.PipeHash{Fields: []string{dynamicSeriesField}, Result: dynamicSeriesField}.String()
	dynamicRenumber = " " + logsql.PipeMath{Expr: translate.UnwrapValueAlias, Alias: translate.UnwrapValueAlias}.String()
)

// dynamicInnerNumber reads each series' value (the inner stats' text) as a number for the outer aggregation, for the
// reason dynamicPackHash reads the unwrapped value again: an outer sum or avg over "+Inf" or "1e308" written out
// answers NaN, or leaves the series out.
var dynamicInnerNumber = logsql.PipeMath{Expr: "__lvp_inner", Alias: "__lvp_inner"}.String()

// withDynamicIdentity sets the series identity of q to the dynamic identity of the query, when it has one and no
// keep decided it. After a parser of every key the identity pipes go first, before any stats. After an extraction
// list the labels of a series are known from the query (listedStored and the listed labels), and the stats group by them as the parser
// left them: no second unpack and no hash.
//
// ahead (Profile IdentityAhead) writes the hash of a parser of every key before the unwrap gate instead (q.ahead), so
// the gate ends the pipes before the first stats pipe: the window evaluator reads that pipe and its gate, takes the
// function per series and per anchored bucket and merges the windows of a range longer than the step itself. The
// gate's math then writes the unwrapped value last, so it is not read again.
func (q *unwrapQuery) withDynamicIdentity(va *queryplan.VectorAgg, ra *queryplan.RangeAgg, label string, clause []string, ahead bool) {
	if q.keptSet {
		return
	}
	parser, ok := dynamicIdentity(va, ra)
	if !ok {
		return
	}
	if foldsRows(va.Op, ra.Op) {
		// No identity: the aggregation reads the rows of its groups (foldsRows).
		q.rows, q.rowsListed = true, parser.Fields != nil
		if q.rowsListed {
			q.rowsUnpack = listedClause(parser, label, clause)
		}
		return
	}
	if parser.Fields != nil {
		// The stored fields, then the listed labels; a list of the unwrapped label alone shares listedStored (its
		// capacity is its length: an append copies it).
		kept := listedStored[:len(listedStored):len(listedStored)]
		if len(parser.Fields) > 1 || parser.Fields[0].Name != label {
			kept, _ = appendParsedSeriesLabels(append(make([]string, 0, len(listedStored)+len(parser.Fields)), listedStored...), ra.In, label)
		}
		q.kept, q.keptSet, q.listed, q.clause = kept, true, true, clause
		return
	}
	if ahead {
		q.ahead = " " + dynamicHashPipes(parser, label)
	} else {
		q.pipes = append(q.pipes, dynamicIdentityPipes(parser, label))
	}
	q.kept, q.keptSet, q.dynamic = dynamicSeries, true, true
}

// withRootIdentity sets the series identity of q to the root dynamic identity (Profile RootIdentity): the canonical
// value of the stream, the level fields and every parsed label less the unwrapped one, written before the unwrap gate,
// and the chain that gives each row its detected_level as Loki's ingest does (the series carry it as a label).
func (q *unwrapQuery) withRootIdentity(ra *queryplan.RangeAgg, label string) {
	if q.keptSet {
		return
	}
	parser, ok := rootIdentityParser(ra)
	if !ok {
		return
	}
	// set_stream_fields drops the row's _stream_id, which the unwrap error check reads a flagged row back by: it is
	// kept in a field of its own across the pipe and written back after it.
	if parser.Fields != nil && parser.Type == logql.ParserJSON {
		q.rootJSONList = make([]string, len(parser.Fields))
		for i, f := range parser.Fields {
			q.rootJSONList[i] = f.Name
		}
	}
	q.ahead = " " + rootSaveStreamID + " " + dynamicKeyPipes(parser, label) + " " + rootRestoreStreamID
	q.kept, q.keptSet, q.dynamic, q.chain = dynamicSeries, true, true, true
}

// listedStored are the fields of a row the series identity of an extraction list groups by before the labels the list
// names less the unwrapped one (which the query's own unpack wrote): the stream, and the structured metadata a series
// holds in Loki that VictoriaLogs stores as fields of the row, the level the proxy reads and detected_level, as stored
// (the fields the series hash of a bare parser packs). Lines without a listed key group under its empty value, as Loki
// puts them in one series. detected_level is named here, not left to unwrapQuery.stats, which adds it after the stream
// and level together with the chain that derives it: the identity reads it as stored, and only a clause naming it
// derives it.
var listedStored = []string{"_stream", "level", translate.DetectedLevelLabel}

// listedUnpack are the labels the query's bare logfmt unpack reads under an extraction list's identity besides the
// unwrapped one: the listed ones (q.kept less listedStored), the only keys the list extracts. The labels of the clause
// and the stored level fields are not read from the line: Loki reads them from the stream and its metadata.
func (q *unwrapQuery) listedUnpack() []string {
	return q.kept[len(listedStored):]
}

// WritesDynamicUnwrapIdentity reports a plan with, at any depth, a vector aggregation over a range function whose
// series are the dynamic identity of a parser (DynamicUnwrapIdentity's shape): the lowering writes that identity
// wherever it stands, where the string translator writes the stream (and each line). The proxy serves only the
// shapes DynamicUnwrapIdentity names; the shadows hold every such plan to Loki (the Loki differentials), not to the
// translator.
func WritesDynamicUnwrapIdentity(p *queryplan.Plan) bool {
	var walk func(n queryplan.Node) bool
	walk = func(n queryplan.Node) bool {
		switch n := n.(type) {
		case *queryplan.VectorAgg:
			if ra, ok := n.In.(*queryplan.RangeAgg); ok {
				_, dyn := dynamicIdentity(n, ra)
				return dyn
			}
			return walk(n.In)
		case *queryplan.Rank:
			return walk(n.In)
		case *queryplan.LabelReplace:
			return walk(n.In)
		case *queryplan.BinOp:
			return walk(n.L) || walk(n.R)
		}
		return false
	}
	return walk(p.Root)
}

// withoutDynamicSeries is by less the field of the dynamic identity (the series hash).
func withoutDynamicSeries(by []string) []string {
	out := make([]string, 0, len(by))
	for _, f := range by {
		if f != dynamicSeriesField {
			out = append(out, f)
		}
	}
	return out
}

// plainExtraction reports a parser of every key, or a json or logfmt extraction list whose entries each read the key
// of their own name (`| logfmt amount, route`, `| json amount`): the second unpack of the identity reads those keys
// under the names the labels have. An alias (`| json a="amount"`, `| logfmt a=amount`) or a json path is read
// otherwise and leaves the series to the stream.
func plainExtraction(st *queryplan.Parse) bool {
	for _, f := range st.Fields {
		// A name of the proxy's own fields (`_stream`, `_msg`) is not grouped by as the list's label.
		if f.Expression != f.Name || !plainIdent(f.Name) || f.Name[0] == '_' {
			return false
		}
	}
	return true
}

// foldsRows reports a vector aggregation over a range function whose value over the series of a group is the
// function over the group's rows: the maximum of the series' maxima is the maximum of all their samples, and the
// minimum of their minima the minimum. Such a query needs no series identity: one stats pipe by the clause is exact,
// whatever the series are.
func foldsRows(vop logql.VectorOp, fn logql.RangeOp) bool {
	return vop == logql.VectorMax && fn == logql.RangeMaxOverTime || vop == logql.VectorMin && fn == logql.RangeMinOverTime
}

// listedClause are the labels of the clause that the extraction list of parser names, less the unwrapped one: the
// clause labels the query's unpack must read from the line (the others are the stream's). nil when there are none.
func listedClause(parser *queryplan.Parse, unwrapped string, clause []string) []string {
	var out []string
	for _, l := range clause {
		if l == unwrapped || slices.Contains(out, l) {
			continue
		}
		for _, f := range parser.Fields {
			if f.Name == l {
				out = append(out, l)
				break
			}
		}
	}
	return out
}
