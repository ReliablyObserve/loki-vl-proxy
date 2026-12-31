package lower

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The dirty-row screen of the logfmt series identity. The identity of a bare `| logfmt` metric is the stream, its
// stored level fields and every key Loki's logfmt parser extracts from the line. VictoriaLogs' unpack_logfmt reads
// most lines as Loki does and some differently (a key given twice: Loki keeps the first value, VictoriaLogs the last;
// an apostrophe-quoted value; a quote that never closes; a tab between pairs; `=` inside a bare value; a key that
// starts with a quote). The screen marks every row VictoriaLogs may read differently, in the same scan that groups the
// clean rows, so only the marked rows are read again with Loki's reader.
//
// A row is marked when:
//   - the unpacked keys packed back (pack_logfmt, the prefix removed) are neither the line itself nor the line with its
//     runs of spaces made one and its leading and trailing spaces dropped (logfmtIdentitySpaced: both readers read
//     past the spaces between pairs): a dropped duplicate, a changed quoting, two spaces inside a quoted value all
//     make the two differ, which no regexp can see (RE2 has no backreferences for a repeated key);
//   - or the line holds what packing back leaves as it was: a control byte or a tab (Loki splits pairs on any byte up
//     to the space), a token that opens with a quote (a quoted key), U+FFFD, a line that opens with `{`, the screen's
//     own prefix (logfmtIdentityHazard);
//   - or, outside the quoted values, `=` inside a bare value (`k=v=w`, `a==`: pack_logfmt does not quote `=`)
//     (logfmtIdentityBareEquals). An `=` inside a quoted value (a URL's query) is read alike by both readers, and so
//     is not a hazard. Only a quote right after `=` opens a quoted value; a quoted value that never closes ends the
//     reading there, and needs no term of its own: packing back always closes the quotes it writes, so such a line is
//     never its packed keys (the first term marks it).
//
// False positives (a clean row marked) cost a raw read; a false negative would be a wrong series. The screen is held to
// Loki's own answers over a hostile line table on VictoriaLogs v1.49 and v1.56 (TestLogfmtIdentityScreenMatchesLoki).

// The line read of the logfmt series identity. Where the selected rows store no field beyond the line, its time, its
// stream and the level fields (the proxy's listings prove it before either read), a row's Loki series is a function
// of four values alone: the stream, the stored level, the stored detected_level and the line. The line read groups the
// rows by those four (LogfmtIdentityLineStats) and the proxy names each group once with Loki's logfmt reader, so no
// row is unpacked and no row is screened: every line is read as Loki reads it. Its cost is a group per distinct line
// of a bucket: the identity's own where a line is its pairs, far more where many lines name one series (text without
// pairs). LogfmtIdentityLineBound counts the distinct lines of the window first, bounded, and a window with more than
// the budget is read with the screen instead.

// LogfmtIdentityLineFields are the fields the line read groups by: every field a row's series can depend on once the
// selection stores no other.
var LogfmtIdentityLineFields = []string{"_stream", "level", "detected_level", "_msg"}

// LogfmtIdentityLineStats are the pipes of the line read: the rows of each stream, stored level fields and line.
// The bytes functions read the same: a group's bytes are its rows times its line's length.
func LogfmtIdentityLineStats() []logsql.Pipe {
	by := make([]logsql.GroupKey, len(LogfmtIdentityLineFields))
	for i, f := range LogfmtIdentityLineFields {
		by[i] = logsql.GroupKey{Field: f}
	}
	return []logsql.Pipe{logsql.PipeStats{By: by, Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}}}
}

// LogfmtIdentityLineBoundAlias names the line bound's answer.
const LogfmtIdentityLineBoundAlias = "n"

// LogfmtIdentityLineBound are the pipes that count the distinct groups of the line read (LogfmtIdentityLineFields)
// over a window, counting no further than budget+1: an answer above budget is a window the line read does not take,
// and VictoriaLogs keeps no more than budget+1 values to tell it.
func LogfmtIdentityLineBound(budget int) []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{
		Func:  logsql.CountUniq{Field: strings.Join(LogfmtIdentityLineFields, ", "), Limit: budget + 1},
		Alias: LogfmtIdentityLineBoundAlias,
	}}}}
}

// LogfmtIdentityLineBoundByHour are the pipes of LogfmtIdentityLineBound read per hour of _time: one count a hour, each
// counted no further than budget+1.
func LogfmtIdentityLineBoundByHour(budget int) []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeStats{
		By: []logsql.GroupKey{{Field: "_time", Bucket: "1h"}},
		Funcs: []logsql.StatsFuncAlias{{
			Func:  logsql.CountUniq{Field: strings.Join(LogfmtIdentityLineFields, ", "), Limit: budget + 1},
			Alias: LogfmtIdentityLineBoundAlias,
		}},
	}}
}

// LogfmtIdentityDistinctLines are the pipes that list the distinct lines of a window, one row each: a --strict
// query whose lines Loki's strict reader rejects none of is read as the query without the flag. Read after the line
// bound, so it lists no more lines than the line read has groups.
func LogfmtIdentityDistinctLines() []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeStats{By: []logsql.GroupKey{{Field: "_msg"}}, Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}}}
}

// LogfmtIdentityDistinctLinesBounded is LogfmtIdentityDistinctLines read beside the line bound, not after it: it lists
// no more than limit+1 lines, so a window past the limit costs a list of limit+1 rows (which the bound decides over), not
// the window's distinct lines.
func LogfmtIdentityDistinctLinesBounded(limit int) []logsql.Pipe {
	return append(LogfmtIdentityDistinctLines(), logsql.PipeLimit{N: limit + 1})
}

// The flag screen of a window past the line bound. A line Loki's `| logfmt` reads alike with its flags and without
// them is one of a plain shape: spaces (any byte up to the space), then tokens apart by spaces, each a key of printable
// ASCII other than `=` and `"`, alone or followed by `=` and a bare value of the same bytes or a quoted value of ASCII
// without a quote or a backslash. --strict rejects no such line, and its pairs are the bare reader's; under
// --keep-empty a line is plain when every key has a non-empty value (a key alone, `a=` and `a=""` are the keys only
// --keep-empty writes). Both regexps hold one-byte classes of ASCII only, which VictoriaLogs reads in one pass
// (no class holds the Kelvin sign, logfmtIdentityBareEquals). A line of any other shape is a candidate, which the
// proxy reads with Loki's reader: no plain line is read otherwise by a flag (TestLogfmtFlagCandidatesHoldEveryLine).
const (
	logfmtStrictPlainLine    = `^[\x00- ]*(?:[!#-<>-~]+(?:=(?:[!#-<>-~]+|"[\x00-!#-\[\]-\x7f]*")?)?(?:[\x00- ]+|$))*$`
	logfmtKeepEmptyPlainLine = `^[\x00- ]*(?:[!#-<>-~]+=(?:[!#-<>-~]+|"[\x00-!#-\[\]-\x7f]+")(?:[\x00- ]+|$))*$`
)

// LogfmtKeyWitness is the filter of the lines a bare `| logfmt` may name a label from. The reader writes a label only
// for a key followed by `=` and a value that is not empty: a key written alone, or with an empty value, adds none. A
// window without a line holding `=` is one whose parser adds no label to any series, so its series are the stream's
// and the stored fields' alone.
func LogfmtKeyWitness() logsql.FilterExpr {
	return logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: "="}
}

// LogfmtFlagCandidateAlias names the candidate bound's answer and the time of a listed candidate line.
const LogfmtFlagCandidateAlias = "n"

// LogfmtFlagCandidates is the filter of a window's lines the logfmt flags may read otherwise than the bare reader: the
// lines not of the plain shape (--keep-empty's when keepEmpty, --strict's alone otherwise).
func LogfmtFlagCandidates(keepEmpty bool) logsql.FilterExpr {
	plain := logfmtStrictPlainLine
	if keepEmpty {
		plain = logfmtKeepEmptyPlainLine
	}
	return logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: plain, Negate: true}
}

// LogfmtKeepEmptyGroupCandidates is the filter of the lines on which `| logfmt --keep-empty` may give a grouping
// label of groups another value than the bare reader does: a line holding one of the names followed by `=` and a
// quote, a space or the end, or by a space or the end alone (a key written without a value, which --keep-empty writes
// as an empty label and the bare reader skips). A sum by groups reads no other label, so a window without such a line
// is the sum without the flag. ok is false when a name is not one only its own key is written as (letters and digits,
// a letter first).
func LogfmtKeepEmptyGroupCandidates(groups []string) (logsql.FilterExpr, bool) {
	if len(groups) == 0 {
		return nil, false
	}
	any := make(logsql.AnyOf, 0, len(groups))
	for _, g := range groups {
		if g == "" {
			return nil, false
		}
		for i := 0; i < len(g); i++ {
			c := g[i]
			letter := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
			if digit := c >= '0' && c <= '9'; !letter && (!digit || i == 0) {
				return nil, false
			}
		}
		any = append(any, logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: g + `(?:=(?:"|[\x00- ]|$)|[\x00- ]|$)`})
	}
	return any, true
}

// LogfmtFlagCandidateBound counts the distinct candidate groups of a window (the line read's fields,
// LogfmtIdentityLineFields: a row's labels are a function of them) no further than budget+1.
func LogfmtFlagCandidateBound(budget int) []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{
		Func:  logsql.CountUniq{Field: strings.Join(LogfmtIdentityLineFields, ", "), Limit: budget + 1},
		Alias: LogfmtFlagCandidateAlias,
	}}}}
}

// LogfmtFlagCandidateFirstAlias names the time of the newest candidate row, read beside the bound's count.
const LogfmtFlagCandidateFirstAlias = "t"

// LogfmtFlagCandidateOldestAlias names the time of the oldest candidate row, read beside it: a window that ends before the
// newest row and starts after the oldest still holds one of the two ends only when it holds that end, so both are kept.
const LogfmtFlagCandidateOldestAlias = "t0"

// LogfmtFlagCandidateBoundFirst is LogfmtFlagCandidateBound that also reads the time of the window's newest candidate
// row in the same read: a window that holds one is read by the exact routes, and that time lets a later window that
// holds the same row know it without counting again.
func LogfmtFlagCandidateBoundFirst(budget int) []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{
		{Func: logsql.CountUniq{Field: strings.Join(LogfmtIdentityLineFields, ", "), Limit: budget + 1}, Alias: LogfmtFlagCandidateAlias},
		{Func: logsql.Max{Field: "_time"}, Alias: LogfmtFlagCandidateFirstAlias},
		{Func: logsql.Min{Field: "_time"}, Alias: LogfmtFlagCandidateOldestAlias},
	}}}
}

// LogfmtFlagCandidateLines lists the distinct candidate groups of a window with the time of each one's first row.
func LogfmtFlagCandidateLines() []logsql.Pipe {
	by := make([]logsql.GroupKey, len(LogfmtIdentityLineFields))
	for i, f := range LogfmtIdentityLineFields {
		by[i] = logsql.GroupKey{Field: f}
	}
	return []logsql.Pipe{logsql.PipeStats{By: by, Funcs: []logsql.StatsFuncAlias{{
		Func: logsql.Min{Field: "_time"}, Alias: LogfmtFlagCandidateAlias,
	}, {Func: logsql.Max{Field: "_time"}, Alias: LogfmtFlagCandidateFirstAlias}}}}
}

// LogfmtFlagCandidateRows are a window's first n candidate rows in time order, with the fields a row's labels are
// read from: the earliest rows a window of more candidate groups than the bound is screened with.
func LogfmtFlagCandidateRows(n int) []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeSort{By: []logsql.SortField{{Field: "_time"}}, Limit: n},
		logsql.PipeFields{Labels: append([]string{"_time"}, LogfmtIdentityLineFields...)},
	}
}

// LogfmtIdentityLineCount counts the lines of each bucket of a stats_query_range read: an upper bound of the series a
// window's entries can name (one per line at most), which sizes the spans an aggregation's operand is read in.
func LogfmtIdentityLineCount() []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}}}
}

// LogfmtIdentityDirtyField is the field the screen writes "1" into for a row VictoriaLogs may read differently.
const LogfmtIdentityDirtyField = "__lvp_d"

// logfmtIdentityRepack holds the unpacked keys packed back, the prefix removed.
const logfmtIdentityRepack = "__lvp_r"

// logfmtIdentityHazard is the part of the screen that reads the line alone, bytes wherever they are: a control byte,
// a tab or U+FFFD (a byte that is not UTF-8 too: the regexp reads it as U+FFFD), a quote that opens the line or
// follows a space, a line that opens with `{` after spaces, the screen's own prefix. One filter each: VictoriaLogs
// reads the prefix, the substrings and the one-class and anchored regexps far faster than one regexp of alternatives,
// which it runs over every byte of every line (twice the stats read's time on plain lines).
var logfmtIdentityHazard = logsql.AnyOf{
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `[\x00-\x1f\x7f\x{FFFD}]`},
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpExactPrefix, Value: `"`},
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpSubstring, Value: ` "`},
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `^ *\{`},
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpSubstring, Value: dynamicPrefix},
}

// logfmtIdentityBareEquals is `=` inside a bare value, outside the quoted values. It reads a line up to a byte outside
// its quoted values: bytes other than a quote or `=`, each with the quotes after it (bytes of a bare value, as are
// quotes that open the line), and `=` with the quoted value it opens and the quotes after that (escapes read as both
// readers read them); only a quote right after `=` opens a value, so the reading is the one way to the byte. Then `=`,
// bytes other than a space or a quote, and `=`.
//
// The screen sends it in two spellings that together read exactly these lines (logfmtIdentityBareEqualsTerm). The
// regexps' negated classes leave out U+212A, the Kelvin sign: VictoriaLogs prints each regexp's tree several times
// while it simplifies it, and Go's printer walks every rune of a class that holds the letters looking for a case fold
// that leaves the class. A class holding every rune but a space and a quote has none, so each print walks all of
// Unicode: about 7 ms a class, some 22 ms for this term on every read, the whole of a short read's time. K folds to the
// Kelvin sign, so a class without it stops at the first letters. A line without the sign is read by the classes alone
// (logfmtIdentityBareEqualsNoFold, with the cheap scan logfmtIdentityBareEqualsAny before it); a line with it is read
// again by logfmtIdentityBareEqualsFold, which reads the sign in its own branch wherever a class would have read it
// (a run of it, so the parser does not merge it back into the class). Each class is followed by the same repetition,
// so the branch reads the same lines as the class with the sign in it (TestLogfmtIdentityScreenTerms).
const (
	logfmtIdentityFoldBreak        = "K"
	logfmtIdentityBareEqualsAny    = `=[^ "\x{212A}]*=`
	logfmtIdentityBareEqualsNoFold = `(?s)^"*(?:=(?:"(?:[^"\\\x{212A}]|\\.)*""*)?|[^"=\x{212A}]"*)*` +
		logfmtIdentityBareEqualsAny
	logfmtIdentityBareEqualsFold = `(?s)^"*(?:=(?:"(?:[^"\\\x{212A}]|\x{212A}+|\\.)*""*)?|(?:[^"=\x{212A}]|\x{212A}+)"*)*` +
		`=(?:[^ "\x{212A}]|\x{212A}+)*=`
)

// logfmtIdentityBareEqualsTerm marks a line with `=` inside a bare value (logfmtIdentityBareEquals).
var logfmtIdentityBareEqualsTerm = logsql.AnyOf{
	logsql.AllOf{
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: logfmtIdentityBareEqualsAny},
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: logfmtIdentityBareEqualsNoFold},
	},
	logsql.AllOf{
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpSubstring, Value: logfmtIdentityFoldBreak},
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: logfmtIdentityBareEqualsFold},
	},
}

// logfmtIdentitySpaced holds the line with its runs of spaces made one and its leading and trailing spaces dropped,
// for a row whose packed keys are not the line and whose line has such spaces.
const logfmtIdentitySpaced = "__lvp_m"

// logfmtIdentitySpaceRuns, replaced with its group, drops leading and trailing spaces and makes each run of spaces one.
const logfmtIdentitySpaceRuns = `^ +| +$| +( )`

// LogfmtIdentityDirty is the screen's filter: true for a row VictoriaLogs may read differently from Loki.
var LogfmtIdentityDirty logsql.FilterExpr = logsql.AnyOf{
	logsql.AllOf{
		logsql.FieldFilter{Field: logfmtIdentityRepack, Op: logsql.FieldOpEqField, Value: "_msg", Negate: true},
		logsql.Exclude{Expr: logsql.AllOf{
			logsql.FieldFilter{Field: logfmtIdentitySpaced, Op: logsql.FieldOpAny},
			logsql.FieldFilter{Field: logfmtIdentityRepack, Op: logsql.FieldOpEqField, Value: logfmtIdentitySpaced},
		}},
	},
	logfmtIdentityHazard,
	logfmtIdentityBareEqualsTerm,
}

// logfmtIdentitySpacing are the pipes that write logfmtIdentitySpaced for a row whose packed keys are not the line and
// whose line has a run of spaces or a leading or trailing space.
func logfmtIdentitySpacing() []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeFormat{Template: "<_msg>", ResultField: logfmtIdentitySpaced, If: logsql.AllOf{
			logsql.FieldFilter{Field: logfmtIdentityRepack, Op: logsql.FieldOpEqField, Value: "_msg", Negate: true},
			logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `  |^ | $`},
		}},
		logsql.PipeReplaceRegexp{Field: logfmtIdentitySpaced, Regex: logfmtIdentitySpaceRuns, Replacement: "$1",
			If: logsql.FieldFilter{Field: logfmtIdentitySpaced, Op: logsql.FieldOpAny}},
	}
}

// LogfmtIdentityScreenPipes are the pipes that unpack the line under the identity's prefix and mark the dirty rows.
// The identity's canonical value (dynamicKeyPipes' set_stream_fields) is written after them.
func LogfmtIdentityScreenPipes() []logsql.Pipe {
	spacing := logfmtIdentitySpacing()
	return []logsql.Pipe{
		logsql.PipeUnpackLogfmt{From: "_msg", ResultPrefix: dynamicPrefix},
		logsql.PipePackLogfmt{Fields: []string{dynamicPrefix + "*"}, ResultField: logfmtIdentityRepack},
		logsql.PipeReplace{Field: logfmtIdentityRepack, Old: dynamicPrefix, New: ""},
		spacing[0], spacing[1],
		logsql.PipeFormat{Template: "1", ResultField: LogfmtIdentityDirtyField, If: LogfmtIdentityDirty},
	}
}

// LogfmtIdentityKeyPipes write the canonical value of a row's series into the series field after the screen: the
// prefixed keys, the stored level fields and the stream, sorted by name, the empty ones left out.
func LogfmtIdentityKeyPipes() []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeSetStreamFields{Fields: dynamicPacked},
		logsql.PipeRename{Pairs: [][2]string{{"_stream", dynamicSeriesField}}},
	}
}

// RootLogfmtIdentity reports a log range function at the root of the plan (count_over_time, rate, bytes_over_time,
// bytes_rate) over a selector and one bare `| logfmt` stage (no extraction list, no flags) and nothing else: Loki's
// series are the stream, the stored metadata and every key the parser extracts from each line, which the identity
// route names from the canonical value of each row (LogfmtIdentityKeyPipes) after the dirty-row screen.
func RootLogfmtIdentity(p *queryplan.Plan) bool {
	if p == nil {
		return false
	}
	ra, ok := p.Root.(*queryplan.RangeAgg)
	if !ok {
		return false
	}
	parser, ok := logfmtIdentityParser(ra)
	return ok && !parser.Strict && !parser.KeepEmpty
}

// WithoutOverLogfmtIdentity reports vector aggregations (sum, avg, min, max, count) at the root whose innermost one,
// over a range function of RootLogfmtIdentity's shape, has a `without` clause. Loki groups such a clause by every label
// of its operand's series but the excluded ones, the keys the parser extracts included, so the operand is the
// identity's series, aggregated in the proxy; a stats read grouped by named fields cannot name keys it does not know.
// An innermost `by` clause names its labels: the aggregations above it read only those.
func WithoutOverLogfmtIdentity(p *queryplan.Plan) bool {
	if p == nil {
		return false
	}
	without := false
	n := p.Root
	for {
		v, ok := n.(*queryplan.VectorAgg)
		if !ok {
			break
		}
		switch v.Op {
		case logql.VectorSum, logql.VectorAvg, logql.VectorMin, logql.VectorMax, logql.VectorCount:
		default:
			return false
		}
		without = v.By != nil && v.By.Without // the innermost aggregation's clause, the one over the range function
		n = v.In
	}
	ra, ok := n.(*queryplan.RangeAgg)
	if !ok || !without {
		return false
	}
	parser, ok := logfmtIdentityParser(ra)
	return ok && !parser.Strict && !parser.KeepEmpty
}

// NestedWithoutOverLogfmtIdentity reports WithoutOverLogfmtIdentity's shape with at least one aggregation above the
// innermost `without` (`max by (path) (sum without (pod) (count_over_time(... | logfmt [1m])))`). Each level above
// folds the series of the level below it at each step alone, so a step of the answer is a function of its own window's
// lines: its settled steps are kept and merged under a route of their own, apart from a lone without's.
func NestedWithoutOverLogfmtIdentity(p *queryplan.Plan) bool {
	if !WithoutOverLogfmtIdentity(p) {
		return false
	}
	root, ok := p.Root.(*queryplan.VectorAgg)
	if !ok {
		return false
	}
	_, nested := root.In.(*queryplan.VectorAgg)
	return nested
}

// NestedWithoutStepsExact reports a NestedWithoutOverLogfmtIdentity shape whose every step is the same number whichever
// evaluator folds it: each level keeps whole numbers (a count, or a sum, max or min of counts or byte counts) or picks
// one of its operand's values (max, min), so no sum of fractions depends on the order of its terms (the innermost sum
// over a rate adds whole counts and divides once). The identity
// route's evaluators within and past the line ceiling then answer a step alike, and the steps of either merge; a sum
// or avg over a rate's fractions, or over an avg, keeps its steps per evaluator.
func NestedWithoutStepsExact(p *queryplan.Plan) bool {
	if !NestedWithoutOverLogfmtIdentity(p) {
		return false
	}
	var levels []*queryplan.VectorAgg
	n := p.Root
	for {
		v, ok := n.(*queryplan.VectorAgg)
		if !ok {
			break
		}
		levels = append(levels, v)
		n = v.In
	}
	ra := n.(*queryplan.RangeAgg)
	whole := ra.Op == logql.RangeCountOverTime || ra.Op == logql.RangeBytesOverTime
	for i := len(levels) - 1; i >= 0; i-- {
		switch levels[i].Op {
		case logql.VectorCount:
			whole = true
		case logql.VectorMax, logql.VectorMin:
		case logql.VectorSum:
			if !whole && i != len(levels)-1 {
				return false // a sum of fractions above the innermost level
			}
		case logql.VectorAvg:
			if !whole {
				return false // an average of fractions
			}
			whole = false
		}
	}
	return true
}

// SumByOverLogfmtIdentity reports vector aggregations (sum, avg, min, max, count) at the root whose innermost one is a
// `sum by` with labels over a range function of RootLogfmtIdentity's shape. Its stats read groups by the named labels
// (VictoriaLogs' unpack_logfmt reads them), which is Loki's series for every line the two readers read alike: the
// lines whose quoted value never closes are the ones they do not (LogfmtUnterminatedQuoteCandidates).
func SumByOverLogfmtIdentity(p *queryplan.Plan) bool {
	if p == nil {
		return false
	}
	var inner *queryplan.VectorAgg
	n := p.Root
	for {
		v, ok := n.(*queryplan.VectorAgg)
		if !ok {
			break
		}
		switch v.Op {
		case logql.VectorSum, logql.VectorAvg, logql.VectorMin, logql.VectorMax, logql.VectorCount:
		default:
			return false
		}
		inner = v // the innermost aggregation is the one over the range function
		n = v.In
	}
	ra, ok := n.(*queryplan.RangeAgg)
	if !ok || inner == nil || inner.Op != logql.VectorSum || inner.By == nil || inner.By.Without || len(inner.By.Labels) == 0 {
		return false
	}
	parser, ok := logfmtIdentityParser(ra)
	return ok && !parser.Strict && !parser.KeepEmpty
}

// logfmtIdentityParser is the one logfmt stage of a range function the identity reads (RootLogfmtIdentity's shape),
// with or without its flags.
func logfmtIdentityParser(ra *queryplan.RangeAgg) (*queryplan.Parse, bool) {
	if ra == nil || ra.By != nil || ra.In == nil {
		return nil, false
	}
	switch ra.Op {
	case logql.RangeCountOverTime, logql.RangeRate, logql.RangeBytesOverTime, logql.RangeBytesRate:
	default:
		return nil, false
	}
	if len(ra.In.Stages) != 1 {
		return nil, false
	}
	parser, ok := ra.In.Stages[0].(*queryplan.Parse)
	if !ok || parser.Type != logql.ParserLogfmt || parser.Param != "" || parser.Fields != nil {
		return nil, false
	}
	return parser, true
}

// LogfmtIdentityFlags is the flags (--strict, --keep-empty) the query as sent (sent, its plan) writes on the logfmt
// stage of leaf, a range function of RootLogfmtIdentity's shape read from the query without its flags: the range
// functions of sent with the identity's shape and leaf's function, range and matchers, and its offset (a handler that
// moved the offset into the request's time reads the leaf without it: then any offset). ok is false when no such
// function, or two that carry other flags, are found: which one leaf is cannot be told.
func LogfmtIdentityFlags(sent *queryplan.Plan, leaf *queryplan.RangeAgg) (strict, keepEmpty, ok bool) {
	if sent == nil || leaf == nil {
		return false, false, false
	}
	for _, anyOffset := range []bool{false, true} {
		found, agree := false, true
		eachRangeAgg(sent.Root, func(ra *queryplan.RangeAgg) {
			parser, shape := logfmtIdentityParser(ra)
			if !shape || !sameIdentityLeaf(ra, leaf, anyOffset) {
				return
			}
			if found && (parser.Strict != strict || parser.KeepEmpty != keepEmpty) {
				agree = false
			}
			found, strict, keepEmpty = true, parser.Strict, parser.KeepEmpty
		})
		if found {
			if !agree {
				return false, false, false
			}
			return strict, keepEmpty, true
		}
	}
	return false, false, false
}

// sameIdentityLeaf reports two range functions of the identity's shape that read the same rows the same way, flags
// aside, and the offset too with anyOffset.
func sameIdentityLeaf(a, b *queryplan.RangeAgg, anyOffset bool) bool {
	if a == nil || b == nil || a.In == nil || b.In == nil || a.Op != b.Op || a.Range != b.Range {
		return false
	}
	if !anyOffset && (a.Offset != b.Offset || a.HasOffset != b.HasOffset) {
		return false
	}
	if len(a.In.Matchers) != len(b.In.Matchers) {
		return false
	}
	for i := range a.In.Matchers {
		x, y := a.In.Matchers[i], b.In.Matchers[i]
		if x.Name != y.Name || x.Op != y.Op || x.Value != y.Value {
			return false
		}
	}
	return true
}

// eachRangeAgg calls f with every range function of n, at any depth.
func eachRangeAgg(n queryplan.Node, f func(*queryplan.RangeAgg)) {
	switch n := n.(type) {
	case *queryplan.RangeAgg:
		f(n)
	case *queryplan.VectorAgg:
		eachRangeAgg(n.In, f)
	case *queryplan.Rank:
		eachRangeAgg(n.In, f)
	case *queryplan.LabelReplace:
		eachRangeAgg(n.In, f)
	case *queryplan.BinOp:
		eachRangeAgg(n.L, f)
		eachRangeAgg(n.R, f)
	}
}

// LogfmtIdentityStreamField holds a row's stream in the identity's exact read, where the canonical value takes
// _stream's place.
const LogfmtIdentityStreamField = "__lvp_st"

// LogfmtIdentitySelector is the filter of the stream selector of a plan RootLogfmtIdentity reports, as the lowering
// writes it: the identity's own unpack reads the line under its prefix, so the query's parser is not written.
func LogfmtIdentitySelector(p *queryplan.Plan, prof Profile) (logsql.FilterExpr, error) {
	if !RootLogfmtIdentity(p) {
		return nil, &NotLoweredError{Construct: Construct(p.Root)}
	}
	return translate.StreamSelectorFilterOpts(p.Root.(*queryplan.RangeAgg).In.Matchers, prof.Label, prof.StreamFields, logsql.QuoteFieldName,
		translate.SelectorOptions{ServiceNameStreamLabelOnly: prof.ServiceNameStreamLabelOnly})
}

// LogfmtIdentityMarkedSeries is the canonical value the bucket read gives every row the screen marks: those rows are
// read again by their mark, so their own values would only add groups (one per line on a window of marked lines with
// a key of their own) the proxy drops.
const LogfmtIdentityMarkedSeries = "-"

// LogfmtIdentityStats are the pipes of the identity's bucket read: the screen-marked rows under one value
// (LogfmtIdentityMarkedSeries), then the rows of each canonical value and screen mark, or their bytes with the rows
// beside them (a byte sum of zero cannot tell an absent bucket from empty lines).
func LogfmtIdentityStats(bytes bool) []logsql.Pipe {
	marked := logsql.PipeFormat{Template: LogfmtIdentityMarkedSeries, ResultField: dynamicSeriesField,
		If: logsql.FieldFilter{Field: LogfmtIdentityDirtyField, Op: logsql.FieldOpExact, Value: "1"}}
	by := []logsql.GroupKey{{Field: dynamicSeriesField}, {Field: LogfmtIdentityDirtyField}}
	if bytes {
		return []logsql.Pipe{marked, logsql.PipeStats{By: by, Funcs: []logsql.StatsFuncAlias{{Func: logsql.SumLen{Field: "_msg"}, Alias: "c"}, {Func: logsql.Count{}, Alias: "__sample_count"}}}}
	}
	return []logsql.Pipe{marked, logsql.PipeStats{By: by, Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}}}
}

// LogfmtIdentitySeriesProbe are the pipes of the identity's series probe after the screen and the canonical value:
// the canonical values and screen marks of at most rows rows of the window, each once. The clean values among them
// name series the window holds, a lower bound of its series.
func LogfmtIdentitySeriesProbe(rows int) []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeLimit{N: rows},
		logsql.PipeUniq{By: []string{dynamicSeriesField, LogfmtIdentityDirtyField}},
	}
}

// LogfmtIdentityRowPipes are the pipes of the identity's exact read after the screen and the canonical value (kept
// with LogfmtIdentityStreamField): the rows filter keeps, with the fields Loki's reader reads and the row's canonical
// value and screen mark, at most limit of them.
func LogfmtIdentityRowPipes(filter logsql.FilterExpr, limit int) []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeFilter{Expr: filter},
		logsql.PipeFields{Labels: []string{"_time", "_msg", LogfmtIdentityStreamField, "level", "detected_level", dynamicSeriesField, LogfmtIdentityDirtyField}},
		logsql.PipeRename{Pairs: [][2]string{{LogfmtIdentityStreamField, "_stream"}}},
		logsql.PipeLimit{N: limit},
	}
}
