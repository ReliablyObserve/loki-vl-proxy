package lower

import (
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
//   - the unpacked keys packed back (pack_logfmt, the prefix removed) are not the line itself: a dropped duplicate, a
//     changed quoting, a space VictoriaLogs reads past all make the two differ, which no regexp can see (RE2 has no
//     backreferences for a repeated key);
//   - or the line holds what packing back leaves as it was: a control byte or a tab (Loki splits pairs on any byte up
//     to the space), a token that opens with a quote (a quoted key), U+FFFD, a line that opens with `{`, `=` inside a
//     bare value (`k=v=w`, `a==`: pack_logfmt does not quote `=`), or the screen's own prefix.
//
// False positives (a clean row marked) cost a raw read; a false negative would be a wrong series. The screen is held to
// Loki's own answers over a hostile line table on VictoriaLogs v1.49 and v1.56 (TestLogfmtIdentityScreenMatchesLoki).

// LogfmtIdentityDirtyField is the field the screen writes "1" into for a row VictoriaLogs may read differently.
const LogfmtIdentityDirtyField = "__lvp_d"

// logfmtIdentityRepack holds the unpacked keys packed back, the prefix removed.
const logfmtIdentityRepack = "__lvp_r"

// logfmtIdentityHazard is the part of the screen that reads the line alone.
const logfmtIdentityHazard = `=[^ "]*=|[\x00-\x1f\x7f]|(^| )"|\x{FFFD}|^ *\{|` + dynamicPrefix

// LogfmtIdentityDirty is the screen's filter: true for a row VictoriaLogs may read differently from Loki.
var LogfmtIdentityDirty logsql.FilterExpr = logsql.AnyOf{
	logsql.FieldFilter{Field: logfmtIdentityRepack, Op: logsql.FieldOpEqField, Value: "_msg", Negate: true},
	logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: logfmtIdentityHazard},
}

// LogfmtIdentityScreenPipes are the pipes that unpack the line under the identity's prefix and mark the dirty rows.
// The identity's canonical value (dynamicKeyPipes' set_stream_fields) is written after them.
func LogfmtIdentityScreenPipes() []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeUnpackLogfmt{From: "_msg", ResultPrefix: dynamicPrefix},
		logsql.PipePackLogfmt{Fields: []string{dynamicPrefix + "*"}, ResultField: logfmtIdentityRepack},
		logsql.PipeReplace{Field: logfmtIdentityRepack, Old: dynamicPrefix, New: ""},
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
	if !ok || ra.By != nil || ra.In == nil {
		return false
	}
	switch ra.Op {
	case logql.RangeCountOverTime, logql.RangeRate, logql.RangeBytesOverTime, logql.RangeBytesRate:
	default:
		return false
	}
	if len(ra.In.Stages) != 1 {
		return false
	}
	parser, ok := ra.In.Stages[0].(*queryplan.Parse)
	return ok && parser.Type == logql.ParserLogfmt && parser.Param == "" && parser.Fields == nil && !parser.Strict && !parser.KeepEmpty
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
