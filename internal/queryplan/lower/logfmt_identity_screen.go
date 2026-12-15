package lower

import "github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"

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
const logfmtIdentityHazard = `[\x00-\x1f\x7f]|(^| )"|\x{FFFD}|^ *\{|=[^ "]*=|` + dynamicPrefix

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
