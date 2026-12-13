package lower

import (
	"reflect"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// GuardOutbound is op with the outbound guard (logsql.GuardReservedFieldCase) applied to every VictoriaLogs query
// text it holds: what the proxy sends for op. The lowering writes an unwrap of a label named _time, _stream or
// _stream_id in another case in that form already (UnwrapsReservedFieldOtherCase), and the shadows compare it with
// the string translator's operators passed through GuardOutbound. An op whose texts the guard leaves alone is
// returned as it is.
func GuardOutbound(op physical.Op) physical.Op { return GuardOutboundFor(op, false) }

// GuardOutboundFor is GuardOutbound that, with exactRegexps (a VictoriaLogs release before v1.56.0: the capability
// gate vl.regexp_re2_exact off), also writes each regexp filter in the exact form logsql.GuardRegexpExact sends: what
// the proxy's outbound guard (guardOutboundQuery) sends to such a release.
func GuardOutboundFor(op physical.Op, exactRegexps bool) physical.Op {
	regexpGuard := logsql.GuardRegexpNewlines
	if exactRegexps {
		regexpGuard = logsql.GuardRegexpExact
	}
	guard := func(text string) string { return regexpGuard(logsql.GuardReservedFieldCase(text)) }
	guarded, _ := guardOpTexts(op, guard)
	return guarded
}

// GuardRegexps is op with each regexp filter of its VictoriaLogs query texts in the exact form logsql.GuardRegexpExact
// writes, and nothing else changed: the text the lowering hands on under Caps.ExactRegexps (exactRegexpsOp), and the
// proxy's string translator text read back the same way. An op without such a regexp is returned as it is.
func GuardRegexps(op physical.Op) physical.Op {
	guarded, _ := GuardRegexpsChanged(op)
	return guarded
}

// GuardRegexpsChanged is GuardRegexps, and whether a text of op was rewritten.
func GuardRegexpsChanged(op physical.Op) (physical.Op, bool) {
	return GuardRegexpsChangedFor(op, true)
}

// GuardRegexpsChangedFor always preserves RE2's newline semantics; legacy also repairs the
// matcher defects of a backend without the vl.regexp_re2_exact safety gate.
func GuardRegexpsChangedFor(op physical.Op, legacy bool) (physical.Op, bool) {
	if legacy {
		return guardOpTexts(op, logsql.GuardRegexpExact)
	}
	return guardOpTexts(op, logsql.GuardRegexpNewlines)
}

func guardOpTexts(op physical.Op, guard func(string) string) (physical.Op, bool) {
	if op == nil {
		return nil, false
	}
	// The operator types expose their children directly. A no-op guard must not
	// allocate reflection metadata for every grouping, matching and label field.
	switch v := op.(type) {
	case physical.VLQuery:
		if text := guard(v.Text); text != v.Text {
			v.Text = text
			return v, true
		}
	case physical.VLStats:
		if text := guard(v.Text); text != v.Text {
			v.Text = text
			return v, true
		}
	case physical.Binary:
		left, lc := guardOpTexts(v.L, guard)
		right, rc := guardOpTexts(v.R, guard)
		if lc || rc {
			v.L, v.R, v.Text = left, right, ""
			return v, true
		}
	case physical.Fold:
		if in, changed := guardOpTexts(v.In, guard); changed {
			v.In = in
			return v, true
		}
	case physical.LabelMap:
		if in, changed := guardOpTexts(v.In, guard); changed {
			v.In = in
			return v, true
		}
	case physical.RankStep:
		if in, changed := guardOpTexts(v.In, guard); changed {
			v.In = in
			return v, true
		}
	case physical.SeriesAgg:
		if in, changed := guardOpTexts(v.In, guard); changed {
			v.In = in
			return v, true
		}
	case physical.Verbatim:
		if in, changed := guardOpTexts(v.In, guard); changed {
			v.In, v.Text = in, ""
			return v, true
		}
	case physical.ScalarOp, physical.VectorOp:
	default:
		// Pointer representations accepted by the codec keep their existing walk.
		return guardOtherOpTexts(op, guard)
	}
	return op, false
}

func guardOtherOpTexts(op physical.Op, guard func(string) string) (physical.Op, bool) {
	rv := reflect.ValueOf(&op).Elem()
	if r, changed := guardOps(rv, guard); changed {
		return r.Interface().(physical.Op), true
	}
	return op, false
}

// exactRegexpsOp is the lowering's op as handed on under prof: under Caps.ExactRegexps its regexps in the exact form
// (GuardRegexps), so every key built from its text, the stats extents', the VictoriaLogs answers' and the peers', is
// built from the text sent, never shared with a build or a release that sends the inexact one.
func exactRegexpsOp(op physical.Op, prof Profile) physical.Op {
	guarded, _ := exactRegexpsOpChanged(op, prof)
	return guarded
}

// exactRegexpsOpChanged is exactRegexpsOp, and whether it rewrote a text of op.
func exactRegexpsOpChanged(op physical.Op, prof Profile) (physical.Op, bool) {
	if op == nil {
		return op, false
	}
	return GuardRegexpsChangedFor(op, prof.Caps.ExactRegexps)
}

var vlQueryType, vlStatsType = reflect.TypeOf(physical.VLQuery{}), reflect.TypeOf(physical.VLStats{})

// guardOps walks an operator tree and guards the Text of each VLQuery and VLStats in it.
func guardOps(v reflect.Value, guard func(string) string) (reflect.Value, bool) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v, false
		}
		r, changed := guardOps(v.Elem(), guard)
		if !changed {
			return v, false
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(r)
		return out, true
	case reflect.Struct:
		if v.Type() == vlQueryType || v.Type() == vlStatsType {
			text := v.FieldByName("Text").String()
			guarded := guard(text)
			if guarded == text {
				return v, false
			}
			out := reflect.New(v.Type()).Elem()
			out.Set(v)
			out.FieldByName("Text").SetString(guarded)
			return out, true
		}
		var out reflect.Value
		for i := 0; i < v.NumField(); i++ {
			if !v.Type().Field(i).IsExported() {
				continue
			}
			r, changed := guardOps(v.Field(i), guard)
			if !changed {
				continue
			}
			if !out.IsValid() {
				out = reflect.New(v.Type()).Elem()
				out.Set(v)
			}
			out.Field(i).Set(r)
		}
		if out.IsValid() {
			// A decoded operator keeps the text it was read from (Binary.Text), which the encoder writes back as
			// it is: it no longer is the operator's text.
			if f := out.FieldByName("Text"); f.IsValid() && f.Kind() == reflect.String && f.CanSet() {
				f.SetString("")
			}
			return out, true
		}
	case reflect.Slice:
		var out reflect.Value
		for i := 0; i < v.Len(); i++ {
			r, changed := guardOps(v.Index(i), guard)
			if !changed {
				continue
			}
			if !out.IsValid() {
				out = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
				reflect.Copy(out, v)
			}
			out.Index(i).Set(r)
		}
		if out.IsValid() {
			return out, true
		}
	case reflect.Pointer:
		if v.IsNil() {
			return v, false
		}
		r, changed := guardOps(v.Elem(), guard)
		if !changed {
			return v, false
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(r)
		return out, true
	}
	return v, false
}
