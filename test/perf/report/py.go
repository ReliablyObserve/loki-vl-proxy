package report

import (
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// The raw rows are read as Python reads them (pyjson.DecodeOrdered: objects keep their order, numbers keep their
// kind), and every rule below follows Python's semantics for the values it meets: truthiness, == across int and
// float, the first maximum, round() to a number of digits. A value the summary only copies is written back as Python
// writes what it read.

// obj is an ordered JSON object, as a Python dict.
type obj = pyjson.Object

func newObj() *obj { return &obj{Map: map[string]any{}} }

// set sets k, keeping its place when it is there (a dict assignment).
func set(o *obj, k string, v any) {
	if _, ok := o.Map[k]; !ok {
		o.Keys = append(o.Keys, k)
	}
	o.Map[k] = v
}

// setDefault is dict.setdefault(k, {}) for an object value.
func setDefault(o *obj, k string) *obj {
	if v, ok := o.Map[k].(*obj); ok {
		return v
	}
	v := newObj()
	set(o, k, v)
	return v
}

// get is d.get(k): nil when v is no object or has no k.
func get(v any, k string) any {
	if o, ok := v.(*obj); ok {
		return o.Map[k]
	}
	return nil
}

// has is `k in d`.
func has(v any, k string) bool {
	if o, ok := v.(*obj); ok {
		_, in := o.Map[k]
		return in
	}
	return false
}

// getOr is d.get(k, def): def only when k is absent (a null value stays null).
func getOr(v any, k string, def any) any {
	if has(v, k) {
		return get(v, k)
	}
	return def
}

// num is a Python int or float.
type num struct {
	i     int64
	f     float64
	isInt bool
}

func (n num) float() float64 {
	if n.isInt {
		return float64(n.i)
	}
	return n.f
}

// numOf reads v as a Python number: a JSON integer literal is an int, any other number a float. A bool is not a
// number here (the rules that read numbers ask for type() in (int, float)).
func numOf(v any) (num, bool) {
	switch x := v.(type) {
	case json.Number:
		s := string(x)
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return num{i: i, isInt: true}, true
			}
			f, err := strconv.ParseFloat(s, 64)
			return num{f: f}, err == nil
		}
		f, err := strconv.ParseFloat(s, 64)
		return num{f: f}, err == nil
	case int:
		return num{i: int64(x), isInt: true}, true
	case int64:
		return num{i: x, isInt: true}, true
	case float64:
		return num{f: x}, true
	}
	return num{}, false
}

// isInt is type(v) is int; isNumber is type(v) in (int, float).
func isInt(v any) bool {
	n, ok := numOf(v)
	return ok && n.isInt
}

func isNumber(v any) bool {
	_, ok := numOf(v)
	return ok
}

// truthy is Python's bool(v).
func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case *obj:
		return len(x.Keys) > 0
	case []string:
		return len(x) > 0
	}
	if n, ok := numOf(v); ok {
		return n.float() != 0 || n.isInt && n.i != 0
	}
	return true
}

// equalTo is Python's ==: numbers by value (int against float, and a bool as 0 or 1), lists in order, objects as sets
// of pairs, anything else by type and value.
func equalTo(a, b any) bool {
	an, aok := numeric(a)
	bn, bok := numeric(b)
	if aok || bok {
		return aok && bok && an == bn
	}
	switch x := a.(type) {
	case nil:
		return b == nil
	case string:
		y, ok := b.(string)
		return ok && x == y
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equalTo(x[i], y[i]) {
				return false
			}
		}
		return true
	case *obj:
		y, ok := b.(*obj)
		if !ok || len(x.Map) != len(y.Map) {
			return false
		}
		for k, v := range x.Map {
			w, in := y.Map[k]
			if !in || !equalTo(v, w) {
				return false
			}
		}
		return true
	}
	return false
}

// numeric is a number, or a bool as Python's 0 or 1, for ==.
func numeric(v any) (float64, bool) {
	if b, ok := v.(bool); ok {
		if b {
			return 1, true
		}
		return 0, true
	}
	n, ok := numOf(v)
	return n.float(), ok
}

// hashKey is a set or dict key for v: equal values (1 and 1.0) get one key.
func hashKey(v any) string {
	if f, ok := numeric(v); ok {
		return "n" + strconv.FormatFloat(f, 'g', -1, 64)
	}
	switch x := v.(type) {
	case nil:
		return "z"
	case string:
		return "s" + x
	}
	return "j" + string(pyjson.Line(v))
}

// less is Python's < on two numbers (the sort of runs and seconds).
func less(a, b any) bool {
	x, _ := numeric(a)
	y, _ := numeric(b)
	return x < y
}

// round is round(x, digits) of a float: the nearest decimal with that many digits, ties to even on the exact
// binary value, as Python does. An int stays the int, written back as the integer literal it was read as.
func round(n num, digits int) any {
	if n.isInt {
		return json.Number(strconv.FormatInt(n.i, 10))
	}
	if math.IsNaN(n.f) || math.IsInf(n.f, 0) {
		return n.f
	}
	f, _ := strconv.ParseFloat(strconv.FormatFloat(n.f, 'f', digits, 64), 64)
	if f == 0 && math.Signbit(n.f) {
		return math.Copysign(0, -1)
	}
	return f
}

// str is Python's str(v) of a JSON value.
func str(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case bool:
		if x {
			return "True"
		}
		return "False"
	case string:
		return x
	}
	if n, ok := numOf(v); ok {
		if n.isInt {
			return strconv.FormatInt(n.i, 10)
		}
		return pyjson.FloatRepr(n.f)
	}
	return repr(v)
}

// repr is Python's repr(v) of a JSON value (a list or dict printed in a sentence).
func repr(v any) string {
	switch x := v.(type) {
	case string:
		if strings.Contains(x, "'") && !strings.Contains(x, `"`) {
			return `"` + x + `"`
		}
		return "'" + strings.ReplaceAll(strings.ReplaceAll(x, `\`, `\\`), "'", `\'`) + "'"
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = repr(e)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case *obj:
		parts := make([]string, len(x.Keys))
		for i, k := range x.Keys {
			parts[i] = repr(k) + ": " + repr(x.Map[k])
		}
		return "{" + strings.Join(parts, ", ") + "}"
	}
	return str(v)
}

// fixed is format(v, ".Nf") of a number.
func fixed(v any, digits int) string {
	n, _ := numOf(v)
	return strconv.FormatFloat(n.float(), 'f', digits, 64)
}

// sortedStrings is sorted() of a set of strings.
func sortedStrings(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// anyList is a []string as a JSON list.
func anyList(s []string) []any {
	out := make([]any, len(s))
	for i, e := range s {
		out[i] = e
	}
	return out
}

func mustString(v any) string {
	s, _ := v.(string)
	return s
}
