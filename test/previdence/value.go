package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// Artifacts are JSON of many shapes, written by jobs that ran a pull request's code. They are read as values: nil, bool,
// json.Number, string, []any and *object.

// object is a JSON object that keeps the order of its document.
type object struct {
	keys []string
	m    map[string]any
}

func newObject() *object { return &object{m: map[string]any{}} }

func (o *object) set(k string, v any) {
	if _, seen := o.m[k]; !seen {
		o.keys = append(o.keys, k)
	}
	o.m[k] = v
}

func (o *object) get(k string) any { return o.m[k] }

func (o *object) has(k string) bool { _, ok := o.m[k]; return ok }

// or is the value of a key, or another when the key is absent. A null is a value.
func (o *object) or(k string, other any) any {
	if v, ok := o.m[k]; ok {
		return v
	}
	return other
}

func (o *object) obj(k string) *object { return mapping(o.m[k]) }

func (o *object) sorted() []string { return slices.Sorted(slices.Values(o.keys)) }

// mapping is v when it is an object, else an empty one: what is malformed is absent.
func mapping(v any) *object {
	if o, ok := v.(*object); ok && o != nil {
		return o
	}
	return newObject()
}

// records is the objects of a list.
func records(v any) []*object {
	list, _ := v.([]any)
	var out []*object
	for _, e := range list {
		if o, ok := e.(*object); ok {
			out = append(out, o)
		}
	}
	return out
}

// malformed is what reading a value of the wrong kind panics with; the source it came from is then left out.
type malformed string

func (m malformed) Error() string { return string(m) }

// items is a list; an absent one is empty when the caller says so with a default.
func items(v any) []any {
	list, ok := v.([]any)
	if !ok {
		panic(malformed("a list is missing"))
	}
	return list
}

// orNone is a list, or an empty one for null and other empty values.
func orNone(v any) []any {
	if !truthy(v) {
		return nil
	}
	return items(v)
}

func contains(v any, want any) bool {
	return slices.ContainsFunc(items(v), func(e any) bool { return equal(e, want) })
}

func equal(a, b any) bool {
	if x, ok := num(a); ok {
		y, ok := num(b)
		return ok && x == y
	}
	switch a.(type) {
	case nil, bool, string:
		return a == b
	}
	return false
}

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
	case *object:
		return len(x.keys) > 0
	case json.Number:
		f, err := x.Float64()
		return err != nil || f != 0
	}
	return true
}

func oneOf(v any, names ...string) bool {
	s, ok := v.(string)
	return ok && slices.Contains(names, s)
}

// num is a finite number.
func num(v any) (float64, bool) {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		return f, err == nil && !math.IsInf(f, 0)
	case int:
		return float64(x), true
	case float64:
		return x, !math.IsInf(x, 0) && !math.IsNaN(x)
	}
	return 0, false
}

func positive(v any) bool { f, ok := num(v); return ok && f > 0 }

// must is a number the text cannot do without.
func must(v any) float64 {
	f, ok := num(v)
	if !ok {
		panic(malformed("a number is missing"))
	}
	return f
}

// six is a number with six significant digits.
func six(f float64) string { return strconv.FormatFloat(f, 'g', 6, 64) }

func signed(f float64, text string) string {
	if !math.Signbit(f) {
		return "+" + text
	}
	return text
}

func show(v any, unit string) string {
	if f, ok := num(v); ok {
		return six(f) + unit
	}
	return "unavailable"
}

func pct(v any) string { return show(v, "%") }

func plain(v any) string { return show(v, "") }

func ms(v any) string {
	if f, ok := num(v); ok {
		return six(f*1000) + " ms"
	}
	return "—"
}

// difference is b - a of two whole numbers, with its sign.
func difference(a, b any) string {
	if _, ok := num(a); !ok {
		return "n/a"
	}
	if _, ok := num(b); !ok {
		return "n/a"
	}
	x, y := whole(a), whole(b)
	d := y.Sub(y, x)
	if d.Sign() < 0 {
		return d.String()
	}
	return "+" + d.String()
}

func whole(v any) *big.Int {
	n, ok := new(big.Int).SetString(text(v), 10)
	if !ok {
		panic(malformed("a whole number is missing"))
	}
	return n
}

// text is a value as the report writes it: null is None, and so on.
func text(v any) string {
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
	case json.Number:
		return pyjson.Number(x)
	case float64:
		return pyjson.FloatRepr(x)
	case []any, *object:
		return "(nested value)"
	}
	return fmt.Sprint(v)
}

const maxCell = 180

var (
	escapeHTML = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&#x27;", "@", "&#64;")
	escapeMark = strings.NewReplacer(`\`, `\\`, "`", "\\`", "*", `\*`, "[", `\[`, "]", `\]`, "{", `\{`, "}", `\}`, "(", `\(`, ")", `\)`,
		"|", `\|`, "_", `\_`, "~", `\~`)
)

// cell is a value made harmless for a Markdown table: one line, bounded, without markup, links or mentions.
func cell(v any) string {
	s := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, text(v))
	if utf8.RuneCountInString(s) > maxCell {
		s = string([]rune(s)[:maxCell])
	}
	return escapeMark.Replace(escapeHTML.Replace(s))
}

func cells(list []any) []string {
	out := make([]string, len(list))
	for i, v := range list {
		out[i] = cell(v)
	}
	return out
}

func first[T any](list []T, n int) []T { return list[:min(n, len(list))] }

// firstOf is the first value that says something.
func firstOf(values ...any) any {
	for _, v := range values {
		if truthy(v) {
			return v
		}
	}
	return values[len(values)-1]
}

func joined(list []string, none string) string {
	if len(list) == 0 {
		return none
	}
	return strings.Join(list, ", ")
}

// decode reads one JSON document. Numbers keep their spelling, NaN and infinities are refused, and so is text that is
// not UTF-8. The standard scanner refuses deep nesting before anything here recurses.
func decode(data []byte) (any, error) {
	if !utf8.Valid(data) || !json.Valid(data) {
		return nil, fail("format", "not a JSON document")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return readValue(dec)
}

func readValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch tok {
	case json.Delim('['):
		list := []any{}
		for dec.More() {
			v, err := readValue(dec)
			if err != nil {
				return nil, err
			}
			list = append(list, v)
		}
		_, err := dec.Token()
		return list, err
	case json.Delim('{'):
		o := newObject()
		for dec.More() {
			k, err := dec.Token()
			if err != nil {
				return nil, err
			}
			v, err := readValue(dec)
			if err != nil {
				return nil, err
			}
			o.set(k.(string), v)
		}
		_, err := dec.Token()
		return o, err
	}
	return tok, nil
}
