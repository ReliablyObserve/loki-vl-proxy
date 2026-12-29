package cluster

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The run's files are read and written by Python tools too (run.py, publish.py, parity_gaps.py), and a cluster id is
// a hash of a JSON text, so the JSON written here is the text Python's json module writes: ASCII only (\uXXXX escapes,
// surrogate pairs above the BMP), keys sorted, ", " and ": " between items without indent, "," and newlines with it.
// Numbers are read as json.Number and written back as read: every number here was written by Python, so its text is
// already the one Python writes.

// encodePy appends the JSON text of v, as Python's json.dumps(v, sort_keys=True) writes it; indent < 0 is no indent.
func encodePy(b *strings.Builder, v any, indent, level int) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		if x {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case string:
		quotePy(b, x)
	case json.Number:
		b.WriteString(string(x))
	case int:
		b.WriteString(strconv.Itoa(x))
	case []string:
		items := make([]any, len(x))
		for i, s := range x {
			items[i] = s
		}
		encodePy(b, items, indent, level)
	case []any:
		if len(x) == 0 {
			b.WriteString("[]")
			return
		}
		b.WriteByte('[')
		for i, item := range x {
			separate(b, i, indent, level+1)
			encodePy(b, item, indent, level+1)
		}
		closeWith(b, ']', indent, level)
	case map[string]any:
		if len(x) == 0 {
			b.WriteString("{}")
			return
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys) // UTF-8 byte order is code point order, Python's order for str keys
		b.WriteByte('{')
		for i, k := range keys {
			separate(b, i, indent, level+1)
			quotePy(b, k)
			b.WriteString(": ")
			encodePy(b, x[k], indent, level+1)
		}
		closeWith(b, '}', indent, level)
	default:
		panic(fmt.Sprintf("cluster: no JSON text for %T", v))
	}
}

func separate(b *strings.Builder, i, indent, level int) {
	if i > 0 {
		b.WriteByte(',')
		if indent < 0 {
			b.WriteByte(' ')
		}
	}
	if indent >= 0 {
		b.WriteByte('\n')
		b.WriteString(strings.Repeat(" ", indent*level))
	}
}

func closeWith(b *strings.Builder, c byte, indent, level int) {
	if indent >= 0 {
		b.WriteByte('\n')
		b.WriteString(strings.Repeat(" ", indent*level))
	}
	b.WriteByte(c)
}

const hexDigits = "0123456789abcdef"

func quotePy(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			switch {
			case r >= 0x20 && r <= 0x7e:
				b.WriteRune(r)
			case r < 0x10000:
				escapeUnit(b, r)
			default:
				r -= 0x10000
				escapeUnit(b, 0xd800|(r>>10)&0x3ff)
				escapeUnit(b, 0xdc00|r&0x3ff)
			}
		}
	}
	b.WriteByte('"')
}

func escapeUnit(b *strings.Builder, u rune) {
	b.WriteString(`\u`)
	for shift := 12; shift >= 0; shift -= 4 {
		b.WriteByte(hexDigits[(u>>uint(shift))&0xf])
	}
}

// pyJSON is json.dumps(v, sort_keys=True); pyJSONIndent is the same with indent=1.
func pyJSON(v any) string {
	var b strings.Builder
	encodePy(&b, v, -1, 0)
	return b.String()
}

func pyJSONIndent(v any) string {
	var b strings.Builder
	encodePy(&b, v, 1, 0)
	return b.String()
}

// pyStr is Python's str() of a JSON value.
func pyStr(v any) string {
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
		return string(x)
	case int:
		return strconv.Itoa(x)
	default:
		return pyJSON(v)
	}
}

// truthy is Python's bool() of a JSON value.
func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case json.Number:
		f, err := x.Float64()
		return err != nil || f != 0
	case int:
		return x != 0
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return true
	}
}

// runes returns s cut to its first n code points (Python's s[:n]).
func runes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	i := 0
	for j := range s {
		if i == n {
			return s[:j]
		}
		i++
	}
	return s
}
