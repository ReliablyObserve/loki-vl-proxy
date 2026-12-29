package pyjson

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Line is json.dumps(v, separators=(",", ":"), ensure_ascii=False): one compact line, every *Object in the order it
// holds, text as it is. It ends without a newline.
func Line(v any) []byte {
	var b bytes.Buffer
	write(&b, v, layout{item: ",", colon: ":"}, 0)
	return b.Bytes()
}

// File is json.dumps(v, indent=1, sort_keys=True, ensure_ascii=False) and a newline.
func File(v any) []byte {
	var b bytes.Buffer
	write(&b, v, layout{item: ",", colon: ": ", indent: " ", sorted: true}, 0)
	b.WriteByte('\n')
	return b.Bytes()
}

// FileASCII is json.dumps(v, indent=1, sort_keys=True) and a newline: File with every character outside printable
// ASCII escaped, as Python's default ensure_ascii does.
func FileASCII(v any) []byte {
	var b bytes.Buffer
	write(&b, v, layout{item: ",", colon: ": ", indent: " ", sorted: true, ascii: true}, 0)
	b.WriteByte('\n')
	return b.Bytes()
}

// LineSortedASCII is json.dumps(v, sort_keys=True, separators=(",", ":")): one compact line with sorted keys and
// ensure_ascii on. It ends without a newline.
func LineSortedASCII(v any) []byte {
	var b bytes.Buffer
	write(&b, v, layout{item: ",", colon: ":", sorted: true, ascii: true}, 0)
	return b.Bytes()
}

type layout struct {
	item, colon, indent string
	sorted, ascii       bool
}

func (l layout) quote(s string) string {
	if l.ascii {
		return Quote(s)
	}
	return QuoteRaw(s)
}

func (l layout) line(b *bytes.Buffer, depth int) {
	if l.indent != "" {
		b.WriteByte('\n')
		b.WriteString(strings.Repeat(l.indent, depth))
	}
}

func write(b *bytes.Buffer, v any, l layout, depth int) {
	switch x := v.(type) {
	case *Object:
		keys := x.Keys
		if l.sorted {
			keys = append([]string(nil), keys...)
			sort.Strings(keys)
		}
		writeObject(b, keys, x.Map, l, depth)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writeObject(b, keys, x, l, depth)
	case []any:
		if len(x) == 0 {
			b.WriteString("[]")
			return
		}
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteString(l.item)
			}
			l.line(b, depth+1)
			write(b, e, l, depth+1)
		}
		l.line(b, depth)
		b.WriteByte(']')
	case string:
		b.WriteString(l.quote(x))
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case nil:
		b.WriteString("null")
	case int:
		b.WriteString(strconv.Itoa(x))
	case float64:
		b.WriteString(FloatRepr(x))
	case json.Number:
		b.WriteString(Number(x))
	default:
		// A type this writer does not know is a mistake of the caller, never a value to guess at.
		panic(fmt.Sprintf("pyjson: cannot write a %T", v))
	}
}

func writeObject(b *bytes.Buffer, keys []string, m map[string]any, l layout, depth int) {
	if len(keys) == 0 {
		b.WriteString("{}")
		return
	}
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteString(l.item)
		}
		l.line(b, depth+1)
		b.WriteString(l.quote(k))
		b.WriteString(l.colon)
		write(b, m[k], l, depth+1)
	}
	l.line(b, depth)
	b.WriteByte('}')
}
