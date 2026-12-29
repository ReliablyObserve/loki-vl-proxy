// Package pyre holds what the Go forms of the conformance scripts share to read text the way the Python scripts did:
// regular expressions with \w, \s and \d as Python reads them, Python's idea of white space, the argument splitter
// for Go calls, and the table of HTTP status names and error types the proxy uses.
package pyre

import (
	"encoding/json"
	"fmt"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The patterns are Python's, with \w, \s and \d spelled as Python reads them (Unicode letters and digits,
// Unicode white space); Go's own \w and \s are ASCII only.
const (
	reW     = `[\p{L}\p{N}_]`
	reSBody = `\t-\r\x1c-\x1f \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}`
	reS     = `[` + reSBody + `]`
	reD     = `\p{Nd}`
	reN     = `[^` + reSBody + `]`
)

// Pattern compiles a Python pattern written with \w, \s and \d.
func Pattern(p string) *regexp.Regexp {
	p = strings.NewReplacer(`\w`, reW, `\s`, reS, `\S`, reN, `\d`, reD).Replace(p)
	return regexp.MustCompile(p)
}

// StatusNames are the HTTP status constants the proxy writes by name.
var StatusNames = map[string]int{
	"http.StatusBadRequest": 400, "http.StatusUnauthorized": 401, "http.StatusForbidden": 403,
	"http.StatusNotFound": 404, "http.StatusMethodNotAllowed": 405, "http.StatusNotAcceptable": 406,
	"http.StatusRequestEntityTooLarge": 413, "http.StatusUnprocessableEntity": 422,
	"http.StatusTooManyRequests": 429, "http.StatusInternalServerError": 500,
	"http.StatusBadGateway": 502, "http.StatusServiceUnavailable": 503,
	"http.StatusGatewayTimeout": 504, "http.StatusRequestTimeout": 408,
}

var errorTypes = map[int]string{400: "bad_data", 404: "not_found", 406: "not_acceptable", 422: "execution",
	499: "canceled", 500: "internal", 502: "unavailable", 503: "timeout", 504: "timeout"}

// ErrorType is the errorType the proxy derives from a status: the listed codes, else bad_data for 4xx.
func ErrorType(status int) string {
	if t, ok := errorTypes[status]; ok {
		return t
	}
	if status >= 400 && status < 500 {
		return "bad_data"
	}
	return "internal"
}

// IsSpace is Python's str.isspace for one character.
func IsSpace(r rune) bool {
	switch {
	case r >= '\t' && r <= '\r', r >= 0x1c && r <= 0x1f, r == ' ', r == 0x85, r == 0xa0, r == 0x1680,
		r >= 0x2000 && r <= 0x200a, r == 0x2028, r == 0x2029, r == 0x202f, r == 0x205f, r == 0x3000:
		return true
	}
	return false
}

// IsWord is Python's \w for one character.
func IsWord(r rune) bool { return r == '_' || wordRe.MatchString(string(r)) }

var wordRe = regexp.MustCompile(`\A` + reW + `\z`)

// Strip is Python's str.strip().
func Strip(s string) string { return strings.TrimFunc(s, IsSpace) }

// Fields is Python's str.split() with no argument.
func Fields(s string) []string { return strings.FieldsFunc(s, IsSpace) }

// CallArguments is the top-level arguments of the call whose opening parenthesis is at text[start-1], and the
// offset just past its closing parenthesis (byte offsets); a call may span several lines. Whitespace inside an
// argument is one space. The delimiters are ASCII, which no byte of a multi-byte character can be, so reading bytes
// splits the text where reading characters would.
func CallArguments(text string, start int) ([]string, int) {
	depth, i := 1, start
	var quote byte
	var current []byte
	var args []string
	for i < len(text) && depth > 0 {
		c := text[i]
		switch {
		case quote != 0:
			current = append(current, c)
			if c == '\\' && quote != '`' {
				current = append(current, text[i+1])
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'' || c == '`':
			quote = c
			current = append(current, c)
		case c == '(' || c == '[' || c == '{':
			depth++
			current = append(current, c)
		case c == ')' || c == ']' || c == '}':
			depth--
			if depth > 0 {
				current = append(current, c)
			}
		case c == ',' && depth == 1:
			args = append(args, Strip(string(current)))
			current = nil
		default:
			current = append(current, c)
		}
		i++
	}
	args = append(args, Strip(string(current)))
	for n, a := range args {
		args[n] = strings.Join(Fields(a), " ")
	}
	return args, i
}

// ReprString is Python's repr of a string.
func ReprString(s string) string {
	q := byte('\'')
	if strings.Contains(s, "'") && !strings.Contains(s, `"`) {
		q = '"'
	}
	var b strings.Builder
	b.WriteByte(q)
	for _, r := range s {
		switch {
		case r == rune(q) || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == ' ' || (r > 0x20 && r < 0x7f) || (r > 0xa0 && unicode.IsPrint(r)):
			b.WriteRune(r)
		case r <= 0xff:
			fmt.Fprintf(&b, `\x%02x`, r)
		case r <= 0xffff:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			fmt.Fprintf(&b, `\U%08x`, r)
		}
	}
	b.WriteByte(q)
	return b.String()
}

// Repr is Python's repr of a value read from JSON (dict, list, str, int, float, bool, None).
func Repr(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case bool:
		if x {
			return "True"
		}
		return "False"
	case string:
		return ReprString(x)
	case json.Number:
		return pyjson.Number(x)
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = Repr(e)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case *pyjson.Object:
		parts := make([]string, len(x.Keys))
		for i, k := range x.Keys {
			parts[i] = ReprString(k) + ": " + Repr(x.Map[k])
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case map[string]any:
		// A dict keeps the order its document gave; Go maps do not, so a caller that prints one sorts first.
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = ReprString(k) + ": " + Repr(x[k])
		}
		return "{" + strings.Join(parts, ", ") + "}"
	}
	return fmt.Sprint(v)
}

// Text is a file read as Python's open(errors="replace") reads it.
func Text(b []byte) string { return UniversalNewlines(ReplaceInvalid(b)) }

// ReplaceInvalid is bytes.decode("utf-8", "replace"): each maximal invalid subpart becomes one U+FFFD.
func ReplaceInvalid(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var out strings.Builder
	for i := 0; i < len(b); {
		r, w := utf8.DecodeRune(b[i:])
		if r != utf8.RuneError || w != 1 {
			out.Write(b[i : i+w])
			i += w
			continue
		}
		out.WriteRune(utf8.RuneError)
		i += invalidPrefix(b[i:])
	}
	return out.String()
}

// invalidPrefix is the length of the longest start of a multi-byte sequence at b[0], at least one byte.
func invalidPrefix(b []byte) int {
	lo, hi := byte(0x80), byte(0xbf)
	n := 0
	switch c := b[0]; {
	case c >= 0xc2 && c <= 0xdf:
		n = 1
	case c == 0xe0:
		lo, n = 0xa0, 2
	case c >= 0xe1 && c <= 0xec, c == 0xee, c == 0xef:
		n = 2
	case c == 0xed:
		hi, n = 0x9f, 2
	case c == 0xf0:
		lo, n = 0x90, 3
	case c >= 0xf1 && c <= 0xf3:
		n = 3
	case c == 0xf4:
		hi, n = 0x8f, 3
	default:
		return 1
	}
	i := 1
	for ; i <= n && i < len(b); i++ {
		l, h := byte(0x80), byte(0xbf)
		if i == 1 {
			l, h = lo, hi
		}
		if b[i] < l || b[i] > h {
			break
		}
	}
	return i
}

// UniversalNewlines reads a lone CR and CRLF as LF, as Python's text mode does.
func UniversalNewlines(s string) string {
	if !strings.Contains(s, "\r") {
		return s
	}
	return strings.ReplaceAll(strings.ReplaceAll(s, "\r\n", "\n"), "\r", "\n")
}
