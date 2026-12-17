package proxy

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// orderedJSONRowDecoder decodes the NDJSON rows of a VictoriaLogs /select/logsql/query answer into the reader's row
// map. encoding/json's reflection took most of the raw-row evaluator's decode time: a row that is a flat object of
// plain strings without blanks, which is what VictoriaLogs writes, is read by a scanner instead, with the field names
// and the values that repeat from row to row (the stream, its ID, stored fields; not the line, the timestamp and the
// listed projection's values)
// interned. Every other row (a \u escape or a malformed one, a control byte, invalid UTF-8, a blank between tokens, a
// value that is no string, malformed JSON) goes to json.Unmarshal, so the map and the error are json.Unmarshal's on
// every input (FuzzOrderedJSONRowDecodeMatchesUnmarshal).
type orderedJSONRowDecoder struct {
	names  map[string]string
	values map[string]string
	// last is, by field name, the value last read that the full values table does not hold.
	last map[string]string
	buf  []byte
}

// orderedJSONRowDecoderNames and orderedJSONRowDecoderValues bound what one reader interns: rows of one selector
// share a few dozen field names and a few streams.
const (
	orderedJSONRowDecoderNames  = 512
	orderedJSONRowDecoderValues = 4096
	// orderedJSONRowDecoderValueBytes is the longest value interned (a stream, its ID, a level): a long stored field
	// is copied per row, so the interned values hold at most 4096 x 256 bytes per reader.
	orderedJSONRowDecoderValueBytes = 256
)

// decode fills *row (cleared by the caller) with line, as json.Unmarshal(line, row) does.
func (d *orderedJSONRowDecoder) decode(line []byte, row *map[string]string) error {
	m := *row
	if m == nil {
		m = make(map[string]string, 8)
		*row = m
	}
	if d.plain(line, m) {
		return nil
	}
	clear(m)
	return json.Unmarshal(line, row)
}

// plain reads line into m when it is a flat object of plain strings; false leaves m to be cleared.
func (d *orderedJSONRowDecoder) plain(line []byte, m map[string]string) bool {
	if d.names == nil {
		d.names = make(map[string]string, 32)
		d.values = make(map[string]string, 64)
		d.last = make(map[string]string, 8)
	}
	if len(line) < 2 || line[0] != '{' {
		return false
	}
	i := 1
	if line[i] == '}' {
		return i+1 == len(line)
	}
	for {
		key, next, ok := d.str(line, i)
		if !ok || next >= len(line) || line[next] != ':' {
			return false
		}
		name, hit := d.names[string(key)]
		if !hit {
			name = string(key)
			if len(d.names) < orderedJSONRowDecoderNames {
				d.names[name] = name
			}
		}
		val, next, ok := d.str(line, next+1)
		if !ok || next >= len(line) {
			return false
		}
		if name == "_msg" || name == "_time" || len(val) > orderedJSONRowDecoderValueBytes || strings.HasPrefix(name, listedValuePrefix) {
			m[name] = string(val)
		} else if v, hit := d.values[string(val)]; hit {
			m[name] = v
		} else if v, hit := d.last[name]; hit && v == string(val) {
			// A full table still shares a value with the row before: VictoriaLogs writes a block's rows together.
			m[name] = v
		} else {
			v := string(val)
			if len(d.values) < orderedJSONRowDecoderValues {
				d.values[v] = v
			} else {
				d.last[name] = v
			}
			m[name] = v
		}
		switch line[next] {
		case ',':
			i = next + 1
		case '}':
			return next+1 == len(line)
		default:
			return false
		}
	}
}

// str reads the JSON string at line[i]: its unescaped bytes (valid until the next call) and the index after it. ok is
// false for anything but a plain string: \u or a malformed escape, a control byte, invalid UTF-8.
func (d *orderedJSONRowDecoder) str(line []byte, i int) ([]byte, int, bool) {
	if i >= len(line) || line[i] != '"' {
		return nil, 0, false
	}
	i++
	start := i
	escaped := false
	for ; i < len(line); i++ {
		c := line[i]
		switch {
		case c == '"':
			if !escaped {
				return line[start:i], i + 1, true
			}
			return d.unescape(line[start:i]), i + 1, true
		case c < 0x20:
			return nil, 0, false
		case c == '\\':
			escaped = true
			i++
			if i == len(line) {
				return nil, 0, false
			}
			switch line[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			default:
				return nil, 0, false
			}
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRune(line[i:])
			if r == utf8.RuneError && size == 1 {
				return nil, 0, false
			}
			i += size - 1
		}
	}
	return nil, 0, false
}

// unescape writes s, whose escapes str checked, unescaped into the decoder's buffer.
func (d *orderedJSONRowDecoder) unescape(s []byte) []byte {
	b := d.buf[:0]
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' {
			b = append(b, c)
			continue
		}
		i++
		switch s[i] {
		case 'b':
			c = '\b'
		case 'f':
			c = '\f'
		case 'n':
			c = '\n'
		case 'r':
			c = '\r'
		case 't':
			c = '\t'
		default:
			c = s[i]
		}
		b = append(b, c)
	}
	d.buf = b
	return b
}
