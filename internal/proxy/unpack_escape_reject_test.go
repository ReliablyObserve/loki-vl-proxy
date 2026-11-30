package proxy

import (
	"regexp"
	"testing"
)

var jsonEscapeRejectRE = regexp.MustCompile(jsonEscapeRejectPattern)

// oneString reports a value whose quotes are all escaped and whose last escape is complete: `{"_entry":"value"}` is
// then one object of one string member, which Loki's unpack rejects only for an escape it cannot decode.
func oneString(value string) bool {
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\\':
			if i++; i == len(value) {
				return false
			}
		case '"':
			return false
		}
	}
	return true
}

// TestJSONEscapeRejectPattern holds the mark's escape term to Loki's unpack: it matches every line the unpack rejects
// for an escape, and none whose escapes Loki decodes (recorded answers: testdata/unpack_error_lines.json).
//
// conformance: semantics/json-parser-error-hazard-lines-not-marked
func TestJSONEscapeRejectPattern(t *testing.T) {
	for _, tc := range []struct {
		line   string
		reject bool
	}{
		{`{"_entry":"\ud800 lone"}`, true},
		{`{"_entry":"\ud800"}`, true},
		{`{"_entry":"\udc00 low"}`, true},
		{`{"_entry":"x\ud83d\ude00 pair"}`, false},
		{`{"_entry":"\udc00\udc00"}`, false}, // Loki takes any \u of DC00 or above as the second half
		{`{"_entry":"\ud800\u0041"}`, true},
		{`{"a":"1","_entry":"\q"}`, true},
		{`{"a":"\\q"}`, false},
		{`{"a":"\\\q"}`, true},
		{`{"a":"say \"hi\" \/ \b\f\n\r\t \u00e9"}`, false},
		{`{"a":"\u00e"}`, true},
		{`{"a":"\u12"}`, true},
		{`{"\u005fentry":"k"}`, false},
		{`{"a":"C:\\Users\\x"}`, false},
		{`{"a":"plain"}`, false},
	} {
		if got := jsonEscapeRejectRE.MatchString(tc.line); got != tc.reject {
			t.Errorf("%s: matched %v, want %v", tc.line, got, tc.reject)
		}
		if tc.reject != (unpackLineError(tc.line) != nil) {
			t.Errorf("%s: Loki's unpack rejects it for an escape: %v, the table says %v", tc.line, !tc.reject, tc.reject)
		}
	}
}

// FuzzJSONEscapeReject checks that the escape term matches every line of top-level string members Loki's unpack
// rejects for an escape (the term may match more: the lookup decides).
func FuzzJSONEscapeReject(f *testing.F) {
	for _, s := range []string{`\ud800 lone`, `\ud83d\ude00`, `\q`, `\\q`, `\u00e`, `\udc00\udc00`, `a\"b`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, value string) {
		if len(value) > 256 || !oneString(value) {
			return
		}
		line := `{"_entry":"` + value + `"}`
		if unpackLineError(line) != nil && !jsonEscapeRejectRE.MatchString(line) {
			t.Fatalf("%s: Loki's unpack rejects the escape, the term does not match", line)
		}
	})
}
