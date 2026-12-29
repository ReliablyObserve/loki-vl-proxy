package pyre

import (
	"encoding/json"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestPatternReadsWordsSpacesAndDigitsAsPythonDoes(t *testing.T) {
	re := Pattern(`\A\w+\s\S+\d\z`)
	for _, ok := range []string{"ab c٣", "é\u3000zz1", "_\n!9"} {
		if !re.MatchString(ok) {
			t.Errorf("%q should match", ok)
		}
	}
	for _, bad := range []string{"a-b c1", "ab  c1x"} {
		if re.MatchString(bad) {
			t.Errorf("%q should not match", bad)
		}
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestWordSpaceStripAndFields(t *testing.T) {
	if !IsWord('é') || !IsWord('_') || !IsWord('٣') || IsWord('-') || IsWord(' ') {
		t.Error("IsWord")
	}
	if !IsSpace('\u00a0') || !IsSpace('\x1f') || IsSpace('a') {
		t.Error("IsSpace")
	}
	if got := Strip("\u3000 a b\t\n"); got != "a b" {
		t.Errorf("Strip: %q", got)
	}
	if got := Fields(" a\u00a0b\n c "); len(got) != 3 || got[1] != "b" {
		t.Errorf("Fields: %q", got)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestErrorType(t *testing.T) {
	for status, want := range map[int]string{400: "bad_data", 404: "not_found", 418: "bad_data", 499: "canceled", 500: "internal", 504: "timeout", 0: "internal", 302: "internal"} {
		if got := ErrorType(status); got != want {
			t.Errorf("%d: %s, want %s", status, got, want)
		}
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestCallArguments(t *testing.T) {
	text := "f(a, \"b, c\", g(1, 2), `x,y`, 'z' ,\n   w  v ) tail"
	args, end := CallArguments(text, 2)
	want := []string{"a", "\"b, c\"", "g(1, 2)", "`x,y`", "'z'", "w v"}
	if len(args) != len(want) {
		t.Fatalf("%q", args)
	}
	for i := range want {
		if args[i] != want[i] {
			t.Errorf("%d: %q, want %q", i, args[i], want[i])
		}
	}
	if text[end:] != " tail" {
		t.Errorf("end: %q", text[end:])
	}
	if args, _ := CallArguments("f(\"a\\\"b\", c)", 2); len(args) != 2 || args[0] != "\"a\\\"b\"" {
		t.Errorf("escape: %q", args)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestRepr(t *testing.T) {
	doc, err := pyjson.DecodeOrdered([]byte(`{"z": [1, 2.5, "it's", null, true, false], "a": {"k": "é\n\u0001"}, "n": 1e20}`))
	if err != nil {
		t.Fatal(err)
	}
	want := `{'z': [1, 2.5, "it's", None, True, False], 'a': {'k': 'é\n\x01'}, 'n': 1e+20}`
	if got := Repr(doc); got != want {
		t.Errorf("%s, want %s", got, want)
	}
	if got := Repr(map[string]any{"b": json.Number("1"), "a": "x"}); got != `{'a': 'x', 'b': 1}` {
		t.Errorf("map: %s", got)
	}
	if got := ReprString(`a"b'c`); got != `'a"b\'c'` {
		t.Errorf("both quotes: %s", got)
	}
	if got := ReprString("\U0001d11e\u200b\U0010ffff"); got != `'𝄞\u200b\U0010ffff'` {
		t.Errorf("astral: %s", got)
	}
	if got := Repr(3); got != "3" {
		t.Errorf("fallback: %s", got)
	}
}

// The expected texts are what the Python printer of failing tests read for these bytes
// (test/failingoutput/testdata/hostile.default.out.gz records them).
//
// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestTextReadsBytesAsPythonDoes(t *testing.T) {
	const bad = "\uFFFD"
	for in, want := range map[string]string{
		"plain \u017c":       "plain \u017c",
		"\xff\xfe":           bad + bad,
		"\xe2\x82 .":         bad + " .",
		"\xf0\x9f\x98":       bad,
		"\xed\xa0\x80":       bad + bad + bad,
		"\xc0\xaf":           bad + bad,
		"\xe0\x80":           bad + bad,
		"\xf4\x90":           bad + bad,
		"\xf1\x80\x80!":      bad + "!",
		"\xc3\xa9\xc3":       "\u00e9" + bad,
		"a\r\nb\rc\nd\r\n\r": "a\nb\nc\nd\n\n",
	} {
		if got := Text([]byte(in)); got != want {
			t.Errorf("Text(%q) = %q, want %q", in, got, want)
		}
	}
}
