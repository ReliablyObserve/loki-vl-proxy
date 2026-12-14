package translate

import "testing"

// UnwrapFieldIsText tells the gate's form from the pipes before it: a json or logfmt unpack of the query rewrites
// every column of a block as text, a format template writes text, and an extract naming the field writes its
// text; a bare field, a copy, a rename, an extract of other fields and the proxy's own prefixed unpacks (the
// detected_level chain) leave a stored column as VictoriaLogs holds it, integers included (measured on v1.49.0,
// v1.54.0 and v1.56.0, semantics/unwrap-stored-integer-field-gate).
//
// conformance: semantics/unwrap-stored-integer-field-gate
func TestUnwrapFieldIsText(t *testing.T) {
	for _, tc := range []struct {
		name, base string
		text       bool
	}{
		{"bare stored field", `app:="a"`, false},
		{"line filter only", `app:="a" ~"payment" -"debug"`, false},
		{"parser text in filter", `app:="a" _msg:"| unpack_json"`, false},
		{"escaped quote before parser text", `app:="a" _msg:"x \" | unpack_logfmt"`, false},
		{"parser text in template", `app:="a" | format "| unpack_json" as other`, false},
		{"quoted pipe before real parser", `app:="a|b" | unpack_json`, true},
		{"literal field in regexp", `app:="a" | extract_regexp "<f>(?P<g>[0-9]+)"`, false},
		{"label filter only", `app:="a" | filter level:="error"`, false},
		{"unpack_json", `app:="a" | unpack_json`, true},
		{"unpack_json with a field list", `app:="a" | unpack_json fields (f)`, true},
		{"unpack_json of other fields", `app:="a" | unpack_json fields (g)`, true},
		{"unpack_logfmt with skip_empty_results", `app:="a" | unpack_logfmt fields (f, x) skip_empty_results`, true},
		{"unpack_logfmt of other fields", `app:="a" | unpack_logfmt fields (zzz) skip_empty_results`, true},
		{"the detected_level chain's prefixed unpacks", `app:="a" | unpack_json from _msg fields (level) result_prefix "__j_" | unpack_logfmt from _msg fields (level) result_prefix "__l_" | format "<__dl>" as detected_level | delete __dl, __j_*, __l_*`, false},
		{"format template naming the field", `app:="a" | format "<g>" as f`, true},
		{"format if naming the field", `app:="a" | format if (g:*) "<g>" as f skip_empty_results | delete g`, true},
		{"format template naming another field", `app:="a" | format "<g>" as h`, false},
		{"format naming the field quoted", `app:="a" | format "<g>" as "f"`, true},
		{"extract naming the field", `app:="a" | extract "<_> f=<f> <_>"`, true},
		{"extract_regexp naming the field", `app:="a" | extract_regexp "(?P<f>[0-9]+)"`, true},
		{"extract_regexp of another field", `app:="a" | extract_regexp "(?P<g>[0-9]+)"`, false},
		{"copy keeps the column", `app:="a" | copy g as f`, false},
		{"rename keeps the column", `app:="a" | rename _stream as sid`, false},
		{"copy after an unpack", `app:="a" | unpack_json | copy "a.b" as f | filter f:*`, true},
	} {
		if got := UnwrapFieldIsText(tc.base, "f"); got != tc.text {
			t.Errorf("%s: UnwrapFieldIsText(%q, f) = %v, want %v", tc.name, tc.base, got, tc.text)
		}
	}
	// The two forms differ only in the text copy the regular expressions read.
	for _, conv := range []string{"", "duration", "bytes"} {
		stored, text := UnwrapGateForStored("f", conv), UnwrapGateFor("f", conv)
		if want := UnwrapStringify("f") + ` | filter "` + UnwrapStringField + `":~`; len(stored) <= len(text) || stored[:len(want)] != want {
			t.Errorf("%q: stored gate %q", conv, stored)
		}
		if UnwrapGateForBase(`app:="a"`, "f", conv) != stored || UnwrapGateForBase(`app:="a" | unpack_json`, "f", conv) != text {
			t.Errorf("%q: UnwrapGateForBase picks the wrong form", conv)
		}
		for _, q := range []string{`{x="y"}` + stored, `{x="y"}` + text} {
			if base, field, ok := SplitUnwrapGate(q); !ok || base != `{x="y"}` || field != "f" {
				t.Errorf("%q: SplitUnwrapGate(%q) = %q, %q, %v", conv, q, base, field, ok)
			}
		}
	}
}
