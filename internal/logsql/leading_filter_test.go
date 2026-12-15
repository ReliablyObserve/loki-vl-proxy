package logsql

import (
	"strings"
	"testing"
)

// The filter joins the leading filter; the pipes are kept byte for byte; a query without a leading filter, or one the
// scanner cannot read, is left as it is.
//
// conformance: semantics/unwrap-bare-root-json-nested-next-to-dotted
func TestWithLeadingFilter(t *testing.T) {
	f := FieldFilter{Field: "_msg", Op: FieldOpRegexp, Value: `"a"`}
	for _, tc := range []struct {
		query, want string
		ok          bool
	}{
		{`job:="bc" | format if (x:*) "<x>" as y | stats count() c`, `(job:="bc") AND _msg:~"\"a\"" | format if (x:*) "<x>" as y | stats count() c`, true},
		{`job:="bc" OR job:="bd" | unpack_json`, `(job:="bc" OR job:="bd") AND _msg:~"\"a\"" | unpack_json`, true},
		{`(a:x | b) | unpack_json`, `((a:x | b)) AND _msg:~"\"a\"" | unpack_json`, true},
		{`job:="bc"`, `(job:="bc") AND _msg:~"\"a\""`, true},
		{`* | unpack_json`, `* | unpack_json`, false},
		{`| unpack_json`, `| unpack_json`, false},
	} {
		got, ok := WithLeadingFilter(tc.query, f)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: got %s %v, want %s %v", tc.query, got, ok, tc.want, tc.ok)
		}
	}
}

// A joined query keeps the input's pipes byte for byte after the leading filter, which is the input's own text.
//
// conformance: semantics/unwrap-bare-root-json-nested-next-to-dotted
func FuzzWithLeadingFilter(f *testing.F) {
	for _, seed := range []string{`job:="bc" | unpack_json`, `a OR b | stats count() c`, `(a | b) | x`, `"|" | y`, `*`, ``, `a`} {
		f.Add(seed)
	}
	filter := FieldFilter{Field: "_msg", Op: FieldOpRegexp, Value: "z"}
	joint := ") AND " + filter.String()
	f.Fuzz(func(t *testing.T, query string) {
		out, ok := WithLeadingFilter(query, filter)
		if !ok {
			if out != query {
				t.Fatalf("%q: refused but changed to %q", query, out)
			}
			return
		}
		at := strings.LastIndex(out, joint)
		if !strings.HasPrefix(out, "(") || at < 0 {
			t.Fatalf("%q: %q holds no joined filter", query, out)
		}
		lead, rest := out[1:at], out[at+len(joint):]
		if rest == "" {
			if strings.TrimSpace(query) != lead {
				t.Fatalf("%q: lead %q", query, lead)
			}
			return
		}
		pipes, okP := strings.CutPrefix(rest, " ")
		if !okP || !strings.HasPrefix(pipes, "|") || !strings.HasSuffix(query, pipes) || strings.TrimSpace(query[:len(query)-len(pipes)]) != lead {
			t.Fatalf("%q: became %q", query, out)
		}
	})
}
