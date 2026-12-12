package logsql

import (
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// The shapes VictoriaLogs' matcher reads unlike RE2 before v1.56.0, and the forms the proxy sends for them. The
// rewrite of each is checked against RE2 (Go's regexp, Loki's engine) on strings built for it: same rows, so the
// rewrite never changes an answer on a release with the fix. That VictoriaLogs v1.49.0 and v1.54.0 keep, for the
// rewrites, the lines Loki keeps is TestRegexpExactMatchesLoki (internal/querycorpus, recorded from the Loki oracle and
// test/oracle/vl).
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
func TestExactRegexpShapes(t *testing.T) {
	for _, c := range []struct {
		pattern string
		stream  bool
		want    RegexpRewrite // zero: sent as written
	}{
		// a literal, then an assertion on the character before
		{pattern: `error\b`, want: RegexpRewrite{Pattern: `.*(?:error\b)`}},
		{pattern: `id\B`, want: RegexpRewrite{Pattern: `.*(?:id\B)`}},
		{pattern: `x^`, want: RegexpRewrite{Pattern: `.*(?:x^)`}},
		{pattern: `a\b`, want: RegexpRewrite{Pattern: `.*(?:a\b)`}},
		{pattern: `(error)\b`, want: RegexpRewrite{Pattern: `.*(?:(error)\b)`}},
		{pattern: `error\b|errors`, want: RegexpRewrite{Pattern: `.*(?:error\b|errors)`}}, // read as error(?:\b|s)
		{pattern: `warn\b.*`, want: RegexpRewrite{Pattern: `.*(?:warn\b.*)`}},
		{pattern: `x(?m)^y`, want: RegexpRewrite{Pattern: `.*(?:x(?m)^y)`}},
		// .+L.+, alone or after a literal: misses only
		{pattern: `.+timeout.+`, want: RegexpRewrite{Pattern: `.+timeout.+`, Guard: `^timeout`, Exact: `.+timeout.`}},
		{pattern: `GET.+api.+`, want: RegexpRewrite{Pattern: `GET.+api.+`, Guard: `GETapi`, Exact: `GET.+api.`}},
		{pattern: `.+a.b.+`}, // not one literal: no fast path
		{pattern: `.+[.]x.+`, want: RegexpRewrite{Pattern: `.+[.]x.+`, Guard: `^\.x`, Exact: `.+[.]x.`}}, // the guard quotes the literal
		{pattern: `(.+)timeout(.+)`, want: RegexpRewrite{Pattern: `(.+)timeout(.+)`, Guard: `^timeout`, Exact: `(?:\b|\B)(?:(.+)timeout(.+))`}},
		// values-list pieces in front of .+L.+ (v1.49 drops them)
		{pattern: `(GET|POST).+api.+`, want: RegexpRewrite{Pattern: `(GET|POST).+api.`}},
		{pattern: `[ab].+c.+`, want: RegexpRewrite{Pattern: `[ab].+c.`}},
		{pattern: `\d.+x.+`, want: RegexpRewrite{Pattern: `\d.+x.`}},
		// stream filters (the whole value)
		{pattern: `api\b.*`, stream: true, want: RegexpRewrite{Pattern: `(?m:^)(?:api\b.*)`}},
		{pattern: `.+api.+`, stream: true, want: RegexpRewrite{Pattern: `(?m:^)(?:.+api.+)`}},
		{pattern: `[ab].*x.*`, stream: true, want: RegexpRewrite{Pattern: `(?m:^)(?:[ab].*x.*)`}},
		// read right by every release
		{pattern: `(?i)error\b`},
		{pattern: `\berror\b`},
		{pattern: `^error\b`},
		{pattern: `error$`},
		{pattern: `.*timeout.*`},
		{pattern: `foo.+`},
		{pattern: `err.r`},
		{pattern: `(?:error\b)|(?:warn\b)`},
		{pattern: `^(?-s:warn\b.*)$`},
		{pattern: `^(?s:.+api.+)$`},
		{pattern: `.*x.*`, stream: true},
		{pattern: `x|y\\b`},
		{pattern: `(`}, // does not parse: left to VictoriaLogs' answer
	} {
		got, ok := ExactRegexp(c.pattern, c.stream)
		if ok != (c.want != RegexpRewrite{}) || got != c.want {
			t.Errorf("ExactRegexp(%q, %v) = %+v, %v; want %+v", c.pattern, c.stream, got, ok, c.want)
		}
		if ok {
			checkSameRows(t, c.pattern, got, c.stream)
		}
	}
}

// checkSameRows holds a rewrite to the rows RE2 matches for the pattern, on strings built from its literals.
func checkSameRows(t *testing.T, pattern string, rw RegexpRewrite, stream bool) {
	t.Helper()
	anchor := func(p string) string {
		if stream {
			return "^(?:" + closeQuote(p) + ")$"
		}
		return p
	}
	want := regexp.MustCompile(anchor(pattern))
	sent := regexp.MustCompile(anchor(rw.Pattern))
	var guard, exact *regexp.Regexp
	if rw.Guard != "" {
		guard, exact = regexp.MustCompile(rw.Guard), regexp.MustCompile(rw.Exact)
	}
	for _, s := range rowsFor(pattern) {
		got := sent.MatchString(s) || guard != nil && guard.MatchString(s) && exact.MatchString(s)
		if got != want.MatchString(s) {
			t.Errorf("%q sent as %+v: %q matches %v, RE2 %v", pattern, rw, s, got, !got)
		}
	}
}

func rowsFor(pattern string) []string {
	words := []string{"", " ", "x", "a b", "\n", "error", "errors", "timeout", "GET", "api", "POST", "id", "warn", "c", "a", "b", "7", "."}
	words = append(words, regexp.MustCompile(`[A-Za-z]+`).FindAllString(pattern, -1)...)
	var out []string
	for _, a := range words {
		for _, b := range words {
			out = append(out, a+b, a+" "+b, a+b+"x", "x"+a+b, a+b+a+b, a+"\n"+b)
		}
	}
	return out
}

// The query guard rewrites each regexp filter of an inexact shape, in the query's first part and in pipes, plain and
// negated, on the message, a field and a stream filter, and leaves every other text as it is (the same string).
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
func TestGuardRegexpExact(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`app:="a" ~"error\\b"`, `app:="a" ~".*(?:error\\b)"`},
		{`app:="a" NOT ~"a\\b"`, `app:="a" NOT ~".*(?:a\\b)"`},
		{`a:="b" ~"x^"`, `a:="b" ~".*(?:x^)"`},
		{`app:="a" ~".+timeout.+"`, `app:="a" (~".+timeout.+" OR ~"^timeout" ~".+timeout.")`},
		{`app:="a" NOT msg:~"GET.+api.+"`, `app:="a" NOT (msg:~"GET.+api.+" OR msg:~"GETapi" msg:~"GET.+api.")`},
		{`app:="a" ~"(GET|POST).+api.+"`, `app:="a" ~"(GET|POST).+api."`},
		{`app:="a" | unpack_json | filter msg:~"id\\B"`, `app:="a" | unpack_json | filter msg:~".*(?:id\\B)"`},
		{`{_time=~"x\\b.*"} app:="a"`, `{_time=~"(?m:^)(?:x\\b.*)"} app:="a"`},
		{`app:="a" ~"(?:error\\b)|(?:errors)"`, `app:="a" ~".*(?:(?:error\\b)|(?:errors))"`},
		{`app:="a" ~".{1,}timeout.{1,}"`, `app:="a" (~".{1,}timeout.{1,}" OR ~"^timeout" ~"(?:\\b|\\B)(?:.{1,}timeout.{1,})")`},
		{`{_time=~"[ab].*x.*"}`, `{_time=~"(?m:^)(?:[ab].*x.*)"}`},
		{"app:=\"a\" ~`error\\b`", `app:="a" ~".*(?:error\\b)"`},
	} {
		got := GuardRegexpExact(c.in)
		if got != c.want {
			t.Errorf("GuardRegexpExact(%s)\n got %s\nwant %s", c.in, got, c.want)
		}
		if again := GuardRegexpExact(got); again != got {
			t.Errorf("not idempotent: %s -> %s", got, again)
		}
		if _, err := Parse(got); err != nil {
			t.Errorf("%s does not parse: %v", got, err)
		}
	}
	for _, in := range []string{
		`app:="a" level:~"^(?-s:warn\\b.*)$"`,
		`app:~"^(?s:.+api.+)$"`,
		`app:="a" ~"(?i)error\\b"`,
		`app:="a" ~"err.r" | stats count()`,
		`app:="a" "a+b"`,
		`app:="a" ~"x" | filter x:~"^(?s:a)$"`,
		`not a query ~"error\\b" (`,
	} {
		if got := GuardRegexpExact(in); got != in {
			t.Errorf("GuardRegexpExact(%s) = %s; want it as it is", in, got)
		}
	}
	plain := `app:="a" level:~"^(?-s:warn)$" ~"timeout" | stats count()`
	if allocs := testing.AllocsPerRun(100, func() { _ = GuardRegexpExact(plain) }); allocs != 0 {
		t.Errorf("a query without such a regexp allocates %v times", allocs)
	}
}

// Any text: the guard terminates, never panics, is idempotent, and what it writes parses and compiles.
func FuzzGuardRegexpExact(f *testing.F) {
	for _, s := range []string{
		`app:="a" ~"error\\b"`, `app:="a" ~".+timeout.+"`, `app:="a" NOT x:~"GET.+api.+"`, `{a=~"x\\b"}`,
		`app:="a" ~"(GET|POST).+api.+" | filter y:~"a^"`, `~"x^" OR ~"(?:a|b)\\B"`, `x:~"(.+)a(.+)"`, `~"+"`,
		`app:="a" ~".{1,}timeout.{1,}"`, `{_time=~"[ab].*x.*"}`, "app:=\"a\" ~`error\\b`", `~"x(?m)^y"`, `~"[^a]b\\b"`,
		`format "a\\b" as x | filter y:~ "^[0-9]+[.][0-9]+$" z:~"a\\b"`, `{a!~ "x\\b"} "~" ~'a\\b'`, "x:~ `.+a.+`",
		`~"\x2e+a\x2e+"`, `~"\u002e+a.+"`, `x:~"^(?i:[+-]?inf(?:inity)?|nan)$" ~"^[-+.eE]*[0-9][-+.0-9eE]*$"`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if len(text) > 512 {
			return
		}
		got := GuardRegexpExact(text)
		if got == text {
			// The byte screen never turns away a text holding a regexp the guard rewrites.
			if q, err := Parse(text); err == nil {
				if _, changed := rewriteRegexps(reflect.ValueOf(q).Elem()); changed {
					t.Fatalf("%q holds a regexp the guard rewrites, and the screen let it pass", text)
				}
			}
			return
		}
		if again := GuardRegexpExact(got); again != got {
			t.Fatalf("not idempotent: %q -> %q -> %q", text, got, again)
		}
		if _, err := Parse(got); err != nil {
			t.Fatalf("%q -> %q does not parse: %v", text, got, err)
		}
	})
}

// Each rewrite matches the rows RE2 matches for the original, for any pattern.
func FuzzExactRegexp(f *testing.F) {
	for _, s := range []string{`error\b`, `.+timeout.+`, `GET.+api.+`, `(GET|POST).+api.+`, `x^`, `[ab].+c.+`, `a(?i)b\B`,
		`[\x00-\x{10FFFF}]+a[^\n]+`, `(?:[\x00-a]|[b-\x{10FFFF}])+L.+`, `^,*[0-9]+[\t-\r\x{85}\p{Z}]*(?i:b?)$`} {
		f.Add(s, false)
		f.Add(s, true)
	}
	f.Fuzz(func(t *testing.T, pattern string, stream bool) {
		if len(pattern) > 64 || strings.ContainsRune(pattern, 0) {
			return
		}
		if _, err := regexp.Compile(pattern); err != nil {
			return
		}
		rw, ok := ExactRegexp(pattern, stream)
		if full, fullOK := exactRegexp(pattern, stream); fullOK != ok || full != rw {
			// The screen of mayReadInexactly turns away only a pattern the full reading leaves as it is.
			t.Fatalf("%q (stream %v): screened %v %+v, full reading %v %+v", pattern, stream, ok, rw, fullOK, full)
		}
		if !ok {
			return
		}
		checkSameRows(t, pattern, rw, stream)
	})
}

// A pattern whose \Q runs to its end is closed before a group is written around it: the rewrite compiles and keeps
// RE2's rows.
func TestExactRegexpClosesAnOpenQuote(t *testing.T) {
	for _, c := range []struct {
		pattern string
		stream  bool
	}{{`0\A\Q`, true}, {`0\A\Q`, false}, {`a\b\Qx)`, false}, {`a\b\Qx\E\Q`, false}, {`\Qa\Eb\b`, false}} {
		rw, ok := ExactRegexp(c.pattern, c.stream)
		if !ok {
			t.Fatalf("%q: not rewritten", c.pattern)
		}
		if _, err := regexp.Compile(rw.Pattern); err != nil {
			t.Fatalf("%q: %q: %v", c.pattern, rw.Pattern, err)
		}
		checkSameRows(t, c.pattern, rw, c.stream)
	}
	if got := closeQuote(`\Qa\E\\Q`); got != `\Qa\E\\Q` {
		t.Errorf("an escaped backslash before Q opens no quote: %q", got)
	}
}
