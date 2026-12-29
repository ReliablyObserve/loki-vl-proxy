package logsql

import (
	"reflect"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
	"testing"
)

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestModernRegexpScreenPreservesAnyCharCandidates(t *testing.T) {
	patterns := []string{`a.*`, `(?s:.)`, `(?-s:.)`, `[.]`, `]`, `[a]`, `[]a]`, `[[:space:]]`,
		`\p{Any}`, `[\s\S]`, `[\w\W]`, `[\d\D]`, `[^a]`, `\x{0000}`, `\x{002e}`, `\.`, `\Q.\E`,
		`[\x{0000}-\x{10ffff}]`, `[^\n]`, `^[+-eE.0-9]+$`, `^[-+.eE]*[0-9][-+.0-9eE]*$`}
	for _, pattern := range []string{`a(?:\s|\S)b`, `a(?:\d|\D)b`, `a(?:\W|\w)b`} {
		patterns = append(patterns, pattern)
		f := Regexp{Pattern: pattern}
		if !needsNewlineExact(pattern) || GuardRegexpNewlinesFilter(f).String() == f.String() {
			t.Errorf("typed filter skipped a complementary alternation: %s", pattern)
		}
	}
	atoms := append([]string(nil), patterns...)
	for _, a := range atoms {
		for _, b := range atoms {
			patterns = append(patterns, "(?:"+a+")(?:"+b+")", "(?s:(?:"+a+")|(?:"+b+"))")
		}
	}
	for _, pattern := range patterns {
		for _, quote := range []string{strconv.Quote(pattern), "`" + pattern + "`", "'" + pattern + "'"} {
			for _, text := range []string{"~" + quote, "field:~" + quote, "{field=~" + quote + "}"} {
				if needsNewlineExact(pattern) && !mayHoldInexactRegexpMode(text, false) {
					t.Errorf("screen missed AnyChar candidate %s", text)
				}
			}
		}
	}
	for _, text := range []string{`~"\u002e"`, `field:~"\x2e"`, `~"\056"`, `~"\U0000002e"`} {
		if !mayHoldInexactRegexpMode(text, false) {
			t.Errorf("quoted dot escape was skipped: %s", text)
		}
	}
	for _, text := range []string{`field:~"^[+-eE.0-9]+$"`, `field:~"^[-+.eE]*[0-9][-+.0-9eE]*$"`, `field:~"^[+-]?[0-9]+\\.[0-9]+\\s*$"`} {
		if got := GuardRegexpNewlines(text); got != text {
			t.Fatalf("numeric guard changed: %s", got)
		}
		if n := testing.AllocsPerRun(20, func() { _ = GuardRegexpNewlines(text) }); n != 0 {
			t.Fatalf("unchanged numeric guard allocated %.0f times", n)
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpGuardsKeepLongPredicatesWithinTheQueryLimit(t *testing.T) {
	for _, pattern := range []string{
		"(?s)" + strings.Repeat(".", 900),
		strings.Repeat(".", 9000), "(?s)" + strings.Repeat(".", 9000),
		strings.Repeat(".", 16000), "(?s)" + strings.Repeat(".", 16000),
		"x" + strings.Repeat(".", 4500) + "(?s:" + strings.Repeat(".", 4500) + ")",
		strings.Repeat("a", 9000) + `\b`,
		strings.Repeat("a", 1024) + `(?:....){1000}`,
	} {
		for _, prefix := range []string{"~", "msg:~"} {
			text := prefix + strconv.Quote(pattern)
			for mode, guard := range []func(string) string{GuardRegexpExact, GuardRegexpNewlines} {
				got := guard(text)
				t.Logf("input=%d guarded=%d", len(text), len(got))
				if len(got) > 16<<10 {
					t.Errorf("guard expanded a supported %d-byte predicate beyond the backend's query limit: %d bytes", len(text), len(got))
				}
				if _, err := Parse(got); err != nil {
					t.Fatal(err)
				}
				rw, _ := exactRegexpMemoFor(pattern, false, mode == 0, prefix != "~")
				for _, p := range []string{rw.Pattern, rw.Guard, rw.Exact, rw.NewlineExact} {
					if _, err := regexp.Compile(p); err != nil {
						t.Fatal(err)
					}
				}
				if again := guard(got); again != got {
					t.Fatal("large predicate grew in the same guard mode")
				}
			}
			exact := GuardRegexpExact(text)
			if GuardRegexpExact(GuardRegexpNewlines(text)) != exact || GuardRegexpNewlines(exact) != exact {
				t.Fatal("large predicate grew or changed between guard modes")
			}
		}
	}
	for _, dotNL := range []bool{false, true} {
		pattern := strings.Repeat(".", 9000)
		if dotNL {
			pattern = "(?s)" + pattern
		}
		rw, ok := ExactRegexp(pattern, false)
		if !ok || rw.Guard != "" || rw.NewlineExact != "" {
			t.Fatal("large predicate did not use one exact matcher")
		}
		want, sent := regexp.MustCompile(pattern), regexp.MustCompile(rw.Pattern)
		for _, row := range []string{strings.Repeat("x", 8999), strings.Repeat("x", 9000), strings.Repeat("x", 9001), strings.Repeat("x", 4500) + "\n" + strings.Repeat("x", 4499)} {
			if sent.MatchString(row) != want.MatchString(row) {
				t.Errorf("long predicate changed RE2 matching (dot-all=%v, row bytes=%d)", dotNL, len(row))
			}
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpGuardsCompactTheAssembledQuery(t *testing.T) {
	medium := `~` + strconv.Quote(strings.Repeat(".", 900))
	text := strings.TrimSpace(strings.Repeat(medium+" ", 10))
	q, err := Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	split, _ := rewriteRegexpsMode(reflect.ValueOf(q).Elem(), false)
	if len(text) >= 16<<10 || len(split.Interface().(Query).String()) <= 16<<10 {
		t.Fatal("fixture does not cross the backend limit after splitting")
	}
	for _, text := range []string{text, text + ` ~"error\\b"`} {
		for _, guard := range []func(string) string{GuardRegexpExact, GuardRegexpNewlines} {
			out := guard(text)
			if len(out) > exactSplitMaxQuery || strings.Contains(out, " OR ") {
				t.Fatalf("assembled query was not compacted: %d bytes", len(out))
			}
			if again := guard(out); again != out {
				t.Fatal("compacted query is not stable")
			}
		}
		exact := GuardRegexpExact(text)
		if GuardRegexpExact(GuardRegexpNewlines(text)) != exact || GuardRegexpNewlines(exact) != exact {
			t.Fatal("compacted query changes between guard modes")
		}
	}
	filter := strings.TrimSpace(strings.Repeat(`~`+strconv.Quote(strings.Repeat(".", 600))+" ", 6))
	guarded := GuardRegexpExact(filter)
	if len(guarded) >= exactSplitMaxQuery {
		t.Fatal("filter alone must stay below the compaction budget")
	}
	assembled := guarded + " | math 1 as " + strings.Repeat("p", 1000)
	if len(assembled) <= exactSplitMaxQuery {
		t.Fatal("appended pipe must cross the compaction budget")
	}
	out := GuardRegexpExact(assembled)
	if out == assembled || strings.Contains(out, " OR ") || GuardRegexpNewlines(out) != out || GuardRegexpExact(out) != out {
		t.Fatal("existing split forms were not compacted before the assembled request was sent")
	}
	q, _ = Parse(text)
	if got := GuardRegexpExactFilter(q.Filter).String(); got != GuardRegexpExact(text) {
		t.Fatal("typed filter and query guard choose different compact forms")
	}
	legacyOnly := `~` + strconv.Quote(strings.Repeat("a", 9000)+`\b`)
	q, _ = Parse(legacyOnly)
	if got := GuardRegexpNewlinesFilter(q.Filter).String(); got != GuardRegexpNewlines(legacyOnly) {
		t.Fatal("modern typed filter and text guard disagree on a large legacy-only predicate")
	}
}

// conformance: semantics/pattern-line-filter-anchoring, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestCompactFieldRegexpRetainsLiteralPrefix(t *testing.T) {
	// A5's detected-level stages put the assembled query over the split budget.
	suffix := " | math 1 as " + strings.Repeat("p", exactSplitMaxQuery)
	for _, literal := range []string{" 200 ", "a.b", "é", "x\n", "abab"} {
		prefix := regexp.QuoteMeta(literal)
		original := regexp.MustCompile("(?s)" + prefix + ".")
		input := `_msg:~` + strconv.Quote(original.String())
		for _, guard := range []func(string) string{GuardRegexpExact, GuardRegexpNewlines} {
			got := guard(input + suffix)
			if got != guard(guard(input)+suffix) || got != guard(got) {
				t.Fatal("regrouping the assembled query changed the filter")
			}
			quoted := strings.TrimSuffix(strings.TrimPrefix(got, "_msg:~"), suffix)
			pattern, err := strconv.Unquote(quoted)
			if err != nil {
				t.Fatal(err)
			}
			re := regexp.MustCompile(pattern)
			if p, _ := re.LiteralPrefix(); p != literal {
				t.Errorf("lost prefix %q in %s", literal, pattern)
			}
			for _, line := range []string{literal, "a" + literal, literal + "\n", literal + "\n\n", literal + "é", literal + literal, "\n" + literal + "\x00"} {
				want := original.MatchString(line)
				if re.MatchString(line) != want {
					t.Errorf("%s on %q, want %v", pattern, line, want)
				}
			}
		}
	}
}

func TestRegexpHasLegacyFastPath(t *testing.T) {
	for _, c := range []struct {
		pattern string
		stream  bool
		want    bool
	}{
		{`error\b`, false, true}, {`error\b`, true, true},
		{`[ab].*x.*`, true, true}, {`[ab].*x.*`, false, false},
		{`api.*`, true, false}, {`api.*`, false, false},
		{`level=debug`, true, false}, {`level=debug`, false, false},
		{`(?s)x.`, false, false}, {`err.r`, false, false},
		{`^(?s:error\b)$`, false, false}, {`+`, true, false},
	} {
		if got := RegexpHasLegacyFastPath(c.pattern, c.stream); got != c.want {
			t.Errorf("legacy shape %q stream %v = %v; want %v", c.pattern, c.stream, got, c.want)
		}
		if allocs := testing.AllocsPerRun(100, func() { _ = RegexpHasLegacyFastPath(c.pattern, c.stream) }); allocs != 0 {
			t.Errorf("warm legacy shape %q stream %v allocates %g times", c.pattern, c.stream, allocs)
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestNewlineExactFormParsed(t *testing.T) {
	text := GuardRegexpExact(`~".+timeout.+"`)
	if _, err := Parse(text); err != nil {
		t.Fatal(err)
	}
	if again := GuardRegexpExact(text); again != text {
		t.Fatalf("not idempotent: %s -> %s", text, again)
	}
}

// Every newline branch is held to RE2, including scopes that switch dot-all on and off in one pattern. The
// backend-parsed form has no all-character dot left for suffix printing to lose its flag on.
//
// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestExactRegexpNewlineSemantics(t *testing.T) {
	for _, pattern := range []string{
		`.+timeout.+`, `GET.+api.+`, `(GET|POST).+api.+`, `.*timeout.*`, `foo.+`, `err.r`,
		`(?s)x.`, `(?s).+timeout.+`, `x(?s:.)y.`, `(?s)x(?-s:.)y.`, `(?m)^x.$`,
		`[\s\S]+a.`, `[^\n]+a(?s:.)`, `(?:x.|(?s)y.)+`, `(.+)timeout(.+)`,
		`\p{Any}a`, `[\s\S]+foo`, `[[:graph:][:^graph:]]x`,
	} {
		for _, stream := range []bool{false, true} {
			for _, legacy := range []bool{false, true} {
				rw, ok := exactRegexpMemo(pattern, stream, legacy)
				if !ok {
					t.Errorf("%q, stream %v, legacy %v: not rewritten", pattern, stream, legacy)
					continue
				}
				checkSameRows(t, pattern, rw, stream)
				exact := rw.NewlineExact
				if stream {
					exact = rw.Pattern
				}
				tree, err := syntax.Parse(exact, syntax.Perl|syntax.DotNL)
				if err != nil || holdsAnyChar(tree) {
					t.Errorf("%q: unsafe newline form %q (%v)", pattern, exact, err)
				}
				if _, again := exactRegexpMemo(exact, stream, legacy); again {
					t.Errorf("%q: newline form rewritten again: %q", pattern, exact)
				}
			}
		}
	}
	for _, pattern := range []string{`error`, `error\b`, `\Qa.b\E`, `(?-s:foo.+)`, `[ab]+`} {
		if rw, ok := exactRegexpMemo(pattern, false, false); ok {
			t.Errorf("newline-only guard rewrites %q as %+v", pattern, rw)
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestGuardRegexpNewlines(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{`app:="a" ~".+timeout.+"`, `app:="a" (NOT ~"\n" ~".+timeout.+" OR ~"\n" ~"(?-s:(?:\\b|\\B).+timeout.+)")`},
		{`~"(?s)x."`, `(NOT ~"\n" ~"(?s)x." OR ~"\n" ~"(?-s:(?:\\b|\\B)x(?:.|\\n(?:\\b|\\B)))")`},
		{`NOT msg:~"err.r"`, `NOT (NOT msg:~"\n" msg:~"err.r" OR msg:~"\n" msg:~"(?-s:(?:\\b|\\B)err(?:.|\\n(?:\\b|\\B))r)")`},
		{`app:="a" ~"error\\b"`, `app:="a" ~"error\\b"`},
	} {
		got := GuardRegexpNewlines(c.in)
		if got != c.want {
			t.Errorf("newline guard(%s) = %s; want %s", c.in, got, c.want)
		}
		if again := GuardRegexpNewlines(got); again != got {
			t.Errorf("newline guard not idempotent: %s -> %s", got, again)
		}
	}
	for _, text := range []string{`~"foo.+"`, `~"err.r"`, `~"(?s)x."`, `~"[\\s\\S]+foo"`, `~"\\p{Any}x"`} {
		if !MayHoldInexactRegexpText(text) || !MayHoldInexactRegexpLogQL(text) {
			t.Errorf("newline construct screened out: %s", text)
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths
func TestRegexpGuardPreservesUnchangedPipeSpelling(t *testing.T) {
	const prefix = `app:="a|b" | format "a | filter ignored" as note | unpack_json`
	const middle = ` | filter msg:~"a.b"`
	const tail = ` | copy "amount" as __lvp_n | math __lvp_n+0 as __lvp_v | stats sum(__lvp_v)`
	for _, guard := range []func(string) string{GuardRegexpExact, GuardRegexpNewlines} {
		got := guard(prefix + middle + tail)
		if !strings.HasPrefix(got, prefix+" | filter ") || !strings.HasSuffix(got, tail) || !strings.Contains(got, `msg:~"\n"`) {
			t.Fatalf("guard must change only the regexp stage: %s", got)
		}
		if _, err := Parse(got); err != nil || guard(got) != got {
			t.Fatalf("invalid or unstable guarded query %q: %v", got, err)
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpGuardsAcrossModes(t *testing.T) {
	for _, text := range []string{`~".+timeout.+"`, `~"(GET|POST).+api.+"`, `~"(?s)x."`, `msg:~".+timeout.+"`, `NOT tag:~".+"`} {
		newline := GuardRegexpNewlines(text)
		exact := GuardRegexpExact(text)
		if got := GuardRegexpExact(newline); got != exact {
			t.Errorf("upgrade nests or changes the exact form: %s -> %s; want %s", newline, got, exact)
		}
		if got := GuardRegexpNewlines(exact); got != exact {
			t.Errorf("downgrade changes an already exact form: %s -> %s", exact, got)
		}
		for i := 0; i < 10; i++ {
			exact = GuardRegexpExact(GuardRegexpNewlines(exact))
		}
		if got := GuardRegexpExact(text); exact != got {
			t.Errorf("alternating modes grow the form: %s -> %s", got, exact)
		}
	}
	// A newline-safe whole-stream regexp no longer needs the older start-assertion rewrite. Either order is
	// exact, and an observed capability change must leave its chosen form stable rather than nest rewrites.
	for _, text := range []string{`{_time=~"[ab].*x.*"}`, `{tag!~"(a|b).+x.+"}`} {
		for _, form := range []string{GuardRegexpExact(text), GuardRegexpNewlines(text)} {
			if got := GuardRegexpNewlines(GuardRegexpExact(form)); got != form {
				t.Errorf("alternating modes grow stream form: %s -> %s", form, got)
			}
		}
	}
}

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
		got, ok := legacyExactRegexp(c.pattern, c.stream)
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
			return "^(?s:" + closeQuote(p) + ")$"
		}
		return p
	}
	want := regexp.MustCompile(anchor(pattern))
	sent := regexp.MustCompile(anchor(rw.Pattern))
	var guard, exact, multiline *regexp.Regexp
	if rw.Guard != "" {
		guard, exact = regexp.MustCompile(rw.Guard), regexp.MustCompile(rw.Exact)
	}
	if rw.NewlineExact != "" {
		multiline = regexp.MustCompile(anchor(rw.NewlineExact))
	}
	for _, s := range rowsFor(pattern) {
		got := sent.MatchString(s) || guard != nil && guard.MatchString(s) && exact.MatchString(s)
		if multiline != nil && strings.Contains(s, "\n") {
			got = multiline.MatchString(s)
		}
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
		{`app:="a" ~"error\\b"`, `app:="a" (NOT ~"\n" ~".*(?:error\\b)" OR ~"\n" ~"(?-s:(?:\\b|\\B).*error\\b)")`},
		{`app:="a" NOT ~"a\\b"`, `app:="a" NOT (NOT ~"\n" ~".*(?:a\\b)" OR ~"\n" ~"(?-s:(?:\\b|\\B).*a\\b)")`},
		{`a:="b" ~"x^"`, `a:="b" (NOT ~"\n" ~".*(?:x^)" OR ~"\n" ~"(?-s:(?:\\b|\\B).*x\\A)")`},
		{`app:="a" ~".+timeout.+"`, `app:="a" (NOT ~"\n" (~".+timeout.+" OR ~"^timeout" ~".+timeout.") OR ~"\n" ~"(?-s:(?:\\b|\\B).+timeout.+)")`},
		{`app:="a" NOT msg:~"GET.+api.+"`, `app:="a" NOT (NOT msg:~"\n" (msg:~"GET.+api.+" OR msg:~"GETapi" msg:~"GET.+api.") OR msg:~"\n" msg:~"(?-s:(?:\\b|\\B)GET(?:.|\\n(?:\\b|\\B))+api(?:.|\\n(?:\\b|\\B))+)")`},
		{`app:="a" ~"(GET|POST).+api.+"`, `app:="a" (NOT ~"\n" ~"(GET|POST).+api." OR ~"\n" ~"(?-s:(?:\\b|\\B)(GET|POST).+api.)")`},
		{`app:="a" | unpack_json | filter msg:~"id\\B"`, `app:="a" | unpack_json | filter (NOT msg:~"\n" msg:~".*(?:id\\B)" OR msg:~"\n" msg:~"(?-s:(?:\\b|\\B)(?:.|\\n(?:\\b|\\B))*id\\B)")`},
		{`{_time=~"x\\b.*"} app:="a"`, `{_time=~"(?m-s:(?:\\b|\\B)^x\\b(?:.|\\n(?:\\b|\\B))*)"} app:="a"`},
		{`app:="a" ~"(?:error\\b)|(?:errors)"`, `app:="a" (NOT ~"\n" ~".*(?:(?:error\\b)|(?:errors))" OR ~"\n" ~"(?-s:(?:\\b|\\B).*error(?:\\b|s))")`},
		{`app:="a" ~".{1,}timeout.{1,}"`, `app:="a" (NOT ~"\n" (~".{1,}timeout.{1,}" OR ~"^timeout" ~"(?:\\b|\\B)(?:.{1,}timeout.{1,})") OR ~"\n" ~"(?-s:(?:\\b|\\B).{1,}timeout.{1,})")`},
		{`{_time=~"[ab].*x.*"}`, `{_time=~"(?m-s:(?:\\b|\\B)^[ab](?:.|\\n(?:\\b|\\B))*x(?:.|\\n(?:\\b|\\B))*)"}`},
		{"app:=\"a\" ~`error\\b`", `app:="a" (NOT ~"\n" ~".*(?:error\\b)" OR ~"\n" ~"(?-s:(?:\\b|\\B).*error\\b)")`},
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
		`app:="a" ~"(?i)error\\b"`,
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
		`~"x^" OR ~"(.0000)\a0"`, `~"x^" OR ~"x." OR ~"y."`, `~"x^" OR (~"x." OR ~"y.")`,
		`app:="a" ~"error\\b"`, `app:="a" ~".+timeout.+"`, `app:="a" NOT x:~"GET.+api.+"`, `{a=~"x\\b"}`,
		`app:="a" ~"(GET|POST).+api.+" | filter y:~"a^"`, `~"x^" OR ~"(?:a|b)\\B"`, `x:~"(.+)a(.+)"`, `~"+"`,
		`app:="a" ~".{1,}timeout.{1,}"`, `{_time=~"[ab].*x.*"}`, "app:=\"a\" ~`error\\b`", `~"x(?m)^y"`, `~"[^a]b\\b"`,
		`format "a\\b" as x | filter y:~ "^[0-9]+[.][0-9]+$" z:~"a\\b"`, `{a!~ "x\\b"} "~" ~'a\\b'`, "x:~ `.+a.+`",
		`~"\x2e+a\x2e+"`, `~"\u002e+a.+"`, `x:~"^(?i:[+-]?inf(?:inity)?|nan)$" ~"^[-+.eE]*[0-9][-+.0-9eE]*$"`,
		`~"(?s)x."`, `~"x(?s:.)y."`, `~"[\\s\\S]+foo"`, `~"\\p{Any}x"`, `or:~"0.00"`, `in:~"a.b" x:="1"`, `{a="x"} "or":~"0.00"`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if len(text) > 512 {
			return
		}
		for _, legacy := range []bool{false, true} {
			got := guardRegexpMode(text, legacy)
			if got == text {
				// The byte screen never turns away a text holding a regexp this mode rewrites.
				if q, err := Parse(text); err == nil {
					if _, changed := rewriteRegexpsMode(reflect.ValueOf(q).Elem(), legacy); changed {
						t.Fatalf("%q (legacy %v) holds a regexp the guard rewrites, and the screen let it pass", text, legacy)
					}
				}
				continue
			}
			if again := guardRegexpMode(got, legacy); again != got {
				t.Fatalf("not idempotent (legacy %v): %q -> %q -> %q", legacy, text, got, again)
			}
			if _, err := Parse(got); err != nil {
				t.Fatalf("%q -> %q does not parse: %v", text, got, err)
			}
		}
		upgraded := GuardRegexpExact(GuardRegexpNewlines(text))
		if got := GuardRegexpNewlines(GuardRegexpExact(upgraded)); got != upgraded {
			t.Fatalf("alternating modes grow an upgraded form: %q -> %q", upgraded, got)
		}
		exact := GuardRegexpExact(text)
		if got := GuardRegexpNewlines(exact); got != exact {
			t.Fatalf("mode downgrade changes the exact form: %q -> %q", exact, got)
		}
	})
}

// Each rewrite matches the rows RE2 matches for the original, for any pattern.
func FuzzExactRegexp(f *testing.F) {
	for _, s := range []string{`error\b`, `.+timeout.+`, `GET.+api.+`, `(GET|POST).+api.+`, `x^`, `[ab].+c.+`, `a(?i)b\B`,
		`[\x00-\x{10FFFF}]+a[^\n]+`, `(?:[\x00-a]|[b-\x{10FFFF}])+L.+`, `^,*[0-9]+[\t-\r\x{85}\p{Z}]*(?i:b?)$`, `(?s)x.`, `x(?s:.)y.`, `(?s).+timeout.+`, `foo.+`, `err.r`, `[\s\S]+a.`, `(?s)x(?-s:.)y.`} {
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
		if _, want := legacyExactRegexp(pattern, stream); RegexpHasLegacyFastPath(pattern, stream) != want {
			t.Fatalf("%q (stream %v): legacy predicate differs from the guard's evaluator", pattern, stream)
		}
		for _, legacy := range []bool{false, true} {
			rw, ok := exactRegexpMemo(pattern, stream, legacy)
			if full, fullOK := exactRegexpMode(pattern, stream, legacy); fullOK != ok || full != rw {
				// The screen turns away only a pattern the full reading leaves as it is, in either mode.
				t.Fatalf("%q (stream %v, legacy %v): screened %v %+v, full %v %+v", pattern, stream, legacy, ok, rw, fullOK, full)
			}
			if ok {
				checkSameRows(t, pattern, rw, stream)
			}
		}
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

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestLongMixedRegexpBudget(t *testing.T) {
	for _, pattern := range []string{
		"(?s)" + strings.Repeat("x", 16286) + strings.Repeat(".a", 20),
		strings.Repeat("x", 16180) + strings.Repeat("(?s:.)a(?-s:.)b", 10),
		strings.Repeat(".(?s:.)", 2300),
		strings.Repeat("..(?s:.)", 2000),
		"(?s)" + strings.Repeat(".a", 4000),
		strings.Repeat("..(?s:.)", 1999) + ".(?s:.)",
		strings.Repeat("(?s:.)..", 1999) + "(?s:.).",
		".." + strings.Repeat("(?s:.).", 2000),
		"(?s:..)" + strings.Repeat(".(?s:.)", 2000),
		strings.Repeat(".(?s:.)a", 2000),
		".(?s:.)Z" + strings.Repeat(".(?s:.)a", 1998) + ".(?s:.)Y",
		"(?is)" + strings.Repeat(".a", 4000),
		"(?s)(" + strings.Repeat(".a", 4000) + ")",
	} {
		raw := Regexp{Pattern: pattern}.String()
		wire := GuardRegexpExact(raw)
		if len(wire) > 16<<10 || GuardRegexpExact(wire) != wire || GuardRegexpNewlines(raw) != wire || GuardRegexpNewlines(wire) != wire {
			t.Errorf("pattern bytes=%d guarded bytes=%d, want one stable predicate within the query budget", len(pattern), len(wire))
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestCompactDotRunsKeepRemainder(t *testing.T) {
	for _, c := range []struct {
		pattern string
		size    int
	}{
		{strings.Repeat("..(?s:.)", 3) + ".(?s:.)", 11},
		{strings.Repeat("(?s:.)..", 3) + "(?s:.).", 11},
		{strings.Repeat(".(?s:.)", 3) + ".", 7},
		{"..(?s:.)..(?s:.)x.(?s:.)", 9},
	} {
		pattern := c.pattern
		tree, err := syntax.Parse(pattern, syntax.Perl)
		if err != nil {
			t.Fatal(err)
		}
		want := regexp.MustCompile("\\A(?:" + pattern + ")\\z")
		got := regexp.MustCompile("\\A(?:" + compactDotRuns(tree).String() + ")\\z")
		// Each possible newline position checks both newline modes; the
		// neighboring lengths detect a lost tail.
		size := c.size
		rows := []string{strings.Repeat("x", size-1), strings.Repeat("x", size), strings.Repeat("x", size+1), strings.Repeat("\n", size)}
		for i := 0; i < size; i++ {
			rows = append(rows, strings.Repeat("x", i)+"\n"+strings.Repeat("x", size-i-1))
		}
		for _, row := range rows {
			if got.MatchString(row) != want.MatchString(row) {
				t.Errorf("dot compaction changed %q on %q", pattern, row)
			}
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestCompactExactRunsKeepsLiteralAndSuffixSemantics(t *testing.T) {
	for _, c := range []struct {
		pattern, positive string
	}{
		{".." + strings.Repeat("(?s:.).", 4), strings.Repeat("x", 10)},
		{"(?s:..)" + strings.Repeat(".(?s:.)", 4), strings.Repeat("x", 10)},
		{strings.Repeat(".(?s:.)a", 4), strings.Repeat("xya", 4)},
		{".(?s:.)Z" + strings.Repeat(".(?s:.)a", 4) + ".(?s:.)Y", "xyZ" + strings.Repeat("xya", 4) + "xyY"},
		{"z" + strings.Repeat(".(?s:.)a", 4), "z" + strings.Repeat("xya", 4)},
		{strings.Repeat(".(?s:.)a", 4) + "z", strings.Repeat("xya", 4) + "z"},
		{"(?i)" + strings.Repeat(".(?s:.)a", 4), strings.Repeat("xyA", 4)},
		{".(?s:.)a.(?s:.)(?i:a).(?s:.)a.(?s:.)(?i:a)", strings.Repeat("xya", 4)},
		{"(?s)(" + strings.Repeat(".a", 4) + ")", strings.Repeat("xa", 4)},
	} {
		tree, err := syntax.Parse(c.pattern, syntax.Perl)
		if err != nil {
			t.Fatal(err)
		}
		compacted := compactExactRuns(tree, true).String()
		want := regexp.MustCompile("\\A(?:" + c.pattern + ")\\z")
		got := regexp.MustCompile("\\A(?:" + compacted + ")\\z")
		rows := []string{c.positive, c.positive[:len(c.positive)-1], c.positive + "x", strings.ToUpper(c.positive)}
		for i := range c.positive {
			rows = append(rows, c.positive[:i]+"\n"+c.positive[i+1:])
		}
		if !want.MatchString(c.positive) {
			t.Fatalf("fixture has no positive match: %q", c.pattern)
		}
		for _, row := range rows {
			if got.MatchString(row) != want.MatchString(row) {
				t.Errorf("sequence compaction changed %q to %q on %q", c.pattern, compacted, row)
			}
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestCompactExactRunsLeavesNestedRepeatBudget(t *testing.T) {
	for _, pattern := range []string{
		`(?s)(?:.a.a){1000}`,
		`(?:(?s:.)a(?-s:.)b){1000}`,
		`(?:(?s:.)a(?-s:.)b){1,1000}`,
	} {
		tree, err := syntax.Parse(pattern, syntax.Perl)
		if err != nil {
			t.Fatal(err)
		}
		got := compactExactRuns(tree, true)
		if !got.Equal(tree) {
			t.Errorf("compaction added repetitions below a bounded repeat: %q became %q", pattern, got)
		}
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestSplitRegexpFilterKeepsFilterScope(t *testing.T) {
	re := Regexp{Pattern: strings.Repeat("x", 100)}.String()
	for _, text := range []string{
		`key:in(app:=lookup | fields key) {app="x"} ` + re + ` | limit 1`,
		`app:="other" OR ` + re,
		`app:="a" | filter ` + re,
		`app:="a" ` + re + ` | join by (key) (app:=lookup)`,
		`app:="a" ` + re + ` | filter key:in(app:=lookup | fields key)`,
		`app:="a" ` + re + ` | nonsense`,
	} {
		if got, extra := SplitRegexpFilter(text, len(re)); got != text || extra != "" {
			t.Errorf("changed scope of %s: %s / %s", text, got, extra)
		}
	}
	for _, op := range []string{" ", " AND "} {
		text := `app:="a"` + op + re + ` | limit 1`
		if got, extra := SplitRegexpFilter(text, len(re)); got != `app:="a" | limit 1` || extra != re {
			t.Errorf("split = %q / %q", got, extra)
		}
		if got, extra := SplitRegexpFilter(text, len(re)-1); got != text || extra != "" {
			t.Error("oversized extra filter")
		}
		if got, extra := SplitRegexpFilter(text, len(text)); got != text || extra != "" {
			t.Error("changed query within budget")
		}
	}
}

func mixedLiteralPattern(unit string) string {
	var b strings.Builder
	state := uint32(3)
	for i := 0; i < 16000/(len(unit)+1); i++ {
		state = 1664525*state + 1013904223
		b.WriteString(unit)
		b.WriteByte('a' + byte((state>>16)%26))
	}
	return b.String()
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpMixedLiteralRead(t *testing.T) {
	for _, unit := range []string{".(?s:.)", "(?s:.).", "..(?s:.)", "(?s:.)..", "..(?s:..)", "..(?s:...)"} {
		t.Run(unit, func(t *testing.T) {
			pattern := mixedLiteralPattern(unit)
			term := Regexp{Pattern: pattern}.String()
			for _, legacy := range []bool{false, true} {
				if f, ok := RegexpReadFilter(Regexp{Pattern: pattern}, legacy); ok || f != nil {
					t.Fatal("pipeline-only read gave a delete predicate")
				}
			}
			for _, input := range []string{term, `app:="a" ` + term + ` | sort by (_time) | limit 3`, term + ` AND app:="a"`} {
				got := GuardRegexpExact(input)
				if len(got) > 16<<10 || GuardRegexpNewlines(input) != got || GuardRegexpExact(got) != got || GuardRegexpNewlines(got) != got {
					t.Fatalf("unstable or oversized read, %d bytes", len(got))
				}
				q, err := Parse(got)
				if err != nil {
					t.Fatal(err)
				}
				if len(q.Pipes) < 2 {
					t.Fatal("missing native read")
				}
				extract, ok := q.Pipes[0].(PipeExtractRegexp)
				if !ok || !strings.Contains(extract.Pattern, pattern) {
					t.Fatal("original regexp absent")
				}
				if q.Pipes[1].String() != `| filter NOT _msg:=""` {
					t.Fatal(q.Pipes[1])
				}
				if input != term && q.Filter.String() != `app:="a"` {
					t.Fatal("selector changed")
				}
				if strings.Contains(input, "sort") && !strings.HasSuffix(got, " | sort by (_time) | limit 3") {
					t.Fatal("sort or limit moved")
				}
			}
		})
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpMixedLiteralReadScope(t *testing.T) {
	pattern := mixedLiteralPattern("..(?s:.)")
	re := Regexp{Pattern: pattern}.String()
	for _, input := range []string{"NOT " + re, `app:="a" OR ` + re, "x:" + re, `app:="a" | filter ` + re,
		Regexp{Pattern: "(?P<other>" + pattern + ")"}.String(), Regexp{Pattern: "(?:" + pattern + ")?"}.String()} {
		if strings.Contains(GuardRegexpExact(input), "extract_regexp") {
			t.Fatalf("moved %.30s", input)
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpCapturedSelectorBudget(t *testing.T) {
	pattern := mixedLiteralPattern("..(?s:.)") + strings.Repeat("x", 307)
	selector := `app:="regexp-budget-control"`
	raw := selector + " " + Regexp{Pattern: pattern}.String()
	if strings.Contains(GuardRegexpExtraFilter(raw, true), "extract_regexp") || strings.Contains(GuardRegexpExtraFilter(raw, false), "extract_regexp") {
		t.Fatal("pipe in an extra filter")
	}
	text := GuardRegexpExact(raw + " | sort by (_time)")
	rest, extra := SplitRegexpFilter(text, 16<<10)
	if len(rest) > 16<<10 || extra != selector || !strings.Contains(rest, pattern) {
		t.Fatalf("selector %q, read %d bytes", extra, len(rest))
	}
	for _, bad := range []string{text + " | stats count()", text + " | filter foo:in(bar)", strings.Replace(text, selector, selector+" OR x:=1", 1)} {
		if q, f := SplitRegexpFilter(bad, 16<<10); q != bad || f != "" {
			t.Fatal("changed selector scope")
		}
	}
	quoted := GuardRegexpExact(Regexp{Pattern: pattern + `\Qx.`}.String())
	q, err := Parse(quoted)
	if err != nil || len(q.Pipes) < 1 {
		t.Fatal("missing capture")
	}
	if _, err := regexp.Compile(q.Pipes[0].(PipeExtractRegexp).Pattern); err != nil {
		t.Fatalf("closing literal quote: %.80s", err)
	}
}
