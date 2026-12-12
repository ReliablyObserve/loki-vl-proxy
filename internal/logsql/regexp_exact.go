package logsql

import (
	"reflect"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// VictoriaLogs before v1.56.0 matches some regexps unlike RE2, the engine Loki's line filters and label matchers use.
// Its matcher (VictoriaMetrics lib/regexutil, VictoriaMetrics#11941 and #11987) reads the regexp, with `.` matching a
// newline, captures dropped and the tree simplified, and takes a fast path that is wrong for three shapes of that
// tree (measured with the library of v1.49.0, v1.55.0 and v1.56.0 against Go's regexp, 712k generated regexps):
//
//   - assertAfterLiteral: a concatenation that starts with a case-sensitive literal and holds ^, \A, \b or \B after
//     it (error\b, id\B, x^). The literal is cut off and the rest matched without the character before it, so rows
//     are kept and dropped wrongly.
//   - dotPlusSubstring: .+L.+, alone or after a literal (.+timeout.+, GET.+api.+). Only the first L after the start
//     (or after the literal) is read, so rows whose first L comes right there are missed; no row is kept wrongly.
//   - orHeadsDotPlus: pieces with a short list of values (a class, an alternation of literals) in front of .+L.+
//     ((GET|POST).+api.+). v1.49 drops those pieces and keeps rows without them.
//
// A stream filter's regexp ({label=~"re"}, the whole value) has the same three shapes, and on v1.49 also .*L.* after
// such pieces. The label filters and selectors the proxy writes are anchored (^(?s:...)$, ^(?-s:...)$) and never take
// these paths: only an unanchored regexp (a line filter) and a stream filter's do.
//
// ExactRegexp rewrites one regexp of such a shape into a form every VictoriaLogs release matches as RE2 does;
// GuardRegexpExact applies it to every regexp filter of a query. The proxy sends the rewrite only to a release
// without the fix (capability gate vl.regexp_re2_exact).

// RegexpRewrite is how a regexp filter is sent: ~Pattern, or, when Guard is set, (~Pattern OR ~Guard ~Exact).
type RegexpRewrite struct {
	Pattern string
	// Guard and Exact are set for .+L.+: the fast path of Pattern misses only rows that hold Guard, which are read
	// again with Exact, a form no fast path reads.
	Guard, Exact string
}

// ExactRegexp returns the rewrite of pattern, a regexp VictoriaLogs matches anywhere in the value (stream false) or
// against the whole value (stream true, a stream filter), and true; false when no fast path of a release before
// v1.56.0 reads pattern wrongly.
func ExactRegexp(pattern string, stream bool) (RegexpRewrite, bool) {
	key := exactMemoKey{pattern: pattern, stream: stream}
	if r, ok := exactMemo.get(key); ok {
		return r.rw, r.ok
	}
	var rw RegexpRewrite
	ok := false
	if mayReadInexactly(pattern) {
		rw, ok = exactRegexp(pattern, stream)
	}
	if len(pattern) <= exactMemoMaxPattern {
		exactMemo.put(key, exactMemoResult{rw: rw, ok: ok})
	}
	return rw, ok
}

// exactMemo holds the answers of exactRegexp for the patterns read recently: the proxy's own guards (numeric, level
// and unit regexps) are a few patterns written into many queries, and each reading simplifies until stable. Two
// generations of at most exactMemoLimit entries each, patterns of at most exactMemoMaxPattern bytes: a bounded memo,
// local to the process.
var exactMemo = &regexpMemo{cur: map[exactMemoKey]exactMemoResult{}}

const (
	exactMemoLimit      = 2048
	exactMemoMaxPattern = 1024
)

type exactMemoKey struct {
	pattern string
	stream  bool
}

type exactMemoResult struct {
	rw RegexpRewrite
	ok bool
}

// regexpMemo is a two-generation map: when the current one is full it becomes the previous one, whose entries are
// moved back on a hit.
type regexpMemo struct {
	mu        sync.Mutex
	cur, prev map[exactMemoKey]exactMemoResult
}

func (m *regexpMemo) get(k exactMemoKey) (exactMemoResult, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.cur[k]; ok {
		return r, true
	}
	r, ok := m.prev[k]
	if ok {
		m.putLocked(k, r)
	}
	return r, ok
}

func (m *regexpMemo) put(k exactMemoKey, r exactMemoResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putLocked(k, r)
}

func (m *regexpMemo) putLocked(k exactMemoKey, r exactMemoResult) {
	if len(m.cur) >= exactMemoLimit {
		m.prev, m.cur = m.cur, make(map[exactMemoKey]exactMemoResult, exactMemoLimit)
	}
	m.cur[k] = r
}

// mayReadInexactly is false when pattern, parsed once, holds no node any of the shapes needs: an assertion on the
// character before (^ or \A past the start, \b, \B) or a run of any character (., or a class of every character, with or without the
// newline). Simplifying never adds one, so exactRegexp, which simplifies until the printed form is stable (costly
// for the large Unicode classes the proxy's own guards hold), runs only on a pattern that may be of a shape.
func mayReadInexactly(pattern string) bool {
	t, err := syntax.Parse(pattern, syntax.Perl|syntax.DotNL)
	if err != nil {
		return false
	}
	if t.Op == syntax.OpConcat && len(t.Sub) > 0 && isStartAssertion(t.Sub[0]) {
		// A leading ^ or \A reads no character before it (^... is how the proxy writes its own guards).
		for _, s := range t.Sub[1:] {
			if holdsShapeNode(s) {
				return true
			}
		}
		return false
	}
	return holdsShapeNode(t)
}

func isStartAssertion(t *syntax.Regexp) bool {
	return t.Op == syntax.OpBeginLine || t.Op == syntax.OpBeginText
}

// holdsShapeNode is whether t or a node under it is one mayReadInexactly looks for.
func holdsShapeNode(t *syntax.Regexp) bool {
	switch t.Op {
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL, syntax.OpBeginLine, syntax.OpBeginText, syntax.OpWordBoundary,
		syntax.OpNoWordBoundary:
		return true
	case syntax.OpCharClass:
		size := 0
		for i := 0; i+1 < len(t.Rune); i += 2 {
			size += int(t.Rune[i+1]-t.Rune[i]) + 1
		}
		if size >= unicode.MaxRune { // every character, or every one but the newline
			return true
		}
	}
	for _, s := range t.Sub {
		if holdsShapeNode(s) {
			return true
		}
	}
	return false
}

// exactRegexp is ExactRegexp past the screen of mayReadInexactly.
func exactRegexp(pattern string, stream bool) (RegexpRewrite, bool) {
	t := matcherTree(pattern, stream)
	if t == nil || t.Op != syntax.OpConcat || len(t.Sub) == 0 {
		return RegexpRewrite{}, false
	}
	subs := t.Sub
	n := len(subs)
	assert := false
	if caseSensitiveLiteral(subs[0]) {
		for _, s := range subs[1:] {
			if readsCharBefore(s) {
				assert = true
				break
			}
		}
	}
	tail := n >= 3 && caseSensitiveLiteral(subs[n-2]) &&
		(dotRun(subs[n-3], syntax.OpPlus) && dotRun(subs[n-1], syntax.OpPlus) ||
			stream && n > 3 && dotRun(subs[n-3], syntax.OpStar) && dotRun(subs[n-1], syntax.OpStar))
	heads := 0
	if tail {
		lo := 0
		if caseSensitiveLiteral(subs[0]) && n > 3 {
			lo = 1
		}
		for _, s := range subs[lo : n-3] {
			if !listedValues(s) {
				tail = false
				break
			}
			heads++
		}
		if stream && dotRun(subs[n-1], syntax.OpStar) && heads == 0 {
			tail = false // .*L.* alone is a substring test, right on every release
		}
	}
	switch {
	case !assert && !tail:
		return RegexpRewrite{}, false
	case stream:
		// (?m:^) holds at the start of every value: no literal prefix, no values list and no fast path is left.
		return RegexpRewrite{Pattern: "(?m:^)(?:" + closeQuote(pattern) + ")"}, true
	case assert:
		// VictoriaLogs drops a leading .* only after it found no literal prefix, then matches pattern with Go's regexp.
		return RegexpRewrite{Pattern: ".*(?:" + closeQuote(pattern) + ")"}, true
	case heads > 0:
		return RegexpRewrite{Pattern: slowExactRegexp(pattern)}, true
	}
	guard := "^" + regexp.QuoteMeta(string(subs[n-2].Rune))
	if n == 4 {
		guard = regexp.QuoteMeta(string(subs[0].Rune) + string(subs[n-2].Rune))
	}
	return RegexpRewrite{Pattern: pattern, Guard: guard, Exact: slowExactRegexp(pattern)}, true
}

// closeQuote is pattern with a \Q that runs to its end closed by \E, so a group written around it is closed by its
// own parenthesis and not quoted into the literal.
func closeQuote(pattern string) string {
	for i := 0; i+1 < len(pattern); i++ {
		if pattern[i] != '\\' {
			continue
		}
		if pattern[i+1] != 'Q' {
			i++
			continue
		}
		end := strings.Index(pattern[i+2:], `\E`)
		if end < 0 {
			return pattern + `\E`
		}
		i += 2 + end + 1
	}
	return pattern
}

// slowExactRegexp is an unanchored pattern that ends in .+ with that .+ written as one . (the same rows match), so no
// fast path reads it; another spelling gets an always-true assertion in front, which no fast path reads either.
func slowExactRegexp(pattern string) string {
	n := len(pattern)
	if n >= 2 && pattern[n-2:] == ".+" {
		slashes := 0
		for i := n - 3; i >= 0 && pattern[i] == '\\'; i-- {
			slashes++
		}
		if slashes%2 == 0 {
			return pattern[:n-1]
		}
	}
	return `(?:\b|\B)(?:` + closeQuote(pattern) + ")"
}

// matcherTree is pattern as VictoriaLogs' matcher decides its fast paths on it: read with . matching a newline,
// captures seen through, empty matches dropped, simplified until its printed form stops changing; for a stream filter
// also without ^ at the start and $ at the end. Nil when pattern does not parse.
func matcherTree(pattern string, stream bool) *syntax.Regexp {
	t, err := syntax.Parse(pattern, syntax.Perl|syntax.DotNL)
	if err != nil {
		return nil
	}
	printed := t.String()
	for range 16 {
		t = seeThrough(t).Simplify()
		again := t.String()
		if again == printed {
			break
		}
		printed = again
		if t, err = syntax.Parse(again, syntax.Perl|syntax.DotNL); err != nil {
			return nil
		}
	}
	if stream && t.Op == syntax.OpConcat {
		subs := t.Sub
		for len(subs) > 0 && subs[0].Op == syntax.OpBeginText {
			subs = subs[1:]
		}
		for len(subs) > 0 && subs[len(subs)-1].Op == syntax.OpEndText {
			subs = subs[:len(subs)-1]
		}
		t = &syntax.Regexp{Op: syntax.OpConcat, Sub: subs}
	}
	return t
}

// seeThrough is t with its captures replaced by what they hold and the empty matches of a concatenation dropped.
func seeThrough(t *syntax.Regexp) *syntax.Regexp {
	if t.Op == syntax.OpCapture {
		return seeThrough(t.Sub[0])
	}
	if len(t.Sub) == 0 {
		return t
	}
	out := *t
	out.Sub = make([]*syntax.Regexp, 0, len(t.Sub))
	for _, s := range t.Sub {
		s = seeThrough(s)
		switch {
		case t.Op == syntax.OpConcat && s.Op == syntax.OpEmptyMatch:
			continue
		case t.Op == syntax.OpConcat && s.Op == syntax.OpConcat:
			out.Sub = append(out.Sub, s.Sub...)
			continue
		}
		out.Sub = append(out.Sub, s)
	}
	if t.Op == syntax.OpConcat {
		switch len(out.Sub) {
		case 0:
			return &syntax.Regexp{Op: syntax.OpEmptyMatch}
		case 1:
			return out.Sub[0]
		}
	}
	return &out
}

func caseSensitiveLiteral(t *syntax.Regexp) bool {
	return t.Op == syntax.OpLiteral && t.Flags&syntax.FoldCase == 0
}

// dotRun is .+ (op OpPlus) or .* (OpStar) of a dot that matches every character.
func dotRun(t *syntax.Regexp, op syntax.Op) bool {
	return t.Op == op && t.Sub[0].Op == syntax.OpAnyChar
}

// readsCharBefore is whether t holds an assertion on the character before the position: ^, \A, \b or \B.
func readsCharBefore(t *syntax.Regexp) bool {
	switch t.Op {
	case syntax.OpBeginLine, syntax.OpBeginText, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return true
	}
	for _, s := range t.Sub {
		if readsCharBefore(s) {
			return true
		}
	}
	return false
}

// listedValues is whether VictoriaLogs' matcher lists the values t matches (a literal, a class of at most 100
// characters, an alternation or concatenation of such): the pieces v1.49 drops in front of .+L.+.
func listedValues(t *syntax.Regexp) bool {
	switch t.Op {
	case syntax.OpLiteral:
		return t.Flags&syntax.FoldCase == 0
	case syntax.OpEmptyMatch:
		return true
	case syntax.OpCharClass:
		n := 0
		for i := 0; i+1 < len(t.Rune); i += 2 {
			n += int(t.Rune[i+1]-t.Rune[i]) + 1
			if n > 100 {
				return false
			}
		}
		return true
	case syntax.OpAlternate, syntax.OpConcat:
		for _, s := range t.Sub {
			if !listedValues(s) {
				return false
			}
		}
		return true
	}
	return false
}

// GuardRegexpExact returns text, a query about to be sent to a VictoriaLogs release before v1.56.0, with every
// regexp filter (~"re", field:~"re", their negations, the stream filter's =~ and !~) of a shape that release's matcher
// reads unlike RE2 rewritten by ExactRegexp. A text without such a regexp, the common case, is returned as it is,
// unread past a byte screen; a text the proxy's LogsQL parser does not read is returned as it is too.
func GuardRegexpExact(text string) string {
	if !mayHoldInexactRegexp(text) {
		return text
	}
	q, err := Parse(text)
	if err != nil {
		return text
	}
	r, changed := rewriteRegexps(reflect.ValueOf(q).Elem())
	if !changed {
		return text
	}
	guarded := r.Interface().(Query)
	return guarded.String()
}

// GuardRegexpExactFilter is GuardRegexpExact for a typed filter: f with each regexp filter in it rewritten by
// ExactRegexp, or f itself when none is.
func GuardRegexpExactFilter(f FilterExpr) FilterExpr {
	if f == nil {
		return nil
	}
	v := reflect.New(reflect.TypeOf((*FilterExpr)(nil)).Elem()).Elem()
	v.Set(reflect.ValueOf(f))
	if r, changed := rewriteRegexps(v); changed {
		return r.Interface().(FilterExpr)
	}
	return f
}

// mayHoldInexactRegexp screens a LogsQL text the proxy wrote: true when it holds a regexp filter (~) and a quoted
// string with one of the marks every regexp of the three shapes holds (regexpMarks). It reads each quoted string once
// and allocates nothing.
func mayHoldInexactRegexp(text string) bool { return screenLogsQLRegexps(text) }

// screenLogsQLRegexps is mayHoldInexactRegexp: a LogsQL text's regexps are the strings after a ~ (~, !~, :~ and a
// stream filter's =~ and !~), so only the token after each ~ is read, and a quoted regexp with a mark
// is read (unquoted as the scanner does) and asked of ExactRegexp, whose memo answers the proxy's own guard regexps
// at once: true only when a regexp of the text may be rewritten. A bare regexp with a mark, or a quoted one this
// does not unquote, is true unread.
func screenLogsQLRegexps(text string) bool {
	if strings.IndexByte(text, '~') < 0 {
		return false
	}
	streamOps := strings.Contains(text, "=~") || strings.Contains(text, "!~")
	// Each ~ is read with the token after it. A ~ inside a quoted string only adds a candidate; a regexp always
	// follows a ~ that is an operator, so none is passed over.
	for i := 0; ; i++ {
		k := strings.IndexByte(text[i:], '~')
		if k < 0 {
			return false
		}
		i += k
		j := skipSpaceAndComments(text, i+1)
		if j < len(text) && (text[j] == '"' || text[j] == '`' || text[j] == '\'') {
			c := text[j]
			e := j + 1
			for ; e < len(text) && text[e] != c; e++ {
				if text[e] == '\\' && c != '`' {
					e++
				}
			}
			end := min(e, len(text))
			if regexpMarks(text[j+1:end], streamOps) && quotedRegexpMayRewrite(text, j, end, c) {
				return true
			}
			continue
		}
		e := j
		for e < len(text) && spaceAt(text, e) == 0 && !strings.ContainsRune(")(|,}\"'`", rune(text[e])) {
			e++
		}
		if e > j && regexpMarks(text[j:e], streamOps) {
			return true
		}
	}
}

// skipSpaceAndComments is the index of the first byte at or after i that is neither white space nor in a # comment
// (to the end of its line), as the scanner skips between tokens.
func skipSpaceAndComments(text string, i int) int {
	for i < len(text) {
		if text[i] == '#' {
			n := strings.IndexByte(text[i:], '\n')
			if n < 0 {
				return len(text)
			}
			i += n
			continue
		}
		n := spaceAt(text, i)
		if n == 0 {
			return i
		}
		i += n
	}
	return i
}

// spaceAt is the length of the white space rune (unicode.IsSpace, as the scanner reads it) at text[i], or 0.
func spaceAt(text string, i int) int {
	if i >= len(text) {
		return 0
	}
	if c := text[i]; c < utf8.RuneSelf {
		if c == ' ' || c >= '\t' && c <= '\r' {
			return 1
		}
		return 0
	}
	if r, n := utf8.DecodeRuneInString(text[i:]); unicode.IsSpace(r) {
		return n
	}
	return 0
}

// quotedRegexpMayRewrite is whether the regexp quoted by q at text[start:end] (end at its closing quote, or the end
// of text) may be rewritten by ExactRegexp, as a filter or a stream filter's: true when it is not read.
func quotedRegexpMayRewrite(text string, start, end int, q byte) bool {
	var pattern string
	switch {
	case end >= len(text):
		return true
	case q == '`':
		pattern = text[start+1 : end]
	case q == '"':
		u, err := strconv.Unquote(text[start : end+1])
		if err != nil {
			return true
		}
		pattern = u
	default:
		return true
	}
	if _, ok := ExactRegexp(pattern, false); ok {
		return true
	}
	_, ok := ExactRegexp(pattern, true)
	return ok
}

// screenRegexpMarks is mayHoldInexactRegexp; with logqlComments a # outside a quoted string starts a comment to the
// end of the line, as in LogQL, whose quotes are not strings.
func screenRegexpMarks(text string, logqlComments bool) bool {
	if strings.IndexByte(text, '~') < 0 {
		return false
	}
	streamOps := strings.Contains(text, "=~") || strings.Contains(text, "!~")
	for i := 0; i < len(text); i++ {
		q := text[i]
		if q == '#' && logqlComments {
			for i < len(text) && text[i] != '\n' {
				i++
			}
			continue
		}
		if q == '~' {
			// A bare (unquoted) regexp after the operator.
			j := i + 1
			for j < len(text) && (text[j] == ' ' || text[j] == '\t' || text[j] == '\n' || text[j] == '\r') {
				j++
			}
			k := j
			for k < len(text) && !strings.ContainsRune(" \t\n\r)(|,}\"'`", rune(text[k])) {
				k++
			}
			if k > j && regexpMarks(text[j:k], streamOps) {
				return true
			}
			continue
		}
		if q != '"' && q != '`' && q != '\'' {
			continue
		}
		j := i + 1
		for ; j < len(text) && text[j] != q; j++ {
			if text[j] == '\\' && q != '`' {
				j++
			}
		}
		if j > len(text) {
			j = len(text)
		}
		if regexpMarks(text[i+1:min(j, len(text))], streamOps) {
			return true
		}
		i = j
	}
	return false
}

// MayHoldInexactRegexpText screens a LogsQL text the way the guard screens the text it sends: false only when no
// quoted (or bare) regexp in it can be of a shape ExactRegexp rewrites. It allocates nothing.
func MayHoldInexactRegexpText(text string) bool {
	return mayHoldInexactRegexp(text)
}

// MayHoldInexactRegexpLogQL is MayHoldInexactRegexpText for a LogQL query, whose # starts a comment.
func MayHoldInexactRegexpLogQL(query string) bool {
	return screenRegexpMarks(query, true)
}

// regexpMarks reports the marks of the three shapes in s, the text of a regexp as quoted (its backslashes possibly
// doubled): an assertion on the character before (\b, \B, \A, or a ^ after something other than the start and group
// openers), two one-or-more repeats (+, {n,}), an escape that can spell any of them (\x, \u, \U, an octal digit)
// and, when stream filters are about (streamOps), two * (the values-list .*L.* of a stream filter).
func regexpMarks(s string, streamOps bool) bool {
	repeats, stars := 0, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			mark, skip := escapeMark(s, i)
			if mark {
				return true
			}
			i += skip
		case '+':
			repeats++
		case '{':
			if i+1 < len(s) && (s[i+1] >= '0' && s[i+1] <= '9' || s[i+1] == ',') {
				repeats++
			}
		case '*':
			stars++
		case '^':
			if i > 0 && s[i-1] == '[' && (i < 2 || s[i-2] != '\\') {
				continue // a negated class
			}
			if !atRegexpStart(s[:i]) {
				return true
			}
		}
	}
	return repeats >= 2 || streamOps && stars >= 2
}

// escapeMark reads the backslash at s[i]: mark is whether it starts an escape of the regexpMarks kind, and skip how
// many bytes after it the scan passes over.
func escapeMark(s string, i int) (mark bool, skip int) {
	if i+1 >= len(s) {
		return false, 0
	}
	switch n := s[i+1]; {
	case n == '\\':
		// A backslash of the regexp, quoted: the regexp's escape follows.
		return i+2 < len(s) && (s[i+2] == 'b' || s[i+2] == 'B' || s[i+2] == 'A'), 1
	case n == 'b' || n == 'B' || n == 'A' || n == 'x' || n == 'u' || n == 'U' || n >= '0' && n <= '7':
		// The regexp's escape in a raw string, or a quoting escape that can spell any character.
		return true, 0
	}
	return false, 1
}

// atRegexpStart is whether before, the text of a quoted regexp up to a ^, is only group openers and flag groups
// ((, (?:, (?i), (?s:): nothing that matches a character can come before the ^.
func atRegexpStart(before string) bool {
	for len(before) > 0 {
		switch {
		case strings.HasSuffix(before, "("):
			before = before[:len(before)-1]
		case strings.HasSuffix(before, ":") || strings.HasSuffix(before, ")"):
			k := strings.LastIndex(before, "(?")
			if k < 0 {
				return false
			}
			for _, c := range before[k+2 : len(before)-1] {
				if (c < 'a' || c > 'z') && c != '-' {
					return false
				}
			}
			before = before[:k]
		default:
			return false
		}
	}
	return true
}

var (
	streamFilterType    = reflect.TypeOf(StreamFilter{})
	streamFilterAnyType = reflect.TypeOf(StreamFilterAny{})
)

// rewriteRegexps returns v with every regexp filter under it rewritten (exactRegexpFilter), and whether one was. A
// value with nothing to rewrite is returned as it is.
func rewriteRegexps(v reflect.Value) (reflect.Value, bool) {
	switch v.Kind() {
	case reflect.Interface:
		return rewriteRegexpsInterface(v)
	case reflect.Struct:
		return rewriteRegexpsStruct(v)
	case reflect.Slice:
		var out reflect.Value
		for i := 0; i < v.Len(); i++ {
			r, changed := rewriteRegexps(v.Index(i))
			if !changed {
				continue
			}
			if !out.IsValid() {
				out = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
				reflect.Copy(out, v)
			}
			out.Index(i).Set(r)
		}
		if out.IsValid() {
			return out, true
		}
		return v, false
	case reflect.Pointer:
		if v.IsNil() {
			return v, false
		}
		r, changed := rewriteRegexps(v.Elem())
		if !changed {
			return v, false
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(r)
		return out, true
	}
	return v, false
}

// rewriteRegexpsInterface is rewriteRegexps of an interface value: a filter of the exact form is left as it is, a
// regexp filter is rewritten, and any other value is walked.
func rewriteRegexpsInterface(v reflect.Value) (reflect.Value, bool) {
	if v.IsNil() {
		return v, false
	}
	var r reflect.Value
	changed := false
	switch f := v.Elem().Interface().(type) {
	case OrExpr:
		if exactForm(f.Left, f.Right) {
			return v, false
		}
		r, changed = rewriteRegexps(v.Elem())
	case Group:
		if any, ok := f.Expr.(AnyOf); ok && len(any) == 2 && exactForm(any[0], any[1]) {
			return v, false
		}
		r, changed = rewriteRegexps(v.Elem())
	case Regexp:
		var e FilterExpr
		if e, changed = exactRegexpFilter(f); changed {
			r = reflect.ValueOf(e)
		}
	case FieldFilter:
		var e FilterExpr
		if e, changed = exactFieldRegexpFilter(f); changed {
			r = reflect.ValueOf(e)
		}
	default:
		r, changed = rewriteRegexps(v.Elem())
	}
	if !changed {
		return v, false
	}
	out := reflect.New(v.Type()).Elem()
	out.Set(r)
	return out, true
}

// rewriteRegexpsStruct is rewriteRegexps of a struct value: a stream filter's regexps are rewritten
// (exactStreamMatchers), and any other struct is walked field by field.
func rewriteRegexpsStruct(v reflect.Value) (reflect.Value, bool) {
	switch v.Type() {
	case streamFilterType:
		s := v.Interface().(StreamFilter)
		m, changed := exactStreamMatchers(s.Matchers)
		if !changed {
			return v, false
		}
		return reflect.ValueOf(StreamFilter{Matchers: m}), true
	case streamFilterAnyType:
		s := v.Interface().(StreamFilterAny)
		var groups [][]LabelMatcher
		for i, g := range s.Groups {
			m, changed := exactStreamMatchers(g)
			if !changed {
				continue
			}
			if groups == nil {
				groups = append([][]LabelMatcher(nil), s.Groups...)
			}
			groups[i] = m
		}
		if groups == nil {
			return v, false
		}
		s.Groups = groups
		return reflect.ValueOf(s), true
	}
	var out reflect.Value
	for i := 0; i < v.NumField(); i++ {
		if !v.Type().Field(i).IsExported() {
			continue
		}
		r, changed := rewriteRegexps(v.Field(i))
		if !changed {
			continue
		}
		if !out.IsValid() {
			out = reflect.New(v.Type()).Elem()
			out.Set(v)
		}
		out.Field(i).Set(r)
	}
	if out.IsValid() {
		return out, true
	}
	return v, false
}

// exactForm is whether left OR right is the form ExactRegexp writes for a .+L.+ filter (left the filter, right its
// guard and exact form), so the guard leaves a query it already wrote as it is.
func exactForm(left, right FilterExpr) bool {
	both, ok := right.(AllOf)
	if !ok || len(both) != 2 {
		return false
	}
	field, pattern, ok := regexpLeaf(left)
	if !ok {
		return false
	}
	rw, ok := ExactRegexp(pattern, false)
	if !ok || rw.Guard == "" {
		return false
	}
	gf, g, ok1 := regexpLeaf(both[0])
	ef, e, ok2 := regexpLeaf(both[1])
	return ok1 && ok2 && gf == field && ef == field && g == rw.Guard && e == rw.Exact
}

// regexpLeaf is the field ("" for the message) and pattern of a regexp filter.
func regexpLeaf(f FilterExpr) (field, pattern string, ok bool) {
	switch f := f.(type) {
	case Regexp:
		return "", f.Pattern, true
	case FieldFilter:
		if f.Op == FieldOpRegexp && !f.Negate {
			return f.Field, f.Value, true
		}
	}
	return "", "", false
}

// exactRegexpFilter is the message filter ~"re" as ExactRegexp writes it.
func exactRegexpFilter(f Regexp) (FilterExpr, bool) {
	rw, ok := ExactRegexp(f.Pattern, false)
	if !ok {
		return f, false
	}
	if rw.Guard == "" {
		return Regexp{Pattern: rw.Pattern}, true
	}
	return Group{Expr: AnyOf{Regexp{Pattern: rw.Pattern}, AllOf{Regexp{Pattern: rw.Guard}, Regexp{Pattern: rw.Exact}}}}, true
}

// exactFieldRegexpFilter is the field filter field:~"re" (NOT when negated) as ExactRegexp writes it; any other field
// filter is returned as it is.
func exactFieldRegexpFilter(f FieldFilter) (FilterExpr, bool) {
	if f.Op != FieldOpRegexp {
		return f, false
	}
	rw, ok := ExactRegexp(f.Value, false)
	if !ok {
		return f, false
	}
	if rw.Guard == "" {
		f.Value, f.Backquoted = rw.Pattern, false
		return f, true
	}
	field := func(pattern string) FilterExpr {
		return FieldFilter{Field: f.Field, Op: FieldOpRegexp, Value: pattern}
	}
	var out FilterExpr = Group{Expr: AnyOf{field(rw.Pattern), AllOf{field(rw.Guard), field(rw.Exact)}}}
	if f.Negate {
		out = NotExpr{Expr: out}
	}
	return out, true
}

// exactStreamMatchers is matchers with each =~ and !~ value as ExactRegexp writes a stream filter's regexp.
func exactStreamMatchers(matchers []LabelMatcher) ([]LabelMatcher, bool) {
	var out []LabelMatcher
	for i, m := range matchers {
		if m.Op != "=~" && m.Op != "!~" {
			continue
		}
		rw, ok := ExactRegexp(m.Value, true)
		if !ok {
			continue
		}
		if out == nil {
			out = append([]LabelMatcher(nil), matchers...)
		}
		out[i].Value = rw.Pattern
	}
	return out, out != nil
}
