package logsql

import (
	"reflect"
	"regexp"
	"regexp/syntax"
	"slices"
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
// Every release also reads unflagged dots as including newline, and can lose an explicit dot-all flag when
// printing a suffix. The newline branch is corrected on every release. GuardRegexpExact includes both corrections;
// GuardRegexpNewlines leaves the older fast paths alone when the backend already fixed those.

// RegexpRewrite is how a regexp filter is sent: ~Pattern, or, when Guard is set, (~Pattern OR ~Guard ~Exact).
type RegexpRewrite struct {
	Pattern string
	// Guard and Exact are set for .+L.+: the fast path of Pattern misses only rows that hold Guard, which are read
	// again with Exact, a form no fast path reads.
	Guard, Exact string
	// NewlineExact reads values containing a newline; Pattern and its Guard/Exact form read all other values.
	NewlineExact string
}

// ExactRegexp returns the legacy and newline rewrite of pattern, matched anywhere in the value (stream false) or
// against the whole value (stream true, a stream filter), and true; false when neither correction is needed.
func ExactRegexp(pattern string, stream bool) (RegexpRewrite, bool) {
	return exactRegexpMemo(pattern, stream, true)
}

// RegexpHasLegacyFastPath reports a matcher shape requiring correction before v1.56.0, excluding newline normalization.
// It uses the guard's evaluator and bounded memo so cache fences can conservatively screen mapped label names
// without treating every ordinary anchored dot regexp as a legacy defect.
func RegexpHasLegacyFastPath(pattern string, stream bool) bool {
	_, ok := exactRegexpMemoMode(pattern, stream, true, stream, true)
	return ok
}

func exactRegexpMemo(pattern string, stream, legacy bool) (RegexpRewrite, bool) {
	return exactRegexpMemoFor(pattern, stream, legacy, stream)
}

func exactRegexpMemoFor(pattern string, stream, legacy, dotNL bool) (RegexpRewrite, bool) {
	return exactRegexpMemoMode(pattern, stream, legacy, dotNL, false)
}

func exactRegexpMemoMode(pattern string, stream, legacy, dotNL, legacyOnly bool) (RegexpRewrite, bool) {
	key := exactMemoKey{pattern: pattern, stream: stream, legacy: legacy, dotNL: dotNL, legacyOnly: legacyOnly}
	if r, ok := exactMemo.get(key); ok {
		return r.rw, r.ok
	}
	var rw RegexpRewrite
	ok := false
	if mayReadInexactly(pattern) {
		if legacyOnly {
			rw, ok = legacyExactRegexp(pattern, stream)
		} else {
			rw, ok = exactRegexpModeFor(pattern, stream, legacy, dotNL)
		}
	}
	if len(pattern) <= exactMemoMaxPattern {
		exactMemo.put(key, exactMemoResult{rw: rw, ok: ok})
	}
	return rw, ok
}

// exactMemo holds the answers of exactRegexpMode for the patterns read recently: the proxy's own guards (numeric, level
// and unit regexps) are a few patterns written into many queries, and each reading simplifies until stable. Two
// generations of at most exactMemoLimit entries each, patterns of at most exactMemoMaxPattern bytes: a bounded memo,
// local to the process.
var exactMemo = &regexpMemo{cur: map[exactMemoKey]exactMemoResult{}}

const (
	exactMemoLimit      = 2048
	exactMemoMaxPattern = 1024
	// Splitting keeps the faster matcher only while neither spelling is large enough to dominate query size.
	exactSplitMaxPattern = 1024
	// Leave room for the stats and other pipes a caller can append to a lowered filter.
	exactSplitMaxQuery = 8192
)

type exactMemoKey struct {
	pattern    string
	stream     bool
	legacy     bool
	dotNL      bool
	legacyOnly bool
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
// newline). Simplifying never adds one, so the legacy reading, which simplifies until the printed form is stable (costly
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

func exactRegexpMode(pattern string, stream, legacy bool) (RegexpRewrite, bool) {
	return exactRegexpModeFor(pattern, stream, legacy, stream)
}

func exactRegexpModeFor(pattern string, stream, legacy, dotNL bool) (RegexpRewrite, bool) {
	var rw RegexpRewrite
	if legacy {
		rw, _ = legacyExactRegexp(pattern, stream)
	}
	base := rw.Pattern
	if base == "" {
		base = pattern
	}
	if len(pattern) > exactSplitMaxPattern && needsNewlineExact(base) {
		// Splitting duplicates the predicate, and expanding every dot-all node can exceed the backend's
		// query limit even when the original fits. Large predicates use one exact matcher in either mode.
		return RegexpRewrite{Pattern: singleExactRegexp(pattern, dotNL, true)}, true
	}
	if exact, needed := newlineExactRegexp(base, dotNL); needed {
		if len(exact) > exactSplitMaxPattern {
			return RegexpRewrite{Pattern: singleExactRegexp(pattern, dotNL, true)}, true
		}
		if stream {
			return RegexpRewrite{Pattern: exact}, true
		}
		rw.Pattern, rw.NewlineExact = base, exact
	}
	return rw, rw.Pattern != ""
}

// newlineExactRegexp preserves Go RE2's newline reading through VictoriaLogs parsing and suffix printing. A leading
// assertion prevents a literal prefix being removed. Every dot that includes newline is an explicit alternative of
// a dot excluding newline and a newline followed by an always-true assertion: simplification cannot merge them back
// into a lone dot whose (?s) flag VictoriaLogs drops. Dots excluding newline retain their explicit (?-s) spelling.
// This pattern is used only for newline-containing values; ordinary lines keep the cheaper existing matcher.
func newlineExactRegexp(pattern string, dotNL bool) (string, bool) {
	if !needsNewlineExact(pattern) {
		return "", false
	}
	return singleExactRegexp(pattern, dotNL, false), true
}

func needsNewlineExact(pattern string) bool {
	backend, err := syntax.Parse(pattern, syntax.Perl|syntax.DotNL)
	return err == nil && holdsAnyChar(backend)
}

func singleExactRegexp(pattern string, dotNL, compact bool) string {
	flags := syntax.Perl
	if dotNL {
		flags |= syntax.DotNL
	}
	t, err := syntax.Parse(pattern, flags)
	if err != nil {
		return ""
	}
	if compact {
		t = compactDotRuns(t)
	}
	out := &syntax.Regexp{Op: syntax.OpConcat, Sub: []*syntax.Regexp{alwaysAssert(), newlineDots(t, false)}}
	text := out.String()
	if !compact || len(strconv.Quote(text)) <= exactSplitMaxQuery {
		return text
	}
	if flatDotAll(t) {
		// A single global s scope cannot lose a local dot-all flag. This is
		// safe only if the prefix survives and no dot requires s off. Select
		// it by the expanded size, including when its source is much shorter.
		if t.Sub[0].Equal(alwaysAssert()) {
			return t.String()
		}
		out.Sub[1] = t
		return out.String()
	}
	// Keep the existing short forms above. Only an expansion that still needs
	// the large spelling pays for factoring runs interrupted by literals or
	// an irregular prefix before a periodic suffix.
	t = compactExactRuns(t, true)
	out.Sub[1] = newlineDots(t, false)
	text = out.String()
	if len(strconv.Quote(text)) <= exactSplitMaxQuery {
		return text
	}
	// Repeat compaction can make a large source small. Keep its ordinary
	// encoding above unless the quoted expansion still exceeds the budget.
	out.Sub[1] = newlineDots(t, true)
	return out.String()
}

func flatDotAll(t *syntax.Regexp) bool {
	if t.Op != syntax.OpConcat {
		return false
	}
	dot := false
	for i, s := range t.Sub {
		switch s.Op {
		case syntax.OpLiteral:
			if s.Flags&syntax.FoldCase != 0 {
				return false
			}
		case syntax.OpAnyChar:
			dot = true
		default:
			if i != 0 || !s.Equal(alwaysAssert()) {
				return false
			}
		}
	}
	return dot
}

// compactDotRuns coalesces adjacent dot nodes with identical or repeating newline modes before newline expansion.
// Adjacent bounded repeats keep RE2's per-repeat limit of 1000; nesting repeats to represent their product would
// violate that same limit.
func compactDotRuns(t *syntax.Regexp) *syntax.Regexp { return compactExactRuns(t, false) }

// compactExactRuns keeps the original adjacent-dot prefix pass when literals
// is false. The additional pass factors bare literal/dot sequences at both
// ends of each run, without repeatedly rescanning its remainder.
func compactExactRuns(t *syntax.Regexp, literals bool) *syntax.Regexp {
	if len(t.Sub) == 0 || t.Op == syntax.OpRepeat {
		// A bounded repeat already limits the product of repetitions under it. Adding an inner repeat can
		// make a valid concatenation exceed RE2's nested-repeat limit, even when both counts are <=1000.
		return t
	}
	out := *t
	out.Sub = make([]*syntax.Regexp, 0, len(t.Sub))
	for i := 0; i < len(t.Sub); {
		s := t.Sub[i]
		if t.Op != syntax.OpConcat || !exactRunAtom(s, literals) {
			out.Sub = append(out.Sub, compactExactRuns(s, literals))
			i++
			continue
		}
		end := i + 1
		for end < len(t.Sub) && exactRunAtom(t.Sub[end], literals) {
			end++
		}
		run := t.Sub[i:end]
		i = end
		var symbols []int
		var period, count int
		if literals {
			symbols = exactRunSymbols(run)
			period, count = exactRepeatPrefix(len(symbols), func(i, j int) bool { return symbols[i] == symbols[j] })
		} else {
			period, count = exactRepeatPrefix(len(run), func(i, j int) bool { return run[i].Op == run[j].Op })
		}
		if count > 1 {
			out.Sub = appendExactPeriod(out.Sub, run, period, count)
			run = run[period*count:]
			if literals {
				symbols = symbols[period*count:]
			}
		}
		if literals && len(run) > 1 {
			// One reverse pass finds a recurring suffix after a prefix that
			// cannot repeat. Recursive suffix searches could be quadratic.
			slices.Reverse(symbols)
			period, count = exactRepeatPrefix(len(symbols), func(i, j int) bool { return symbols[i] == symbols[j] })
			slices.Reverse(symbols)
			at := len(run)
			if count > 1 {
				at -= period * count
			}
			out.Sub = appendInteriorRepeats(out.Sub, run[:at], symbols[:at])
			if count > 1 {
				out.Sub = appendExactPeriod(out.Sub, run[at:], period, count)
			}
			continue
		}
		out.Sub = appendExactRemainder(out.Sub, run)
	}
	return &out
}

func isDotOp(op syntax.Op) bool { return op == syntax.OpAnyChar || op == syntax.OpAnyCharNotNL }

func exactRunAtom(t *syntax.Regexp, literals bool) bool {
	return isDotOp(t.Op) || literals && t.Op == syntax.OpLiteral
}

// Intern literals once so KMP compares fixed-size symbols, including when a
// long literal shares many prefixes with other literals. Only FoldCase changes
// a literal's meaning; dot newline modes are represented by their operators.
func exactRunSymbols(run []*syntax.Regexp) []int {
	type atom struct {
		op      syntax.Op
		literal string
		fold    bool
	}
	ids := make(map[atom]int)
	out := make([]int, len(run))
	for i, sub := range run {
		key := atom{op: sub.Op}
		if sub.Op == syntax.OpLiteral {
			key.literal, key.fold = string(sub.Rune), sub.Flags&syntax.FoldCase != 0
		}
		id, ok := ids[key]
		if !ok {
			id = len(ids) + 1
			ids[key] = id
		}
		out[i] = id
	}
	return out
}

// Distinct literal ends can hide a repeated middle from both prefix passes.
// Check only short units here so the work per input symbol stays bounded.
// Extend a match only after three copies agree, then skip all consumed atoms.
func appendInteriorRepeats(dst, run []*syntax.Regexp, symbols []int) []*syntax.Regexp {
	const maxUnit = 16
	start := 0
	for i := 0; i < len(symbols); {
		unit := 1
		for ; unit <= maxUnit && i+3*unit <= len(symbols); unit++ {
			if slices.Equal(symbols[i:i+2*unit], symbols[i+unit:i+3*unit]) {
				break
			}
		}
		if unit > maxUnit || i+3*unit > len(symbols) {
			i++
			continue
		}
		end := i + 3*unit
		for end+unit <= len(symbols) && slices.Equal(symbols[i:i+unit], symbols[end:end+unit]) {
			end += unit
		}
		dst = appendExactRemainder(dst, run[start:i])
		dst = appendExactPeriod(dst, run[i:end], unit, (end-i)/unit)
		start, i = end, end
	}
	return appendExactRemainder(dst, run[start:])
}

func appendExactPeriod(dst, run []*syntax.Regexp, period, count int) []*syntax.Regexp {
	s := run[0]
	if period > 1 {
		s = &syntax.Regexp{Op: syntax.OpConcat, Sub: run[:period]}
	}
	return appendExactRepeats(dst, s, count)
}

func appendExactRemainder(dst, run []*syntax.Regexp) []*syntax.Regexp {
	for len(run) > 0 {
		n := 1
		if isDotOp(run[0].Op) {
			for n < len(run) && run[n].Op == run[0].Op {
				n++
			}
		}
		dst = appendExactRepeats(dst, run[0], n)
		run = run[n:]
	}
	return dst
}

// exactRepeatPrefix finds the longest prefix consisting of at least two
// copies of one sequence. KMP compares dot modes or interned literal/dot
// keys in linear time, even when the last unit is incomplete.
func exactRepeatPrefix(size int, equal func(i, j int) bool) (period, count int) {
	period, count = size, 1
	if size < 2 {
		return period, count
	}
	prefix := make([]int, size)
	for i := 1; i < size; i++ {
		j := prefix[i-1]
		for j > 0 && !equal(i, j) {
			j = prefix[j-1]
		}
		if equal(i, j) {
			j++
		}
		prefix[i] = j
		length := i + 1
		unit := length - j
		if unit < length && length%unit == 0 {
			period, count = unit, length/unit
		}
	}
	return period, count
}

func appendExactRepeats(dst []*syntax.Regexp, s *syntax.Regexp, n int) []*syntax.Regexp {
	for n > 0 {
		size := min(n, 1000)
		if size == 1 {
			dst = append(dst, s)
		} else {
			dst = append(dst, &syntax.Regexp{Op: syntax.OpRepeat, Min: size, Max: size, Sub: []*syntax.Regexp{s}})
		}
		n -= size
	}
	return dst
}

func holdsAnyChar(t *syntax.Regexp) bool {
	if anyRune(t) {
		return true
	}
	for _, s := range t.Sub {
		if holdsAnyChar(s) {
			return true
		}
	}
	return false
}

func anyRune(t *syntax.Regexp) bool {
	return t.Op == syntax.OpAnyChar || t.Op == syntax.OpCharClass && len(t.Rune) == 2 &&
		t.Rune[0] == 0 && t.Rune[1] == unicode.MaxRune
}

func alwaysAssert() *syntax.Regexp {
	return &syntax.Regexp{Op: syntax.OpAlternate, Sub: []*syntax.Regexp{
		{Op: syntax.OpWordBoundary}, {Op: syntax.OpNoWordBoundary},
	}}
}

func newlineDots(t *syntax.Regexp, large bool) *syntax.Regexp {
	if anyRune(t) {
		tail := alwaysAssert()
		if large {
			// A zero-width optional assertion after a literal newline can always
			// be skipped and keeps the alternative from collapsing into a dot.
			tail = &syntax.Regexp{Op: syntax.OpQuest, Sub: []*syntax.Regexp{{Op: syntax.OpBeginText}}}
		}
		return &syntax.Regexp{Op: syntax.OpAlternate, Sub: []*syntax.Regexp{
			{Op: syntax.OpAnyCharNotNL},
			{Op: syntax.OpConcat, Sub: []*syntax.Regexp{{Op: syntax.OpLiteral, Rune: []rune{'\n'}}, tail}},
		}}
	}
	if len(t.Sub) == 0 {
		return t
	}
	out := *t
	out.Sub = make([]*syntax.Regexp, len(t.Sub))
	for i, sub := range t.Sub {
		out.Sub[i] = newlineDots(sub, large)
	}
	return &out
}

// legacyExactRegexp corrects the matcher shapes fixed in VictoriaLogs v1.56.0.
func legacyExactRegexp(pattern string, stream bool) (RegexpRewrite, bool) {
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
func GuardRegexpExact(text string) string { return guardRegexpMode(text, true) }

// GuardRegexpNewlines corrects newline semantics on every backend release. Ordinary filters keep the newer
// matcher; the size-bounded compact pass uses one form safe for both matcher modes.
func GuardRegexpNewlines(text string) string { return guardRegexpMode(text, false) }

func guardRegexpMode(text string, legacy bool) string {
	out, _ := guardRegexpText(text, legacy, true)
	return out
}

// GuardRegexpExtraFilter guards a filter-only argument. A delete tombstone
// cannot carry any of the pipes available to the query itself.
func GuardRegexpExtraFilter(text string, legacy bool) string {
	out, _ := guardRegexpText(text, legacy, false)
	return out
}

// Keep the typed filter alongside the wire spelling. A changed read
// requiring an extraction pipe has no equivalent standalone filter.
func guardRegexpText(text string, legacy, allowPipes bool) (string, FilterExpr) {
	// Oversized queries use the compact pass for both recipient profiles.
	if !mayHoldInexactRegexpMode(text, legacy || len(text) > exactSplitMaxQuery) {
		return text, nil
	}
	var offsets []int
	q, err := parseWithPipeOffsets(text, &offsets)
	if err != nil {
		return text, nil
	}
	out, filter := guardRegexpStages(text, q, offsets, regexpGuardMode{legacy: legacy})
	if len(out) > exactSplitMaxQuery {
		if compact, f := guardRegexpStages(text, q, offsets, regexpGuardMode{legacy: true, compact: true}); compact != text {
			out, filter = compact, f
			if allowPipes && len(out) > exactSplitMaxQuery {
				if read, ok := mixedRegexpRead(*q); ok && len(read) < len(out) {
					return read, nil
				}
			}
		}
	}
	return out, filter
}

// Keep the spelling of untouched stages. In particular the conversion
// counter recognizes the exact gate built by UnwrapGateFor. Printing the
// whole query can silently disable it when only a selector changed.
// The parser records only top-level pipes, excluding quoted and nested ones.
func guardRegexpStages(text string, q *Query, offsets []int, mode regexpGuardMode) (string, FilterExpr) {
	var out strings.Builder
	var filter FilterExpr
	start := 0
	for i := -1; i < len(q.Pipes); i++ {
		stage := reflect.ValueOf(&q.Filter).Elem()
		if i >= 0 {
			stage = reflect.ValueOf(&q.Pipes[i]).Elem()
		}
		r, changed := rewriteRegexps(stage, mode)
		if !changed {
			continue
		}
		if out.Len() == 0 {
			out.Grow(len(text))
		}
		if i < 0 {
			filter = r.Interface().(FilterExpr)
			out.WriteString(Query{Filter: filter}.String())
		} else {
			out.WriteString(text[start:offsets[i]])
			out.WriteString(r.Interface().(Pipe).String())
		}
		start = len(text)
		if i+1 < len(offsets) {
			start = offsets[i+1]
			out.WriteByte(' ')
		}
	}
	if out.Len() == 0 {
		return text, nil
	}
	out.WriteString(text[start:])
	return out.String(), filter
}

// mixedRegexpRead handles flat, mixed-dot line filters whose exact matcher
// expands beyond the compact form. VictoriaLogs compiles extract_regexp with
// Go RE2 directly. Capture the entire message on a match, including any
// prefix, suffix and newlines. On a miss extraction clears _msg. Every
// admitted pattern consumes a character, so the empty value is unambiguous.
// A named capture in the input could overwrite another field.
func mixedRegexpRead(q Query) (string, bool) {
	if !simpleRegexpTail(q.Pipes) {
		return "", false
	}
	terms := AllOf{q.Filter}
	switch f := q.Filter.(type) {
	case AllOf:
		terms = f
	case AndExpr:
		terms = AllOf{f.Left, f.Right}
	}
	var kept AllOf
	var pattern string
	for _, term := range terms {
		switch f := term.(type) {
		case Regexp:
			if pattern != "" {
				return "", false
			}
			pattern = f.Pattern
			continue
		default:
			if !plainRegexpSelector(term) {
				return "", false
			}
		}
		kept = append(kept, term)
	}
	t, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil || t.Op != syntax.OpConcat {
		return "", false
	}
	var wide, narrow bool
	for _, atom := range t.Sub {
		switch atom.Op {
		case syntax.OpLiteral:
		case syntax.OpAnyChar:
			wide = true
		case syntax.OpAnyCharNotNL:
			narrow = true
		default:
			return "", false
		}
	}
	if !wide || !narrow {
		return "", false
	}
	q.Filter = nil
	if len(kept) > 0 {
		q.Filter = kept
	}
	// Go's leftmost match begins at the start since .*? accepts any
	// prefix. The greedy suffix consumes the remainder under VL's dot-all mode.
	capture := PipeExtractRegexp{Pattern: captureMessagePrefix + closeQuote(pattern) + `).*)`}
	nonempty := PipeFilter{Expr: FieldFilter{Field: "_msg", Op: FieldOpExact, Negate: true}}
	q.Pipes = append([]Pipe{capture, nonempty}, q.Pipes...)
	return q.String(), true
}

const captureMessagePrefix = `(?P<_msg>.*?(?-s:`

func simpleRegexpTail(pipes []Pipe) bool {
	for _, p := range pipes {
		switch p.(type) {
		case PipeSort, PipeLimit, PipeOffset:
		default:
			return false
		}
	}
	return true
}

func plainRegexpSelector(term FilterExpr) bool {
	switch f := term.(type) {
	case FieldFilter:
		return f.Op == FieldOpExact
	case StreamFilter:
		for _, m := range f.Matchers {
			if m.Op != "=" && m.Op != "!=" {
				return false
			}
		}
		return true
	}
	return false
}

// A read that uses the message capture can move its independent leading
// selector into extra_filters. Never move the filter on the extracted value.
func splitCapturedSelector(q Query, limit int) (string, string) {
	if len(q.Pipes) < 2 || !simpleRegexpTail(q.Pipes[2:]) || !plainRegexpSelector(q.Filter) {
		return "", ""
	}
	capture, ok := q.Pipes[0].(PipeExtractRegexp)
	if !ok || capture.If != nil || !strings.HasPrefix(capture.Pattern, captureMessagePrefix) {
		return "", ""
	}
	filter, ok := q.Pipes[1].(PipeFilter)
	if !ok {
		return "", ""
	}
	neg, ok := filter.Expr.(NotExpr)
	if !ok {
		return "", ""
	}
	msg, ok := neg.Expr.(FieldFilter)
	if !ok || msg.Field != "_msg" || msg.Op != FieldOpExact || msg.Value != "" || msg.Negate {
		return "", ""
	}
	selector := q.Filter.String()
	q.Filter = nil
	rest := q.String()
	if len(selector) > limit || len(rest) > limit {
		return "", ""
	}
	return rest, selector
}

// SplitRegexpFilter moves a leading regexp conjunct or an independent
// selector ahead of a message capture into VictoriaLogs' extra_filters.
// Each argument has its own byte limit. Extra filters also reach subqueries,
// so keep the remaining pipeline limited to sorting, offset and limit.
// Never move a filter from after a pipe or distribute an OR.
func SplitRegexpFilter(text string, limit int) (string, string) {
	if len(text) <= limit || (!strings.Contains(text, "~") && !strings.Contains(text, captureMessagePrefix)) {
		return text, ""
	}
	q, err := Parse(text)
	if err != nil {
		return text, ""
	}
	if !simpleRegexpTail(q.Pipes) {
		if rest, selector := splitCapturedSelector(*q, limit); selector != "" {
			return rest, selector
		}
		return text, ""
	}
	var terms AllOf
	switch f := q.Filter.(type) {
	case AllOf:
		terms = f
	case AndExpr:
		terms = AllOf{f.Left, f.Right}
	default:
		return text, ""
	}
	at := -1
	for i, term := range terms {
		leaf := term
		if neg, ok := leaf.(NotExpr); ok {
			leaf = neg.Expr
		}
		switch f := leaf.(type) {
		case FieldFilter:
			// In particular, :in(...) may contain a subquery, stored as text.
			if f.Op != FieldOpExact && f.Op != FieldOpRegexp {
				return text, ""
			}
		case StreamFilter:
		case Regexp:
			if at < 0 || len(terms[at].String()) < len(term.String()) {
				at = i
			}
		default:
			return text, ""
		}
	}
	if at < 0 {
		return text, ""
	}
	extra := terms[at].String()
	if len(extra) > limit {
		return text, ""
	}
	q.Filter = append(terms[:at:at], terms[at+1:]...)
	if rest := q.String(); len(rest) <= limit {
		return rest, extra
	}
	return text, ""
}

// GuardRegexpExactFilter is GuardRegexpExact for a typed filter: f with each regexp filter in it rewritten by
// ExactRegexp, or f itself when none is.
func GuardRegexpExactFilter(f FilterExpr) FilterExpr { return guardRegexpFilterMode(f, true) }

// GuardRegexpNewlinesFilter is the typed-filter form of GuardRegexpNewlines.
func GuardRegexpNewlinesFilter(f FilterExpr) FilterExpr { return guardRegexpFilterMode(f, false) }

// RegexpReadFilter returns the filter selected by the read guard. A
// pipeline cannot be used as a delete predicate. Keep the original typed
// tree when no rewrite applies, including its deliberate grouping.
func RegexpReadFilter(f FilterExpr, legacy bool) (FilterExpr, bool) {
	return regexpFilterFor(f, legacy, true)
}

func guardRegexpFilterMode(f FilterExpr, legacy bool) FilterExpr {
	out, _ := regexpFilterFor(f, legacy, false)
	return out
}

func regexpFilterFor(f FilterExpr, legacy, allowPipes bool) (FilterExpr, bool) {
	if f == nil {
		return nil, true
	}
	text := f.String()
	out, filter := guardRegexpText(text, legacy, allowPipes)
	if out == text {
		return f, true
	}
	return filter, filter != nil
}

type regexpGuardMode struct {
	legacy, compact bool
}

// A field filter tests for a match anywhere. For a literal and one final
// dot-all rune it suffices to find the first literal and a nonempty suffix.
// Keep that literal available to the backend's prefix search even after a
// long stats pipeline forces compaction. One or more newlines is equivalent
// to one here and prevents simplification back to a dot that loses its flag.
// Stream matchers are anchored, so they must preserve the exact match length.
func compactFilterRegexp(pattern string, stream, dotNL bool) string {
	if !stream && dotNL && len(pattern) <= exactSplitMaxPattern {
		t, err := syntax.Parse(pattern, syntax.Perl|syntax.DotNL)
		if err == nil && t.Op == syntax.OpConcat && len(t.Sub) == 2 &&
			caseSensitiveLiteral(t.Sub[0]) && t.Sub[1].Op == syntax.OpAnyChar {
			return regexp.QuoteMeta(string(t.Sub[0].Rune)) + `(?-s:.|\n+)`
		}
	}
	return singleExactRegexp(pattern, dotNL, true)
}

func (m regexpGuardMode) rewrite(pattern string, stream, dotNL bool) (RegexpRewrite, bool) {
	rw, ok := exactRegexpMemoFor(pattern, stream, m.legacy, dotNL)
	if ok && m.compact {
		return RegexpRewrite{Pattern: compactFilterRegexp(pattern, stream, dotNL)}, true
	}
	return rw, ok
}

// mayHoldInexactRegexp screens a LogsQL text the proxy wrote: true when it holds a regexp filter (~) and a quoted
// string with one of the marks every regexp of the three shapes holds (regexpMarks). It reads each quoted string once
// and allocates nothing.
func mayHoldInexactRegexp(text string) bool { return screenLogsQLRegexps(text) }

func mayHoldInexactRegexpMode(text string, legacy bool) bool {
	return screenLogsQLRegexpsMode(text, legacy)
}

// screenLogsQLRegexps is mayHoldInexactRegexp: a LogsQL text's regexps are the strings after a ~ (~, !~, :~ and a
// stream filter's =~ and !~), so only the token after each ~ is read, and a quoted regexp with a mark
// is read (unquoted as the scanner does) and asked of ExactRegexp, whose memo answers the proxy's own guard regexps
// at once: true only when a regexp of the text may be rewritten. A bare regexp with a mark, or a quoted one this
// does not unquote, is true unread.
func screenLogsQLRegexps(text string) bool {
	return screenLogsQLRegexpsMode(text, true)
}

func screenLogsQLRegexpsMode(text string, legacy bool) bool {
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
			if regexpMarks(text[j+1:end], streamOps) && quotedRegexpMayRewriteMode(text, j, end, c, legacy) {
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
func quotedRegexpMayRewriteMode(text string, start, end int, q byte, legacy bool) bool {
	if end < len(text) && !legacy && !regexpMayContainAnyChar(text[start+1:end], q) {
		return false
	}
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
	if _, ok := exactRegexpMemo(pattern, false, legacy); ok {
		return true
	}
	_, ok := exactRegexpMemo(pattern, true, legacy)
	return ok
}

// Simple positive ASCII classes and literal escapes can be ruled out without
// allocating a decoded pattern. Property/complement escapes, negated/nested
// classes and non-ASCII input remain candidates: they can denote every rune
// and simplify to an AnyChar node without a dot.
func regexpMayContainAnyChar(pattern string, quote byte) bool {
	class := false
	first := false
	for len(pattern) > 0 {
		c, rest, ok := regexpScreenByte(pattern, quote)
		if !ok {
			return true
		}
		pattern = rest
		if c == '\\' {
			// A regexp escape of punctuation is a literal. Character/property
			// escapes remain candidates, including classes covering every rune.
			next, rest, ok := regexpScreenByte(pattern, quote)
			if !ok || !strings.ContainsRune(`.+*?()|[]{}^$\-dswtnrfav`, rune(next)) {
				return true
			}
			pattern = rest
			first = false
			continue
		}
		if class {
			if c == '[' || c == '^' || c == ']' && first {
				return true
			}
			first = false
			if c == ']' {
				class = false
			}
			continue
		}
		if c == '.' {
			return true
		}
		class = c == '['
		first = class
	}
	return class // malformed/unclosed classes stay conservative
}

func regexpScreenByte(text string, quote byte) (byte, string, bool) {
	if len(text) == 0 {
		return 0, text, false
	}
	if text[0] != '\\' || quote == '`' {
		return text[0], text[1:], text[0] < utf8.RuneSelf
	}
	r, _, rest, err := strconv.UnquoteChar(text, quote)
	return byte(r), rest, err == nil && r < utf8.RuneSelf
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

// regexpMarks reports the marks of the legacy and newline shapes in s, the text of a regexp as quoted (its backslashes possibly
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
		case '.', '[':
			return true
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
		return i+2 < len(s) && regexpEscapeMark(s[i+2]), 1
	case regexpEscapeMark(n):
		// The regexp's escape in a raw string, or a quoting escape that can spell any character.
		return true, 0
	}
	return false, 1
}

func regexpEscapeMark(c byte) bool {
	// A complementary pair such as \s|\S simplifies to AnyChar even
	// outside a bracket expression. Its uppercase half is sufficient.
	return c == 'b' || c == 'B' || c == 'A' || c == 'x' || c == 'u' || c == 'U' ||
		c == 'p' || c == 'P' || c == 'S' || c == 'D' || c == 'W' || c >= '0' && c <= '7'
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

// rewriteRegexpsMode returns v with every regexp filter under it rewritten (exactRegexpFilter), and whether one was. A
// value with nothing to rewrite is returned as it is.
func rewriteRegexpsMode(v reflect.Value, legacy bool) (reflect.Value, bool) {
	return rewriteRegexps(v, regexpGuardMode{legacy: legacy})
}

func rewriteRegexps(v reflect.Value, mode regexpGuardMode) (reflect.Value, bool) {
	switch v.Kind() {
	case reflect.Interface:
		return rewriteRegexpsInterface(v, mode)
	case reflect.Struct:
		return rewriteRegexpsStruct(v, mode)
	case reflect.Slice:
		var out reflect.Value
		for i := 0; i < v.Len(); i++ {
			r, changed := rewriteRegexps(v.Index(i), mode)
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
		r, changed := rewriteRegexps(v.Elem(), mode)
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
func rewriteRegexpsInterface(v reflect.Value, mode regexpGuardMode) (reflect.Value, bool) {
	if v.IsNil() {
		return v, false
	}
	var r reflect.Value
	changed := false
	switch f := v.Elem().Interface().(type) {
	case OrExpr:
		if out, found := normalizeNewlineForm(f.Left, f.Right, mode); found {
			if out == nil {
				return v, false
			}
			r, changed = reflect.ValueOf(out), true
			break
		}
		if exactForm(f.Left, f.Right, mode.legacy) {
			return v, false
		}
		r, changed = rewriteRegexps(v.Elem(), mode)
	case Group:
		if any, ok := f.Expr.(AnyOf); ok && len(any) == 2 {
			if out, found := normalizeNewlineForm(any[0], any[1], mode); found {
				if out == nil {
					return v, false
				}
				r, changed = reflect.ValueOf(out), true
				break
			}
			if exactForm(any[0], any[1], mode.legacy) {
				return v, false
			}
		}
		r, changed = rewriteRegexps(v.Elem(), mode)
	case Regexp:
		var e FilterExpr
		if e, changed = exactRegexpFilter(f, mode); changed {
			r = reflect.ValueOf(e)
		}
	case FieldFilter:
		var e FilterExpr
		if e, changed = exactFieldRegexpFilter(f, mode); changed {
			r = reflect.ValueOf(e)
		}
	default:
		r, changed = rewriteRegexps(v.Elem(), mode)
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
func rewriteRegexpsStruct(v reflect.Value, mode regexpGuardMode) (reflect.Value, bool) {
	switch v.Type() {
	case streamFilterType:
		s := v.Interface().(StreamFilter)
		m, changed := exactStreamMatchers(s.Matchers, mode)
		if !changed {
			return v, false
		}
		return reflect.ValueOf(StreamFilter{Matchers: m}), true
	case streamFilterAnyType:
		s := v.Interface().(StreamFilterAny)
		var groups [][]LabelMatcher
		for i, g := range s.Groups {
			m, changed := exactStreamMatchers(g, mode)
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
		r, changed := rewriteRegexps(v.Field(i), mode)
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
func exactForm(left, right FilterExpr, legacy bool) bool {
	both, ok := right.(AllOf)
	if !ok || len(both) != 2 {
		return false
	}
	field, pattern, ok := regexpLeaf(left)
	if !ok {
		return false
	}
	rw, ok := exactRegexpMemo(pattern, false, legacy)
	if !ok || rw.Guard == "" || rw.NewlineExact != "" {
		return false
	}
	gf, g, ok1 := regexpLeaf(both[0])
	ef, e, ok2 := regexpLeaf(both[1])
	return ok1 && ok2 && gf == field && ef == field && g == rw.Guard && e == rw.Exact
}

// The original operand is the first alternative of the guarded plain
// branch. Lowering builds an OrExpr and the parser reads back a group.
func newlineBaseOperand(base FilterExpr) FilterExpr {
	switch v := base.(type) {
	case OrExpr:
		return v.Left
	case Group:
		if any, ok := v.Expr.(AnyOf); ok && len(any) == 2 {
			return any[0]
		}
	}
	return base
}

// normalizeNewlineForm recognizes either emitted mode. Adding the older correction upgrades the original split
// once, never nests another split. Removing it keeps the stronger exact form, which remains valid on newer releases.
// A found form with nil output is already exact; other client-written groups are walked normally.
func normalizeNewlineForm(left, right FilterExpr, mode regexpGuardMode) (FilterExpr, bool) {
	a, ok := left.(AllOf)
	b, ok2 := right.(AllOf)
	if !ok || !ok2 || len(a) != 2 || len(b) != 2 {
		return nil, false
	}
	not, ok := a[0].(NotExpr)
	if !ok {
		return nil, false
	}
	field, nl, ok := regexpLeaf(not.Expr)
	bf, bn, ok2 := regexpLeaf(b[0])
	ef, exact, ok3 := regexpLeaf(b[1])
	if !ok || !ok2 || !ok3 || nl != "\n" || bn != nl || bf != field || ef != field {
		return nil, false
	}
	base := a[1]
	original := newlineBaseOperand(base)
	f, pattern, ok := regexpLeaf(original)
	if !ok || f != field {
		return nil, false
	}
	_, message := original.(Regexp)
	leaf := func(p string) FilterExpr {
		if message {
			return Regexp{Pattern: p}
		}
		return FieldFilter{Field: field, Op: FieldOpRegexp, Value: p}
	}
	if group, ok := base.(Group); ok {
		base = group.Expr
	}
	for _, prior := range []bool{false, true} {
		rw, ok := exactRegexpMemoFor(pattern, false, prior, !message)
		if !ok || rw.NewlineExact != exact {
			continue
		}
		plain := rw
		plain.NewlineExact = ""
		expected := regexpRewriteExpr(plain, leaf)
		if group, ok := expected.(Group); ok {
			expected = group.Expr
		}
		if base.String() != expected.String() {
			continue
		}
		if mode.compact {
			return leaf(compactFilterRegexp(pattern, false, !message)), true
		}
		if !mode.legacy || prior {
			return nil, true
		}
		next, _ := exactRegexpMemoFor(pattern, false, true, !message)
		if next == rw {
			return nil, true
		}
		return regexpRewriteExpr(next, leaf), true
	}
	return nil, false
}

func regexpRewriteExpr(rw RegexpRewrite, leaf func(string) FilterExpr) FilterExpr {
	out := leaf(rw.Pattern)
	if rw.Guard != "" {
		out = Group{Expr: AnyOf{out, AllOf{leaf(rw.Guard), leaf(rw.Exact)}}}
	}
	if rw.NewlineExact != "" {
		out = Group{Expr: AnyOf{
			AllOf{NotExpr{Expr: leaf("\n")}, out},
			AllOf{leaf("\n"), leaf(rw.NewlineExact)},
		}}
	}
	return out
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
func exactRegexpFilter(f Regexp, mode regexpGuardMode) (FilterExpr, bool) {
	rw, ok := mode.rewrite(f.Pattern, false, false)
	if !ok {
		return f, false
	}
	return regexpRewriteExpr(rw, func(p string) FilterExpr { return Regexp{Pattern: p} }), true
}

// exactFieldRegexpFilter is the field filter field:~"re" (NOT when negated) as ExactRegexp writes it; any other field
// filter is returned as it is.
func exactFieldRegexpFilter(f FieldFilter, mode regexpGuardMode) (FilterExpr, bool) {
	if f.Op != FieldOpRegexp {
		return f, false
	}
	rw, ok := mode.rewrite(f.Value, false, true)
	if !ok {
		return f, false
	}
	field := func(pattern string) FilterExpr {
		return FieldFilter{Field: f.Field, Op: FieldOpRegexp, Value: pattern}
	}
	out := regexpRewriteExpr(rw, field)
	if f.Negate {
		out = NotExpr{Expr: out}
	}
	return out, true
}

// exactStreamMatchers is matchers with each =~ and !~ value as ExactRegexp writes a stream filter's regexp.
func exactStreamMatchers(matchers []LabelMatcher, mode regexpGuardMode) ([]LabelMatcher, bool) {
	var out []LabelMatcher
	for i, m := range matchers {
		if m.Op != "=~" && m.Op != "!~" {
			continue
		}
		rw, ok := mode.rewrite(m.Value, true, true)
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
