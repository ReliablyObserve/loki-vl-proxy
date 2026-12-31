package lower

import (
	"math/rand"
	"regexp"
	"regexp/syntax"
	"strings"
	"testing"
	"unicode"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// logfmtBareEqualsScan is logfmtIdentityBareEquals written as a scan: outside the quoted values (a quote opens one only
// right after `=`, a backslash in it escapes the next byte, a value that never closes ends the scan), an `=` followed
// by bytes other than a space or a quote and then another `=`.
func logfmtBareEqualsScan(line string) bool {
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '=':
			if i+1 < len(line) && line[i+1] == '"' {
				j := i + 2
				for ; j < len(line) && line[j] != '"'; j++ {
					if line[j] == '\\' {
						j++
					}
				}
				if j >= len(line) {
					return false // never closes
				}
				i = j
				continue
			}
			for j := i + 1; j < len(line) && line[j] != ' ' && line[j] != '"'; j++ {
				if line[j] == '=' {
					return true
				}
			}
		}
	}
	return false
}

// The screen's bare-value `=` term reads what the scan reads, over lines of `=`, quotes, backslashes, spaces, letters
// and the Kelvin sign: the spelling without the sign in its classes after the cheap term, or a line holding the sign and
// the spelling that reads it in its own branch, which alone reads what the scan reads too. The spacing rewrite makes
// runs of spaces one and drops leading and trailing ones.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityScreenTerms(t *testing.T) {
	noFold := regexp.MustCompile(logfmtIdentityBareEqualsNoFold)
	cheap := regexp.MustCompile(logfmtIdentityBareEqualsAny)
	fold := regexp.MustCompile(logfmtIdentityBareEqualsFold)
	term := func(line string) bool {
		return cheap.MatchString(line) && noFold.MatchString(line) ||
			strings.Contains(line, logfmtIdentityFoldBreak) && fold.MatchString(line)
	}
	r := rand.New(rand.NewSource(3))
	alphabet := []string{"a", "k", "K", "=", "=", `"`, `"`, `\`, " ", "?", "&", logfmtIdentityFoldBreak, logfmtIdentityFoldBreak}
	for n := 0; n < 100000; n++ {
		var b strings.Builder
		for k, size := 0, 1+r.Intn(14); k < size; k++ {
			b.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		line := b.String()
		want := logfmtBareEqualsScan(line)
		if got := term(line); got != want {
			t.Fatalf("%q: term %v, scan %v", line, got, want)
		}
		if got := fold.MatchString(line); got != want {
			t.Fatalf("%q: the spelling with the sign %v, scan %v", line, got, want)
		}
	}
	const kv = logfmtIdentityFoldBreak
	for line, want := range map[string]bool{
		`msg="GET /x?a=1&b=2" s=1`: false, `k=v=w`: true, `a="x" b=c=d`: true, `a=x"y b=c=d`: true, `a="x b=c=d`: false,
		`a="x\" b=c=d`: false, `a="x\\" b=c=d`: true, `a==`: true, `a="=" b=1`: false,
		"a=b" + kv + "c=d": true, kv + " a=b=c": true, `a="x` + kv + `y" b=c=d`: true, `a="x` + kv + `=y"`: false,
		"t=" + kv + " a=1": false, kv + "=" + kv + "=": true, `a="` + kv + `\"=" b=1`: false,
	} {
		if got := term(line); got != want {
			t.Errorf("%q: %v, want %v", line, got, want)
		}
	}
	spaced := regexp.MustCompile(logfmtIdentitySpaceRuns)
	for in, want := range map[string]string{"  a=1   b=2  ": "a=1 b=2", "a=1 b=2": "a=1 b=2", `a="x  y"`: `a="x y"`, " ": ""} {
		if got := spaced.ReplaceAllString(in, "$1"); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

// No regexp of the screen holds a class whose runes Go's printer must walk far for a case fold that leaves it
// (logfmtIdentityBareEquals): VictoriaLogs prints a regexp's tree several times while it simplifies it, a fixed cost of
// milliseconds on every read for each such class. The walk is the printer's: from 'A', each rune of the class and its
// folds, until a fold falls outside the class.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityScreenClassesFoldOut(t *testing.T) {
	patterns := []string{logfmtIdentityBareEqualsAny, logfmtIdentityBareEqualsNoFold, logfmtIdentityBareEqualsFold}
	for _, f := range logfmtIdentityHazard {
		if ff, ok := f.(logsql.FieldFilter); ok && ff.Op == logsql.FieldOpRegexp {
			patterns = append(patterns, ff.Value)
		}
	}
	patterns = append(patterns, `  |^ | $`, logfmtIdentitySpaceRuns)
	var walk func(re *syntax.Regexp) int
	walk = func(re *syntax.Regexp) int {
		most := 0
		if re.Op == syntax.OpCharClass {
			most = foldWalk(re.Rune)
		}
		for _, sub := range re.Sub {
			most = max(most, walk(sub))
		}
		return most
	}
	for _, p := range patterns {
		re, err := syntax.Parse(p, syntax.Perl)
		if err != nil {
			t.Fatalf("%q: %v", p, err)
		}
		if n := walk(re); n > 4096 {
			t.Errorf("%q: a class walks %d runes for a fold out of it", p, n)
		}
	}
	// The walk itself: the class the sign was taken out of walks all of Unicode.
	if re, err := syntax.Parse(`[^ "]`, syntax.Perl); err != nil || foldWalk(re.Rune) < 100000 {
		t.Errorf("[^ \"] walks fewer runes than all of Unicode (%v)", err)
	}
}

// foldWalk counts the runes the printer reads in a class (ranges as pairs) before a fold leaves it.
func foldWalk(ranges []rune) int {
	in := func(r rune) bool {
		for i := 0; i < len(ranges); i += 2 {
			if ranges[i] <= r && r <= ranges[i+1] {
				return true
			}
		}
		return false
	}
	n := 0
	for i := 0; i < len(ranges); i += 2 {
		lo, hi := max('A', ranges[i]), min(0x1E943, ranges[i+1])
		for r := lo; r <= hi; r++ {
			n++
			for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
				if (f < lo || f > hi) && !in(f) {
					return n
				}
			}
		}
	}
	return n
}

// TestWithoutOverLogfmtIdentity: aggregations whose innermost one has a `without` clause over a bare `| logfmt` range
// function of the identity's shape are the identity's operand folded in the proxy; an innermost `by` clause, a flagged
// or listed stage, another stage, a ranking or another aggregation are not.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped
func TestWithoutOverLogfmtIdentity(t *testing.T) {
	for q, want := range map[string]bool{
		`sum without (pod) (count_over_time({app="a"} | logfmt [5m]))`:                 true,
		`sum without (pod, level) (rate({app="a"} | logfmt [5m]))`:                     true,
		`count without (pod) (bytes_over_time({app="a"} | logfmt [5m]))`:               true,
		`max without () (bytes_rate({app="a"} | logfmt [5m]))`:                         true,
		`sum by (path) (avg without (pod) (count_over_time({app="a"} | logfmt [5m])))`: true,
		// Levels over the without: each folds the series of the level below it (semantics/logfmt-identity-without-busy-nested-range).
		`max by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:          true,
		`count by (path) (sum without (pod, tx) (bytes_rate({app="a"} | logfmt [1m])))`:             true,
		`max without (user) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:     true,
		`max(sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:                     true,
		`min by (path) (avg by (path, user) (sum without (pod) (rate({app="a"} | logfmt [1m]))))`:   true,
		`stddev by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:       false,
		`topk(1, max by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m]))))`: false,
		`max by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m]))) / 2`:      false,
		`sum by (path) (count_over_time({app="a"} | logfmt [5m]))`:                                  false,
		`max without (pod) (sum by (pod, path) (count_over_time({app="a"} | logfmt [5m])))`:         false,
		`sum(count_over_time({app="a"} | logfmt [5m]))`:                                             false,
		`sum without (pod) (count_over_time({app="a"} | logfmt --strict [5m]))`:                     false,
		`sum without (pod) (count_over_time({app="a"} | logfmt path [5m]))`:                         false,
		`sum without (pod) (count_over_time({app="a"} | logfmt | path="/x" [5m]))`:                  false,
		`sum without (pod) (count_over_time({app="a"} | json [5m]))`:                                false,
		`stddev without (pod) (count_over_time({app="a"} | logfmt [5m]))`:                           false,
		`topk(2, sum without (pod) (count_over_time({app="a"} | logfmt [5m])))`:                     false,
		`sum without (pod) (sum_over_time({app="a"} | logfmt | unwrap n [5m]))`:                     false,
		`count_over_time({app="a"} | logfmt [5m])`:                                                  false,
	} {
		if got := WithoutOverLogfmtIdentity(planOf(t, q)); got != want {
			t.Errorf("%s: %v, want %v", q, got, want)
		}
	}
}

// TestNestedWithoutOverLogfmtIdentity: the nested shapes (a level above the innermost without) are the ones whose
// folded steps are kept under their own route and response key fence; a lone without and the shapes the identity's
// without does not take are not.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestNestedWithoutOverLogfmtIdentity(t *testing.T) {
	for q, want := range map[string]bool{
		`max by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:          true,
		`count by (path) (sum without (pod, tx) (bytes_rate({app="a"} | logfmt [1m])))`:             true,
		`max without (user) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:     true,
		`max(sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:                     true,
		`min by (path) (avg by (path, user) (sum without (pod) (rate({app="a"} | logfmt [1m]))))`:   true,
		`sum by (path) (avg without (pod) (count_over_time({app="a"} | logfmt [5m])))`:              true,
		`sum without (pod) (count_over_time({app="a"} | logfmt [5m]))`:                              false,
		`max without () (bytes_rate({app="a"} | logfmt [5m]))`:                                      false,
		`stddev by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:       false,
		`topk(1, max by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m]))))`: false,
		`max without (pod) (sum by (pod, path) (count_over_time({app="a"} | logfmt [5m])))`:         false,
		`max by (path) (sum without (pod) (count_over_time({app="a"} | json [1m])))`:                false,
	} {
		if got := NestedWithoutOverLogfmtIdentity(planOf(t, q)); got != want {
			t.Errorf("%s: %v, want %v", q, got, want)
		}
	}
}

// TestNestedWithoutStepsExact: the nested shapes whose steps are whole numbers or picked values merge across the
// identity route's evaluators; a sum or avg over fractions does not.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestNestedWithoutStepsExact(t *testing.T) {
	for q, want := range map[string]bool{
		`max by (path) (sum without (pod, tx) (count_over_time({app="a"} | logfmt [1m])))`:        true,
		`max by (provider) (sum without (pod) (bytes_rate({app="a"} | logfmt [5m])))`:             true,
		`count by (currency) (sum without (pod) (count_over_time({app="a"} | logfmt [5m])))`:      true,
		`count by (path) (sum without (pod, tx) (bytes_rate({app="a"} | logfmt [1m])))`:           true,
		`sum by (path) (sum without (pod) (bytes_over_time({app="a"} | logfmt [1m])))`:            true,
		`avg by (path) (sum without (pod) (count_over_time({app="a"} | logfmt [1m])))`:            true,
		`sum by (path) (count without (pod) (rate({app="a"} | logfmt [1m])))`:                     true,
		`sum by (path) (sum without (pod) (rate({app="a"} | logfmt [1m])))`:                       false,
		`avg by (path) (max without (pod) (bytes_rate({app="a"} | logfmt [1m])))`:                 false,
		`sum by (path) (avg without (pod) (count_over_time({app="a"} | logfmt [5m])))`:            false,
		`min by (path) (avg by (path, user) (sum without (pod) (rate({app="a"} | logfmt [1m]))))`: false,
		`sum without (pod) (count_over_time({app="a"} | logfmt [5m]))`:                            false,
	} {
		if got := NestedWithoutStepsExact(planOf(t, q)); got != want {
			t.Errorf("%s: %v, want %v", q, got, want)
		}
	}
}

// TestSumByOverLogfmtIdentity holds the shapes the unterminated-quote screen guards: a `sum by` with labels directly over
// a bare logfmt range function of the identity's class, under any of the aggregations the identity route folds.
//
// conformance: semantics/logfmt-unterminated-quote-ends-line
func TestSumByOverLogfmtIdentity(t *testing.T) {
	for q, want := range map[string]bool{
		`sum by (level, path) (rate({app="a"} | logfmt [5m]))`:                  true,
		`sum by (path) (count_over_time({app="a"} | logfmt [5m]))`:              true,
		`sum by (path) (bytes_rate({app="a"} | logfmt [5m]))`:                   true,
		`max(sum by (path) (count_over_time({app="a"} | logfmt [5m])))`:         true,
		`avg by (a) (sum by (a, b) (count_over_time({app="a"} | logfmt [5m])))`: true,
		`sum(count_over_time({app="a"} | logfmt [5m]))`:                         false,
		`sum by () (count_over_time({app="a"} | logfmt [5m]))`:                  false,
		`sum without (pod) (count_over_time({app="a"} | logfmt [5m]))`:          false,
		`count by (path) (count_over_time({app="a"} | logfmt [5m]))`:            false,
		`max by (path) (count_over_time({app="a"} | logfmt [5m]))`:              false,
		`sum by (path) (count_over_time({app="a"} | logfmt --strict [5m]))`:     false,
		`sum by (path) (count_over_time({app="a"} | logfmt --keep-empty [5m]))`: false,
		`sum by (path) (count_over_time({app="a"} | logfmt path [5m]))`:         false,
		`sum by (path) (count_over_time({app="a"} | logfmt | path="/x" [5m]))`:  false,
		`sum by (path) (count_over_time({app="a"} | json [5m]))`:                false,
		`topk(2, sum by (path) (count_over_time({app="a"} | logfmt [5m])))`:     false,
		`sum by (path) (sum_over_time({app="a"} | logfmt | unwrap n [5m]))`:     false,
		`count_over_time({app="a"} | logfmt [5m])`:                              false,
		`stddev(sum by (path) (count_over_time({app="a"} | logfmt [5m])))`:      false,
	} {
		if got := SumByOverLogfmtIdentity(planOf(t, q)); got != want {
			t.Errorf("%s: %v, want %v", q, got, want)
		}
	}
}
