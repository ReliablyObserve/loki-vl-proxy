package lower

import (
	"math/rand"
	"regexp"
	"strings"
	"testing"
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

// The screen's bare-value `=` term reads what the scan reads, over lines of `=`, quotes, backslashes, spaces and
// letters, and only lines the cheap term also matches; the spacing rewrite makes runs of spaces one and drops leading
// and trailing ones.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityScreenTerms(t *testing.T) {
	bare := regexp.MustCompile(logfmtIdentityBareEquals)
	cheap := regexp.MustCompile(logfmtIdentityBareEqualsAny)
	r := rand.New(rand.NewSource(3))
	alphabet := []string{"a", "b", "=", "=", `"`, `"`, `\`, " ", "?", "&"}
	for n := 0; n < 50000; n++ {
		var b strings.Builder
		for k, size := 0, 1+r.Intn(14); k < size; k++ {
			b.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		line := b.String()
		got, want := bare.MatchString(line), logfmtBareEqualsScan(line)
		if got != want {
			t.Fatalf("%q: term %v, scan %v", line, got, want)
		}
		if got && !cheap.MatchString(line) {
			t.Fatalf("%q: the term matches and the cheap term does not", line)
		}
	}
	for line, want := range map[string]bool{
		`msg="GET /x?a=1&b=2" s=1`: false, `k=v=w`: true, `a="x" b=c=d`: true, `a=x"y b=c=d`: true, `a="x b=c=d`: false,
		`a="x\" b=c=d`: false, `a="x\\" b=c=d`: true, `a==`: true, `a="=" b=1`: false,
	} {
		if got := bare.MatchString(line); got != want {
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
