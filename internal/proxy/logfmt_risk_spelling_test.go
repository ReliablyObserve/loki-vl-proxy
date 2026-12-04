package proxy

import (
	"math/rand"
	"regexp"
	"strings"
	"testing"
)

// The repeated-key and key-assignment tests of the logfmt parse-risk probe are written as a seq-gated regexp and as
// two literal filters (logfmtRepeatedKeyFilter, logfmtKeyAssignmentFilter). Both must pass exactly the lines of the
// regexps of logfmtRiskPatterns, which stay the reference: the probe's verdict, and so every answer built on it, is
// that of the regexps. The lines are random over an alphabet that holds the key's pieces, quotes, equals signs, spaces,
// tabs, newlines, NUL, DEL and non-ASCII runes (VictoriaLogs reads the filter text on any line it stores).
//
// conformance: quality/logfmt-parse-risk-candidates, parser-logfmt
func TestLogfmtRiskSpellingsMatchTheRegexps(t *testing.T) {
	n := 300000
	if testing.Short() {
		n = 60000
	}
	pieces := []string{"k", "k=", " k=", "k", "key", "a", "=", "=", " ", " ", "\"", "'", "\\", "\t", "\n", "\x00", "\x7f", "é", "日", "\xff", "1", "x", "_", ".", "k.v", "=\"", "\"k=1\" "}
	for _, field := range []string{"k", "status", "a.b", "level", "é"} {
		re := newLogfmtRiskPatterns(field)
		repeated, assignment := regexp.MustCompile(re.repeated), regexp.MustCompile(re.keyAssignment)
		repeatedFilter, assignmentFilter := logfmtRepeatedKeyFilter(field, re.repeated), logfmtKeyAssignmentFilter(field)
		rnd := rand.New(rand.NewSource(7))
		extra := []string{field, field + "=", " " + field + "=", field + "=v", " " + field + " "}
		for i := 0; i < n; i++ {
			var b strings.Builder
			for j, parts := 0, rnd.Intn(14); j < parts; j++ {
				if rnd.Intn(4) == 0 {
					b.WriteString(extra[rnd.Intn(len(extra))])
				} else {
					b.WriteString(pieces[rnd.Intn(len(pieces))])
				}
			}
			line := b.String()
			if got, want := twiceGateMatches(t, repeatedFilter, line), repeated.MatchString(line); got != want {
				t.Fatalf("field %q repeated: filter %v, regexp %v on %q", field, got, want, line)
			}
			if got, want := twiceGateMatches(t, assignmentFilter, line), assignment.MatchString(line); got != want {
				t.Fatalf("field %q key assignment: filter %v, regexp %v on %q", field, got, want, line)
			}
		}
	}
}
