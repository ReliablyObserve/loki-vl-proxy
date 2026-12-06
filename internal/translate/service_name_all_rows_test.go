package translate

import (
	"regexp"
	"testing"
)

// A service_name regexp that accepts every non-empty value and unknown_service keeps every row: every row derives a
// non-empty service_name (its first non-empty source field, else unknown_service). Such a matcher is no filter (`*`),
// its negation keeps no row (`-*`), and any other regexp keeps the exact per-source filter. The answer is held on
// rows whose sources are absent, empty, only a newline, or invalid UTF-8.
//
// conformance: semantics/service-name-matches-every-row
func TestServiceNameRegexpThatKeepsEveryRowIsNoFilter(t *testing.T) {
	derive := func(row map[string]string) string {
		for _, f := range SyntheticServiceNameFields {
			if v := row[f]; v != "" {
				return v
			}
		}
		return UnknownServiceNameValue
	}
	rows := []map[string]string{
		{},
		{"service_name": "api"},
		{"service_name": ""},
		{"service.name": "\n"},
		{"app": "\xff\xfe"},
		{"job": "j", "container": ""},
		{"k8s_job_name": "last"},
		{"service_name": "", "service.name": "", "app": "x\ny"},
	}
	for _, c := range []struct {
		pattern string
		all     bool
	}{
		{".+", true}, {".*", true}, {"(.+)", true}, {"((.*))", true}, {"(?s:.+)", true}, {".{1,}", true}, {"(?:.+)", true},
		{".+x", false}, {"(?-s:.+)", false}, {"a|.+", false}, {"[^x]+", false}, {".", false}, {".?", false},
		{"unknown_service|.+i.+", false}, {"x*", false},
	} {
		for _, neg := range []bool{false, true} {
			f := ServiceNameMatcherFilterExpr(c.pattern, neg, true)
			want := map[bool]string{false: "*", true: "-*"}[neg]
			if got := f.String(); (got == want) != c.all {
				t.Errorf("service_name pattern %q neg=%v = %s, want no filter %v", c.pattern, neg, got, c.all)
			}
			re := regexp.MustCompile("^(?s:" + c.pattern + ")$")
			for _, row := range rows {
				if wantRow := re.MatchString(derive(row)) != neg; evalRow(t, f, row) != wantRow {
					t.Errorf("service_name pattern %q neg=%v on %q = %v, want %v", c.pattern, neg, row, !wantRow, wantRow)
				}
			}
		}
	}
	// The label filter's anchored form (`| service_name=~".+"` after a parser) reads the same.
	if got := ServiceNameDerivedFilterExpr(AnchorLabelFilterPattern(NonEmptyPattern), false, true).String(); got != "*" {
		t.Errorf("label filter service_name=~\".+\" = %s, want *", got)
	}
	// An invalid regexp is left for VictoriaLogs to reject, never treated as matching every row.
	if matchesEveryNonEmptyValue("(") || matchesEveryNonEmptyValue("^(?s:.+") {
		t.Error("an invalid regexp matches every value")
	}
}

// FuzzServiceNameRegexpAllRows: for any service_name regexp and any source value, the filter the matcher is written
// as keeps exactly the rows whose derived service_name the regexp accepts, so the "no filter" shortcut fires only
// for a regexp that accepts every derivable value. The shortcut decides from Go's regexp parser, which terminates on
// any input.
//
// conformance: semantics/service-name-matches-every-row
func FuzzServiceNameRegexpAllRows(f *testing.F) {
	for _, seed := range []struct{ pattern, value string }{
		{".+", "x"}, {".*", ""}, {"(.+)", "\n"}, {".{1,}", "\xff"}, {"(?-s:.+)", "\n"}, {".+x", "ax"}, {"a|.+", "b"},
		{"[^\\n]+", "\n"}, {"(?s).+", "y"}, {"^.+$", "z"}, {"\\C+", "q"},
	} {
		f.Add(seed.pattern, seed.value)
	}
	f.Fuzz(func(t *testing.T, pattern, value string) {
		if len(pattern) > 256 || len(value) > 256 {
			return
		}
		re, err := regexp.Compile("^(?s:" + pattern + ")$")
		if err != nil {
			return
		}
		rows := []map[string]string{{}, {"app": value}, {"service_name": value}, {"job": value, "app": ""}}
		for _, neg := range []bool{false, true} {
			filter := ServiceNameMatcherFilterExpr(pattern, neg, true)
			for _, row := range rows {
				derived := UnknownServiceNameValue
				for _, field := range SyntheticServiceNameFields {
					if v := row[field]; v != "" {
						derived = v
						break
					}
				}
				if want := re.MatchString(derived) != neg; evalRow(t, filter, row) != want {
					t.Fatalf("pattern %q neg=%v on %q (derived %q): filter %s keeps %v, want %v", pattern, neg, row, derived, filter, !want, want)
				}
			}
		}
	})
}

// BenchmarkServiceNameMatcherFilterRegexp is the selector builder on a service_name regexp that keeps every row (no
// filter) and on one that does not (the per-source filter, behind the same check).
func BenchmarkServiceNameMatcherFilterRegexp(b *testing.B) {
	for _, pattern := range []string{".+", "api-.+"} {
		b.Run(pattern, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = ServiceNameMatcherFilterExpr(pattern, false, true).String()
			}
		})
	}
}
