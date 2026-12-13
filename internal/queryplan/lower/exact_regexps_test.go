package lower

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// Under Caps.ExactRegexps (the gate vl.regexp_re2_exact off) every entry of the lowering writes a regexp of a shape
// the matcher of a release before v1.56.0 reads unlike RE2 in the exact form logsql.GuardRegexpExact gives it: the
// operator of PlanQuery and PlanQueryRead, the text of PlanLogText and the filter of PlanLogFilter (a delete). Without
// it, and for a regexp of no such shape, the lowering writes the text it wrote before.
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
func TestLoweringWritesExactRegexpsUnderTheGate(t *testing.T) {
	plain, exact := Profile{}, Profile{Caps: logsql.Capabilities{ExactRegexps: true}}
	for _, c := range []struct{ q, want string }{
		{`{app="a"} |~ "error\\b"`, `.*(?:error\\b)`},
		{`{app="a"} !~ "a\\b"`, `.*(?:a\\b)`},
		{`sum(count_over_time({app="a"} |~ ".+timeout.+" [5m]))`, `~"^timeout"`},
		{`{app="a"} |~ "err.r"`, ""},
	} {
		p := rangeAggPlan(c.q)
		if p == nil {
			t.Fatalf("%s: no plan", c.q)
		}
		before, err := PlanQuery(c.q, p, plain)
		if err != nil {
			t.Fatal(err)
		}
		after, err := PlanQuery(c.q, p, exact)
		if err != nil {
			t.Fatal(err)
		}
		if want := GuardRegexps(before); !physical.Equal(after, want) {
			t.Errorf("%s: PlanQuery writes %s, want %s", c.q, physical.Encode(after), physical.Encode(want))
		}
		readOp, _, err := PlanQueryRead(c.q, p, exact)
		if err != nil || !physical.Equal(readOp, after) {
			t.Errorf("%s: PlanQueryRead writes %v (%v), want %s", c.q, readOp, err, physical.Encode(after))
		}
		if c.want == "" {
			if !physical.Equal(after, before) {
				t.Errorf("%s: rewritten to %s", c.q, physical.Encode(after))
			}
		} else if !strings.Contains(physical.Encode(after), c.want) {
			t.Errorf("%s: %s holds no %s", c.q, physical.Encode(after), c.want)
		}
		if strings.HasPrefix(c.q, "{") {
			text, err := PlanLogText(p, exact)
			if err != nil || text != physical.Encode(after) {
				t.Errorf("%s: PlanLogText %q (%v), want %q", c.q, text, err, physical.Encode(after))
			}
			f, err := PlanLogFilter(p, exact)
			if err != nil {
				t.Fatal(err)
			}
			if got := f.String(); c.want != "" && !strings.Contains(got, c.want) {
				t.Errorf("%s: the delete filter %s holds no %s", c.q, got, c.want)
			}
		}
	}
}

// Every entrypoint must normalize before a backend cache key or delete filter is built.
// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestLoweringNewlineFormsAgreeAcrossEntryPoints(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		prof := Profile{Caps: logsql.Capabilities{ExactRegexps: legacy}}
		for _, q := range []string{`{app="a"} |~ ".+timeout.+"`, `{app="a"} |~ "(?s)x."`} {
			p := rangeAggPlan(q)
			op, err := PlanQuery(q, p, prof)
			if err != nil {
				t.Fatal(err)
			}
			want := physical.Encode(op)
			text, err := PlanLogText(p, prof)
			if err != nil || text != want {
				t.Errorf("legacy=%v %s: log text %q (%v), plan %q", legacy, q, text, err, want)
			}
			filter, err := PlanLogFilter(p, prof)
			if err != nil {
				t.Fatal(err)
			}
			if got := filter.String(); got != want {
				t.Errorf("legacy=%v %s: delete filter %q, plan %q", legacy, q, got, want)
			}
		}
	}
}

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestLoweringCompactsBeforeEveryTextIdentity(t *testing.T) {
	medium := `{app="a"}` + strings.Repeat(` |~ "`+strings.Repeat(".", 900)+`"`, 10)
	near := `{app="a"}` + strings.Repeat(` |~ "`+strings.Repeat(".", 600)+`"`, 6)
	metric := `sum by (` + strings.Repeat("p", 1000) + `) (count_over_time(` + near + ` [5m]))`
	for _, legacy := range []bool{false, true} {
		prof := Profile{Caps: logsql.Capabilities{ExactRegexps: legacy}}
		guard := logsql.GuardRegexpNewlines
		if legacy {
			guard = logsql.GuardRegexpExact
		}
		for _, q := range []string{medium, near, metric} {
			p := rangeAggPlan(q)
			op, err := PlanQuery(q, p, prof)
			if err != nil {
				t.Fatal(err)
			}
			text := physical.Encode(op)
			if len(text) > 16<<10 || guard(text) != text {
				t.Fatalf("legacy=%v: sender would change the lowered text's identity (%d bytes)", legacy, len(text))
			}
			read, _, err := PlanQueryRead(q, p, prof)
			if err != nil || !physical.Equal(read, op) {
				t.Fatalf("PlanQueryRead diverged from the final guarded operator: %v", err)
			}
			if q == metric {
				if strings.Contains(text, " OR ") {
					t.Fatal("appended stats grouping did not select compaction before the operator was returned")
				}
				continue
			}
			logText, err := PlanLogText(p, prof)
			if err != nil || logText != text {
				t.Fatalf("PlanLogText has another identity: %v", err)
			}
			filter, err := PlanLogFilter(p, prof)
			if err != nil || filter.String() != text {
				t.Fatalf("PlanLogFilter has another identity: %v", err)
			}
		}
	}
}
