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
