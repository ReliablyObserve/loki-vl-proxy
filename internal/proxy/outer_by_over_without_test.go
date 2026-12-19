package proxy

import (
	"slices"
	"testing"
)

// The stats of a chain whose innermost level groups `without` read each series' own labels (its stream and level),
// and the without marker folds them: a by label of a level above names none of those columns, so the windowed routes
// that read the columns by position must get no by labels. Taking the outer by list put the level column's value
// under the by label at the level's position (`{rack="info"}` where Loki answers `{}`).
//
// conformance: semantics/outer-by-over-without-reads-level-as-label
func TestParseOriginalByLabelsOverAWithoutNamesNoColumn(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{`max by (pod, zone, rack, pod_name) (count without (baz) (rate({app="uw"} [30s])))`, nil},
		{`avg(avg(rate({app="uw"} [90s])) without (pod)) by (zone, rack, app)`, nil},
		{`min(sum(rate({app="uw"} [30s])) without (baz, rack)) by (pod, baz, pod_name)`, nil},
		{`count by (rack, pod_name, app) (count by (zone, svc, app) (sum without (rack, svc) (count_over_time({app="uw"} [30s]))))`, nil},
		{`count(max(count(rate({app="uw"} [90s])) without (pod_name, abc)) by (rack, baz)) by (node, svc, rack)`, nil},
		{`label_replace(max by (pod) (count without (baz) (rate({app="uw"} [30s]))), "a", "$1", "pod", "(.*)")`, nil},
		// A chain whose innermost level groups by labels keeps them, and so does a single level.
		{`max by (pod) (sum by (pod, zone) (rate({app="uw"} [30s])))`, []string{"pod", "zone"}},
		{`sum by (pod, zone) (rate({app="uw"} [30s]))`, []string{"pod", "zone"}},
		{`sum(rate({app="uw"} [30s])) by (pod)`, []string{"pod"}},
		// A without at the root names no by list either.
		{`sum without (pod) (rate({app="uw"} [30s]))`, nil},
	} {
		if got := parseOriginalByLabels(tc.query); !slices.Equal(got, tc.want) {
			t.Errorf("%s: by labels %q, want %q", tc.query, got, tc.want)
		}
	}
}

// conformance: semantics/outer-by-over-without-reads-level-as-label
func TestInnermostWithoutReadsTheChain(t *testing.T) {
	for query, want := range map[string]bool{
		`max by (pod) (count without (baz) (rate({app="uw"} [30s])))`: true,
		`sum without (pod) (rate({app="uw"} [30s]))`:                  true,
		`count without (pod) (max by (pod) (rate({app="uw"} [30s])))`: false,
		`max by (pod) (rate({app="uw"} [30s]))`:                       false,
		`rate({app="uw"} |= "without" [30s])`:                         false,
		`max by (pod) (count without (baz) (rate({app="uw"} [30s]))`:  false, // unparsable
	} {
		if got := innermostWithout(query); got != want {
			t.Errorf("%s: innermostWithout %v, want %v", query, got, want)
		}
	}
}
