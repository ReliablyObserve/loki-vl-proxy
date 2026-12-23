package proxy

import (
	"regexp"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtRepeatedGroupScreen(t *testing.T) {
	original := lower.LogfmtUnterminatedQuoteCandidates()
	wide := lower.LogfmtRepeatedGroups(original, []string{strings.Repeat("_", 4096), "k"}).(logsql.AnyOf)
	if len(wide) != 2 || wide[1] != original || !regexp.MustCompile(wide[0].(logsql.FieldFilter).Value).MatchString("k=a k=b") {
		t.Fatal("wide screen dropped a candidate")
	}

	for _, tc := range []struct {
		group, line string
		repeated    bool
	}{
		{"zone_code", "zone.code=east zone_code=west", true},
		{"zone_code", "zone_code=west\tzone.code=east", true},
		{"zone_code", "zoneécode=u zone_code=v", true},
		{"_1x", "1x=a _1x=b", true},
		{"k", "k= k=b", true},
		{"k", "k=a k=b", true},
		{"k", `k="a"k=b`, true},
		{"k", "k=a K=b", false},
		{"k", `k=a msg="something k=b"`, false},
		{"k", "other=k=a k=b", false},
	} {
		groups := []string{tc.group}
		filter := lower.LogfmtRepeatedGroups(lower.LogfmtUnterminatedQuoteCandidates(), groups).(logsql.AnyOf)
		re := regexp.MustCompile(filter[0].(logsql.FieldFilter).Value)
		if tc.repeated && !re.MatchString(tc.line) {
			t.Errorf("screen missed %q", tc.line)
		}
		if got := repeatedLogfmtGroup(tc.line, groups); got != tc.repeated {
			t.Errorf("%q repeated=%v", tc.line, got)
		}
	}
}

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtRepeatedGroupFence(t *testing.T) {
	for _, q := range []string{`sum by (k) (count_over_time({app="a"} | logfmt [5m]))`, `sum by (k) (count_over_time({app="a"} | logfmt --strict [5m]))`} {
		if repeatedGroupFence(q, true) == "" {
			t.Errorf("missing fence for %s", q)
		}
	}
	if repeatedGroupFence(`sum without (k) (count_over_time({app="a"} | logfmt [5m]))`, true) != "" {
		t.Error("unrelated aggregation")
	}
}
