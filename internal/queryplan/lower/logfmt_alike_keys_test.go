package lower

import (
	"regexp"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtAlikeKeyCandidates(t *testing.T) {
	re := func(groups ...string) *regexp.Regexp {
		f, ok := LogfmtAlikeKeyCandidates(groups)
		if !ok {
			t.Fatalf("%v not named", groups)
		}
		return regexp.MustCompile(f.(logsql.FieldFilter).Value)
	}
	for _, c := range []struct {
		group string
		line  string
		want  bool
	}{
		{"zone_code", "zone_code=west zone.code=east n=1", true},
		{"zone_code", "zone.code=east zone_code=west n=2", true},
		{"zone_code", "zone-code=x zone_code=z k=c", true},
		{"zone_code", "zone_code=solo k=d", false},
		{"zone_code", "zone.code=east duration_ms=11", false},
		{"zone_code", "zone_code=a zone_code=b", true},
		{"zone_code", "zone_code= zone_code=b", true},
		{"zone_code", "zoneécode=u zone_code=v", true},
		{"zone_code", "zone:code=u zone/code=v", true},
		{"zone_code", `"zone_code"=u zone.code=v`, true},
		{"zone_code", "a=1\tzone_code=u zone.code=v", true},
		{"zone_code", "xzone_code=a zone_code=b", false},
		{"zone_code", "zone_codex=a zone_code=b", false},
		{"zone_code", "zone__code=a zone_code=b", false},
		{"k", "k=a k=b", true},
		{"k", `k="2" k`, true},
		{"k", `k="2" k tail=1`, true},
		{"k", "k=a kk=b", false},
		{"k", "k=a k_x=b", false},
		{"k", "k= k=b", true},
		{"k", "k=b k=", true},
		{"k", "ok=1 k=2", false},
		{"k", "k=1", false},
		{"_1x", "1x=a _1x=b", true},
		{"_1x", ".1x=a _1x=b", true},
		{"_1x", "1x=a", false},
	} {
		if got := re(c.group).MatchString(c.line); got != c.want {
			t.Errorf("%s over %q: matched %v, want %v", c.group, c.line, got, c.want)
		}
	}
	for _, bad := range []string{"", "a.b", "1a", "é"} {
		if _, ok := LogfmtAlikeKeyCandidates([]string{bad}); ok {
			t.Errorf("%q named", bad)
		}
	}
	if _, ok := LogfmtAlikeKeyCandidates(nil); ok {
		t.Error("no group named")
	}
}
