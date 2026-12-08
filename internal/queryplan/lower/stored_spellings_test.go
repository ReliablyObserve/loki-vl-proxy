package lower

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

func TestStoredSpellingFilters(t *testing.T) {
	prof := Profile{StoredSpellings: true, Label: func(s string) string {
		if s == "mapped_name" {
			return "mapped.name"
		}
		return s
	}}
	for _, tc := range []struct{ q, want string }{
		{`{a="b"} | svc_tier="x"`, `a:="b" (svc_tier:="x" OR "svc.tier":="x" OR "svc-tier":="x")`},
		{`{a="b"} | svc_tier!="x"`, `a:="b" (-svc_tier:="x" -"svc.tier":="x" -"svc-tier":="x")`},
		{`{a="b"} | svc_tier!=""`, `(svc_tier:!"" OR "svc.tier":!"" OR "svc-tier":!"")`},
		{`{a="b"} | svc_tier=""`, `(svc_tier:="" "svc.tier":="" "svc-tier":="")`},
		{`{a="b"} | json | svc_tier!=""`, `(svc_tier:!"" OR "svc.tier":!"" OR "svc-tier":!"")`},
		{`{a="b"} | mapped_name="x"`, `a:="b" "mapped.name":="x"`},
		{`{a="b"} | tier="x"`, `a:="b" tier:="x"`},
		{`{a="b"} | __x_y="x"`, `a:="b" __x_y:="x"`},
		{`{a="b"} | label_format svc_tier="v" | svc_tier="x"`, ``},
	} {
		expr, err := logql.Parse(tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		plan, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		queryplan.Resolve(plan)
		prof.Caps = logsql.CapabilitiesFor("v1.54.0")
		op, err := Plan(plan, prof)
		if err != nil {
			t.Logf("%s: not lowered: %v", tc.q, err)
			continue
		}
		text := op.(physical.VLQuery).Text
		t.Logf("%s\n  %s", tc.q, text)
		if tc.want != "" && !strings.Contains(text, tc.want) {
			t.Errorf("%s: %s does not hold %s", tc.q, text, tc.want)
		}
		if tc.want == "" && strings.Contains(text, "svc.tier") {
			t.Errorf("%s: a label a stage writes reads the stored spellings: %s", tc.q, text)
		}
		if !WritesStoredSpellings(plan, prof) == strings.Contains(text, `"svc.tier"`) {
			t.Errorf("%s: WritesStoredSpellings disagrees with the text %s", tc.q, text)
		}
		if _, err := logsql.Parse(text); err != nil {
			t.Errorf("%s: does not parse: %v", tc.q, err)
		}
	}
}

// The labels the proxy derives for every entry have no other stored spellings.
func TestStoredSpellingKeysOfDerivedLabels(t *testing.T) {
	for _, name := range []string{"detected_level", "service_name"} {
		if keys := StoredSpellingKeys(name, name); keys != nil {
			t.Errorf("%s reads %v", name, keys)
		}
	}
}
