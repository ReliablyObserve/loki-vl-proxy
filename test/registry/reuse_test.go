package registry

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// conformance: quality/query-range-settled-steps
func TestReuseRejectsBrokenLinks(t *testing.T) {
	dir := t.TempDir()
	for file, body := range map[string]string{
		"route.go":      "package proxy\nfunc cached(){}\nfunc lookup(){go func(){cached()}()}",
		"route_test.go": "package proxy\nimport \"testing\"\nfunc TestAnswer(t *testing.T){cached()}",
	} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	idx, err := indexPackage(dir)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{"quality/example": true}
	valid := func() Reuse {
		return Reuse{Mechanism: "cache", Helper: "cached", Uses: []Use{{Family: "lookup", Callers: []string{"route.go#lookup"}, Case: "quality/example", Test: "TestAnswer"}}}
	}
	if problems := checkReuse(valid(), idx, ids); len(problems) != 0 {
		t.Fatal(problems)
	}
	for want, change := range map[string]func(*Reuse){
		"unregistered caller": func(r *Reuse) { r.Uses = nil },
		"stale caller":        func(r *Reuse) { r.Uses[0].Callers[0] = "route.go#gone" },
		"missing case":        func(r *Reuse) { r.Uses[0].Case = "missing case" },
		"TestGone":            func(r *Reuse) { r.Uses[0].Test = "TestGone" },
		"invalid review":      func(r *Reuse) { r.Reviews = []Review{{Family: "other", Case: "quality/example", Status: "candidate"}} },
	} {
		r := valid()
		change(&r)
		if got := strings.Join(checkReuse(r, idx, ids), " "); !strings.Contains(got, want) {
			t.Errorf("want %s, got %s", want, got)
		}
	}
}
