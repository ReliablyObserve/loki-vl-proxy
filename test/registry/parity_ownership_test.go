package registry

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// parityDiscoveryFile is the last recorded differential run against Loki, under the registry root.
const parityDiscoveryFile = "generated/parity-discovery.json"

// recordedStatuses are the gap statuses a cluster's recorded-deviation rule may name (conformance/scripts/parity_gaps.py RECORDED).
var recordedStatuses = []string{"documented", "owner-kept", "upstream", "fixed"}

// parityOwnershipProblems holds the registry to the differential run's clusters as conformance/scripts/parity_gaps.py
// --check does: every cluster is owned by exactly one case (a case's gap.clusters, or the recorded-deviation rule the
// run marked it with), and a case claims no cluster the run does not hold. It runs with the unit tests, so a refreshed
// parity-discovery.json whose clusters no case claims fails a required check of the pull request that brings it,
// instead of the conformance job of every pull request after its merge.
func parityOwnershipProblems(root string) ([]string, error) {
	data, err := os.ReadFile(filepath.Join(root, parityDiscoveryFile))
	if err != nil {
		return nil, err
	}
	var discovery struct {
		Clusters []struct {
			ID         string   `json:"id"`
			Signature  []string `json:"signature"`
			Documented *string  `json:"documented"`
		} `json:"clusters"`
	}
	if err := json.Unmarshal(data, &discovery); err != nil {
		return nil, fmt.Errorf("%s: %w", parityDiscoveryFile, err)
	}
	cases, loadProblems, err := LoadAll(root)
	if err != nil {
		return nil, err
	}
	if len(loadProblems) > 0 {
		return nil, fmt.Errorf("registry cases do not load: %s", strings.Join(loadProblems, "; "))
	}
	held := make(map[string]bool, len(discovery.Clusters))
	for _, c := range discovery.Clusters {
		held[c.ID] = true
	}
	ids := map[string]bool{}
	statusOf := map[string]string{} // cases with a gap block
	claimed := map[string][]string{}
	var problems []string
	for _, c := range cases {
		ids[c.ID] = true
		gap, ok := c.Doc["gap"].(map[string]any)
		if !ok {
			continue
		}
		status, _ := gap["status"].(string)
		if status == "" {
			status = "open"
		}
		statusOf[c.ID] = status
		list, _ := gap["clusters"].([]any)
		for _, item := range list {
			cid, ok := item.(string)
			if !ok {
				problems = append(problems, fmt.Sprintf("%s: cluster %v is not a string (quote it)", c.ID, item))
				continue
			}
			claimed[cid] = append(claimed[cid], c.ID)
			if !held[cid] {
				problems = append(problems, fmt.Sprintf("%s: cluster %s is not in %s", c.ID, cid, parityDiscoveryFile))
			}
		}
	}
	for _, c := range discovery.Clusters {
		if c.Documented != nil && *c.Documented != "" {
			rule := *c.Documented
			switch status, hasGap := statusOf[rule]; {
			case !ids[rule]:
				problems = append(problems, fmt.Sprintf("cluster %s is marked as recorded deviation %s, which is no registry case", c.ID, rule))
			case !hasGap || !slices.Contains(recordedStatuses, status):
				problems = append(problems, fmt.Sprintf("cluster %s is marked as recorded deviation %s, whose gap status is not one of %s",
					c.ID, rule, strings.Join(recordedStatuses, ", ")))
			default:
				claimed[c.ID] = append(claimed[c.ID], rule)
			}
		}
		owners := slices.Compact(slices.Sorted(slices.Values(claimed[c.ID])))
		switch {
		case len(owners) == 0:
			problems = append(problems, fmt.Sprintf("cluster %s (%s) is accounted for by no registry case", c.ID, strings.Join(c.Signature, " / ")))
		case len(owners) > 1:
			problems = append(problems, fmt.Sprintf("cluster %s is claimed by %d cases (%s); one owns it", c.ID, len(owners), strings.Join(owners, ", ")))
		}
	}
	return problems, nil
}

// A refreshed differential run (the parity-refresh bot pull request) that brings clusters no registry case claims
// must fail before it merges: the conformance job that also checks it runs after the unit tests and is not a required
// check, and #1859, #2186 and #2480 each merged with unclaimed clusters and turned main red.
func TestParityDiscoveryClustersHaveOneOwner(t *testing.T) {
	problems, err := parityOwnershipProblems(repoRegistry)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	if len(problems) > 0 {
		t.Log("each unclaimed cluster needs a registry case whose gap.clusters lists it (see the parity refresh pull request body and conformance/scripts/parity_gaps.py)")
	}
}

func TestParityOwnershipProblemsNamesEveryBreak(t *testing.T) {
	root := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	schema, err := os.ReadFile(filepath.Join(repoRegistry, SchemaFile))
	if err != nil {
		t.Fatal(err)
	}
	write(SchemaFile, string(schema))
	caseYAML := func(id, status string, clusters ...string) string {
		var b strings.Builder
		fmt.Fprintf(&b, "id: %s\ntitle: t\nproves: [x]\nconsumer: explore\nwhy: w\n", id)
		b.WriteString("request:\n  method: GET\n  path: /loki/api/v1/labels\ncompare:\n  mode: exact\n  fields: [status]\n")
		fmt.Fprintf(&b, "gap:\n  status: %s\n  impact: api-only\n  effort: S\n  area: a\n  loki: l\n  proxy: p\n", status)
		if status == "fixed" {
			b.WriteString("  fixed_by: '#1'\n")
		}
		if len(clusters) == 0 {
			b.WriteString("  clusters: []\n")
		} else {
			b.WriteString("  clusters:\n")
			for _, c := range clusters {
				fmt.Fprintf(&b, "    - '%s'\n", c)
			}
		}
		return b.String()
	}
	write("cases/a/one.yaml", caseYAML("a/one", "open", "aaaa0001", "aaaa0002"))
	write("cases/a/two.yaml", caseYAML("a/two", "open", "aaaa0002", "dddd0000"))
	write("cases/a/kept.yaml", caseYAML("a/kept", "owner-kept"))
	write("cases/a/open.yaml", caseYAML("a/open", "open"))
	write(parityDiscoveryFile, `{"clusters": [
		{"id": "aaaa0001", "signature": ["query_range", "logs", "entries", "x"], "documented": null},
		{"id": "aaaa0002", "signature": ["query_range", "logs", "entries", "y"], "documented": null},
		{"id": "aaaa0003", "signature": ["query_range", "sum", "series", "z"], "documented": null},
		{"id": "aaaa0004", "signature": ["labels", "-", "names", "w"], "documented": "a/kept"},
		{"id": "aaaa0005", "signature": ["labels", "-", "names", "v"], "documented": "a/open"},
		{"id": "aaaa0006", "signature": ["labels", "-", "names", "u"], "documented": "a/none"}
	]}`)
	problems, err := parityOwnershipProblems(root)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"a/two: cluster dddd0000 is not in " + parityDiscoveryFile,
		"cluster aaaa0002 is claimed by 2 cases (a/one, a/two); one owns it",
		"cluster aaaa0003 (query_range / sum / series / z) is accounted for by no registry case",
		"cluster aaaa0005 is marked as recorded deviation a/open, whose gap status is not one of documented, owner-kept, upstream, fixed",
		"cluster aaaa0005 (labels / - / names / v) is accounted for by no registry case",
		"cluster aaaa0006 is marked as recorded deviation a/none, which is no registry case",
		"cluster aaaa0006 (labels / - / names / u) is accounted for by no registry case",
	}
	slices.Sort(problems)
	slices.Sort(want)
	if !slices.Equal(problems, want) {
		t.Fatalf("problems:\n  %s\nwant:\n  %s", strings.Join(problems, "\n  "), strings.Join(want, "\n  "))
	}
}
