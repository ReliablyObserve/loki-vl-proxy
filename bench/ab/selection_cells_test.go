package ab

import (
	"encoding/json"
	"os/exec"
	"reflect"
	"sort"
	"testing"
)

// A broad change selects many sets of the repository's shapes; only the label browser shapes and the nested
// spelling guard shape (1 h and 6 h, where its race against the raw rows shows) carry their own ranges, so
// every other selected shape is measured at 1 h. A shape given its own ranges joins the expected cells here.
func TestRepositoryOtherShapesKeep1h(t *testing.T) {
	out, err := exec.Command("python3", "-c", `
import json, selection
print(json.dumps(selection.select(["internal/proxy/ordered_json_metric.go"])))
`).Output()
	if err != nil {
		t.Fatalf("selection.select: %v: %s", err, out)
	}
	var result struct {
		Sets  map[string]json.RawMessage
		Cells map[string][]string
	}
	if err := json.Unmarshal(out, &result); err != nil {
		t.Fatalf("selection.select answer: %v: %s", err, out)
	}
	if len(result.Sets) <= 10 {
		t.Errorf("a broad change selects %d sets, want more than 10", len(result.Sets))
	}
	nested := "json-filter-pushdown/M explore volume, json filter on a label with a nested spelling"
	want := map[string]bool{nested: true}
	for _, name := range []string{
		"explore labels (label browser)", "explore labels with selector", "refresh labels (label browser)",
		"refresh labels with selector", "explore label values env with exact selector",
	} {
		want["metadata-inventory/"+name] = true
	}
	for _, name := range []string{"explore labels short window", "refresh labels short window"} {
		cell := "short-label-inventory/" + name
		want[cell] = true
		if got := result.Cells[cell]; !reflect.DeepEqual(got, []string{"15m"}) {
			t.Errorf("%s ranges %v, want [15m]", cell, got)
		}
	}
	var extra, missing []string
	for cell := range result.Cells {
		if !want[cell] {
			extra = append(extra, cell)
		}
	}
	for cell := range want {
		if _, ok := result.Cells[cell]; !ok {
			missing = append(missing, cell)
		}
	}
	sort.Strings(extra)
	sort.Strings(missing)
	for _, cell := range extra {
		t.Errorf("cell not expected: %q %v", cell, result.Cells[cell])
	}
	for _, cell := range missing {
		t.Errorf("cell missing: %q", cell)
	}
	if got := result.Cells[nested]; !reflect.DeepEqual(got, []string{"1h", "6h"}) {
		t.Errorf("%s ranges %v, want [1h 6h]", nested, got)
	}
}
