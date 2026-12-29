//go:build helm

package helm

import (
	"strings"
	"testing"
)

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestLabelNamesActiveIndexChart(t *testing.T) {
	const flag = "-label-names-active-index="
	if args := containerArgs(renderPodSpec(t, nil)); strings.Contains(args, flag) {
		t.Fatal("the chart should leave active label names at the binary default")
	}
	for _, value := range []string{"true", "false"} {
		args := containerArgs(renderPodSpec(t, []string{"extraArgs.label-names-active-index=" + value}))
		if strings.Count(args, flag) != 1 || !strings.Contains(args, flag+value) || !strings.Contains(args, "-label-values-indexed-cache=false") {
			t.Errorf("active label names %s: unexpected args %s", value, args)
		}
	}
}
