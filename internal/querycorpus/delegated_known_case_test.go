package querycorpus_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// Every row of the delegated-known list names the registry case that holds it open: a case naming the row's query,
// or the case of its difference class, so that no listed difference is anonymous. The case must exist and must not
// be fixed (a fixed case's rows answer Loki's answers and leave the list).
//
// conformance: semantics/delegated-metric-status-differs, semantics/delegated-metric-error-text-differs, semantics/delegated-unwrap-series-labels-differ, semantics/delegated-evaluated-level-values-differ, semantics/delegated-unpack-label-read-adds-series, semantics/delegated-metric-series-set-differs, semantics/delegated-metric-series-labels-differ, semantics/delegated-metric-values-differ
func TestDelegatedKnownRowsNameARegistryCase(t *testing.T) {
	fixed := regexp.MustCompile(`(?m)^  status: fixed\s*$`)
	cases := map[string]bool{}
	for id, row := range readMetricDelegatedKnown(t) {
		if row.Case == "" {
			t.Errorf("%s (%s) names no registry case: give it the case of its query or of its class", id, row.Query)
			continue
		}
		if cases[row.Case] {
			continue
		}
		b, err := os.ReadFile(filepath.Join("..", "..", "conformance", "registry", "cases", row.Case+".yaml"))
		if err != nil {
			t.Errorf("%s names %s: %v", id, row.Case, err)
			continue
		}
		if fixed.Match(b) {
			t.Errorf("%s names %s, a fixed case: a row it holds answers Loki's answer", id, row.Case)
			continue
		}
		cases[row.Case] = true
	}
}
