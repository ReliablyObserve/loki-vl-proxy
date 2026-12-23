package census

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func diffOf(t *testing.T, oldDoc, newDoc string) int {
	t.Helper()
	dir := t.TempDir()
	for name, text := range map[string]string{"old.json": oldDoc, "new.json": newDoc} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var out, errb bytes.Buffer
	return Run(dir, []string{"--diff", "old.json", "new.json"}, &out, &errb)
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestACellThatDisappearsFails(t *testing.T) {
	if got := diffOf(t, `{"cases": ["a | compare:exact", "b | compare:exact"]}`, `{"cases": ["a | compare:exact"]}`); got != 1 {
		t.Errorf("exit %d", got)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestACellThatMovesUnderAnotherIDIsListedAndStillFailsUntilMapped(t *testing.T) {
	if got := diffOf(t, `{"shapes": ["s/A"]}`, `{"shapes": ["s/B"]}`); got != 1 {
		t.Errorf("exit %d", got)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestAddedCellsPass(t *testing.T) {
	if got := diffOf(t, `{"cases": ["a | compare:exact"]}`, `{"cases": ["a | compare:exact", "b | compare:exact"]}`); got != 0 {
		t.Errorf("exit %d", got)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestAGrowingCountIsInformationNotAFailure(t *testing.T) {
	if got := diffOf(t, `{"counts": {"claiming_tests": {"go": 264}}, "claim_cells": ["t_test.go | x"]}`,
		`{"counts": {"claiming_tests": {"go": 265}}, "claim_cells": ["t_test.go | x", "u_test.go | y"]}`); got != 0 {
		t.Errorf("exit %d", got)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestAClaimDroppedFromAFileThatKeepsOthersFails(t *testing.T) {
	if got := diffOf(t, `{"claim_cells": ["t_test.go | x", "t_test.go | y"]}`, `{"claim_cells": ["t_test.go | x"]}`); got != 1 {
		t.Errorf("exit %d", got)
	}
}
