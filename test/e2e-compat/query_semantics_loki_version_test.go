//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

// lokiMinor reads "3.6.0", "v3.6" or "3.6.0-rc.1" as 3, 6.
func lokiMinor(version string) (major, minor int, err error) {
	parts := strings.SplitN(strings.TrimPrefix(version, "v"), ".", 3)
	if len(parts) < 2 {
		return 0, 0, fmt.Errorf("Loki version %q is no release", version)
	}
	if major, err = strconv.Atoi(parts[0]); err == nil {
		minor, err = strconv.Atoi(parts[1])
	}
	if err != nil {
		return 0, 0, fmt.Errorf("Loki version %q is no release: %w", version, err)
	}
	return major, minor, nil
}

// querySemanticsLokiHolds reports whether a Loki of this version is a reference for the case. A version that cannot be
// read is an error, never a reason to leave the case out.
func querySemanticsLokiHolds(tc querySemanticsCase, version string) (bool, error) {
	if tc.MinLokiVersion == "" {
		return true, nil
	}
	wantMajor, wantMinor, err := lokiMinor(tc.MinLokiVersion)
	if err != nil {
		return false, err
	}
	major, minor, err := lokiMinor(version)
	if err != nil {
		return false, err
	}
	return major > wantMajor || (major == wantMajor && minor >= wantMinor), nil
}

// requireQuerySemanticsLoki skips a case the running Loki is too old for; the version is the server's own answer.
func requireQuerySemanticsLoki(t *testing.T, tc querySemanticsCase) {
	t.Helper()
	if tc.MinLokiVersion == "" {
		return
	}
	version := dlGoldenBuildInfo(t)["version"]
	holds, err := querySemanticsLokiHolds(tc, version)
	if err != nil {
		t.Fatal(err)
	}
	if !holds {
		t.Skipf("%s is held to Loki %s and later, this is %s: %s", tc.ID, tc.MinLokiVersion, version, tc.MinLokiReason)
	}
}

// casesFromLoki37 are the cases that hold from Loki 3.7 on.
var casesFromLoki37 = []string{
	"regexp_line_filter_exact_below_vl_1_56", "regexp_boundary_or", "regexp_cold_tier_exact",
	"mixed_parser_body_level_collision_filter_instant", "mixed_parser_body_level_collision_filter_range",
}

// Loki 3.6 and 3.7 answer these cases differently for the same lines, and the proxy answers as 3.7 does; each case states
// the reason. The list is closed: another case that an older Loki answers differently needs its cause proven first. The
// pinned Loki runs every one of them.
func TestQuerySemanticsMatrixMinLokiVersion(t *testing.T) {
	want := map[string]bool{}
	for _, id := range casesFromLoki37 {
		want[id] = true
	}
	var stack struct {
		Stack struct {
			Loki struct {
				Pinned string `json:"pinned_version"`
			} `json:"loki"`
		} `json:"stack"`
	}
	raw, err := os.ReadFile("compatibility-matrix.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &stack); err != nil {
		t.Fatal(err)
	}
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if tc.MinLokiVersion == "" {
			if want[tc.ID] {
				t.Errorf("%s runs against a Loki that answers it differently", tc.ID)
			}
			continue
		}
		if !want[tc.ID] || tc.MinLokiVersion != "3.7" {
			t.Errorf("%s is held to Loki %s and later without being listed here", tc.ID, tc.MinLokiVersion)
		}
		if tc.MinLokiReason == "" {
			t.Errorf("%s does not say what Loki %s changed", tc.ID, tc.MinLokiVersion)
		}
		delete(want, tc.ID)
		if holds, err := querySemanticsLokiHolds(tc, stack.Stack.Loki.Pinned); err != nil || !holds {
			t.Errorf("%s does not run against the pinned Loki %q: %v", tc.ID, stack.Stack.Loki.Pinned, err)
		}
	}
	for id := range want {
		t.Errorf("%s is not a case held to Loki 3.7 and later", id)
	}
	held := querySemanticsCase{ID: "x", MinLokiVersion: "3.7"}
	for version, holds := range map[string]bool{"3.6.0": false, "3.6.19": false, "v3.7.0": true, "3.7.10": true, "3.10.1": true, "4.0.0": true, "2.9.9": false} {
		if got, err := querySemanticsLokiHolds(held, version); err != nil || got != holds {
			t.Errorf("Loki %s: holds %v (%v), want %v", version, got, err, holds)
		}
	}
	for _, version := range []string{"", "3", "main-abc", "3.x"} {
		if _, err := querySemanticsLokiHolds(held, version); err == nil {
			t.Errorf("version %q: want an error", version)
		}
	}
}
