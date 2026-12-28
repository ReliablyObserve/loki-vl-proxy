package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// The metric differential's coverage only moves one way.
//
//   - compared and plan_routed (the rows compared with Loki, the rows the plan routes) and the plan's runs and
//     matches per profile and request kind may only rise.
//   - excluded (the rows not compared with Loki), plan_delegated (the total and each reason), not_plan per
//     profile and request kind, and the rows whose handler answer differs from Loki's may only fall.
//
// A re-record (LVP_QUERY_PLAN_UPDATE=1) refuses to write a worse section. The one exception is a new corpus row
// the plan delegates for an open or documented registry case: LVP_QUERY_PLAN_ALLOW_GROWTH=<case-id> allows the
// delegated counts to grow when the case is open or documented in conformance/registry/cases, and the pull request
// body names the case on a line of its own ("Plan coverage growth: <case-id>"). The saved section is the baseline
// of the next re-record; TestMetricCoverageAgainstBase holds a pull request's section to its base's.

const (
	// metricCoverageBaseEnv names a file holding the base commit's query-plan.json (a pull request's base).
	metricCoverageBaseEnv  = "LVP_PLAN_COVERAGE_BASE"
	metricCoverageAllowEnv = "LVP_QUERY_PLAN_ALLOW_GROWTH"
)

// metricCoverageViolations are the ways head moves a count the wrong way from base. allowGrowth, when set, lets the
// delegated counts grow (and only them).
func metricCoverageViolations(base, head metricSection, allowGrowth bool) []string {
	var out []string
	rise := func(name string, b, h int) {
		if h < b {
			out = append(out, fmt.Sprintf("%s fell from %d to %d (it may only rise)", name, b, h))
		}
	}
	fall := func(name string, b, h int) {
		if h > b {
			out = append(out, fmt.Sprintf("%s grew from %d to %d (it may only fall)", name, b, h))
		}
	}
	rise("compared", base.Compared, head.Compared)
	rise("plan_routed", base.PlanRouted, head.PlanRouted)
	// A row the plan declares for the proxy to evaluate leaves the delegated counts; it may still become routed.
	rise("plan_routed + plan_proxy_evaluated", base.PlanRouted+base.PlanProxyEvaluated, head.PlanRouted+head.PlanProxyEvaluated)
	sum := func(m map[string]int) int {
		n := 0
		for _, v := range m {
			n += v
		}
		return n
	}
	fall("excluded", sum(base.Excluded), sum(head.Excluded))
	for _, reason := range sortedKeysOf(head.Excluded) {
		fall("excluded: "+reason, base.Excluded[reason], head.Excluded[reason])
	}
	if !allowGrowth {
		fall("plan_delegated", base.PlanDelegated, head.PlanDelegated)
		for _, reason := range sortedKeysOf(head.PlanDelegatedByReason) {
			fall("plan_delegated: "+reason, base.PlanDelegatedByReason[reason], head.PlanDelegatedByReason[reason])
		}
	}
	fall("delegated_differ_rows", base.DelegatedDifferRows, head.DelegatedDifferRows)
	for _, prof := range sortedKeysOf(head.Profiles) {
		for _, kind := range sortedKeysOf(head.Profiles[prof]) {
			h, b := head.Profiles[prof][kind], base.Profiles[prof][kind]
			if h == nil || b == nil {
				continue
			}
			where := prof + " " + kind
			rise(where+": plan_runs", b.PlanRuns, h.PlanRuns)
			rise(where+": plan_runs + proxy_evaluated_runs", b.PlanRuns+b.ProxyEvaluatedRuns, h.PlanRuns+h.ProxyEvaluatedRuns)
			rise(where+": plan_matches_loki", b.PlanMatchesLoki, h.PlanMatchesLoki)
			if !allowGrowth {
				fall(where+": not_plan", sum(b.NotPlan), sum(h.NotPlan))
			}
		}
	}
	return out
}

// growthCaseIsOpen is whether the registry case id exists and is open or documented.
func growthCaseIsOpen(id string) error {
	b, err := os.ReadFile(filepath.Join("..", "..", "conformance", "registry", "cases", filepath.FromSlash(id)+".yaml"))
	if err != nil {
		return fmt.Errorf("no registry case %q: %v", id, err)
	}
	m := regexp.MustCompile(`(?m)^  status:\s*['"]?([a-z-]+)`).FindSubmatch(b)
	if m == nil {
		return fmt.Errorf("registry case %q has no gap status", id)
	}
	if s := string(m[1]); s != "open" && s != "documented" {
		return fmt.Errorf("registry case %q is %q: a delegated row may grow only for an open or documented case", id, s)
	}
	return nil
}

// allowedMetricGrowth reads LVP_QUERY_PLAN_ALLOW_GROWTH: empty (no growth), or an open or documented case.
func allowedMetricGrowth(t *testing.T) bool {
	t.Helper()
	id := strings.TrimSpace(os.Getenv(metricCoverageAllowEnv))
	if id == "" {
		return false
	}
	if err := growthCaseIsOpen(id); err != nil {
		t.Fatalf("%s: %v", metricCoverageAllowEnv, err)
	}
	return true
}

// TestMetricCoverageDirections holds the rule to examples: each count moved the wrong way is seen, the allowed growth
// lifts only the delegated counts.
//
// conformance: architecture-syntax-package-layering
func TestMetricCoverageDirections(t *testing.T) {
	base := metricSection{
		Compared: 100, PlanRouted: 60, PlanDelegated: 40, DelegatedDifferRows: 5,
		Excluded:              map[string]int{"weak": 2},
		PlanDelegatedByReason: map[string]int{"a": 30, "b": 10},
		Profiles: map[string]map[string]*metricKindCounts{"p": {"instant": {
			PlanRuns: 60, PlanMatchesLoki: 58, NotPlan: map[string]int{"x": 40}}}},
	}
	clone := func() metricSection {
		b, _ := json.Marshal(base)
		var c metricSection
		_ = json.Unmarshal(b, &c)
		return c
	}
	if v := metricCoverageViolations(base, clone(), false); len(v) != 0 {
		t.Fatalf("an unchanged section is flagged: %v", v)
	}
	for name, mutate := range map[string]func(*metricSection){
		"compared fell":       func(s *metricSection) { s.Compared-- },
		"plan_routed fell":    func(s *metricSection) { s.PlanRouted-- },
		"evaluated fell":      func(s *metricSection) { s.PlanProxyEvaluated--; s.PlanDelegated++ },
		"excluded grew":       func(s *metricSection) { s.Excluded["weak"]++ },
		"a new exclusion":     func(s *metricSection) { s.Excluded["new"] = 1 },
		"delegated grew":      func(s *metricSection) { s.PlanDelegated++ },
		"a reason grew":       func(s *metricSection) { s.PlanDelegatedByReason["a"]++ },
		"a new reason":        func(s *metricSection) { s.PlanDelegatedByReason["c"] = 1 },
		"differing rows grew": func(s *metricSection) { s.DelegatedDifferRows++ },
		"plan_runs fell":      func(s *metricSection) { s.Profiles["p"]["instant"].PlanRuns-- },
		"plan matches fell":   func(s *metricSection) { s.Profiles["p"]["instant"].PlanMatchesLoki-- },
		"not_plan grew":       func(s *metricSection) { s.Profiles["p"]["instant"].NotPlan["x"]++ },
		"not_plan new reason": func(s *metricSection) { s.Profiles["p"]["instant"].NotPlan["y"] = 1 },
	} {
		head := clone()
		mutate(&head)
		if len(metricCoverageViolations(base, head, false)) == 0 {
			t.Errorf("%s: not seen", name)
		}
	}
	// Moves the right way pass.
	better := clone()
	better.Compared, better.PlanRouted, better.PlanDelegated = 110, 80, 30
	better.PlanDelegatedByReason = map[string]int{"a": 20, "b": 10}
	better.DelegatedDifferRows = 3
	better.Excluded = map[string]int{"weak": 1}
	better.Profiles["p"]["instant"].PlanRuns, better.Profiles["p"]["instant"].PlanMatchesLoki = 80, 79
	better.Profiles["p"]["instant"].NotPlan = map[string]int{"x": 30}
	if v := metricCoverageViolations(base, better, false); len(v) != 0 {
		t.Errorf("an improvement is flagged: %v", v)
	}
	// A delegated row the plan declares for the proxy to evaluate leaves the delegated counts.
	evaluated := clone()
	evaluated.PlanProxyEvaluated, evaluated.PlanDelegated = 1, 39
	evaluated.PlanDelegatedByReason["a"]--
	if v := metricCoverageViolations(base, evaluated, false); len(v) != 0 {
		t.Errorf("a row the plan evaluates is flagged: %v", v)
	}
	// Allowed growth lifts the delegated counts, not the others.
	grown := clone()
	grown.PlanDelegated++
	grown.PlanDelegatedByReason["c"] = 1
	grown.Profiles["p"]["instant"].NotPlan["x"]++
	if v := metricCoverageViolations(base, grown, true); len(v) != 0 {
		t.Errorf("allowed growth is flagged: %v", v)
	}
	grown.Compared--
	grown.DelegatedDifferRows++
	if v := metricCoverageViolations(base, grown, true); len(v) != 2 {
		t.Errorf("growth of the delegated counts must not lift the other directions: %v", v)
	}
	// The case that allows growth is open or documented.
	if err := growthCaseIsOpen("semantics/avg-over-time-loki-mean"); err != nil {
		t.Errorf("an open case is refused: %v", err)
	}
	if err := growthCaseIsOpen("semantics/no-such-case"); err == nil {
		t.Error("an unknown case is accepted")
	}
}

// readMetricSection reads the loki_metric_differential section of a query-plan.json file (an empty section when the
// file has none).
func readMetricSection(t *testing.T, p string) metricSection {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	var file map[string]json.RawMessage
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	var s metricSection
	if raw, ok := file["loki_metric_differential"]; ok {
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// metricUpdateBaseline is the section a re-record (LVP_QUERY_PLAN_UPDATE=1) is held to, and where it comes from: the
// base commit's section when LVP_PLAN_COVERAGE_BASE names its query-plan.json and it has coverage counts (the rule
// TestMetricCoverageAgainstBase holds a pull request to), else the saved section.
func metricUpdateBaseline(t *testing.T, saved metricSection) (metricSection, string) {
	t.Helper()
	if path := os.Getenv(metricCoverageBaseEnv); path != "" {
		if base := readMetricSection(t, path); base.Compared > 0 {
			return base, "the base commit's section (" + metricCoverageBaseEnv + ")"
		}
	}
	return saved, "the saved section"
}

// TestMetricUpdateHeldToTheBase holds the re-record's baseline to examples: with LVP_PLAN_COVERAGE_BASE set, a count
// that grows against the base is refused, and one that falls against the base while it grows against the saved
// section is written; unset, the saved section is the baseline.
//
// conformance: architecture-syntax-package-layering
func TestMetricUpdateHeldToTheBase(t *testing.T) {
	section := func(differ int) metricSection {
		return metricSection{Compared: 100, PlanRouted: 60, PlanDelegated: 40, DelegatedDifferRows: differ}
	}
	write := func(s metricSection) string {
		b, err := json.Marshal(map[string]metricSection{"loki_metric_differential": s})
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(t.TempDir(), "query-plan.json")
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	saved := section(170)
	t.Setenv(metricCoverageBaseEnv, write(section(258)))
	baseline, _ := metricUpdateBaseline(t, saved)
	if v := metricCoverageViolations(baseline, section(171), false); len(v) != 0 {
		t.Errorf("a count that falls against the base is refused: %v", v)
	}
	if v := metricCoverageViolations(baseline, section(259), false); len(v) != 1 {
		t.Errorf("a count that grows against the base: %v, want one violation", v)
	}
	t.Setenv(metricCoverageBaseEnv, write(metricSection{}))
	if baseline, _ := metricUpdateBaseline(t, saved); baseline.DelegatedDifferRows != 170 {
		t.Errorf("a base with no coverage counts: the baseline has %d differing rows, want the saved 170", baseline.DelegatedDifferRows)
	}
	t.Setenv(metricCoverageBaseEnv, "")
	baseline, _ = metricUpdateBaseline(t, saved)
	if v := metricCoverageViolations(baseline, section(171), false); len(v) != 1 {
		t.Errorf("without a base, a count that grows against the saved section: %v, want one violation", v)
	}
}

// TestMetricCoverageAgainstBase holds the loki_metric_differential section to the one of the base commit, when
// LVP_PLAN_COVERAGE_BASE names a file holding the base's conformance/registry/query-plan.json (a pull request's check;
// unset, the test has no base and skips).
//
// conformance: architecture-syntax-package-layering
func TestMetricCoverageAgainstBase(t *testing.T) {
	path := os.Getenv(metricCoverageBaseEnv)
	if path == "" {
		t.Skip(metricCoverageBaseEnv + " names the base commit's query-plan.json")
	}
	base, head := readMetricSection(t, path), readMetricSection(t, planPath)
	if base.Compared == 0 {
		t.Skip("the base commit's section has no coverage counts yet")
	}
	v := metricCoverageViolations(base, head, allowedMetricGrowth(t))
	sort.Strings(v)
	for _, msg := range v {
		t.Error(msg)
	}
	if len(v) > 0 {
		t.Errorf("a growth of the delegated counts is allowed only for an open or documented case: set %s=<case-id> and name it in the pull request body", metricCoverageAllowEnv)
	}
}
