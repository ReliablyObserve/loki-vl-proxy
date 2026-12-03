package lower

import (
	"crypto/sha256"
	"fmt"
	"math/big"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// The guarded exact form over a sweep of spellings: every number, duration and size spelling the sweep builds is a
// json line, and each line's fate under the lowering's text (kept, kept marked __error__=LabelFilterErr, dropped) on
// VictoriaLogs v1.49.0 and v1.54.0 is held to Loki's (the Loki process oracle over the same line). The answers are
// recorded; LVP_RUN_ORACLES=1 records them again.

const numericGuardSweepAnswers = "testdata/numeric-guard-sweep.jsonl.gz"

// numericSweepNumbers are spellings of numbers near 5: signs, leading zeros, fractions, exponents, separators, bases,
// the infinities and NaN in their cases, overflow, non-ASCII digits, and the characters a value may carry around them.
func numericSweepNumbers() []string {
	signs := []string{"", "+", "-", "--", "+-"}
	bodies := []string{
		"5", "05", "5.", "5.0", ".5", "5.5", "50", "4.99", "5.01", "5_0", "5__0", "_5", "5_", "1_000.5", "0x5", "0X5",
		"0x5p0", "0x5P+0", "0x1.4p2", "0x.ap3", "0x_5p0", "0b101", "0o5", "5e0", "5E0", "5e+0", "5e-0", "5e", "e5",
		// "infini"+"t", a word ParseFloat refuses, is split so the spell checker does not read it as a typo.
		"5e400", "1e-400", "inf", "Inf", "INF", "infinity", "Infinity", "INFINITY", "infini" + "t", "nan", "NaN", "nAn",
		"5i", "5,0", "5 0", "٥", "５", "0", "",
	}
	suffixes := []string{"", " ", "\t", "x", ".", "e", "_", "s", "KB"}
	prefixes := []string{"", " ", "0"}
	var out []string
	for _, p := range prefixes {
		for _, sg := range signs {
			for _, b := range bodies {
				for _, sf := range suffixes {
					out = append(out, p+sg+b+sf)
				}
			}
		}
	}
	return dedupe(out)
}

// numericSweepDurations are spellings of durations near 5s: signs, fractions, every unit and case, several units,
// bare numbers, days and weeks, and the range of a duration.
func numericSweepDurations() []string {
	signs := []string{"", "+", "-"}
	numbers := []string{"5", "05", "5.", "5.0", ".5", "5.5", "0", "1_000", "1e3", "4.999"}
	units := []string{"", "ns", "us", "µs", "μs", "ms", "s", "m", "h", "d", "w", "S", "MS", "Ms", "sec"}
	seconds := []string{"", "1s", "30m", "500ms", ".5s", "0s"}
	suffixes := []string{"", " "}
	var out []string
	for _, sg := range signs {
		for _, n := range numbers {
			for _, u := range units {
				for _, s2 := range seconds {
					for _, sf := range suffixes {
						out = append(out, sg+n+u+s2+sf)
					}
				}
			}
		}
	}
	out = append(out, "9223372036854775807ns", "9223372036854775808ns", "-9223372036854775808ns", "-9223372036854775809ns",
		"2562047h", "2562048h", "-2562048h", "2562047h47m16.854775807s", "2562047h47m16.854775808s", "1h1h", "5s5s",
		"abc", "", " 5s", "5 s", "5s ", "inf", "5e9")
	return dedupe(out)
}

// numericSweepSizes are spellings of sizes near 5KB: fractions, separators, exponents, blanks, every unit and case
// Loki's size parser and VictoriaLogs read, and the range of a size.
func numericSweepSizes() []string {
	signs := []string{"", "+", "-"}
	numbers := []string{"5", "05", "5.", "5.0", ".5", "5.5", "0", "1,000", "1_000", "1e3", "5000", "4999", "5,000"}
	blanks := []string{"", " "}
	units := []string{
		"", "B", "b", "K", "k", "KB", "kb", "Kb", "kB", "KiB", "kib", "Ki", "ki", "KIB", "M", "MB", "MiB", "G", "GB", "T",
		"TB", "P", "PB", "E", "EB", "EiB", "bytes", "byte", "Z", "ZB",
	}
	suffixes := []string{"", " "}
	var out []string
	for _, sg := range signs {
		for _, n := range numbers {
			for _, bl := range blanks {
				for _, u := range units {
					for _, sf := range suffixes {
						out = append(out, sg+n+bl+u+sf)
					}
				}
			}
		}
	}
	out = append(out, "18446744073709551615", "18446744073709551616", "18446744073709551615B", "18446744073709551614",
		"16EiB", "15EiB", "17EB", "18EB", "18.4EB", "18.5EB", "1e19", "abc", "", "inf", "5KB5", "५KB")
	return dedupe(out)
}

func dedupe(values []string) []string {
	seen := map[string]bool{}
	out := values[:0]
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

func numericGuardSweepSets() []numericEqualitySet {
	return []numericEqualitySet{
		{app: "sn", parser: "json", field: "m", values: numericSweepNumbers()},
		{app: "sd", parser: "json", field: "d", values: numericSweepDurations()},
		{app: "sb", parser: "json", field: "b", values: numericSweepSizes()},
		{app: "su", parser: "json", field: "m_x", values: numericSweepNumbers()},
	}
}

func numericGuardSweepQueries() []numericEqualityQuery {
	var out []numericEqualityQuery
	for _, c := range []struct{ app, field, lit string }{{"sn", "m", "5"}, {"sd", "d", "5s"}, {"sb", "b", "5KB"}} {
		for _, op := range []string{">=", "<", "==", "!="} {
			out = append(out, numericEqualityQuery{Q: `{app="` + c.app + `"} | json | ` + c.field + ` ` + op + ` ` + c.lit, Set: c.app, Op: op})
		}
	}
	// A name with an inner underscore, and a trailing drop of both error labels (Loki keeps a line it fails to
	// convert, without the mark).
	for _, op := range []string{">=", "=="} {
		out = append(out, numericEqualityQuery{Q: `{app="su"} | json | m_x ` + op + ` 5`, Set: "su", Op: op})
	}
	for _, c := range []struct{ app, field, lit string }{{"sn", "m", "5"}, {"sd", "d", "5s"}, {"sb", "b", "5KB"}} {
		for _, op := range []string{">=", "=="} {
			out = append(out, numericEqualityQuery{Q: `{app="` + c.app + `"} | json | ` + c.field + ` ` + op + ` ` + c.lit + ` | drop __error__, __error_details__`, Set: c.app, Op: op})
		}
	}
	return out
}

// numericGuardSweepDiffSet pins the exact lines whose fate under the lowering's text differs from Loki's (query,
// version, value, both fates): fixing one class must not hide a regression in another, and any change needs
// reviewed oracle evidence. numericGuardSweepClass names the class of each for the registry's table.
const numericGuardSweepDiffSet = "30a7fb08c15c9901ce05d3ccaa87facd10c0b2dff6b05405992378b849b5c838"

var exaSize = regexp.MustCompile(`(?i)[0-9.]\s*e(i?b)?\s*$`)

// pastInt63 reports whether value is a plain integer of at least 2^63.
func pastInt63(value string) bool {
	n, ok := new(big.Int).SetString(strings.TrimSpace(value), 10)
	return ok && n.Cmp(new(big.Int).Lsh(big.NewInt(1), 63)) >= 0
}

// numericGuardSweepClass is the class of a line whose fate differs from Loki's, "" for one in no known class.
func numericGuardSweepClass(kind, op, value string, lokiKeep, lokiErr, planKeep, planErr bool) string {
	ordering := op != "==" && op != "!="
	switch {
	case kind == "duration" && ordering:
		// Owner decision 2026-12-03: a duration ordering keeps main's text (VictoriaLogs' duration parse is the floor;
		// the guard cost 15-54% more than main cold), so it drops the lines Loki keeps with or without the mark where
		// main dropped them. TestNumericGuardSweepMatchesLoki holds it to the translator's text, line for line.
		return "a duration ordering, main's text (owner decision 2026-12-03)"
	case value == "":
		return "an empty json value"
	case kind == "bytes" && exaSize.MatchString(value):
		return "an exa size VictoriaLogs does not read"
	case kind != "number" && ordering && lokiKeep && !lokiErr && !planKeep:
		return "a duration or size spelling VictoriaLogs does not read, under an ordering"
	case kind == "duration" && !ordering && !lokiErr && !planErr:
		return "a several-unit duration spelling under an equality"
	case kind != "number" && lokiErr && !planErr:
		return "a duration or size at or past the end of its range (2^63 ns, 2^64 bytes), unmarked"
	case kind != "number" && !ordering && lokiKeep && !lokiErr && !planKeep && pastInt63(value):
		// The same, after a drop of the error labels: Loki keeps the line it failed to convert, without the mark.
		return "a duration or size at or past the end of its range (2^63 ns, 2^64 bytes), unmarked"
	}
	return ""
}

// The guarded exact form keeps and marks the lines Loki keeps and marks, for every spelling of the sweep that is not
// in numericGuardSweepDifferences, on v1.49.0 and v1.54.0, under an ordering and an equality of each kind.
//
// conformance: semantics/label-filter-numeric-error-label, semantics/label-filter-numeric-equality
func TestNumericGuardSweepMatchesLoki(t *testing.T) {
	sets, queries := numericGuardSweepSets(), numericGuardSweepQueries()
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordNumericAnswers(t, sets, queries, numericGuardSweepAnswers)
	}
	answers := readNumericAnswers(t, numericGuardSweepAnswers)
	if len(answers) != len(queries) {
		t.Fatalf("%d recorded answers for %d queries: LVP_RUN_ORACLES=1 records them again", len(answers), len(queries))
	}
	byApp := map[string]numericEqualitySet{}
	for _, s := range sets {
		byApp[s.app] = s
	}
	classes := map[string]int{}
	checked, wrong := 0, 0
	diff := sha256.New()
	for i, q := range queries {
		a := answers[i]
		if a.Q != q.Q {
			t.Fatalf("answer %d is for %s, not %s: record them again", i, a.Q, q.Q)
		}
		s := byApp[q.Set]
		for _, v := range []string{"v1.49.0", "v1.54.0"} {
			got := a.VL[v]
			plan, legacy := numericEqualitySentTexts(t, q.Q, v)
			if plan != got.Plan {
				t.Errorf("%s: the proxy writes %q, the answer was recorded for %q: record them again", q.Q, plan, got.Plan)
				continue
			}
			if numericEqualityKind(s.field) == "duration" && q.Op != "==" && q.Op != "!=" && (plan != legacy || !slices.Equal(got.PlanRows, got.TranslatorRows)) {
				t.Errorf("%s on %s: a duration ordering is written %q, not main's %q", q.Q, v, plan, legacy)
			}
			if !got.PlanClone {
				t.Errorf("%s on %s: VictoriaLogs cannot read back the clone of %s", q.Q, v, got.Plan)
			}
			for idx := 0; idx <= len(s.values); idx++ {
				value := "(missing key)"
				if idx < len(s.values) {
					value = s.values[idx]
				}
				checked++
				lokiKeep, lokiErr := slices.Contains(a.Loki, idx), slices.Contains(a.LokiErr, idx)
				planKeep, planErr := slices.Contains(got.PlanRows, idx), slices.Contains(got.PlanErr, idx)
				if lokiKeep == planKeep && lokiErr == planErr {
					continue
				}
				wrong++
				fmt.Fprintf(diff, "%s\x00%s\x00%q\x00%v%v%v%v\n", q.Q, v, value, lokiKeep, lokiErr, planKeep, planErr)
				class := numericGuardSweepClass(numericEqualityKind(s.field), q.Op, value, lokiKeep, lokiErr, planKeep, planErr)
				classes[class]++
				if class == "" {
					t.Errorf("%s on %s, %q: Loki keeps %v (error %v), VictoriaLogs keeps %v (error %v)", q.Q, v, value, lokiKeep, lokiErr, planKeep, planErr)
				}
			}
		}
	}
	names := make([]string, 0, len(classes))
	for c := range classes {
		names = append(names, c)
	}
	sort.Strings(names)
	for _, c := range names {
		t.Logf("remaining difference: %s: %d line decisions", c, classes[c])
	}
	if got := fmt.Sprintf("%x", diff.Sum(nil)); got != numericGuardSweepDiffSet {
		t.Errorf("the set of lines that differ from Loki changed: %s (%d); review the exact differences", got, wrong)
	}
	values := 0
	for _, s := range sets {
		values += len(s.values)
	}
	t.Logf("%d spellings, %d queries x 2 versions = %d line decisions: %d differ from Loki", values, len(queries), checked, wrong)
}
