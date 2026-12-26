package querycorpus_test

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/blankspace"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/translatorspelling"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// labelFilterGrid is the generated grid of log queries with label filters and no parser: every comparison
// operator against every kind and quoting of value, the regexps the simplifier rewrites and the ones it leaves,
// the empty values, ip() patterns, plain, hyphenated and dotted names, and/or/comma trees, and the filters among
// line filters, after a pattern filter that adds pipes and in a row. Deterministic; the lowering and the string
// translator are held to each other on every row under every profile (TestLabelFilterGridShadow).
func labelFilterGrid() []string {
	seen := map[string]bool{}
	var out []string
	add := func(q string) {
		if !seen[q] {
			seen[q] = true
			out = append(out, q)
		}
	}
	names := []string{"status", "level", "a_b", "k8s_pod_name", "k8s.pod.name", "a-b", "app", "detected_level", "service_name", "_x", "Foo"}
	strs := []string{
		`"error"`, `"a\"b"`, `"a\\b"`, `"a\nb"`, `"a\tb"`, `"\x41"`, `"é"`, "`raw`", "`a\"b`", "`a\\d`", `"a\d"`, `""`, `"a b"`, `"a|b"`,
		`"5"`, `"A"`, `"a.b"`, `"\u00e9"`, `"with space and \"quote\""`, "`a\nb`",
	}
	regexps := []string{
		`"a|b"`, `"error|warn"`, `".*"`, `"a.*"`, `".*a"`, `".*a.*"`, `"(?i)x"`, `"(?i)x.*"`, `".+"`, `"^a$"`, `"a+"`, `"[ab]"`, `"a|"`,
		`"prod-eu|prod"`, `"api|api-gateway"`, `"a.b"`, `"(a|b)c"`, `"ab|ac"`, `""`, `"x{2}"`, `"\\d+"`, `"a\\.b"`, `"(?s).*"`, `"^$"`, `"a|b|c|d|e|f|g|h|i|j|k|l|m|n|o|p|q|r|s"`,
		"`a\\d+`", `"("`,
	}
	numbers := []string{`5`, `5.0`, `-1`, `1e3`, `0`, `0.5`, `5s`, `1m30s`, `1h`, `1KB`, `20MiB`, `1.5GB`, `"5"`, `""`}
	ips := []string{`ip("10.0.0.0/8")`, `ip("10.0.0.1-10.0.0.5")`, `ip("10.0.0.1")`, `ip("::1")`, `ip("fe80::/10")`, `ip("2001:db8::1-2001:db8::9")`, `ip("0.0.0.0/0")`, `ip("192.168.1.0/24")`}
	// every operator against every value, on the two names the corpus uses most.
	for _, n := range []string{"status", "level"} {
		for _, op := range []string{"=", "==", "!="} {
			for _, v := range append(append([]string{}, strs...), numbers...) {
				add(fmt.Sprintf(`{app="a"} | %s%s%s`, n, op, v))
			}
			for _, v := range ips {
				add(fmt.Sprintf(`{app="a"} | %s%s%s`, n, op, v))
			}
		}
		for _, op := range []string{"=~", "!~"} {
			for _, v := range append(append([]string{}, regexps...), strs...) {
				add(fmt.Sprintf(`{app="a"} | %s%s%s`, n, op, v))
			}
		}
		for _, op := range []string{">", ">=", "<", "<="} {
			for _, v := range append(append([]string{}, numbers...), `"abc"`, "`abc`") {
				add(fmt.Sprintf(`{app="a"} | %s%s%s`, n, op, v))
			}
		}
	}
	// every name against a representative of each kind.
	reps := []string{`="error"`, `!="error"`, `=""`, `!=""`, `=="x"`, `=~"a|b"`, `!~"a|b"`, `=~".*"`, `=~"a.*"`, `=~"(?i)x"`, `>5`, `>=1KB`, `<5s`, `<=1.5`, `=5`, `!=5s`, `=ip("10.0.0.0/8")`, `!=ip("10.0.0.1-10.0.0.5")`}
	for _, n := range names {
		for _, r := range reps {
			add(`{app="a"} | ` + n + r)
		}
	}
	// the spaces and parentheses a stage can carry.
	for _, q := range []string{
		`{app="a"} | status = "x"`, `{app="a"} | status   >=   500`, `{app="a"} | (status="x")`, `{app="a"} | ((status="x"))`,
		`{app="a"} | ( status >= 500 )`, `{app="a"} |status="x"`, `{app="a"} | status=~"a|b"`,
	} {
		add(q)
	}
	// and/or/comma trees over a leaf set.
	leaves := []string{`level="error"`, `status>=500`, `a=~"x|y"`, `b!="2"`, `ip_a=ip("10.0.0.0/8")`, `c!~"p.*"`, `d=""`, `level=""`, `e!=""`, `k8s.pod.name="p"`, `f=1m30s`, `g=~".*"`}
	for _, x := range leaves {
		add(`{app="a"} | (` + x + `)`)
		for _, y := range leaves {
			for _, c := range []string{" and ", " or ", ", ", " "} {
				add(`{app="a"} | ` + x + c + y)
			}
			add(`{app="a"} | (` + x + ` or ` + y + `) and ` + leaves[0])
			add(`{app="a"} | ` + x + ` and (` + y + ` or ` + leaves[1] + `)`)
			add(`{app="a"} | (` + x + ` and ` + y + `) or (` + leaves[2] + ` and ` + leaves[3] + `)`)
			add(`{app="a"} | ` + x + ` or ` + y + ` or ` + leaves[4])
			add(`{app="a"} | ` + x + ` and ` + y + ` and ` + leaves[5])
			add(`{app="a"} | ((` + x + `) and (` + y + `))`)
			add(`{app="a"} | ` + x + `, ` + y + ` or ` + leaves[6])
		}
	}
	// the filters among other stages: line filters, a pattern filter that adds pipes, and several in a row.
	reps2 := []string{`level="error"`, `status>=500`, `a=~"x|y"`, `a="1" and b!="2"`, `d=""`, `level=""`, `ip_a=ip("10.0.0.0/8")`, `a!=""`, `x=~"p.*" or y="2"`, `m=1KB`}
	lines := []string{`|= "x"`, `!= "y"`, `|~ "z.+"`, `|> "<_> x <_> y"`, `!> "<_> a <_> b"`, `|> "<_>"`}
	for _, f := range reps2 {
		add(`{app="a"} | ` + f)
		add(`{app="a", env=~"prod|stg"} | ` + f)
		add(`{app!="a", env="x"} | ` + f)
		for _, l := range lines {
			add(`{app="a"} ` + l + ` | ` + f)
			add(`{app="a"} | ` + f + ` ` + l)
			add(`{app="a"} ` + l + ` | ` + f + ` ` + l)
			add(`{app="a"} ` + l + ` | ` + f + ` | ` + reps2[0] + ` ` + l)
		}
		for _, g := range reps2 {
			add(`{app="a"} | ` + f + ` | ` + g)
			add(`{app="a"} |> "<_> x <_> y" | ` + f + ` | ` + g)
			add(`{app="a"} |> "<_> x <_> y" | ` + f + ` |= "k" | ` + g + ` != "j"`)
			add(`{app="a"} |= "k" | ` + f + ` |> "<_> x <_> y" | ` + g)
		}
	}
	for _, q := range []string{
		`{app="a"} | level="error" | status>=500 | app!="x"`,
		`{app="a"} | a="1" | a="2"`, `{app="a"} | a="1" | a!="2"`, `{app="a"} | a>5 | a>5`, `{app="a"} | a=~"x" | a=~"y"`,
		`{app="a"} | level="x" | detected_level="y"`, `{app="a"} | a="1" | b="2" | a="3"`,
		`{app="a"} | a="1" or b="2" | a="3"`, `{app="a"} | a=ip("10.0.0.0/8") | a=ip("10.0.0.0/8")`,
		`{app="a"} | a="1" |= "x" | a="2"`, `{app="a"} | k8s.pod.name="p" | k8s_pod_name="q"`,
		`{app="a"} | a!="x" | a!="x"`, `{app="a"} | a="" | a!=""`,
	} {
		add(q)
	}
	// the spellings a quoted value can take (escapedSpellingGrid).
	for _, q := range escapedSpellingGrid() {
		add(q)
	}
	return out
}

// filterOnly reports whether the plan is a log query whose stages are all line, pattern and label filters: the
// construct the proxy serves from the lowering. A native row with a parser or formatting stage stays on the string
// translator, so the flip's screen may turn it away.
func filterOnly(plan *queryplan.Plan) bool {
	sel, ok := plan.Root.(*queryplan.LogSelect)
	if !ok {
		return false
	}
	for _, st := range sel.Stages {
		switch st.(type) {
		case *logql.LineFilterStage, *logql.LabelFilterStage:
		default:
			return false
		}
	}
	return true
}

// filtersDetectedLevel reports a log query with a label filter on detected_level, the label the proxy derives: the
// flip's first screen (logql.MayHaveNonFilterStage) passes it to the log stage screen (lower.ScreenLogStages), which
// admits it as the LevelFilter family (proxy.QueryPlanFlippedLogStages).
func filtersDetectedLevel(plan *queryplan.Plan) bool {
	sel, ok := plan.Root.(*queryplan.LogSelect)
	if !ok {
		return false
	}
	for _, st := range sel.Stages {
		if lf, ok := st.(*queryplan.LabelFilter); ok && lf.Expr != nil && namesDetectedLevel(lf.Expr) {
			return true
		}
	}
	return false
}

// namesDetectedLevel reports whether a leaf of e is a filter on detected_level.
func namesDetectedLevel(e *logql.LabelFilterExpr) bool {
	if !e.IsLeaf() {
		return namesDetectedLevel(e.Left) || namesDetectedLevel(e.Right)
	}
	return e.Name == "detected_level"
}

// screenProblem is what is wrong with the flip's screens for a filter-only query the lowering writes natively, "" when
// nothing is: the first screen must admit it, and a filter on detected_level, which the first screen passes on, the
// log stage screen must admit as a flipped family.
func screenProblem(plan *queryplan.Plan, q string) string {
	if !filterOnly(plan) {
		return ""
	}
	canon := logql.CanonicalizeLogRanges(q)
	if canon == "" || canon[0] != '{' {
		return "lowered natively, but the flip's screen turns it away"
	}
	if !logql.MayHaveNonFilterStage(canon) {
		return ""
	}
	if !filtersDetectedLevel(plan) {
		return "lowered natively, but the flip's screen turns it away"
	}
	if stages := lower.ScreenLogStages(canon); stages == 0 || stages&^lower.LogStagesOf(proxy.QueryPlanFlippedLogStages) != 0 {
		return "filters on detected_level, lowered natively, but the log stage screen turns it away"
	}
	return ""
}

// labelFilterShadow holds the lowering to the string translator on the grid under every profile and returns the
// counts: rows both write, rows lowered natively, rows delegated by construct.
func labelFilterShadow(t *testing.T, grid []string) (rows, native int, delegated map[string]int, problems []string) {
	t.Helper()
	return gridShadow(t, grid, true)
}

// gridShadow is labelFilterShadow; with byteExact false a lowered text that is not the translator's byte for byte
// still passes when VictoriaLogs' parser reads the two the same (physical.Equal): the spelling class of a quoted
// argument written with escapes strconv.Quote spells otherwise, which the typed stage no longer holds.
func gridShadow(t *testing.T, grid []string, byteExact bool) (rows, native int, delegated map[string]int, problems []string) {
	t.Helper()
	delegated = map[string]int{}
	for _, row := range grid {
		// The handlers plan and translate the query as the request's rewrite and validation leave it.
		q := handlerText(row)
		if translatorReadsStageMarker(q) {
			continue // the translator cuts the value (semantics/translator-reads-marker-bytes-in-quoted-value)
		}
		expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
		if err != nil {
			continue
		}
		plan, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			continue
		}
		queryplan.Resolve(plan)
		for _, prof := range planProfiles() {
			got, lerr := lower.PlanQuery(q, plan, prof.lowerProfile())
			legacy, ok := prof.translate(q)
			if lerr == nil {
				// The translator reads `| unwrap` with one space only: it rejects another blank there, or reads no
				// unwrap. Loki and the plan read the spaced spelling, which the translator is held to
				// (semantics/translator-reads-only-space-between-tokens).
				if spaced := blankspace.UnwrapSpaced(q); spaced != q {
					if respelled, rok := prof.translate(spaced); rok {
						legacy, ok = respelled, true
					}
				}
			}
			if !ok {
				if lerr == nil {
					problems = append(problems, fmt.Sprintf("%s: %q: lowered, the string translator rejects it", prof.name, q))
				}
				continue
			}
			rows++
			// A selector that keeps every row followed by pipes only is written without its `*`: the proxy puts
			// it in front (translateQueryOpts), as the lowering does.
			if strings.HasPrefix(legacy, "|") {
				legacy = "* " + legacy
			}
			var nl *lower.NotLoweredError
			if errors.As(lerr, &nl) {
				delegated[nl.Construct]++
				continue
			}
			if lerr != nil {
				problems = append(problems, fmt.Sprintf("%s: %q: lowering failed: %v", prof.name, q, lerr))
				continue
			}
			if lower.WritesNumericEquality(plan) {
				// A numeric equality after a json or logfmt parser: the plan compares the value as a number as Loki
				// does, the translator writes the exact text of the literal (semantics/label-filter-numeric-equality).
				delegated["known divergence semantics/label-filter-numeric-equality"]++
				continue
			}
			if lower.WritesLevelAfterStage(plan) && !sameAsTranslator(got, legacy) {
				// A filter on detected_level after a stage is written as Loki reads it: held to the translator's text of
				// the query with the filter written ahead of the stages, where there is such a spelling, and to Loki
				// (TestLevelFilterAfterStageMatchesLoki).
				if msg := hoistedSpellingHeld(q, plan, prof, got); msg != "" {
					problems = append(problems, msg)
					continue
				}
				delegated["known divergence "+knownLevelAfterStage]++
				continue
			}
			if lower.WritesStoredDottedLabel(plan, prof.lowerProfile()) && !sameAsTranslator(got, legacy) {
				// A filter after a parser on a label read from a stored field spelled with dots: the plan reads the
				// stored field or the parsed key, as Loki's label reads (TestOTelParsedLabelFilterMatchesLoki).
				delegated["known divergence "+knownStoredDottedLabel]++
				continue
			}
			if lower.WritesKeepStreamValue(plan, prof.lowerProfile()) && !sameAsTranslator(got, legacy) {
				// A keep behind a parser over a stream label the query reads: the plan keeps its stored value
				// (semantics/keep-names-and-matchers).
				delegated["known divergence semantics/keep-names-and-matchers"]++
				continue
			}
			if lower.WritesKeepBlank(plan) {
				// A keep matcher before a stage that reads its name, or under a metric: the plan blanks the values
				// Loki's keep removes (semantics/keep-names-and-matchers).
				delegated["known divergence semantics/keep-names-and-matchers"]++
				continue
			}
			if translatorReadsBlankGrouping(q, prof) {
				// A `by` clause of only blanks: the translator reads no clause, Loki and the plan `by ()`.
				delegated["known divergence semantics/translator-reads-blank-grouping-as-none"]++
				continue
			}
			if emptyWithoutDiffers(q, plan, prof) {
				// Loki keeps every series of a `without ()` operand, the translator writes it ungrouped
				// (TestEmptyWithoutOperandsKeepEverySeries holds the lowering).
				delegated["known divergence "+knownEmptyWithoutOperand]++
				continue
			}
			if lower.WritesKeepUnwrapIdentity(plan) && !sameAsTranslator(got, legacy) {
				// A keep before the unwrap decides the series: held to Loki (TestKeepUnwrapIdentityMatchLoki).
				delegated["known divergence "+knownKeepIdentity]++
				continue
			}
			if lower.WritesDynamicUnwrapIdentity(plan) && !sameAsTranslator(got, legacy) {
				// The series are the stream and every parsed label: held to Loki (TestKeepUnwrapIdentityMatchLoki).
				delegated["known divergence "+knownDynamicIdentity]++
				continue
			}
			if lower.WritesUnwrapRejectedOnly(plan) && !sameAsTranslator(got, legacy) {
				// A filter after the unwrap that keeps only the rejected samples follows the gate: held to Loki
				// (TestPlanMatchesLokiOnMetricQueries).
				delegated["known divergence "+knownRejectedOnly]++
				continue
			}
			if lower.WritesCountVarianceSeries(plan) && !sameAsTranslator(got, legacy) {
				// A count by labels over stdvar_over_time counts the series: held to Loki (TestStddevStdvarMatchLoki).
				delegated["known divergence "+knownCountVariance]++
				continue
			}
			if lower.WritesSkippedUnpack(plan) && !sameAsTranslator(got, legacy) {
				// A sum with no clause of a count or a rate over an unpack: the plan writes no stage from the unpack on,
				// held to Loki (TestUnpackSumMatchesLoki).
				delegated["known divergence "+knownSkippedUnpack]++
				continue
			}
			if lower.WritesSkippedParsers(plan) && !sameAsTranslator(got, legacy) {
				// A sum with no clause of a count or a rate over bare json and logfmt parsers: the plan writes no stage
				// from the first parser on, held to Loki (TestParserSumMatchesLoki).
				delegated["known divergence "+knownSkippedParsers]++
				continue
			}
			spelling := translatorspelling.Case(q, plan)
			if routed, _ := routedRoot(plan); !routed && spelling != "" && !sameAsTranslator(got, legacy) {
				// A spelling the translator reads otherwise than the plan, which the proxy serves: held to a spelling or
				// a route the translator reads right (spellingHeld), and to Loki by the case's differential
				// (spellingDifferential).
				if msg := spellingHeld(q, spelling, plan, prof, got); msg != "" {
					problems = append(problems, msg)
					continue
				}
				delegated["known divergence "+spelling]++
				continue
			}
			if routed, divergence := routedRoot(plan); routed {
				if msg := checkProxyEvaluated(q, prof, got); msg != "" {
					if spelling != "" {
						// The operand the route sends is served from the plan too (its construct is flipped): the
						// translator's text for it, the reference here, reads the spelling otherwise.
						if held := spellingHeld(q, spelling, plan, prof, got); held != "" {
							problems = append(problems, held)
							continue
						}
						delegated["known divergence "+spelling]++
						continue
					}
					problems = append(problems, msg)
					continue
				}
				native++
				continue
			} else if divergence != "" {
				delegated["known divergence "+divergence]++
				continue
			}
			want, err := translator.DecodePhysical(legacy)
			if err != nil {
				t.Fatalf("%s: DecodePhysical(%q): %v", prof.name, legacy, err)
			}
			if lower.UnwrapsReservedFieldOtherCase(plan) {
				// Held to the translator's text guarded, what the proxy sends (semantics/reserved-field-name-case-outbound).
				want = lower.GuardOutbound(want)
				legacy = translator.EncodePhysical(want)
			}
			// The flip serves the lowering's text: byte for byte, which includes the parsed structure.
			if text := physical.Encode(got); (byteExact && text != legacy) || !physical.Equal(want, got) {
				if emptyRegexp, emptyPattern := lower.WritesParsedEmptyLabels(plan); (emptyRegexp || emptyPattern) && sameModuloMarkers(plan, got, legacy) {
					// A regexp whose named group can be empty, or a pattern with a named placeholder: the plan sends the
					// stage with its capture markers (a pattern as the extract pipe with plain placeholders), the
					// translator as written, and the proxy serves the plan's text (lowerMetric, lowerLogSelect). The
					// rest of the text is held (sameModuloMarkers); the answers are held to Loki by the differentials of
					// internal/proxy (TestRegexpEmptyGroupLabelsMatchLoki, TestPatternEmptyCaptureLabelsMatchLoki).
					caseID := knownRegexpEmptyGroup
					if emptyPattern {
						caseID = knownPatternEmptyCapture
					}
					delegated["known divergence "+caseID]++
					continue
				}
				problems = append(problems, fmt.Sprintf("%s: %q:\n lowered %s\n  string %s", prof.name, q, text, legacy))
				continue
			}
			if msg := screenProblem(plan, q); msg != "" {
				problems = append(problems, fmt.Sprintf("%s: %q: %s", prof.name, q, msg))
				continue
			}
			native++
		}
	}
	return rows, native, delegated, problems
}

// TestLabelFilterGridShadow holds the lowering of label filters to the string translator on the generated grid
// under every profile: 0 mismatches, and the rows each side answers are counted.
// conformance: architecture-syntax-package-layering
func TestLabelFilterGridShadow(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	grid := labelFilterGrid()
	rows, native, delegated, problems := labelFilterShadow(t, grid)
	var kinds []string
	for c, n := range delegated {
		kinds = append(kinds, fmt.Sprintf("%s=%d", c, n))
	}
	sort.Strings(kinds)
	t.Logf("%d queries x %d profiles: %d rows, %d lowered, %d delegated (%s)", len(grid), len(planProfiles()), rows, native, rows-native-len(problems), strings.Join(kinds, ", "))
	if len(problems) > 0 {
		t.Fatalf("%d rows lower unlike the string translator:\n%s", len(problems), joinFirst(problems, 20))
	}
	if native < rows/2 {
		t.Fatalf("only %d of %d rows lowered", native, rows)
	}
}
