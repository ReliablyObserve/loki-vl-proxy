package main

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// change is b against h in percent, called an improvement or a regression only beyond the quality gate's guards.
func change(b, h any, higherIsBetter bool, percent, absolute, minimum float64) string {
	x, ok1 := num(b)
	y, ok2 := num(h)
	if !ok1 || !ok2 || x == 0 {
		return "n/a"
	}
	by := (y - x) / x * 100
	if by == 0 {
		return "0.0% (stable)"
	}
	state := "stable"
	if x >= minimum && math.Abs(by) >= percent && math.Abs(y-x) >= absolute {
		state = "regressed"
		if (by > 0) == higherIsBetter {
			state = "improved"
		}
	}
	return fmt.Sprintf("%+.1f%% (%s)", by, state)
}

func measured(tests *object) bool {
	_, ok := num(tests.get("coverage_pct"))
	return ok && positive(tests.get("count"))
}

func testDetails(base, head *object, ci *ciEvidence) []string {
	b, h := base.obj("tests"), head.obj("tests")
	bv, hv := measured(b), measured(h)
	counts, covers := []string{"Test count", "unavailable", "unavailable", "n/a"}, []string{"Coverage", "unavailable", "unavailable", "n/a"}
	if bv {
		counts[1], covers[1] = plain(b.get("count")), pct(b.get("coverage_pct"))
	}
	if hv {
		counts[2], covers[2] = plain(h.get("count")), pct(h.get("coverage_pct"))
	}
	if bv && hv {
		counts[3] = six(must(h.get("count")) - must(b.get("count")))
		covers[3] = change(b.get("coverage_pct"), h.get("coverage_pct"), true, .1, .1, 1)
	}
	lines := append(table([]string{"Signal", "Base", "PR", "Delta"}, [][]string{counts, covers}), "",
		"Test count includes passing Go test/subtest events, not independent scenarios.")
	if !hv {
		lines = append(lines, "Test count and coverage could not be collected for this PR; the test check remains authoritative.")
	}
	if !bv {
		lines = append(lines, "Base collection unavailable: no test-count or coverage improvement is inferred.")
	}
	if t := ci.Tests; t != nil {
		lines = append(lines, "", fmt.Sprintf("Current CI: %s passed, %s failed, %s skipped, %s top level passed, %s subtests passed, %s packages.",
			plain(t.Passed), plain(t.Failed), plain(t.Skipped), plain(t.TopLevelPassed), plain(t.SubtestsPassed), plain(t.Packages)),
			"Result scope: "+cell(t.Scope)+".")
	}
	if ci.Coverage != nil && !hv {
		lines = append(lines, "Existing CI overall coverage: "+pct(*ci.Coverage)+" (candidate only; separate from the unavailable quality snapshot).")
	}
	if ci.CacheCover != nil {
		lines = append(lines, "Cache-package coverage: "+pct(*ci.CacheCover)+" (candidate only).")
	}
	if ci.Tests != nil && len(ci.Tests.FailedNames) > 0 {
		lines = append(lines, "Failing tests: "+cellsOf(first(ci.Tests.FailedNames, 8))+".")
	}
	return lines
}

func conformanceDetails(c *conformance) []string {
	var rows [][]string
	for _, o := range [][2]string{{"pass", "Passed"}, {"fail", "Failed"}, {"skip", "Skipped"}, {"incomplete", "Incomplete"}} {
		child := "parent completion only"
		if o[0] != "incomplete" {
			child = plain(c.Subtests[o[0]])
		}
		rows = append(rows, []string{o[1], plain(c.Parents[o[0]]), child})
	}
	lines := slices.Concat([]string{"Existing conformance collector output: declaring unit tests plus the already-running non-race exceptions. " +
		"This artifact does not add live Loki, VictoriaLogs or Grafana runs. Candidate only; not full Loki compatibility.", ""},
		table([]string{"Observed outcome", "Declaring parent tests", "Subtests"}, rows), []string{"",
			"Declared but not run: " + plain(c.Parents["not-run"]) + " parent tests; these are not observed passes or skips.",
			"Counts deduplicate package + full test path across registry links. Parents and children are separate populations; do not add them as independent scenarios.",
			"Recorded revision: " + cell(c.Source) + ".", ""},
		table([]string{"Package", "Full test path", "Kind", "Outcome", "Linked registry items"}, nil))
	// Escaping makes bounded cells longer: the section is bounded too, not only its number of rows.
	const most = 11000
	used, shown := utf8.RuneCountInString(strings.Join(lines, "\n")), 0
	for _, x := range c.Cases {
		row := tableRow([]string{cell(x.Package), cell(x.Test), cell(x.Kind), cell(x.Outcome), cellsOf(x.Items)})
		if used += utf8.RuneCountInString(row) + 1; used > most {
			break
		}
		lines = append(lines, row)
		shown++
	}
	return append(lines, "", fmt.Sprintf("Showing %d/%d observed identities; table cells are bounded, while exact full paths and all registry links remain in the [conformance-evidence artifact](%s). Failures, incomplete parents and skips appear first.",
		shown, c.Observed, c.Artifact))
}

type named struct{ key, label string }

// countRows is base against PR for a list of whole numbers.
func countRows(list []named, before, after *object, base bool) [][]string {
	var rows [][]string
	for _, n := range list {
		b, h := before.get(n.key), after.get(n.key)
		row := []string{n.label, "no base", plain(h), difference(b, h)}
		if base {
			row[1] = plain(b)
		}
		rows = append(rows, row)
	}
	return rows
}

var columnsBasePR = []string{"Signal", "Base", "PR", "Delta"}

func semanticsDetails(base, head *object) []string {
	rows := countRows([]named{{"cases", "Registered cases"}, {"operations", "Tracked operations"}, {"depth_paths", "Parser × depth paths"},
		{"exact_metric_points", "Exact metric-point contracts"}, {"ranked_step_values", "Tie-tolerant ranked-step contracts"},
		{"exact_log_entries", "Exact log-entry contracts"}, {"client_errors", "Expected client errors"}, {"server_errors", "Expected server errors"},
		{"performance_cases", "Performance scenario definitions"}, {"performance_shared", "Performance scenarios reusing quality cases"},
		{"performance_unshared", "Performance-only scenarios"}},
		base.obj("quality_inventory").obj("query_semantics"), head.obj("quality_inventory").obj("query_semantics"), true)
	return slices.Concat([]string{"Declared query cases and parser paths in the base and PR source. These counts do not claim execution or parity; the Loki compatibility check supplies live proof.", ""},
		table(columnsBasePR, rows), []string{"", "The matrix is the query catalog for quality and later performance scenarios. Visual evidence remains separate."})
}

// share is a ratio as a percentage with one decimal.
func share(v any) string { return fmt.Sprintf("%.1f%%", must(v)*100) }

func errorDetails(base, head *object) []string {
	before, after := base.obj("quality_inventory").obj("error_compat"), head.obj("quality_inventory").obj("error_compat")
	rows := countRows([]named{{"matching_rows", "Recorded Loki answers matched"}, {"comparable_rows", "Recorded Loki answers compared"},
		{"covered_cells", "Matrix cells covered"}, {"cells", "Matrix cells"},
		{"messages_recorded", "Messages with a recorded answer"}, {"messages", "Loki error messages"}}, before, after, before.get("state") == "available")
	for _, n := range []named{{"match_ratio", "Errors that match Loki"}, {"coverage_ratio", "Error matrix coverage"}} {
		b, okB := num(before.get(n.key))
		h, okH := num(after.get(n.key))
		row := []string{n.label, "no base", "n/a", "n/a"}
		if okB {
			row[1] = share(b)
		}
		if okH {
			row[2] = share(h)
		}
		if okB && okH {
			row[3] = fmt.Sprintf("%+.1f pp", (h-b)*100)
		}
		rows = append(rows, row)
	}
	return append([]string{"The answer of every Loki error message, route by route and error kind by error kind, against the recorded answers of a real Loki (`docs/error-compatibility-coverage.md`). A drop in either percentage fails the quality gate.", ""},
		table(columnsBasePR, rows)...)
}

func textSiteDetails(base, head *object) []string {
	totals := func(s *object) *object { return s.obj("quality_inventory").obj("query_text_sites").obj("totals") }
	before := totals(base)
	rows := countRows([]named{{"parse_calls", "LogQL/LogsQL parser calls outside the AST packages"}, {"string_reads", "Query text read with strings/regexp"},
		{"text_built", "Query text built from literals"}, {"deferred_raw", "Raw text in the LogsQL AST (DeferredExpr)"},
		{"translator_string_ops", "strings/regexp calls in the string translator"}}, before, totals(head), truthy(before))
	return append([]string{"Counted from the production source by `TestQueryTextSites` and held in `conformance/registry/query-text-sites.json`: a count may only fall, and the AST work takes each to 0.", ""},
		table([]string{"Site", "Base", "PR", "Delta"}, rows)...)
}

func corpusDetails(corpus *object) []string {
	summary, base := corpus.obj("summary"), corpus.obj("base")
	limits := map[any]*object{}
	for _, v := range orNone(corpus.get("targets")) {
		o := mapping(v)
		if name, ok := o.get("name").(string); ok {
			limits[name] = o
		}
	}
	list := []named{{"client_rows", "Client queries (tests and routes)"}, {"duplicated_client_queries", "Client queries defined in more than one test"},
		{"internal_parse_call_sites", "Internal parse call sites"}, {"logql_rows", "Valid LogQL client queries"},
		{"untyped_logql_rows", "LogQL queries with an untyped node"}, {"golden_rows", "Golden LogsQL translations"},
		{"golden_read", "Goldens our LogsQL parser reads"}, {"golden_differ_by_version", "Goldens that differ between VictoriaLogs versions"},
		{"sent_rows", "LogsQL sent to VictoriaLogs"}, {"sent_read", "Sent LogsQL our LogsQL parser reads"}}
	rows := countRows(list, base, summary, truthy(base))
	for i, n := range list {
		target := "—"
		if l := limits[n.key]; l != nil {
			target = cell(l.get("rule")) + " " + plain(l.get("want")) + ": " + cell(l.get("state"))
		}
		rows[i] = append(rows[i], target)
	}
	versions := joined(cells(orNone(summary.get("golden_versions"))), "n/a")
	lines := append([]string{"Every query the PR's tests send in, the LogsQL the proxy sends to VictoriaLogs, and the translator's LogsQL for each LogQL query on VictoriaLogs " + versions +
		" (the goldens). Targets are in `conformance/registry/query-corpus-targets.json`; counts grow with new tests, so they inform and do not gate. The gate is per query: a query on both sides that turned untyped, or whose golden our parser no longer reads, fails it.", ""},
		table([]string{"Count", "Base", "PR", "Delta", "Target"}, rows)...)
	if reg, ok := corpus.get("regressions").(*object); ok {
		examples := func(list []any) string {
			if len(list) == 0 {
				return ""
			}
			return " (" + strings.Join(cells(first(list, 10)), ", ") + ")"
		}
		untyped, unread := orNone(reg.get("untyped")), orNone(reg.get("golden_unread"))
		lines = append(lines, "", fmt.Sprintf("Regressions (queries on both sides): %d turned untyped%s; %d goldens no longer read%s.",
			len(untyped), examples(untyped), len(unread), examples(unread)))
	}
	if diffs := orNone(corpus.get("golden_diffs")); len(diffs) > 0 {
		rows = nil
		for _, v := range diffs {
			d := mapping(v)
			rows = append(rows, []string{cell(d.get("version")), plain(d.get("compared")), plain(d.get("changed")), plain(d.get("added")), plain(d.get("removed")),
				joined(cells(orNone(d.get("examples"))), "none")})
		}
		lines = append(append(append(lines, ""), table([]string{"VictoriaLogs", "Goldens compared", "Changed", "Added", "Removed", "Changed query ids (first 20)"}, rows)...),
			"", "A changed golden is the translation of an existing query changing: expected for a translation change, a finding otherwise. The rows are in the `pr-quality-report` artifact's corpus (`pr-head-query-corpus.jsonl.gz`).")
	} else if !truthy(base) {
		lines = append(lines, "", "No base corpus: main's cached corpus for the base commit is missing or older than goldens, so nothing is compared or gated.")
	}
	return slices.Concat(lines, victoriaLogsOracle(corpus), lokiOracle(corpus))
}

// lost says how many queries a list of regressions names, kind by kind.
func lost(o *object, kinds []named) string {
	var out []string
	for _, k := range kinds {
		out = append(out, fmt.Sprintf("%d %s", len(orNone(o.get(k.key))), k.label))
	}
	return strings.Join(out, "; ")
}

func victoriaLogsOracle(corpus *object) []string {
	oracle := orNone(corpus.get("oracle"))
	if len(oracle) == 0 {
		return nil
	}
	base := map[string]*object{}
	for _, v := range orNone(corpus.get("oracle_base")) {
		base[text(mapping(v).get("version"))] = mapping(v)
	}
	lines := []string{"", "VictoriaLogs' own parser (`test/oracle/vl`, pinned per version) on the goldens, the LogsQL the tests sent and its own parser test cases:", ""}
	for _, v := range oracle {
		o := mapping(v)
		b := mapping(base[text(o.get("version"))])
		rows := countRows([]named{{"goldens", "Goldens"}, {"goldens_rejected", "Goldens VictoriaLogs rejects"}, {"goldens_read", "Goldens our parser reads"},
			{"goldens_same_meaning", "… with the same meaning to VictoriaLogs"}, {"sent", "Sent LogsQL (newest version only)"},
			{"sent_rejected", "Sent LogsQL VictoriaLogs rejects"}, {"cases_accepted", "VictoriaLogs test cases it accepts"},
			{"cases_read", "… our parser reads with the same meaning"}, {"cases_rejected", "VictoriaLogs test cases it rejects"},
			{"cases_wrongly_accepted", "… our parser accepts"}, {"typed_selectors", "Stream selectors built as typed filters"},
			{"typed_selectors_rejected", "… whose string-translator filter VictoriaLogs rejects"},
			{"typed_selectors_same_meaning", "… VictoriaLogs reads the same as the string translator's"}}, b, o, truthy(b))
		lines = append(append(append(lines, "VictoriaLogs "+cell(o.get("version"))+":", ""), table([]string{"Count", "Base", "PR", "Delta"}, rows)...), "")
	}
	for _, v := range orNone(corpus.get("constructs")) {
		o := mapping(v)
		lines = append(lines, "Constructs of VictoriaLogs "+cell(o.get("version"))+" not covered by `internal/logsql`: "+
			joined(cells(first(orNone(o.get("missing")), 20)), "none")+".")
	}
	for _, v := range orNone(corpus.get("oracle_regressions")) {
		o := mapping(v)
		lines = append(lines, "Regressions on VictoriaLogs "+cell(o.get("version"))+": "+lost(o, []named{{"goldens_rejected", "goldens now rejected"},
			{"goldens_meaning_lost", "goldens whose meaning changed"}, {"cases_lost", "test cases no longer read the same"},
			{"typed_selectors_differ", "typed selector filters that differ"}})+".")
	}
	return lines
}

func lokiOracle(corpus *object) []string {
	var lines []string
	if loki := corpus.obj("loki"); truthy(loki) {
		before := corpus.obj("loki_base").obj("client")
		rows := countRows([]named{{"queries", "Queries"}, {"both_accept", "Both accept"}, {"same_meaning", "… with the same meaning to Loki"},
			{"both_reject", "Both reject"}, {"same_error", "… with Loki's error text"}, {"ours_only", "The proxy accepts, Loki rejects"},
			{"loki_only", "Loki accepts, the proxy rejects"}}, before, loki.obj("client"), truthy(before))
		lines = append(append(append(lines, "", "Loki "+cell(loki.get("version"))+"'s own parser (`test/oracle/loki`, test-only) against the proxy's query validation:", "",
			"Client queries of the corpus:", ""), table([]string{"Count", "Base", "PR", "Delta"}, rows)...), "")
		if reg, ok := corpus.get("loki_regressions").(*object); ok {
			lines = append(lines, "Regressions against Loki: "+lost(reg, []named{{"disagree", "no longer agree on accepting"},
				{"error_lost", "error text no longer Loki's"}, {"meaning_lost", "printed form no longer means the same"}})+".")
		}
	}
	if similar, ok := corpus.get("similar").([]any); ok {
		lines = append(lines, "", "Repository files sharing runs of 50 tokens with Loki's sources (`test/oracle/loki/similarity-allowlist.json` lists the allowed ones, with why):", "")
		if len(similar) == 0 {
			return append(lines, "none")
		}
		var rows [][]string
		for _, v := range similar {
			x, note := mapping(v), ""
			if truthy(x.get("pending_removal")) {
				note = "copy pending removal"
			}
			rows = append(rows, []string{cell(x.get("file")), plain(x.get("shared")), plain(x.get("allowed")), cell(x.get("best")), note})
		}
		lines = append(lines, table([]string{"File", "Shared", "Allowed", "Loki file", "Note"}, rows)...)
	}
	return lines
}

// benchPair is one axis of a handler benchmark measured on base and PR.
type benchPair struct {
	name, label string
	base, head  any
	unit        string
	delta       string
	state       string
}

func skippedPerformance(head *object) bool { return head.obj("performance").get("mode") == "skipped" }

func benchPairs(base, head *object) []benchPair {
	if skippedPerformance(head) {
		return nil
	}
	b, h := base.obj("performance").obj("benchmarks"), head.obj("performance").obj("benchmarks")
	// The guards are the quality gate's: percent, absolute difference and smallest base, with the allowances of pooled paths.
	type axis struct {
		key, unit, noun             string
		percent, absolute, smallest float64
		queryRange                  float64
	}
	axes := []axis{{"ns_per_op", " ns/op", "elapsed", 25, 750, 500, 1500}, {"bytes_per_op", " B/op", "allocated bytes", 15, 32, 64, 600},
		{"allocs_per_op", " allocs/op", "allocations", 15, 1, 1, 18}}
	var out []benchPair
	for _, n := range []named{{"query_range_cache_hit", "QueryRange cache-hit"}, {"query_range_cache_bypass", "QueryRange cache-bypass"},
		{"labels_cache_hit", "Labels cache-hit"}, {"labels_cache_bypass", "Labels cache-bypass"}} {
		for _, a := range axes {
			before, after := b.get(n.key+"_"+a.key), h.get(n.key+"_"+a.key)
			_, okB := num(before)
			y, okH := num(after)
			if !okB && !okH {
				continue
			}
			absolute := a.absolute
			if strings.HasPrefix(n.key, "query_range") {
				absolute = a.queryRange
			} else if n.key == "labels_cache_bypass" && a.key == "allocs_per_op" {
				absolute = 12
			}
			p := benchPair{n.key, n.label + " " + a.noun, before, after, a.unit, "n/a", "unavailable"}
			if positive(before) && okH && y >= 0 {
				p.delta, p.state = change(before, after, false, a.percent, absolute, a.smallest), "stable"
				for _, state := range []string{"regressed", "improved"} {
					if strings.Contains(p.delta, state) {
						p.state = state
					}
				}
			}
			out = append(out, p)
		}
	}
	return out
}

func benchDetails(base, head *object, ci *ciEvidence) []string {
	pairs := benchPairs(base, head)
	order := map[string]int{"regressed": 0, "improved": 1, "unavailable": 2, "stable": 3}
	slices.SortStableFunc(pairs, func(a, b benchPair) int {
		return cmp.Or(cmp.Compare(order[a.state], order[b.state]), cmp.Compare(a.label, b.label))
	})
	var rows [][]string
	for _, p := range pairs {
		rows = append(rows, []string{cell(p.label), show(p.base, p.unit), show(p.head, p.unit), p.delta})
	}
	lines := slices.Concat([]string{"Synthetic handler elapsed time and allocations; not process CPU, RSS or physical disk I/O. Repeated-sample medians.", ""},
		table(columnsBasePR, rows), []string{"", "Labels follow the existing gate percentage, absolute and low-baseline guards, including pooled-path allowances."})
	if len(pairs) == 0 {
		if skippedPerformance(head) {
			lines = append(lines, "Skipped: no performance-sensitive paths changed.")
		} else {
			lines = append(lines, "Paired base/PR measurements unavailable.")
		}
	}
	if len(ci.Benchmarks) == 0 {
		if ci.BenchState != "" {
			lines = append(lines, "", "Additional CI handler samples unavailable: source/format verification did not produce current usable evidence.")
		}
		return lines
	}
	const most = 40
	rows = nil
	for _, x := range first(ci.Benchmarks, most) {
		cpu, elapsed := any(nil), show(x.Ns, " ns")
		if x.CPU > 0 {
			cpu = x.CPU
		}
		if x.Ns >= 1e6 {
			elapsed = show(x.Ns/1e6, " ms")
		} else if x.Ns >= 1000 {
			elapsed = show(x.Ns/1000, " µs")
		}
		rows = append(rows, []string{cell(strings.TrimPrefix(x.Name, "BenchmarkProxy_")), plain(cpu), plain(x.Samples), elapsed, plain(x.Bytes), plain(x.Allocs)})
	}
	return slices.Concat(lines, []string{"", "Additional existing CI handler benchmarks (candidate only). No paired base in this artifact; no speedup or regression is inferred. Separate runner/CPU settings from the paired quality samples above. Samples are observed repeats, not statistical confidence.", ""},
		table([]string{"Handler / fixture", "CPU setting", "Samples", "Elapsed/op", "Allocated B/op", "Allocs/op"}, rows),
		[]string{"", fmt.Sprintf("Showing %d/%d candidate cases; all raw samples remain in the linked CI benchmarks artifact.", len(rows), len(ci.Benchmarks))})
}

type perfRow struct{ summary, row *object }

func perfRows(files contentsByID) []perfRow {
	var out []perfRow
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if strings.HasPrefix(name, "summary-") {
			for _, r := range records(files[name].get("rows")) {
				out = append(out, perfRow{files[name], r})
			}
		}
	}
	rank := func(r *object) int {
		verdict := r.get("verdict")
		switch {
		case verdict == "broken":
			return 0
		case verdict == "slower":
			return 1
		case r.get("parity_vs_reference") == "differs" && r.get("baseline_parity_vs_reference") != "differs":
			return 2
		case verdict == "fixed":
			return 3
		case verdict == "faster":
			return 4
		}
		return 5
	}
	slices.SortStableFunc(out, func(a, b perfRow) int { return cmp.Compare(rank(a.row), rank(b.row)) })
	return out
}

func lookup(o *object, key any) any {
	k, _ := key.(string)
	return o.get(k)
}

// httpNote names a status other than 200.
func httpNote(row *object, target any) string {
	if status := lookup(row.obj("status"), target); status != nil && text(status) != "200" {
		return " (HTTP " + cell(status) + ")"
	}
	return ""
}

func among(list any, targets ...any) bool {
	return slices.ContainsFunc(targets, func(t any) bool { return contains(list, t) })
}

func perfExamples(files contentsByID) []string {
	var out []string
	for _, x := range perfRows(files) {
		s, r := x.summary, x.row
		verdict := r.get("verdict")
		if !oneOf(verdict, "slower", "broken", "faster", "fixed") || s.get("valid") == false {
			continue
		}
		b, p := s.or("baseline", "base"), s.or("candidate", "pr")
		if oneOf(verdict, "faster", "slower") && among(r.or("stale", []any{}), b, p) {
			continue // a stale answer is no reference for a time
		}
		times, label := r.obj("p50"), " (warm p50)"
		if s.get("timing") == "cold" {
			times, label = r.obj("cold"), " (cold)"
		}
		text := cell(verdict) + ": " + strings.Join(cells([]any{firstOf(s.get("profile"), "unspecified"), firstOf(s.get("set"), "unspecified set"), r.get("shape"), r.get("range")}), " / ") +
			"; base " + ms(lookup(times, b)) + httpNote(r, b) + " → PR " + ms(lookup(times, p)) + httpNote(r, p) + label
		if among(s.or("not_like_for_like", []any{}), b, p) {
			text += "; not like-for-like"
		}
		if truthy(r.get("note")) {
			text += "; " + cell(r.get("note"))
		}
		if out = append(out, text+"."); len(out) == 3 {
			break
		}
	}
	return out
}

func perfDetails(files contentsByID) []string {
	var rows, cpus [][]string
	for _, x := range perfRows(files) {
		s, r := x.summary, x.row
		targets := []any{s.or("baseline", "base"), s.or("candidate", "pr"), s.or("reference", "loki")}
		identity := strings.Join(cells([]any{firstOf(s.get("profile"), "unspecified"), r.get("shape"), r.get("range")}), " / ")
		row := []string{identity}
		for i, t := range targets {
			times := ms(lookup(r.obj("cold"), t)) + " / " + ms(lookup(r.obj("p50"), t))
			if i == 1 {
				times += " / " + ms(lookup(r.obj("p95"), t))
			}
			times += httpNote(r, t)
			if i == 2 && among(r.or("cold_cache_served", []any{}), t) {
				times += " †"
			}
			row = append(row, times)
		}
		note := text(r.or("parity_vs_reference", "unavailable"))
		if among(s.or("not_like_for_like", []any{}), targets[0], targets[1]) {
			note = "not like-for-like"
		}
		for _, k := range []string{"verdict", "note"} {
			if truthy(r.get(k)) {
				note += "; " + text(r.get(k))
			}
		}
		if stale := orNone(r.get("stale")); len(stale) > 0 {
			var list []string
			for _, t := range stale {
				list = append(list, text(t))
			}
			note += "; stale answer: " + strings.Join(list, ", ") + "; not a latency reference"
		}
		rows = append(rows, append(row, cell(note)))
		if cpu := r.obj("vl_cpu_max"); truthy(cpu) {
			cpus = append(cpus, []string{identity, pct(lookup(cpu, targets[0])), pct(lookup(cpu, targets[1])), pct(lookup(cpu, targets[2]))})
		}
	}
	const most = 20
	lines := slices.Concat([]string{"Selected shape × range × Loki profile rows; not the complete workload baseline.", ""},
		table([]string{"Profile / shape / range", "Base cold / warm p50", "PR cold / warm p50 / p95", "Loki cold / warm p50", "Result vs Loki"}, first(rows, most)),
		[]string{"", fmt.Sprintf("Showing %d/%d rows; full details remain in the linked A/B artifact/comment. † Loki's cache answered cold; not a computed cold comparison. Not-like-for-like rows are not speedup proof.", min(most, len(rows)), len(rows))})
	if len(cpus) > 0 {
		lines = slices.Concat(lines, []string{""}, table([]string{"Profile / shape / range", "VL sampled max CPU, base", "VL sampled max CPU, PR", "VL sampled max CPU, Loki pass"}, first(cpus, 12)),
			[]string{"", "Docker CPU percentages sampled within ±1.5s of each request, maximum across that row's runs. Overlapping work and background activity can contribute; these are not query-attributable CPU seconds. This summary's zero may also mean missing samples."})
	}
	return lines
}

// mebibytes is a number of bytes in MiB.
func mebibytes(v any) string {
	if f, ok := num(v); ok {
		return six(f / mib)
	}
	return plain(nil)
}

type fleetTables struct {
	layers, resources, containers [][]string
	early, late                   [][]string // request counters: phases with a lost disk or owner first
}

func fleetDetails(files contentsByID) []string {
	var t fleetTables
	found := false
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if strings.HasPrefix(name, "fleet-peer-cache-proof-rf") {
			t.add(files[name])
			found = true
		}
	}
	if !found {
		return nil
	}
	const most, fewer = 16, 12
	lines := slices.Concat([]string{"Current PR candidate only. RF1/RF2 are different configurations, not main/PR comparison. First/repeat populations follow each fleet phase; first is not always cold VL.", ""},
		table([]string{"RF / phase / layer / replica", "First p50 / p95 ms", "Repeat p50 / p95 ms", "VL calls", "Peer hits / errors"}, first(t.layers, most)),
		[]string{"", fmt.Sprintf("Showing %d/%d layer rows; full report in CI artifact.", min(most, len(t.layers)), len(t.layers)), ""},
		table([]string{"RF / phase / replica", "Phase seconds / samples", "CPU seconds", "Peak RSS MiB", "End Loki-layer logical RAM / SSD bytes"}, first(t.resources, fewer)),
		[]string{"", "CPU seconds are sampled process-counter deltas within a phase, including background activity. RSS peaks belong to each sampled replica, not a simultaneous fleet-wide peak. Occupancy uses Loki-facing l1_memory/l2_disk counters; VL-facing cache occupancy is unmeasured here. Logical cache bytes are not physical disk I/O or process memory. Resources have no main-versus-PR delta."})
	byName := func(a, b []string) int { return cmp.Compare(a[0], b[0]) }
	slices.SortStableFunc(t.early, byName)
	slices.SortStableFunc(t.late, byName)
	if reads := slices.Concat(t.early, t.late); len(reads) > 0 {
		lines = slices.Concat(lines, []string{""},
			table([]string{"RF / phase / layer / replica", "Requests", "Disk / window hits", "Peer misses / backup hits", "Fleet VL / background VL calls", "Observed VL routes"}, first(reads, most)),
			[]string{"", fmt.Sprintf("Request-counter sums across each shown phase/layer/replica, including first and repeat requests. Showing %d/%d groups, disk-loss/restart and owner-loss phases first. Fleet VL calls exclude background calls; background is listed separately. These counters are not physical disk reads or throughput. Full routes and inventory-unit attribution remain in the artifact.", min(most, len(reads)), len(reads))})
	}
	if len(t.containers) > 0 {
		lines = slices.Concat(lines, []string{""},
			table([]string{"RF / phase / backend container", "Phase seconds / samples", "CPU avg / max", "Peak container memory MiB"}, first(t.containers, most)),
			[]string{"", "Existing docker stats samples from the candidate fleet's Loki/VL containers; CPU is Docker percentage, not CPU seconds or a main/PR delta. Memory is sampled container usage, not proxy RSS."})
	}
	return lines
}

func (t *fleetTables) add(report *object) {
	rf := plain(report.get("replication_factor"))
	place := []string{"phase", "layer", "replica"}
	for _, r := range records(report.get("summary")) {
		id := []string{rf}
		for _, k := range place {
			id = append(id, cell(r.get(k)))
		}
		timing := func(k string) string {
			s := r.obj(k)
			if n, ok := num(s.get("count")); ok && n == 0 {
				return "no samples"
			}
			return plain(s.get("p50_ms")) + " / " + plain(s.get("p95_ms"))
		}
		t.layers = append(t.layers, []string{strings.Join(id, " / "), timing("first"), timing("repeat"), plain(r.get("vl_calls")),
			plain(r.get("peer_hits")) + " / " + plain(r.get("peer_errors"))})
	}
	type group struct {
		key      [3]string
		requests []*object
	}
	var groups []*group
	at := map[[3]string]*group{}
	for _, r := range records(report.get("requests")) {
		var key [3]string
		for i, k := range place {
			key[i] = text(r.or(k, "unavailable"))
		}
		if at[key] == nil {
			at[key] = &group{key: key}
			groups = append(groups, at[key])
		}
		at[key].requests = append(at[key].requests, r)
	}
	for _, g := range groups {
		row := []string{rf + " / " + cell(g.key[0]) + " / " + cell(g.key[1]) + " / " + cell(g.key[2]), strconv.Itoa(len(g.requests)),
			sum(g.requests, "disk_hits", nil) + " / " + sum(g.requests, "window_hits", nil),
			sum(g.requests, "peer_misses", nil) + " / " + sum(g.requests, "backup_hits", nil),
			sum(g.requests, "fleet_vl_calls", nil) + " / " + sum(g.requests, "vl_background_calls", 0), routes(g.requests)}
		if strings.Contains(g.key[0], "disk") || strings.Contains(g.key[0], "owner") || strings.Contains(g.key[0], "all_lost") {
			t.early = append(t.early, row)
		} else {
			t.late = append(t.late, row)
		}
	}
	for _, phase := range records(report.get("phases")) {
		for _, kind := range []string{"replicas", "containers"} {
			samples := phase.obj(kind)
			for _, name := range samples.keys {
				t.sample(kind, rf+" / "+cell(phase.get("phase"))+" / "+cell(name), phase.get("seconds"), samples.obj(name))
			}
		}
	}
}

func (t *fleetTables) sample(kind, id string, seconds any, s *object) {
	get := s.get
	n, ok := num(s.get("samples"))
	empty := ok && n == 0
	if empty {
		get = func(string) any { return nil } // zeroes that nobody measured
	}
	when := plain(seconds) + " / " + plain(s.get("samples"))
	if kind == "containers" {
		t.containers = append(t.containers, []string{id, when, pct(get("cpu_percent_avg")) + " / " + pct(get("cpu_percent_max")), mebibytes(get("mem_peak_bytes"))})
		return
	}
	occupancy := "no samples"
	if !empty {
		occupancy = plain(get("memory_cache_bytes_end")) + " / " + plain(get("disk_cache_bytes_end"))
	}
	t.resources = append(t.resources, []string{id, when, plain(get("cpu_seconds")), mebibytes(get("rss_peak_bytes")), occupancy})
}

// sum adds a counter over requests; one request without it makes the sum unavailable.
func sum(requests []*object, name string, absent any) string {
	total := 0.0
	for _, r := range requests {
		f, ok := num(r.or(name, absent))
		if !ok {
			return "unavailable"
		}
		total += f
	}
	return six(total)
}

func routes(requests []*object) string {
	calls := map[string]float64{}
	for _, r := range requests {
		list := r.obj("fleet_vl_routes")
		for _, route := range list.keys {
			if f, ok := num(list.get(route)); ok {
				calls[route] += f
			}
		}
	}
	var out []string
	for _, route := range first(slices.Sorted(maps.Keys(calls)), 4) {
		out = append(out, cell(route)+"="+six(calls[route]))
	}
	return joined(out, "—")
}
