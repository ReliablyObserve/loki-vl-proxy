package main

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
)

const marker = "<!-- pr-quality-report -->"

// report is a comment being written. Urgent signals stand before the others.
type report struct {
	e                       *evidence
	base, head              *object // the quality snapshots, empty when there are none
	urgent, normal, omitted []string
}

func (s *source) link() string {
	if s.URL == "" {
		return "—"
	}
	return "[run](" + s.URL + ")"
}

// measurements is the decoded members of a workflow that ran to its end and measured something.
func (e *evidence) measurements(name string) contentsByID {
	if s := e.source(name); s.State == "completed" && s.Conclusion != "skipped" {
		return s.objects
	}
	return nil
}

func (r *report) say(urgent bool, text string, from string) {
	if from != "" {
		text += " " + r.e.source(from).link()
	}
	if urgent {
		r.urgent = append(r.urgent, text)
	} else {
		r.normal = append(r.normal, text)
	}
}

// section is a folded part of the report. Without a value in its tables it is only named at the end.
func (r *report) section(title string, body []string, reason string) []string {
	body, rows := prune(body)
	if rows == 0 {
		r.omitted = append(r.omitted, title+" ("+reason+")")
		return nil
	}
	return fold(title, body)
}

// withCatalog is a snapshot with the query catalog read from the repository, when it has none of its own.
func withCatalog(snapshot, catalog *object) *object {
	inventory := snapshot.obj("quality_inventory")
	if catalog == nil || inventory.obj("query_semantics").get("state") == "available" {
		return snapshot
	}
	filled, out := newObject(), newObject()
	for _, k := range inventory.keys {
		filled.set(k, inventory.get(k))
	}
	filled.set("query_semantics", catalog)
	for _, k := range snapshot.keys {
		out.set(k, snapshot.get(k))
	}
	out.set("quality_inventory", filled)
	return out
}

// render writes the comment. It panics with malformed when a source holds a value of the wrong kind.
func render(e *evidence) string {
	quality, catalog := e.source("quality").objects, e.source("catalog").objects
	r := &report{e: e, base: withCatalog(orEmpty(quality["pr-base-quality.json"]), catalog["base"]),
		head: withCatalog(orEmpty(quality["pr-head-quality.json"]), catalog["head"])}
	merge := any(nil)
	if e.Merge != "" {
		merge = e.Merge
	}
	lines := []string{marker, "## PR Quality Report", "", "Compared with the PR base commit; measurements below are scoped to their linked run.", "",
		"Base " + cell(e.Base) + " → PR " + cell(e.Head) + "; tested merge " + cell(merge) + ".", ""}
	if len(e.Unread) > 0 {
		lines = append(lines, "**Some evidence could not be read. These numbers are missing below; they are not zero and not unchanged:**", "")
		for _, u := range e.Unread {
			lines = append(lines, "- "+escapeHTML.Replace(u.String()))
		}
		lines = append(lines, "")
	}
	compared := compareSnapshots(r.base, r.head)
	r.signals(compared)
	focus := slices.Concat(r.urgent, r.normal)
	if len(focus) > 0 {
		const most = 12
		lines = append(lines, "Focus signals:", "")
		for _, f := range first(focus, most) {
			lines = append(lines, "- "+f)
		}
		lines = append(lines, "")
		if len(focus) > most {
			lines = append(lines, "Additional affected checks are listed below.", "")
		}
	}
	lines = append(lines, "Main-versus-PR whole-process CPU, peak RSS, physical SSD throughput/IOPS and per-layer evictions are not measured here. Synthetic allocations and fleet cache occupancy do not substitute for them.", "")
	lines = append(lines, r.sections(compared)...)
	if len(r.omitted) > 0 {
		lines = append(lines, "No data (sections omitted): "+strings.Join(r.omitted, "; ")+".", "")
	}
	lines = append(lines, "Required checks decide merge safety. This report summarizes selected evidence; rendering starts no tests or heavy workloads.", "")
	return strings.Join(lines, "\n")
}

func orEmpty(o *object) *object {
	if o == nil {
		return newObject()
	}
	return o
}

func (r *report) signals(compared *comparison) {
	for _, s := range compared.signals {
		quiet := strings.Contains(s, " new passing (") || strings.Contains(s, " recovered (") || strings.Contains(s, "inventory trend")
		r.say(!quiet, s, "")
	}
	r.inventorySignals()
	r.testSignals()
	r.compatibilitySignals()
	ci := r.ci()
	if c := ci.Conformance; c != nil {
		r.say(c.Parents["fail"] > 0 || c.Parents["incomplete"] > 0,
			fmt.Sprintf("Recorded conformance: %s passed, %s failed, %s skipped, %s incomplete parent tests; %s passed, %s failed, %s skipped subtests. Linked execution only, not full Loki compatibility.",
				plain(c.Parents["pass"]), plain(c.Parents["fail"]), plain(c.Parents["skip"]), plain(c.Parents["incomplete"]),
				plain(c.Subtests["pass"]), plain(c.Subtests["fail"]), plain(c.Subtests["skip"])), "ci")
	}
	r.benchSignals(ci)
	r.perfSignals()
	r.visualSignals()
	if t := ci.Tests; t != nil {
		r.say(false, fmt.Sprintf("Existing CI test evidence: %s passed, %s failed, %s skipped; scope: %s.", plain(t.Passed), plain(t.Failed), plain(t.Skipped), cell(t.Scope)), "ci")
	}
	if ci.Coverage != nil && !positive(r.head.obj("tests").get("count")) {
		r.say(false, "Existing CI overall coverage: "+pct(*ci.Coverage)+"; candidate only, base comparison unavailable.", "ci")
	}
	for _, j := range r.jobs() {
		if j.rank < 2 {
			r.say(j.rank == 0, "Check "+cell(j.source)+" / "+cell(j.Name)+": "+cell(cmp.Or(j.Conclusion, j.Status, "unavailable"))+".", j.source)
		}
	}
	for _, s := range r.e.Sources {
		if s.Note == "" && s.State == "completed" && (s.Conclusion == "success" || s.Conclusion == "skipped") {
			continue
		}
		text := cell(s.Name) + ": " + cell(s.State) + " / " + cell(cmp.Or(s.Conclusion, "result unavailable"))
		if s.Note != "" {
			text += "; " + cell(s.Note)
		}
		r.say(s.Note != "" || s.State == "error" || slices.Contains([]string{"failure", "timed_out", "cancelled"}, s.Conclusion), text+".", s.Name)
	}
	r.scopeSignals()
	r.errorSignals()
}

func (r *report) ci() *ciEvidence {
	if r.e.measurements("ci") == nil {
		return &ciEvidence{}
	}
	return &r.e.source("ci").CI
}

func (r *report) inventorySignals() {
	inventory := r.head.obj("quality_inventory")
	if inventory.get("state") == "available" {
		endpoints, kind := inventory.obj("endpoints"), "endpoints"
		if inventory.get("endpoint_scope") == "loki-read-api" {
			kind = "read endpoints"
		}
		r.say(false, "Declared API inventory: "+plain(endpoints.get("implemented"))+"/"+plain(endpoints.get("total"))+" "+kind+" implemented, "+
			plain(endpoints.get("differential"))+" linked to Loki comparison tests, "+plain(endpoints.get("declared_proven"))+" declared proven; "+
			plain(inventory.obj("gaps").get("open"))+" open compatibility gaps. These are registry counts, not a runtime pass percentage.", "")
	}
	if s := inventory.obj("query_semantics"); s.get("state") == "available" {
		text := "Query semantics catalog: " + plain(s.get("cases")) + " cases, " + plain(s.get("depth_paths")) + " parser × depth paths, " +
			plain(s.get("exact_metric_points")) + " exact metric-point contracts"
		if n, ok := num(s.get("ranked_step_values")); ok && n != 0 {
			text += ", " + six(n) + " ranked-step contracts"
		}
		if n, ok := num(s.get("exact_log_entries")); ok {
			text += ", " + six(n) + " exact log-entry contracts"
		}
		if n, ok := num(s.get("performance_unshared")); ok {
			text += ", " + six(n) + " performance-only scenarios"
		}
		r.say(false, text+"; declared coverage, not a live pass count.", "loki")
	}
	if m := r.matrix(); m != nil {
		r.say(m.Failed > 0, fmt.Sprintf("Pinned Loki query matrix: %s passed, %s failed, %s skipped cases observed in CI.", plain(m.Passed), plain(m.Failed), plain(m.Skipped)), "loki")
	}
}

// matrix is the outcome of the query semantics matrix against the pinned Loki.
func (r *report) matrix() *matrixCounts {
	s := r.e.source("loki")
	if s.State != "completed" {
		return nil
	}
	for _, x := range s.Scopes {
		if x.State == "available" && x.Matrix != nil {
			return x.Matrix
		}
	}
	return nil
}

func (r *report) testSignals() {
	b, h := r.base.obj("tests"), r.head.obj("tests")
	for _, x := range []struct {
		label string
		tests *object
	}{{"Base", b}, {"Head", h}} {
		if x.tests.get("execution_state") == "failed" {
			r.say(true, x.label+" Go test execution failed (exit "+cell(x.tests.or("test_exit_code", "unknown"))+"); observed cases are retained and the population is incomplete.", "")
		} else if !positive(x.tests.get("count")) {
			r.say(false, x.label+" test/coverage collection unavailable; no comparison inferred.", "")
		}
	}
	if !measured(b) || !measured(h) {
		return
	}
	if by := must(h.get("coverage_pct")) - must(b.get("coverage_pct")); math.Abs(by) >= .1-1e-9 {
		word := "decreased"
		if by > 0 {
			word = "increased"
		}
		r.say(false, fmt.Sprintf("Coverage %s %.2f percentage points: %s → %s.", word, math.Abs(by), pct(b.get("coverage_pct")), pct(h.get("coverage_pct"))), "")
	}
	if must(h.get("count")) < must(b.get("count")) {
		r.say(false, "Passing test/subtest events decreased: "+plain(b.get("count"))+" → "+plain(h.get("count"))+"; inspect scope or removed coverage.", "")
	}
}

func (r *report) compatibilitySignals() {
	for _, t := range []named{{"loki", "Loki API"}, {"drilldown", "Logs Drilldown"}, {"vl", "VictoriaLogs"}} {
		b, h := r.base.obj("compatibility").obj(t.key), r.head.obj("compatibility").obj(t.key)
		total, _ := num(h.get("total"))
		passed, ok := num(h.get("passed"))
		if total <= 0 || !ok {
			continue
		}
		before, okB := num(b.get("pct"))
		after, okH := num(h.get("pct"))
		if total > passed {
			r.say(false, t.label+" selected smoke contracts: "+six(total-passed)+" not passing ("+six(passed)+"/"+six(total)+"); inspect the quality run.", "quality")
		} else if okB && okH && after < before {
			r.say(false, t.label+" selected smoke score decreased: "+pct(before)+" → "+pct(after)+".", "quality")
		}
	}
}

func (r *report) benchSignals(ci *ciEvidence) {
	var compared []benchPair
	counts, cases := map[string]int{}, map[string]bool{}
	for _, p := range benchPairs(r.base, r.head) {
		if p.state != "unavailable" {
			compared = append(compared, p)
			counts[p.state]++
			cases[p.name] = true
		}
	}
	if len(compared) > 0 {
		word := "cases"
		if len(cases) == 1 {
			word = "case"
		}
		text := fmt.Sprintf("Synthetic handlers: %d paired %s; %d regressed, %d improved, %d stable metric axes.", len(cases), word, counts["regressed"], counts["improved"], counts["stable"])
		moved := slices.DeleteFunc(slices.Clone(compared), func(p benchPair) bool { return p.state == "stable" })
		slices.SortStableFunc(moved, func(a, b benchPair) int { return cmp.Or(-cmp.Compare(a.state, b.state), cmp.Compare(a.label, b.label)) })
		var examples []string
		for _, p := range first(moved, 3) {
			examples = append(examples, cell(p.label)+" "+p.delta)
		}
		if len(examples) > 0 {
			text += " " + strings.Join(examples, "; ") + "."
		}
		r.say(counts["regressed"] > 0, text, "quality")
	} else {
		note := "no comparable paired metrics"
		if skippedPerformance(r.head) {
			note = "skipped (no performance-sensitive paths changed)"
		}
		r.say(false, "Synthetic handlers: "+note+"; no improvement inferred.", "quality")
	}
	if n := len(ci.Benchmarks); n > 0 {
		r.say(false, fmt.Sprintf("%d cases from the broader CI handler run (candidate only; no paired base or regression delta). See the synthetic microbenchmark details.", n), "ci")
	}
}

// present is the counts an object has, with their names.
func present(o *object, names ...string) string {
	var out []string
	for _, n := range names {
		if o.has(n) {
			out = append(out, plain(o.get(n))+" "+strings.ReplaceAll(n, "_", " "))
		}
	}
	return strings.Join(out, ", ")
}

func (r *report) perfSignals() {
	files := r.e.measurements("perf")
	v := orEmpty(files["verdict.json"])
	if !truthy(v) {
		return
	}
	if oneOf(v.get("state"), "invalid", "error", "failed") {
		r.say(false, "A/B verdict: "+cell(v.get("state"))+"; inspect the run before interpreting timings.", "perf")
	}
	r.say(false, "A/B selected workload: "+present(v.obj("counts"), "faster", "fixed", "same", "slower", "broken")+"; "+plain(v.get("new_differences"))+
		" new and "+plain(v.get("preexisting_differences"))+" pre-existing Loki answer differences.", "perf")
	if over := v.obj("over_2x"); truthy(over) {
		text := "Above 2× Loki: " + present(over, "new", "worsened", "known", "cleared", "locked", "lost_below")
		if over.get("mode") == "warn" {
			text += " (warning only; green check does not clear gaps)"
		}
		r.say(false, text+".", "perf")
	}
	proof := v.obj("runtime_proof")
	complete := proof.get("complete") == true
	if truthy(proof.get("required")) {
		text := "Required API runtime proof complete."
		if !complete {
			text = "Required API runtime proof incomplete (" + plain(proof.get("problems")) + " findings)."
		}
		r.say(!complete, text, "perf")
	}
	if !oneOf(v.get("state"), "invalid", "error") && (!truthy(proof) || complete) {
		for _, example := range perfExamples(files) {
			r.say(false, example, "perf")
		}
	}
}

func (r *report) visualSignals() {
	v := orEmpty(r.e.measurements("visual")["verdict.json"])
	if !truthy(v) {
		return
	}
	r.say(false, fmt.Sprintf("Visual proof: %s captures, %d failures, %d missing, %s improved, %s warnings.", plain(v.get("captures")),
		len(items(v.or("failures", []any{}))), len(items(v.or("missing", []any{}))), plain(v.get("improved")), plain(v.get("warnings"))), "visual")
	if runtime := v.obj("runtime_proof"); truthy(runtime) {
		r.say(truthy(runtime.get("regressions")) || truthy(runtime.get("unproven")),
			"Grafana runtime: "+plain(runtime.get("measured_pairs"))+" base/PR pairs measured, "+plain(runtime.get("regressions"))+
				" resource/time regressions, "+plain(runtime.get("unproven"))+" incomplete proofs.", "visual")
	}
}

type rankedJob struct {
	jobResult
	source string
	rank   int // 0: did not succeed, 1: not finished, 2: done
}

func (r *report) jobs() []rankedJob {
	var out []rankedJob
	for _, s := range r.e.Sources {
		if s.State != "completed" && s.State != "pending" {
			continue
		}
		for _, j := range s.Jobs {
			x := rankedJob{j, s.Name, 2}
			if !slices.Contains([]string{"", "success", "skipped", "neutral"}, j.Conclusion) {
				x.rank = 0
			} else if j.Status != "completed" {
				x.rank = 1
			}
			out = append(out, x)
		}
	}
	slices.SortStableFunc(out, func(a, b rankedJob) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.source, b.source), cmp.Compare(a.Name, b.Name))
	})
	return out
}

// scopeRow is a job's tests, or one browser run of them.
type scopeRow struct {
	*scope
	source, name string
	run          *browserRun
}

func (s scopeRow) counts() (passed, failed, skipped any) {
	switch {
	case s.run != nil:
		return s.run.Passed, s.run.Failed, s.run.Skipped
	case s.Go != nil:
		return s.Go.Passed, s.Go.Failed, s.Go.Skipped
	}
	return nil, nil, nil
}

func (s scopeRow) unstable() bool {
	return s.run != nil && (s.run.Flaky > 0 || s.run.Interrupted > 0 || s.run.NotRun > 0)
}

func (r *report) scopes() []scopeRow {
	var out []scopeRow
	for _, s := range r.e.Sources {
		if s.State != "completed" {
			continue
		}
		for _, x := range s.Scopes {
			for i := range x.Runs {
				out = append(out, scopeRow{x, s.Name, fmt.Sprintf("%s / invocation %d", x.Name, i+1), &x.Runs[i]})
			}
			if len(x.Runs) == 0 {
				out = append(out, scopeRow{x, s.Name, x.Name, nil})
			}
		}
	}
	return out
}

func (r *report) scopeSignals() {
	available, bad, skipped, unstable := 0, 0, 0, 0
	for _, s := range r.scopes() {
		if s.State != "available" {
			continue
		}
		available++
		_, f, k := s.counts()
		if positive(f) {
			bad++
		}
		if positive(k) {
			skipped++
		}
		if s.unstable() {
			unstable++
		}
	}
	if available > 0 {
		r.say(bad > 0 || unstable > 0, fmt.Sprintf("Broader API/Grafana execution: %d scopes with retained test outcomes; %d contain failing cases, %d contain skips and %d report flaky/incomplete cases. Candidate-only proof, not a full compatibility percentage.",
			available, bad, skipped, unstable), "")
	}
}

func (r *report) errorSignals() {
	now, before := r.head.obj("quality_inventory").obj("error_compat"), r.base.obj("quality_inventory").obj("error_compat")
	if now.get("state") != "available" {
		return
	}
	was := ""
	if before.get("state") == "available" {
		for _, key := range []string{"match_ratio", "coverage_ratio"} {
			b, ok1 := num(before.get(key))
			h, ok2 := num(now.get(key))
			if ok1 && ok2 && h+1e-9 < b {
				r.say(true, "Error compatibility fell ("+strings.ReplaceAll(key, "_", " ")+": "+share(b)+" → "+share(h)+").", "")
			}
		}
		if b, ok := num(before.get("match_ratio")); ok {
			was = " (base " + share(b) + ")"
		}
	}
	r.say(false, "Errors match Loki: "+share(now.get("match_ratio"))+was+" of "+plain(now.get("comparable_rows"))+" recorded answers; error matrix coverage "+
		share(now.get("coverage_ratio"))+" of "+plain(now.get("cells"))+" route × error kind cells.", "")
}

func (r *report) sections(compared *comparison) []string {
	var lines []string
	add := func(title string, body []string, reason string) {
		lines = append(lines, r.section(title, body, reason)...)
	}
	ci, inventory := r.ci(), r.head.obj("quality_inventory")
	add("Evidence sources and revision status", r.sourceTable(), "no source reported")
	add("Coverage and tests", testDetails(r.base, r.head, ci), "test count and coverage were not collected")
	if inventory.obj("query_semantics").get("state") == "available" {
		details := semanticsDetails(r.base, r.head)
		if m := r.matrix(); m != nil {
			var failed []string
			for _, id := range first(m.Cases, 8) {
				failed = append(failed, cell(id))
			}
			details = slices.Concat(details, []string{""}, table([]string{"Live pinned Loki result", "Passed", "Failed", "Skipped"},
				[][]string{{"Matrix cases", plain(m.Passed), plain(m.Failed), plain(m.Skipped)}}), []string{"", "Failing case IDs: " + joined(failed, "none") + "."})
		}
		add("Query semantics catalog: base versus PR", details, "no catalog counts")
	}
	if inventory.obj("query_text_sites").get("state") == "available" {
		add("Query text handled as strings: base versus PR", textSiteDetails(r.base, r.head), "no site counts")
	}
	if inventory.obj("error_compat").get("state") == "available" {
		add("Error compatibility: base versus PR", errorDetails(r.base, r.head), "no error counts")
	}
	if corpus := r.head.obj("query_corpus"); truthy(corpus) {
		add("Query corpus: base versus PR", corpusDetails(corpus), "no corpus counts")
	}
	if ci.Conformance != nil {
		add("Recorded conformance contracts and subtests", conformanceDetails(ci.Conformance), "no conformance outcomes")
	}
	add("API contract coverage and regression changes", compared.details, "no test outcomes, coverage or declared inventory in either snapshot")
	if scopes := r.scopes(); len(scopes) > 0 {
		add("Broader API and Grafana execution scopes", scopeDetails(scopes), "no scope reported outcomes")
	}
	if files := r.e.measurements("perf"); truthy(orEmpty(files["verdict.json"])) {
		add("Real workload A/B: base, PR and Loki", perfDetails(files), "no A/B rows")
	}
	if v := orEmpty(r.e.measurements("visual")["verdict.json"]); truthy(v) {
		list := func(k string) string { return joined(cells(first(items(v.or(k, []any{})), 8)), "none") }
		lines = append(lines, fold("Visual proofs and regressions", []string{"Failures: " + list("failures"), "Missing captures: " + list("missing"),
			"See the linked Visual smoke source for main / PR / Loki montages, targeted fixes and general controls. Pixel changes alone are warnings, not compatibility proof."})...)
	}
	if fleet := fleetDetails(r.e.measurements("ci")); fleet != nil {
		add("Distributed cache: candidate only", fleet, "no cache measurements")
	}
	reason := "no paired base/PR measurements"
	if skippedPerformance(r.head) {
		reason = "skipped: no performance-sensitive paths changed"
	}
	add("Synthetic handler microbenchmarks", benchDetails(r.base, r.head, ci), reason)
	if jobs := r.jobs(); len(jobs) > 0 {
		const most = 60
		var rows [][]string
		for _, j := range first(jobs, most) {
			rows = append(rows, []string{cell(j.source) + " / " + cell(j.Name), cell(j.Status), cell(cmp.Or(j.Conclusion, "unavailable"))})
		}
		add("CI regression checks", append(table([]string{"Source / check", "State", "Result"}, rows), "",
			fmt.Sprintf("Showing %d/%d checks; failed and pending checks first. Full job lists remain in the linked runs.", len(rows), len(jobs))), "no checks reported")
	}
	return lines
}

func (r *report) sourceTable() []string {
	order := map[string]int{"quality": 0, "ci": 1, "perf": 2, "visual": 3}
	place := func(s *source) int {
		if n, ok := order[s.Name]; ok {
			return n
		}
		return len(order)
	}
	var rows [][]string
	for _, s := range slices.SortedFunc(slices.Values(r.e.Sources), func(a, b *source) int {
		return cmp.Or(cmp.Compare(place(a), place(b)), cmp.Compare(a.Name, b.Name))
	}) {
		rows = append(rows, []string{cell(s.Name), cell(s.State), cell(cmp.Or(s.Conclusion, "pending / unavailable")), s.link(), cell(s.Note)})
	}
	return append(table([]string{"Source", "State", "Result", "Link", "Notes"}, rows), "", "Pending, stale, unavailable and skipped sources contribute no measurements.")
}

func scopeDetails(scopes []scopeRow) []string {
	late := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	slices.SortStableFunc(scopes, func(a, b scopeRow) int {
		_, fa, _ := a.counts()
		_, fb, _ := b.counts()
		return cmp.Or(cmp.Compare(late(!positive(fa)), late(!positive(fb))), cmp.Compare(late(a.State == "available"), late(b.State == "available")),
			cmp.Compare(a.source, b.source), cmp.Compare(a.name, b.name))
	})
	const most = 20
	var rows [][]string
	for _, s := range first(scopes, most) {
		p, f, k := s.counts()
		tree, unstable, note := "—", "not recorded", cell(s.Note)
		if s.Go != nil {
			tree = plain(s.Go.TopLevelPassed) + " / " + plain(s.Go.SubtestsPassed)
		}
		if s.run != nil {
			unstable = plain(s.run.Flaky) + " / " + plain(s.run.Interrupted) + " / " + plain(s.run.NotRun)
		}
		var versions []string
		for _, v := range s.Versions {
			for _, image := range v.Images {
				versions = append(versions, cell(v.Name)+"="+cell(image))
			}
		}
		rows = append(rows, []string{cell(s.source) + " / " + cell(s.name), cell(s.State), plain(p), plain(f), plain(k), tree, unstable, joined(versions, note)})
	}
	return slices.Concat([]string{"Existing CI job logs, verified against the tested revision. Candidate only: these scopes have no paired base run here. Go counts include top-level cases and subtests; repeated identities count once and a failed repeat stays failed. Playwright invocations remain separate. Do not sum profiles as independent API coverage. Failed jobs can contain only partial observed populations.", ""},
		table([]string{"CI source / scope", "Evidence", "Passing", "Failing", "Skipped", "Go pass parent / child", "Flaky / interrupted / not run", "Logged stack / note"}, rows),
		[]string{"", fmt.Sprintf("Showing %d/%d scopes; source links are above.", len(rows), len(scopes))})
}
