// Package report reduces the raw rows of a perf_matrix.py run to the summary and the Markdown table that
// bench/ab/report.py summarize writes, byte for byte, and compares two summaries as its compare does.
package report

import (
	"sort"
	"strings"
)

// Options are summarize's arguments.
type Options struct {
	Baseline, Candidate, Reference, Label string
	Tolerance, Noise, MinDelta            float64
	Cold                                  bool
	Date                                  string // the summary's date (YYYY-MM-DD)
}

// targets are a pass's rows per target, in the order the targets first appear.
type targets struct {
	names []string
	rows  map[string][]*obj
}

func (t *targets) add(name string, r *obj) {
	if t.rows == nil {
		t.rows = map[string][]*obj{}
	}
	if _, ok := t.rows[name]; !ok {
		t.names = append(t.names, name)
	}
	t.rows[name] = append(t.rows[name], r)
}

func rowsOf(raw any) []*obj {
	list, _ := get(raw, "rows").([]any)
	out := make([]*obj, 0, len(list))
	for _, r := range list {
		if o, ok := r.(*obj); ok {
			out = append(out, o)
		}
	}
	return out
}

func sortByRun(rs []*obj) {
	sort.SliceStable(rs, func(i, j int) bool { return less(get(rs[i], "run"), get(rs[j], "run")) })
}

// byRun is {r["run"]: r} over rows: the last row of a run wins.
func byRun(rows []*obj) map[string]*obj {
	out := map[string]*obj{}
	for _, r := range rows {
		out[hashKey(get(r, "run"))] = r
	}
	return out
}

// stepObservations keeps the decisions per request, zeros included.
func stepObservations(by *targets, reference string, tolerance float64) []any {
	refs := map[string]*obj{}
	for _, r := range by.rows[reference] {
		refs[hashKey(get(r, "run"))] = referenceView(r)
	}
	observations := []any{}
	for _, target := range by.names {
		if target == reference {
			continue
		}
		for _, row := range by.rows[target] {
			h := getOr(row, "step_headers", newObj())
			lookup, bypass := get(h, "cache"), get(h, "eligibility")
			ref := refs[hashKey(get(row, "run"))]
			var refAny any = newObj()
			if ref != nil {
				refAny = ref
			}
			var eligible any
			switch {
			case truthy(bypass):
				eligible = false
			case truthy(lookup):
				eligible = true
			}
			o := newObj()
			for _, kv := range []struct {
				k string
				v any
			}{{"target", target}, {"run", get(row, "run")}, {"end", get(row, "end")}, {"covers", getOr(row, "covers", []any{})},
				{"route", get(h, "route")}, {"planner", get(h, "planner")}, {"response_cache", get(h, "response_cache")},
				{"lookup", lookup}, {"eligible", eligible}, {"bypass", bypass}, {"admission", get(h, "admission")},
				{"fallback", get(h, "fallback")}, {"vl_calls", get(row, "vl_calls_header")}, {"status", get(row, "status")},
				{"loki_status", get(refAny, "status")}, {"code_match", nil}, {"error_body_match", nil}, {"signature_match", nil},
				{"oracle_parity", nil}} {
				set(o, kv.k, kv.v)
			}
			if has(row, "error_series") {
				set(o, "error_series", get(row, "error_series"))
			}
			observations = append(observations, o)
			proof := get(row, "original_window_correctness")
			if !truthy(proof) {
				proof = newObj()
			}
			if truthy(get(proof, "complete")) && equalTo(get(proof, "end"), get(row, "end")) {
				set(o, "oracle_parity", get(getOr(getOr(proof, "targets", newObj()), target, newObj()), "parity_vs_reference"))
			}
			if !truthy(get(row, "status")) || !truthy(get(refAny, "status")) || truthy(get(row, "skipped")) || truthy(get(refAny, "skipped")) ||
				get(row, "end") == nil || !equalTo(get(refAny, "end"), get(row, "end")) {
				set(o, "reference_skip", "unavailable")
				continue
			}
			if reason := referenceSkip(refAny); reason != "" {
				set(o, "reference_skip", reason)
				continue
			}
			set(o, "code_match", equalTo(get(row, "status"), get(refAny, "status")))
			if equalTo(get(row, "status"), get(refAny, "status")) && equalTo(get(refAny, "status"), 200) {
				if usableSignature(get(refAny, "signature")) && usableSignature(get(row, "signature")) {
					set(o, "signature_match", parity(get(refAny, "signature"), get(row, "signature"), tolerance) != "differs")
				}
			} else if truthy(get(row, "error_sha256")) && truthy(get(refAny, "error_sha256")) {
				set(o, "error_body_match", equalTo(get(row, "error_sha256"), get(refAny, "error_sha256")))
			}
		}
	}
	return observations
}

// usableSignature is `signature not in (None, "", "unparseable")`.
func usableSignature(v any) bool {
	return v != nil && !equalTo(v, "") && !equalTo(v, "unparseable")
}

// rejectionStatus is `status in (400, 422, 500)`.
func rejectionStatus(v any) bool {
	return equalTo(v, 400) || equalTo(v, 422) || equalTo(v, 500)
}

// requestSamples checks every measured request before aggregating; a later run cannot fill an earlier hole.
func requestSamples(in *targets, runs any, reference, candidate string, tolerance float64) *obj {
	by := &targets{}
	for _, t := range in.names {
		for _, r := range in.rows[t] {
			if t == reference {
				r = referenceView(r)
			}
			by.add(t, r)
		}
	}
	s := sampler{refs: byRun(by.rows[reference]), candidates: byRun(by.rows[candidate]), reference: reference,
		candidate: candidate, tolerance: tolerance}
	evidence := newObj()
	for _, target := range by.names {
		set(evidence, target, s.evidence(target, by.rows[target], runs))
	}
	return evidence
}

// sampler is what requestSamples reads each target's runs against.
type sampler struct {
	refs, candidates     map[string]*obj
	reference, candidate string
	tolerance            float64
}

// orEmpty is m[run], or an empty object (d.get(run, {})).
func orEmpty(m map[string]*obj, run any) any {
	if o := m[hashKey(run)]; o != nil {
		return o
	}
	return newObj()
}

// referenceRejects is the reference rejecting the query on every run with one status and one fingerprint: that
// rejection is its answer, and each run a sample of it.
func (s sampler) referenceRejects(target string, rows []*obj, runs any) bool {
	if target != s.reference || !equalTo(len(rows), runs) {
		return false
	}
	kinds := map[string]bool{}
	for _, r := range rows {
		kinds[hashKey(get(r, "status"))+"\x00"+hashKey(get(r, "answer_proof"))] = true
	}
	proof := get(rows[0], "answer_proof")
	text := ""
	if truthy(proof) {
		text = str(proof)
	}
	return len(kinds) == 1 && rejectionStatus(get(rows[0], "status")) && strings.HasPrefix(text, "rejection:")
}

// corrects is a base run that rejects the query, or fails on it with an internal error, while the candidate and the
// reference both answer alike: a fix towards the reference.
func (s sampler) corrects(target string, r, ref, cand any) bool {
	proof, ok := get(r, "answer_proof").(string)
	if target == s.reference || target == s.candidate || !ok {
		return false
	}
	failed := strings.HasPrefix(proof, "rejection:") && rejectionStatus(get(r, "status")) ||
		strings.HasPrefix(proof, "failure:") && equalTo(get(r, "status"), 500)
	return failed && answered(ref) && answered(cand) && parity(get(ref, "signature"), get(cand, "signature"), s.tolerance) != "differs"
}

// measuredRun is a run whose time and answer can be compared: not skipped, timed, with a body, on the reference's
// window, and an answer, the reference's own rejection, or a fix.
func measuredRun(r, ref any, accepted bool) bool {
	return !truthy(get(r, "skipped")) && finiteNonNegative(get(r, "seconds")) &&
		isInt(get(r, "response_bytes")) && positive(get(r, "response_bytes")) &&
		isInt(get(r, "history_start")) && isInt(get(r, "end")) &&
		equalTo(get(r, "history_start"), get(ref, "history_start")) && equalTo(get(r, "end"), get(ref, "end")) &&
		(equalTo(get(r, "answer_proof"), "answer") && equalTo(get(r, "status"), 200) || accepted)
}

// resourceMeasured is a run whose CPU and RSS were both sampled twice.
func resourceMeasured(r any) bool {
	cost := get(r, "reuse")
	if !truthy(cost) {
		cost = newObj()
	}
	return equalTo(get(cost, "cpu_samples"), get(cost, "rss_samples")) && equalTo(get(cost, "rss_samples"), 2) &&
		finiteNonNegative(get(cost, "cpu_seconds")) && finiteNonNegative(get(cost, "rss_max_sampled_bytes"))
}

// evidence is one target's request evidence.
func (s sampler) evidence(target string, rows []*obj, runs any) *obj {
	var good, starts, ends []any
	resourceRuns, stitched := 0, 0
	var corrected []*obj
	rejects := s.referenceRejects(target, rows, runs)
	for _, r := range rows {
		other := s.refs
		if target == s.reference {
			other = s.candidates
		}
		ref, cand := orEmpty(other, get(r, "run")), orEmpty(s.candidates, get(r, "run"))
		proof := get(r, "answer_proof")
		proofText, _ := proof.(string)
		matched := strings.HasPrefix(proofText, "rejection:") && equalTo(proof, get(ref, "answer_proof")) && equalTo(get(r, "status"), get(ref, "status"))
		fixedRun := s.corrects(target, r, ref, cand)
		if measuredRun(r, ref, matched || fixedRun || rejects) {
			good = append(good, get(r, "run"))
			if truthy(get(r, "stitched_view")) {
				stitched++
			}
			if fixedRun {
				c := newObj()
				set(c, "run", get(r, "run"))
				set(c, "status", get(r, "status"))
				set(c, "proof", proof)
				set(c, "signature", get(r, "signature"))
				corrected = append(corrected, c)
			}
			starts = append(starts, get(r, "history_start"))
			ends = append(ends, get(r, "end"))
		}
		if resourceMeasured(r) {
			resourceRuns++
		}
	}
	good = withoutUnwellRuns(good, corrected, len(rows))
	e := newObj()
	set(e, "complete", completeRuns(good, runs) && equalTo(len(rows), runs))
	set(e, "measured", len(good))
	set(e, "resource_runs", resourceRuns)
	set(e, "start", first(starts, func(a, b any) bool { return less(b, a) }))
	set(e, "end", first(ends, less))
	if len(corrected) > 0 {
		list := make([]any, len(corrected))
		for i, c := range corrected {
			list[i] = c
		}
		set(e, "corrected_rejections", list)
	}
	if stitched > 0 {
		// Runs whose answer was stitched from pieces: their timing is the whole request's timeout.
		set(e, "stitched", stitched)
	}
	return e
}

// withoutUnwellRuns drops the base's internal-error runs unless they are one deterministic failure on every run:
// otherwise the base may only have been unwell for a run.
func withoutUnwellRuns(good []any, corrected []*obj, rows int) []any {
	var failures []*obj
	proofs := map[string]bool{}
	for _, c := range corrected {
		if strings.HasPrefix(mustString(get(c, "proof")), "failure:") {
			failures = append(failures, c)
			proofs[mustString(get(c, "proof"))] = true
		}
	}
	if len(failures) == 0 || len(failures) == rows && len(proofs) == 1 {
		return good
	}
	drop := map[string]bool{}
	for _, c := range failures {
		drop[hashKey(get(c, "run"))] = true
	}
	kept := good[:0:0]
	for _, run := range good {
		if !drop[hashKey(run)] {
			kept = append(kept, run)
		}
	}
	return kept
}

// answered is a reference or candidate run that answered 200 with a computed answer and a signature.
func answered(s any) bool {
	return equalTo(get(s, "status"), 200) && equalTo(get(s, "answer_proof"), "answer") && truthy(get(s, "signature")) && !truthy(get(s, "skipped"))
}

// first is min() (better: b < a) or max() (better: a < b) of values: the first extreme one, nil when there are none.
func first(values []any, better func(a, b any) bool) any {
	if len(values) == 0 {
		return nil
	}
	best := values[0]
	for _, v := range values[1:] {
		if better(best, v) {
			best = v
		}
	}
	return best
}

// completeRuns is sorted(good) == list(range(runs)).
func completeRuns(good []any, runs any) bool {
	n, ok := numOf(runs)
	if !ok || !n.isInt || int64(len(good)) != n.i {
		return false
	}
	sorted := append([]any(nil), good...)
	sort.SliceStable(sorted, func(i, j int) bool { return less(sorted[i], sorted[j]) })
	for i, v := range sorted {
		if !equalTo(v, i) {
			return false
		}
	}
	return true
}

// originalWindow is the original-window proof of the first run, with what each target measured.
func originalWindow(by *targets, reference string, targetURLs any) any {
	firsts := newObj()
	for _, t := range by.names {
		var row any = newObj()
		for _, r := range by.rows[t] {
			if equalTo(get(r, "run"), 0) {
				row = r
				break
			}
		}
		set(firsts, t, row)
	}
	proof := get(getOr(firsts, reference, newObj()), "original_window_correctness")
	if proof == nil {
		return nil
	}
	out := newObj()
	set(out, "proof", proof)
	set(out, "target_urls", targetURLs)
	measured := newObj()
	for _, t := range firsts.Keys {
		m := newObj()
		for _, k := range []string{"status", "end", "history_start", "response_bytes", "body_sha256", "answer_proof", "request_url"} {
			set(m, k, get(firsts.Map[t], k))
		}
		set(measured, t, m)
	}
	set(out, "measured", measured)
	return out
}

// pairKey is a (shape, range) key.
func pairKey(a, b any) string { return hashKey(a) + "\x00" + hashKey(b) }

// refreshPass is what a refresh run gives a (shape, range).
type refreshPass struct {
	p50, status, reuse *obj
	steps              []any
	samples            *obj
	original           any
}

// refreshTimings is per (shape, range) the p50 of the runs after the first and the statuses of a refresh run.
func refreshTimings(raw any, reference, candidate string, tolerance float64) map[string]*refreshPass {
	grouped := map[string]*targets{}
	var order []string
	for _, r := range rowsOf(raw) {
		k := pairKey(get(r, "shape"), get(r, "range"))
		if grouped[k] == nil {
			grouped[k] = &targets{}
			order = append(order, k)
		}
		grouped[k].add(str(get(r, "target")), r)
	}
	out := map[string]*refreshPass{}
	for _, k := range order {
		by := grouped[k]
		p := &refreshPass{p50: newObj(), status: newObj(), reuse: newObj()}
		for _, t := range by.names {
			rs := by.rows[t]
			sortByRun(rs)
			set(p.p50, t, warmP50(rs))
			set(p.status, t, statuses(rs))
		}
		for _, t := range by.names {
			deltas := make([]any, len(by.rows[t]))
			for i, r := range by.rows[t] {
				deltas[i] = get(r, "reuse")
			}
			if d := median(deltas); d != nil {
				set(p.reuse, t, d)
			}
		}
		if truthy(get(raw, "step_matrix")) {
			p.steps = stepObservations(by, reference, tolerance)
		}
		if truthy(get(raw, "runtime_proof")) {
			p.samples = requestSamples(by, get(raw, "runs"), reference, candidate, tolerance)
			p.original = originalWindow(by, reference, get(raw, "target_urls"))
		}
		out[k] = p
	}
	return out
}

// warmP50 is round(pct(the seconds of the runs after the first, or the first's, 0.5), 3).
func warmP50(rs []*obj) any {
	v, _ := pct(warmSeconds(rs), 0.5)
	return round(num{f: v}, 3)
}

func warmSeconds(rs []*obj) []num {
	var out []any
	for _, r := range rs[1:] {
		out = append(out, get(r, "seconds"))
	}
	if len(out) == 0 {
		out = []any{get(rs[0], "seconds")}
	}
	return numsOf(out)
}

// statuses is "/".join(sorted({str(status)})).
func statuses(rs []*obj) string {
	set := map[string]bool{}
	for _, r := range rs {
		set[str(get(r, "status"))] = true
	}
	return strings.Join(sortedStrings(set), "/")
}

// Summarize reduces a raw file (and the raw file of its refresh pass, or nil) to the summary and its Markdown table.
func Summarize(raw, refreshRaw any, o Options) (*obj, error) {
	rows := rowsOf(raw)
	if !truthy(refreshRaw) {
		refreshRaw = nil // an empty refresh file is none, as Python reads it
	}
	p := pass{raw: raw, refreshRaw: refreshRaw, o: o, refresh: map[string]*refreshPass{}, unlike: map[string]bool{}}
	if refreshRaw != nil {
		p.refresh = refreshTimings(refreshRaw, o.Reference, o.Candidate, o.Tolerance)
	}
	// Targets that did not run the setting of the Loki profile the pass was made against: their timings are shown,
	// marked, and never compared.
	if list, ok := get(raw, "not_like_for_like").([]any); ok {
		for _, t := range list {
			p.unlike[str(t)] = true
		}
	}
	p.readExactRepeats()
	p.readFailures()
	var out []*obj
	seen := map[string]bool{}
	for _, r := range rows {
		k := pairKey(get(r, "shape"), get(r, "range"))
		if !seen[k] {
			seen[k] = true
			out = append(out, p.entry(rows, get(r, "shape"), get(r, "range")))
		}
	}
	return summary(raw, refreshRaw, rows, out, p.unlike, o), nil
}

// exactRepeat is what the second of two identical asks at a settled window cost a target (perf_matrix.py
// --exact-repeat).
type exactRepeat struct {
	key, target string
	e           any
}

// pass is a summary being made.
type pass struct {
	raw, refreshRaw any
	o               Options
	refresh         map[string]*refreshPass
	unlike          map[string]bool
	exact           []exactRepeat
	failures        map[string][]any
}

// readExactRepeats keeps one repeat per (shape, range, target): the last, in the place of the first.
func (p *pass) readExactRepeats() {
	at := map[string]int{}
	list, _ := get(p.raw, "exact_repeats").([]any)
	for _, e := range list {
		key := pairKey(get(e, "shape"), get(e, "range"))
		k := key + "\x00" + hashKey(get(e, "target"))
		if i, in := at[k]; in {
			p.exact[i].e = e
			continue
		}
		at[k] = len(p.exact)
		p.exact = append(p.exact, exactRepeat{key, str(get(e, "target")), e})
	}
}

// readFailures are the candidate's failed error-series proofs: a correctness failure even if truncated error
// signatures agree.
func (p *pass) readFailures() {
	p.failures = map[string][]any{}
	for _, phase := range []struct {
		name   string
		source any
	}{{"matrix", p.raw}, {"refresh", p.refreshRaw}} {
		for _, row := range rowsOf(phase.source) {
			if !equalTo(get(row, "target"), p.o.Candidate) || !has(row, "error_series") {
				continue
			}
			proof := get(row, "error_series")
			lines, _ := numeric(getOr(proof, "lines", 0))
			if truthy(get(proof, "verified")) && truthy(get(proof, "same_series_bytes")) && lines > 0 &&
				truthy(get(proof, "metric_sha256")) && equalTo(get(proof, "metric_sha256"), get(proof, "proxy_sha256")) {
				continue
			}
			f := newObj()
			set(f, "phase", phase.name)
			set(f, "run", get(row, "run"))
			set(f, "problem", getOr(proof, "problem", "missing series proof"))
			k := pairKey(get(row, "shape"), get(row, "range"))
			p.failures[k] = append(p.failures[k], f)
		}
	}
}

// entry is the summary row of one shape and range.
func (p *pass) entry(rows []*obj, shape, rng any) *obj {
	o := p.o
	k := pairKey(shape, rng)
	entry := newObj()
	set(entry, "shape", shape)
	set(entry, "range", rng)
	for _, name := range []string{"p50", "p95", "cold", "status", "vl_cpu_max"} {
		set(entry, name, newObj())
	}
	by := &targets{}
	for _, r := range rows {
		if pairKey(get(r, "shape"), get(r, "range")) == k {
			by.add(str(get(r, "target")), r)
		}
	}
	if truthy(get(p.raw, "step_matrix")) {
		m := newObj()
		set(m, "matrix", stepObservations(by, o.Reference, o.Tolerance))
		set(entry, "step_matrix", m)
	}
	if truthy(get(p.raw, "runtime_proof")) {
		m := newObj()
		set(m, "matrix", requestSamples(by, get(p.raw, "runs"), o.Reference, o.Candidate, o.Tolerance))
		set(entry, "runtime_samples", m)
		if original := originalWindow(by, o.Reference, get(p.raw, "target_urls")); original != nil {
			w := newObj()
			set(w, "matrix", original)
			set(entry, "original_window_correctness", w)
		}
	}
	for _, t := range by.names {
		targetTimings(entry, t, by.rows[t], o.Cold)
	}
	vsRef := parities(entry, by, o)
	p.setVerdict(entry, vsRef)
	p.addExactRepeats(entry, k)
	p.addRefresh(entry, k)
	p50 := get(entry, "p50")
	b, c := get(p50, o.Baseline), get(p50, o.Candidate)
	var speedup any
	if truthy(b) && truthy(c) && bothAnswer(entry, o) {
		bf, _ := numeric(b)
		cf, _ := numeric(c)
		speedup = round(num{f: bf / cf}, 2)
	}
	set(entry, "speedup", speedup)
	if f, in := p.failures[k]; in {
		set(entry, "verdict", "broken")
		set(entry, "parity_vs_reference", "differs")
		set(entry, "speedup", nil)
		set(entry, "note", "Unverified Loki HTTP 400 response")
		set(entry, "error_series_failures", f)
	}
	return entry
}

// bothAnswer is the base and the candidate answering 200 on every run.
func bothAnswer(entry *obj, o Options) bool {
	status := get(entry, "status")
	return equalTo(get(status, o.Baseline), "200") && equalTo(get(status, o.Candidate), "200")
}

// targetTimings sets one target's timings, sizes, CPU, proxy counters, Loki cache counters and stale mark.
func targetTimings(entry *obj, t string, rs []*obj, cold bool) {
	sortByRun(rs)
	warm := warmSeconds(rs)
	set(get(entry, "cold").(*obj), t, get(rs[0], "seconds"))
	v50, _ := pct(warm, 0.5)
	v95, _ := pct(warm, 0.95)
	set(get(entry, "p50").(*obj), t, round(num{f: v50}, 3))
	set(get(entry, "p95").(*obj), t, round(num{f: v95}, 3))
	if cold {
		set(get(entry, "p50").(*obj), t, get(rs[0], "seconds"))
	}
	set(get(entry, "status").(*obj), t, statuses(rs))
	var sizes []any
	cpus := make([]any, len(rs))
	metered := false
	for i, r := range rs {
		if isNumber(get(r, "response_bytes")) {
			sizes = append(sizes, get(r, "response_bytes"))
		}
		cpus[i] = orZero(get(r, "vl_cpu_max"))
		metered = metered || get(r, "reuse") != nil
	}
	if len(sizes) > 0 {
		set(setDefault(entry, "response_bytes"), t, first(sizes, less))
	}
	set(get(entry, "vl_cpu_max").(*obj), t, first(cpus, less))
	// The proxy's own counters: the first run's cost, the later runs' median.
	if metered {
		later := make([]any, 0, len(rs)-1)
		for _, r := range rs[1:] {
			later = append(later, get(r, "reuse"))
		}
		slot := newObj()
		set(slot, "cold", get(rs[0], "reuse"))
		set(slot, "repeat", median(later))
		set(setDefault(entry, "reuse"), t, slot)
	}
	lokiCache(entry, t, rs)
	// Identical answers for windows a minute apart: a cache or a stale view answered.
	ends, sigs := map[string]bool{}, map[string]bool{}
	for _, r := range rs {
		if equalTo(get(r, "status"), 200) && get(r, "end") != nil {
			ends[hashKey(get(r, "end"))] = true
			sigs[hashKey(get(r, "signature"))] = true
		}
	}
	if len(ends) > 1 && len(sigs) == 1 {
		appendTo(entry, "stale", t)
	}
}

// lokiCache records Loki's cache counters of a target: the cold run's and the later runs' summed, and whether a
// results cache answered the cold run.
func lokiCache(entry *obj, t string, rs []*obj) {
	coldStats := get(rs[0], "cache")
	warmCache := false
	for _, r := range rs[1:] {
		warmCache = warmCache || truthy(get(r, "cache"))
	}
	if truthy(coldStats) || warmCache {
		c := newObj()
		set(c, "cold", coldStats)
		set(c, "warm", sumCache(rs[1:]))
		set(setDefault(entry, "cache"), t, c)
	}
	if cacheServed(coldStats) {
		appendTo(entry, "cold_cache_served", t)
	}
}

// appendTo is entry.setdefault(k, []).append(v).
func appendTo(entry *obj, k string, v any) {
	list, _ := get(entry, k).([]any)
	set(entry, k, append(list, v))
}

// signatures are a target's signatures by run, and the runs in their first order.
func signatures(rows []*obj, view func(*obj) *obj) (map[string]any, []string) {
	m, order := map[string]any{}, []string{}
	for _, r := range rows {
		r = view(r)
		rk := hashKey(get(r, "run"))
		if _, in := m[rk]; !in {
			order = append(order, rk)
		}
		m[rk] = get(r, "signature")
	}
	return m, order
}

func same(r *obj) *obj { return r }

// parities sets the row's result parity with the reference (base and candidate) and with the base, comparing only
// the reference runs Loki computed (the others are counted by reason); it returns the candidate's parities.
func parities(entry *obj, by *targets, o Options) []string {
	cand, candOrder := signatures(by.rows[o.Candidate], same)
	base, baseOrder := signatures(by.rows[o.Baseline], same)
	ref, _ := signatures(by.rows[o.Reference], referenceView)
	skipped := newObj()
	for _, r := range by.rows[o.Reference] {
		v := referenceView(r)
		if reason := referenceSkip(v); reason != "" {
			set(skipped, reason, add(getOr(skipped, reason, 0), 1))
			delete(ref, hashKey(get(v, "run")))
		}
	}
	if len(skipped.Keys) > 0 {
		set(entry, "reference_skipped", skipped)
	}
	against := func(a map[string]any, order []string, b map[string]any, skip func(any) bool) []string {
		var out []string
		for _, run := range order {
			if s, in := b[run]; in && !skip(s) {
				out = append(out, parity(s, a[run], o.Tolerance))
			}
		}
		return out
	}
	never := func(any) bool { return false }
	vsRef := against(cand, candOrder, ref, never)
	set(entry, "parity_vs_reference", combined(vsRef, true))
	set(entry, "baseline_parity_vs_reference", combined(against(base, baseOrder, ref, never), false))
	set(entry, "parity_vs_baseline", combined(against(cand, candOrder, base, func(s any) bool { return strings.HasPrefix(mustString(s), "ERR") }), true))
	return vsRef
}

// setVerdict sets the row's verdict: fixed, broken, n/a for a build that is not like-for-like, or the timing's.
func (p *pass) setVerdict(entry *obj, vsRef []string) {
	o := p.o
	status := get(entry, "status")
	bOK, cOK := equalTo(get(status, o.Baseline), "200"), equalTo(get(status, o.Candidate), "200")
	// A candidate that now fails exactly as the reference does, on every run, is a fix towards Loki.
	allSame := len(vsRef) > 0
	for _, v := range vsRef {
		allSame = allSame && v == "same"
	}
	cMatchesRefError := !cOK && equalTo(get(status, o.Candidate), get(status, o.Reference)) && allSame
	unlike := map[string]bool{}
	for _, t := range []string{o.Baseline, o.Candidate} {
		if p.unlike[t] {
			unlike[t] = true
		}
	}
	verdict := "fixed"
	switch {
	case !bOK && cOK:
		p.baseComparisonNote(entry)
	case bOK && cMatchesRefError:
		set(entry, "note", "now rejected exactly as the reference rejects it")
	case bOK && !cOK:
		verdict = "broken"
	case len(unlike) > 0:
		verdict = "n/a"
		set(entry, "note", "not like-for-like with the Loki profile: "+strings.Join(sortedStrings(unlike), ", "))
	case bOK && cOK && correctsBase(entry, o.Baseline, o.Candidate):
		set(entry, "note", "the base's answer differs from the reference's and the candidate's equals it")
	default:
		p50 := get(entry, "p50")
		verdict = timingVerdict(get(p50, o.Baseline), get(p50, o.Candidate), o.Noise, o.MinDelta)
	}
	set(entry, "verdict", verdict)
}

// baseComparisonNote says why a fixed row has no base-relative cost: the base rejected or failed on every run.
func (p *pass) baseComparisonNote(entry *obj) {
	evidence := getOr(getOr(getOr(entry, "runtime_samples", newObj()), "matrix", newObj()), p.o.Baseline, newObj())
	list, _ := getOr(evidence, "corrected_rejections", []any{}).([]any)
	if !truthy(get(evidence, "complete")) || !equalTo(len(list), get(p.raw, "runs")) {
		return
	}
	note := "Base-relative cost and speedup unavailable: base rejected the query."
	for _, c := range list {
		if strings.HasPrefix(mustString(get(c, "proof")), "failure:") {
			note = "Base-relative cost and speedup unavailable: base failed on the query with an internal error."
			break
		}
	}
	set(entry, "base_comparison_note", note)
}

// addExactRepeats adds what the exact repeats of the row cost.
func (p *pass) addExactRepeats(entry *obj, k string) {
	for _, e := range p.exact {
		if e.key != k {
			continue
		}
		slot := setDefault(setDefault(entry, "reuse"), e.target)
		if truthy(get(e.e, "problem")) {
			set(slot, "exact_repeat_problem", get(e.e, "problem"))
		} else {
			// The fill is the settled window's cold cost; the repeat is what the cache is expected to answer alone.
			set(slot, "exact_fill", get(get(e.e, "fill"), "reuse"))
			set(slot, "exact_repeat", get(get(e.e, "repeat"), "reuse"))
		}
	}
}

// addRefresh adds the refresh pass of the row: its p50, statuses, proofs and proxy counters.
func (p *pass) addRefresh(entry *obj, k string) {
	r, in := p.refresh[k]
	if !in {
		return
	}
	if truthy(get(p.refreshRaw, "step_matrix")) {
		set(setDefault(entry, "step_matrix"), "refresh", r.steps)
	}
	if truthy(get(p.refreshRaw, "runtime_proof")) {
		set(setDefault(entry, "runtime_samples"), "refresh", r.samples)
		set(setDefault(entry, "original_window_correctness"), "refresh", r.original)
	}
	set(entry, "refresh", r.p50)
	set(entry, "refresh_status", r.status)
	for _, t := range r.reuse.Keys {
		set(setDefault(setDefault(entry, "reuse"), t), "refresh", r.reuse.Map[t])
	}
}

// combined is the parity of a row over its runs: "differs" if any run differs, else the longest note (with notes)
// or "same", and "n/a" without a run to compare.
func combined(parities []string, longest bool) string {
	if len(parities) == 0 {
		return "n/a"
	}
	best := parities[0]
	for _, p := range parities {
		if p == "differs" {
			return "differs"
		}
	}
	if !longest {
		return "same"
	}
	for _, p := range parities[1:] {
		if len([]rune(p)) > len([]rune(best)) {
			best = p
		}
	}
	return best
}

// provenParity is the parity with the reference of target's original-window answers, one per complete proof.
func provenParity(entry *obj, target string) map[string]bool {
	out := map[string]bool{}
	w, _ := get(entry, "original_window_correctness").(*obj)
	if w == nil {
		return out
	}
	for _, k := range w.Keys {
		proof, ok := get(w.Map[k], "proof").(*obj)
		if ok && get(proof, "complete") == true {
			targetsOf := get(proof, "targets")
			if !truthy(targetsOf) {
				targetsOf = newObj()
			}
			t := get(targetsOf, target)
			if !truthy(t) {
				t = newObj()
			}
			out[hashKey(get(t, "parity_vs_reference"))] = true
		}
	}
	return out
}

// correctsBase is a base that answers 200 wrong where the candidate equals the reference wherever it is compared.
func correctsBase(entry *obj, baseline, candidate string) bool {
	baseProofs, candProofs := provenParity(entry, baseline), provenParity(entry, candidate)
	baseWrong := equalTo(get(entry, "baseline_parity_vs_reference"), "differs") || baseProofs[hashKey("differs")]
	measured := get(entry, "parity_vs_reference")
	onlySame := true
	for k := range candProofs {
		onlySame = onlySame && k == hashKey("same")
	}
	candEqual := (equalTo(measured, "same") || equalTo(measured, "n/a") && len(candProofs) > 0) && onlySame
	return baseWrong && candEqual
}

// summary is the run's summary around its rows.
func summary(raw, refreshRaw any, rows []*obj, out []*obj, unlike map[string]bool, o Options) *obj {
	counts := newObj()
	differs, preexisting := 0, 0
	for _, e := range out {
		v := mustString(get(e, "verdict"))
		set(counts, v, add(getOr(counts, v, 0), 1))
		if equalTo(get(e, "parity_vs_reference"), "differs") {
			differs++
			if equalTo(get(e, "baseline_parity_vs_reference"), "differs") {
				preexisting++
			}
		}
	}
	setName := get(raw, "set")
	if !truthy(setName) {
		setName = nil
		if len(rows) > 0 {
			setName = get(rows[0], "set")
		}
	}
	profile := get(raw, "profile")
	if !truthy(profile) {
		profile = nil
	}
	valid := getOr(raw, "valid", true)
	if truthy(valid) {
		valid = true
		if refreshRaw != nil {
			valid = getOr(refreshRaw, "valid", true)
		}
	}
	timing := "warm"
	if o.Cold {
		timing = "cold"
	}
	var refreshS, refreshRuns any
	if refreshRaw != nil {
		refreshS, refreshRuns = get(refreshRaw, "refresh_s"), get(refreshRaw, "runs")
	}
	stale := newObj()
	for _, t := range []string{o.Baseline, o.Candidate, o.Reference} {
		n := 0
		for _, e := range out {
			if list, ok := get(e, "stale").([]any); ok {
				for _, s := range list {
					if equalTo(s, t) {
						n++
						break
					}
				}
			}
		}
		set(stale, t, n)
	}
	list := make([]any, len(out))
	for i, e := range out {
		list[i] = e
	}
	s := newObj()
	for _, kv := range []struct {
		k string
		v any
	}{{"label", o.Label}, {"date", o.Date}, {"set", setName}, {"description", getOr(raw, "description", "")},
		{"baseline", o.Baseline}, {"candidate", o.Candidate}, {"reference", o.Reference}, {"profile", profile},
		{"not_like_for_like", anyList(sortedStrings(unlike))}, {"runs", get(raw, "runs")}, {"valid", valid},
		{"restart_before", get(raw, "restart_before")}, {"restart_after", get(raw, "restart_after")}, {"noise", o.Noise},
		{"refresh_s", refreshS}, {"refresh_runs", refreshRuns}, {"timing", timing}, {"verdicts", counts},
		{"result_differs_from_reference", differs}, {"result_differs_preexisting", preexisting}, {"stale_answers", stale},
		{"rows", list}} {
		set(s, kv.k, kv.v)
	}
	if truthy(get(raw, "pattern_waits")) {
		set(s, "pattern_waits", get(raw, "pattern_waits"))
	}
	return s
}
