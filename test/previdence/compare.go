package main

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// comparison is the base snapshot against the PR's: signals for the top of the report and tables for its sections.
type comparison struct{ signals, details []string }

func compareSnapshots(base, head *object) *comparison {
	c := &comparison{}
	c.outcomes(base, head)
	c.coverage(base, head)
	c.inventory(base, head)
	c.smoke(head)
	return c
}

func (c *comparison) signal(format string, args ...any) {
	c.signals = append(c.signals, fmt.Sprintf(format, args...))
}

func (c *comparison) detail(lines ...string) { c.details = append(c.details, lines...) }

// whole number that a count can be
func count(v any) (float64, bool) {
	f, ok := num(v)
	return f, ok && f >= 0 && f <= 1e12 && f == math.Trunc(f)
}

// observed is a snapshot's outcome per test; nil when it has none or any is malformed: leaving out bad ones would
// invent removed or passing tests.
func observed(snapshot *object) map[string]string {
	list, ok := snapshot.obj("tests").get("outcomes").(*object)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(list.keys))
	for _, key := range list.keys {
		pkg, name, split := strings.Cut(key, "\t")
		state, _ := list.get(key).(string)
		if !split || pkg == "" || name == "" || !oneOf(state, "pass", "fail", "skip") {
			return nil
		}
		out[key] = state
	}
	return out
}

func population(key string) string {
	_, name, _ := strings.Cut(key, "\t")
	if strings.Contains(name, "/") {
		return "subtests"
	}
	return "top-level"
}

func ofPopulation(keys []string, kind string) int {
	n := 0
	for _, k := range keys {
		if population(k) == kind {
			n++
		}
	}
	return n
}

func failing(outcomes map[string]string) []string {
	var out []string
	for _, k := range slices.Sorted(maps.Keys(outcomes)) {
		if outcomes[k] == "fail" {
			out = append(out, k)
		}
	}
	return out
}

func cellsOf(keys []string) string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = cell(k)
	}
	return strings.Join(out, ", ")
}

type outcomeChange struct {
	rank             int
	key, label, b, h string
}

func (c *comparison) outcomes(base, head *object) {
	before, after := observed(base), observed(head)
	complete := func(s *object) bool { return s.obj("tests").or("execution_state", "complete") == "complete" }
	baseComplete, headComplete := complete(base), complete(head)
	c.detail("Exact Go case outcomes from the existing quality test run. Top-level tests and subtests are separate populations; package + full test name defines identity.", "")
	var rows [][]string
	tally := func(sample map[string]string, kind, state string) string {
		if sample == nil {
			return "unavailable"
		}
		n := 0
		for k, v := range sample {
			if v == state && population(k) == kind {
				n++
			}
		}
		return strconv.Itoa(n)
	}
	for _, kind := range []string{"top-level", "subtests"} {
		for _, state := range []string{"pass", "fail", "skip"} {
			rows = append(rows, []string{kind + " " + state, tally(before, kind, state), tally(after, kind, state)})
		}
	}
	c.detail(append(shortTable([]string{"Observed case outcomes", "Base", "PR"}, rows), "")...)
	var incomplete []string
	for _, s := range []struct {
		label    string
		snapshot *object
		complete bool
	}{{"base", base, baseComplete}, {"candidate", head, headComplete}} {
		if s.complete {
			continue
		}
		tests := s.snapshot.obj("tests")
		text := s.label + " execution " + cell(tests.or("execution_state", "unavailable"))
		if code, ok := count(tests.get("test_exit_code")); ok {
			text += " (exit " + six(code) + ")"
		}
		incomplete = append(incomplete, text)
	}
	if len(incomplete) > 0 {
		c.detail("Incomplete observed population: "+strings.Join(incomplete, ", ")+
			". Counts cover observed outcomes only. Missing identities do not prove removals or new passing cases; shared observed identities remain comparable.", "")
	}
	if text := unavailable(before == nil, after == nil); text != "" {
		c.detail("Outcome comparison unavailable: "+text+"; no additions, removals or fixes inferred.", "")
	}
	if after == nil {
		return
	}
	failures := failing(after)
	if len(failures) > 0 {
		c.signal("Existing quality outcomes: %d current failing cases; %s.", len(failures), cellsOf(first(failures, 3)))
	}
	var changes []outcomeChange
	if before != nil {
		changes = c.changedOutcomes(before, after, baseComplete, headComplete)
		for _, k := range failures {
			if b, known := before[k]; b == "fail" {
				changes = append(changes, outcomeChange{-1, k, "still failing", "fail", "fail"})
			} else if !known && !baseComplete {
				changes = append(changes, outcomeChange{-1, k, "current failing", "not observed", "fail"})
			}
		}
	} else {
		for _, k := range failures {
			changes = append(changes, outcomeChange{0, k, "current failing", "unavailable", "fail"})
		}
	}
	if len(changes) == 0 {
		return
	}
	slices.SortFunc(changes, func(a, b outcomeChange) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.key, b.key), cmp.Compare(a.label, b.label))
	})
	rows = nil
	for _, x := range changes {
		pkg, name, _ := strings.Cut(x.key, "\t")
		rows = append(rows, []string{cell(x.label), cell(pkg), cell(name), population(x.key), cell(x.b), cell(x.h)})
	}
	c.detail(append(shortTable([]string{"Change", "Package", "Full test name", "Population", "Base", "PR"}, rows), "")...)
}

// changedOutcomes names what changed. A test that is absent from an incomplete run was not removed.
func (c *comparison) changedOutcomes(before, after map[string]string, baseComplete, headComplete bool) []outcomeChange {
	order := []string{"newly failing", "newly skipped", "removed", "recovered", "new passing"}
	groups := map[string][]string{}
	var changes []outcomeChange
	all := maps.Clone(before)
	maps.Copy(all, after)
	bothComplete := baseComplete && headComplete
	for _, key := range slices.Sorted(maps.Keys(all)) {
		b, had := before[key]
		h, has := after[key]
		label := ""
		switch {
		case !has && bothComplete:
			label = "removed"
		case h == "fail" && b != h && (had || baseComplete):
			label = "newly failing"
		case h == "skip" && b != h && (had || bothComplete):
			label = "newly skipped"
		case h == "pass" && !had && bothComplete:
			label = "new passing"
		case h == "pass" && (b == "fail" || b == "skip"):
			label = "recovered"
		default:
			continue
		}
		groups[label] = append(groups[label], key)
		changes = append(changes, outcomeChange{slices.Index(order, label), key, label, cmp.Or(b, "not present"), cmp.Or(h, "not present")})
	}
	for _, label := range order {
		if keys := groups[label]; len(keys) > 0 {
			c.signal("Exact case comparison: %d %s (%d top-level, %d subtests); %s.", len(keys), label,
				ofPopulation(keys, "top-level"), ofPopulation(keys, "subtests"), cellsOf(first(keys, 3)))
		}
	}
	return changes
}

func unavailable(base, candidate bool) string {
	var out []string
	if base {
		out = append(out, "base unavailable")
	}
	if candidate {
		out = append(out, "candidate unavailable")
	}
	return strings.Join(out, ", ")
}

type packageCover struct{ covered, total float64 }

// pct is rounded on its own (the conversion): fused with a subtraction, equal coverage differs by a hair on arm64.
func (p *packageCover) pct() float64 { return float64(p.covered / p.total * 100) }

func (p *packageCover) text() string {
	if p == nil {
		return "unavailable"
	}
	return fmt.Sprintf("%s/%s (%.2f%%)", six(p.covered), six(p.total), p.pct())
}

func packages(snapshot *object) map[string]*packageCover {
	raw, ok := snapshot.obj("tests").get("package_coverage").(*object)
	if !ok {
		return nil
	}
	out := map[string]*packageCover{}
	for _, name := range raw.keys {
		sample := raw.obj(name)
		covered, ok1 := count(sample.get("covered"))
		total, ok2 := count(sample.get("total"))
		out[name] = nil
		if ok1 && ok2 && total > 0 && covered <= total {
			out[name] = &packageCover{covered, total}
		}
	}
	return out
}

func (c *comparison) coverage(base, head *object) {
	before, after := packages(base), packages(head)
	if before == nil && after == nil {
		c.detail("Per-package statement coverage unavailable in both snapshots.", "")
		return
	}
	type change struct {
		by   float64
		name string
		row  []string
	}
	var rows, drops []change
	all := map[string]*packageCover{}
	maps.Copy(all, before)
	maps.Copy(all, after)
	for name := range all {
		b, h := before[name], after[name]
		x := change{name: name, row: []string{cell(name), b.text(), h.text(), "unavailable"}}
		if b != nil && h != nil {
			x.by = h.pct() - b.pct()
			x.row[3] = fmt.Sprintf("%+.2f pp", x.by)
			if x.by < -1e-9 {
				drops = append(drops, x)
			}
		}
		rows = append(rows, x)
	}
	order := func(a, b change) int { return cmp.Or(cmp.Compare(a.by, b.by), cmp.Compare(a.name, b.name)) }
	slices.SortFunc(rows, order)
	slices.SortFunc(drops, order)
	for _, x := range first(drops, 3) {
		c.signal("Package statement coverage decreased %.2f percentage points: %s.", math.Abs(x.by), cell(x.name))
	}
	var shown [][]string
	for _, x := range rows {
		shown = append(shown, x.row)
	}
	c.detail("Per-package covered/total instrumented statements; missing packages or snapshots have no coverage delta. Coverage changes also reflect changes in the statement denominator.", "")
	c.detail(append(shortTable([]string{"Package", "Base covered/total", "PR covered/total", "Change"}, shown), "")...)
}

// inventoryPair compares the declared registry inventory of both sides.
type inventoryPair struct {
	*comparison
	before, after *object // empty when not available
	sameScope     bool
	scopeNote     string
	rows          [][]string
}

func (p *inventoryPair) metric(label string, path ...string) (b, h float64, both bool) {
	at := func(o *object) (float64, bool) {
		for _, k := range path[:len(path)-1] {
			o = o.obj(k)
		}
		return count(o.get(path[len(path)-1]))
	}
	b, okB := at(p.before)
	h, okH := at(p.after)
	both = okB && okH
	row := []string{label, "unavailable", "unavailable", "unavailable"}
	if okB {
		row[1] = six(b)
	}
	if okH {
		row[2] = six(h)
	}
	if both && (path[0] != "endpoints" || p.sameScope) {
		row[3] = signed(h-b, six(h-b))
	}
	p.rows = append(p.rows, row)
	return b, h, both
}

func (p *inventoryPair) trend(label string, b, h float64, both, positive bool) {
	switch {
	case !both || b == h:
	case h < b:
		p.signal("%s decreased: %s → %s; inspect declared coverage%s.", label, six(b), six(h), p.scopeNote)
	case positive:
		p.signal("%s increased: %s → %s; declared inventory trend, not runtime proof%s.", label, six(b), six(h), p.scopeNote)
	}
}

func (p *inventoryPair) flush(name, base, head string) {
	p.detail(append(shortTable([]string{name, base, head, "Change"}, p.rows), "")...)
	p.rows = nil
}

func (c *comparison) inventory(base, head *object) {
	available := func(s *object) *object {
		if o := s.obj("quality_inventory"); o.get("state") == "available" {
			return o
		}
		return nil
	}
	before, after := available(base), available(head)
	c.detail("Declared conformance inventory, not full runtime compatibility. Registry states describe the checked-in contract and proof links; these counts do not certify that every endpoint, version or workload ran successfully.", "")
	if text := unavailable(before == nil, after == nil); text != "" {
		c.detail("Declared inventory comparison: "+text+"; no count or state improvements inferred.", "")
	}
	p := &inventoryPair{comparison: c, before: mapping(before), after: mapping(after)}
	surface := func(o *object) string {
		if o == nil {
			return "unavailable"
		}
		return cell(o.or("surface_version", "unavailable"))
	}
	c.detail("Loki surface version: "+surface(before)+" → "+surface(after)+".", "")
	v0, _ := p.before.get("surface_version").(string)
	v1, _ := p.after.get("surface_version").(string)
	if v0 != "" && v1 != "" && v0 != v1 {
		p.scopeNote = "; Loki surface changed " + cell(v0) + " → " + cell(v1) + "; review inventory scope"
		c.detail("The Loki surface changed: counts describe different declared inventories. Review added or removed surface definitions before interpreting count differences.", "")
	}
	const scopeKey, readAPI = "endpoint_scope", "loki-read-api"
	s0, s1 := p.before.or(scopeKey, "legacy-registry"), p.after.or(scopeKey, "legacy-registry")
	x0, x1 := p.before.get("excluded_deprecated_read_endpoints"), p.after.get("excluded_deprecated_read_endpoints")
	p.sameScope = reflect.DeepEqual(s0, s1) && reflect.DeepEqual(x0, x1)
	reads := s1 == readAPI
	if !p.sameScope {
		c.detail("Endpoint scopes differ: "+cell(s0)+" → "+cell(s1)+"; deprecated read aliases excluded: "+plain(x0)+" → "+plain(x1)+
			"; endpoint count deltas and trends are unavailable until both snapshots use the same scope.", "")
	}
	if reads {
		c.detail("Read API scope: write endpoints are excluded and deletion management is reported separately. POST query transports remain reads. Mixed rule endpoints retain their read methods after registry exclusions. Deprecated read aliases are excluded by owner scope decision; this changes the denominator without proving a compatibility gain.", "")
	}
	kinds := [][2]string{{"total", "declared total"}, {"implemented", "declared implemented"}, {"differential", "linked differential tests"}, {"declared_proven", "declared proven"}}
	for _, k := range kinds {
		label := "Endpoints: "
		if reads {
			label = "Read endpoints: "
		}
		b, h, both := p.metric(label+k[1], "endpoints", k[0])
		if k[0] != "total" && p.sameScope {
			p.trend("Declared "+strings.TrimPrefix(k[0], "declared_")+" endpoints", b, h, both, k[0] == "declared_proven")
		}
	}
	scopeName := func(s any) string {
		if s == readAPI {
			return "read API"
		}
		return "legacy registry"
	}
	p.flush("Declared endpoint inventory", "Base ("+scopeName(s0)+")", "PR ("+scopeName(s1)+")")
	if reads {
		p.metric("Write-only endpoints excluded", "excluded_write_endpoints")
		p.metric("Deprecated read aliases excluded", "excluded_deprecated_read_endpoints")
		for _, k := range kinds {
			p.metric("Deletion management: "+k[1], "deletion_management", k[0])
		}
		p.flush("Outside the read endpoint score", "Base", "PR")
	}
	for _, track := range []string{"behaviours", "translations"} {
		states := map[string]bool{}
		for _, o := range []*object{p.before, p.after} {
			for _, k := range o.obj("tracks").obj(track).keys {
				states[k] = true
			}
		}
		for _, state := range slices.Sorted(maps.Keys(states)) {
			b, h, both := p.metric(cell(track)+": "+cell(state), "tracks", track, state)
			if state == "proven" {
				p.trend("Declared "+cell(track)+" proven count", b, h, both, true)
			}
		}
	}
	if len(p.rows) > 0 {
		p.flush("Declared track states", "Base", "PR")
	}
	p.gaps()
	if before != nil && after != nil {
		p.items()
	}
}

func (p *inventoryPair) gaps() {
	for _, state := range []string{"open", "fixed", "documented", "owner-kept", "upstream"} {
		b, h, both := p.metric("Declared gaps: "+cell(state), "gaps", state)
		if state != "open" || !both {
			continue
		}
		if h > b {
			p.signal("Open declared gaps increased: %s → %s; inspect changed registry cases%s.", six(b), six(h), p.scopeNote)
		} else if h < b {
			p.signal("Open declared gaps decreased: %s → %s; declared inventory trend, not runtime proof%s.", six(b), six(h), p.scopeNote)
		}
	}
	for _, key := range []string{"cells", "links"} {
		b, h, both := p.metric("Known error-layer leak "+key, "error_layer", key)
		if key == "cells" && both && h > b {
			p.signal("Known error-layer leak cells increased: %s → %s; inspect declared leaks%s.", six(b), six(h), p.scopeNote)
		}
	}
	p.flush("Declared gaps / error layer", "Base", "PR")
}

// degraded: the registries have different states, and owner decisions are not degrees of correctness.
func degraded(b, h string) bool {
	ranks := map[string]int{"proven": 3, "partial": 2, "gap": 1, "unknown": 0}
	x, ok1 := ranks[b]
	y, ok2 := ranks[h]
	return ok1 && ok2 && y < x || b == "fixed" && h == "open"
}

func (p *inventoryPair) items() {
	before, after := p.before.obj("items"), p.after.obj("items")
	keys := map[string]bool{}
	for _, k := range slices.Concat(before.keys, after.keys) {
		keys[k] = true
	}
	var changes, worse []outcomeChange
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		b, okB := before.obj(key).get("state").(string)
		h, okH := after.obj(key).get("state").(string)
		if okB == okH && b == h || !okB && before.has(key) || !okH && after.has(key) {
			continue
		}
		x := outcomeChange{2, key, "changed", cmp.Or(b, "not present"), cmp.Or(h, "not present")}
		switch {
		case okB && okH && degraded(b, h):
			x.rank, x.label = 0, "degraded"
			worse = append(worse, x)
		case !before.has(key):
			x.label = "added"
		case !after.has(key):
			x.rank, x.label = 1, "removed"
		}
		changes = append(changes, x)
	}
	if len(worse) > 0 {
		var shown []string
		for _, x := range first(worse, 3) {
			shown = append(shown, cell(x.key)+" "+cell(x.b)+" → "+cell(x.h))
		}
		p.signal("Declared conformance states degraded: %d; %s%s.", len(worse), strings.Join(shown, ", "), p.scopeNote)
	}
	if len(changes) == 0 {
		return
	}
	slices.SortStableFunc(changes, func(a, b outcomeChange) int { return cmp.Compare(a.rank, b.rank) })
	var rows [][]string
	for _, x := range changes {
		rows = append(rows, []string{cell(x.key), x.label, cell(x.b), cell(x.h)})
	}
	p.detail(append(shortTable([]string{"Declared item", "Transition", "Base state", "PR state"}, rows), "")...)
}

func (c *comparison) smoke(head *object) {
	var bad, good [][]string
	for _, track := range []string{"drilldown", "loki", "vl"} {
		components := head.obj("compatibility").obj(track).obj("components")
		for _, key := range components.sorted() {
			sample := components.obj(key)
			passed, ok1 := count(sample.get("passed"))
			total, ok2 := count(sample.get("total"))
			row := []string{cell(track), cell(key), "unavailable"}
			valid := ok1 && ok2 && total > 0 && passed <= total
			if valid {
				row[2] = (&packageCover{passed, total}).text()
			}
			if valid && passed < total {
				bad = append(bad, row)
			} else {
				good = append(good, row)
			}
		}
	}
	if rows := slices.Concat(bad, good); len(rows) > 0 {
		c.detail("Selected smoke component checks against the candidate backend only. Both quality snapshot invocations share that backend image, so these checks provide no runtime comparison between revisions. Use the real workload A/B evidence for separately built revisions. This is a small contract sample, not the full declared inventory or version matrix.", "")
		c.detail(append(shortTable([]string{"Track", "Component", "PR passing"}, rows), "")...)
	}
}
