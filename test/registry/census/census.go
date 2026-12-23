// Package census counts what the proof pipeline claims: the baseline a change to the registry, its runners or its
// reports is compared against, so no case, mode, shape, page or test disappears unnoticed.
//
// It counts, from the sources as committed:
//   - registry cases and their modes (the comparison mode, and whether the case has a query, a perf: block, a locked
//     perf: block, a gap status), read through the strict loader (test/registry);
//   - bench/ab shapes, bench/visual pages and query-semantics-matrix cases;
//   - Playwright spec files, their tests and tags, and the CI e2e-ui shards that select them;
//   - the tests that claim registry items, test file x item (conformance/registry/generated/wiring.json);
//   - the gates that scripts/ci/check_conformance.py enforces.
//
// It writes conformance/reports/census.md (counts) and conformance/registry/generated/census.json (every cell, so two
// censuses can be diffed). Diff lists the cells that only one of them holds and returns 1 when any cell is missing
// from the newer one (a cell may only move under another id).
//
// It is the Go form of conformance/scripts/census.py and writes the same bytes.
package census

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

const (
	registryRoot = "conformance/registry"
	jsonOut      = registryRoot + "/generated/census.json"
	mdOut        = "conformance/reports/census.md"
	shapesFile   = "bench/ab/shapes.json"
	visualFile   = "bench/visual/spec.json"
	qsmFile      = "test/e2e-compat/query-semantics-matrix.json"
	wiringFile   = registryRoot + "/generated/wiring.json"
	ciFile       = ".github/workflows/ci.yaml"
	gateScript   = "scripts/ci/check_conformance.py"
	specDir      = "test/e2e-ui/tests"
)

var (
	testPrefix = pyre.Pattern("(?m)^\\s*test(?:\\.(?:only|skip|fixme))?\\(\\s*([`'\"])")
	tagRe      = regexp.MustCompile(`@([A-Za-z][A-Za-z0-9_-]*)`)
	shardRe    = pyre.Pattern(`- name: (\S+)\n\s+commands: \|\n((?:\s{14,}\S.*\n)+)`)
	gateRe     = regexp.MustCompile(`failures\.append\(f?"([^"{]+)"\)`)
	commaRe    = pyre.Pattern(`\A\s*,`)
)

// fatal ends the run with its message on stderr, as the script's traceback did.
type fatal string

type tool struct {
	root *os.Root
	dir  string
}

func (t tool) readText(p string) string {
	data, err := t.root.ReadFile(p)
	if err != nil {
		panic(fatal(err.Error()))
	}
	if !utf8.Valid(data) {
		panic(fatal(p + ": not valid UTF-8"))
	}
	s := strings.ReplaceAll(string(data), "\r\n", "\n")
	return strings.ReplaceAll(s, "\r", "\n")
}

func (t tool) loadJSON(p string) any {
	v, err := pyjson.Decode([]byte(t.readText(p)))
	if err != nil {
		panic(fatal(p + ": " + err.Error()))
	}
	return v
}

func (t tool) loadOrdered(p string) any {
	v, err := pyjson.DecodeOrdered([]byte(t.readText(p)))
	if err != nil {
		panic(fatal(p + ": " + err.Error()))
	}
	return v
}

func (t tool) write(p, text string) {
	if err := t.root.WriteFile(p, []byte(text), 0o644); err != nil {
		panic(fatal(err.Error()))
	}
}

func obj(v any) map[string]any {
	m, ok := v.(map[string]any)
	if !ok {
		panic(fatal("expected a JSON object, got " + pyre.Repr(v)))
	}
	return m
}

func arr(v any) []any {
	a, ok := v.([]any)
	if !ok {
		panic(fatal("expected a JSON array, got " + pyre.Repr(v)))
	}
	return a
}

// pyStr is Python's str() of a JSON value.
func pyStr(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return pyre.Repr(v)
}

// truthy is Python's truth value of a JSON value.
func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	case json.Number:
		f, err := x.Float64()
		return err != nil || f != 0
	}
	return true
}

// counter is Python's collections.Counter over strings.
type counter map[string]int

func (c counter) keys() []string {
	k := make([]string, 0, len(c))
	for key := range c {
		k = append(k, key)
	}
	sort.Strings(k)
	return k
}

func (c counter) toMap() map[string]any {
	m := map[string]any{}
	for k, v := range c {
		m[k] = json.Number(strconv.Itoa(v))
	}
	return m
}

func (c counter) listing() string {
	parts := make([]string, 0, len(c))
	for _, k := range c.keys() {
		parts = append(parts, fmt.Sprintf("%s %d", k, c[k]))
	}
	return strings.Join(parts, ", ")
}

func sortedSet(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func toAny(list []string) []any {
	out := make([]any, len(list))
	for i, s := range list {
		out[i] = s
	}
	return out
}

func num(n int) json.Number { return json.Number(strconv.Itoa(n)) }

func caseCells(cases []registry.Case) []string {
	var cells []string
	for _, c := range cases {
		doc := c.Doc
		modes := []string{"compare:" + pyStr(obj(doc["compare"])["mode"])}
		params := map[string]any{}
		if req := obj(doc["request"]); truthy(req["params"]) {
			params = obj(req["params"])
		}
		if truthy(params["query"]) {
			modes = append(modes, "query")
		}
		if perf := doc["perf"]; truthy(perf) {
			modes = append(modes, "perf")
			if truthy(obj(perf)["locked"]) {
				modes = append(modes, "perf:locked")
			}
		}
		if gap := doc["gap"]; truthy(gap) {
			modes = append(modes, "gap:"+pyStr(obj(gap)["status"]))
		}
		if truthy(doc["applies_to"]) {
			modes = append(modes, "applies_to")
		}
		for _, m := range modes {
			cells = append(cells, c.ID+" | "+m)
		}
	}
	sort.Strings(cells)
	return cells
}

func (t tool) shapeCells() (cells []string, pathOnly, covers int) {
	sets := obj(obj(t.loadJSON(shapesFile))["sets"])
	seen := map[string]bool{}
	for _, name := range sortedKeys(sets) {
		for _, sh := range arr(obj(sets[name])["shapes"]) {
			shape := obj(sh)
			cells = append(cells, name+"/"+pyStr(shape["name"]))
			if !truthy(shape["query"]) {
				pathOnly++
			}
			if c := shape["covers"]; truthy(c) {
				for _, id := range arr(c) {
					seen[pyStr(id)] = true
				}
			}
		}
	}
	sort.Strings(cells)
	return cells, pathOnly, len(seen)
}

func (t tool) pageCells() ([]string, counter) {
	kinds := counter{}
	var ids []string
	for _, p := range arr(obj(t.loadJSON(visualFile))["pages"]) {
		page := obj(p)
		kind := "?"
		if k, ok := page["kind"]; ok {
			kind = pyStr(k)
		}
		kinds[kind]++
		ids = append(ids, pyStr(page["id"]))
	}
	sort.Strings(ids)
	return ids, kinds
}

func (t tool) qsmCells() ([]string, counter) {
	modes := counter{}
	var ids []string
	for _, c := range arr(obj(t.loadJSON(qsmFile))["cases"]) {
		cs := obj(c)
		ids = append(ids, pyStr(cs["id"]))
		mode := "expect:" + pyStr(cs["expectation"])
		if cmp := cs["compare"]; truthy(cmp) {
			mode = pyStr(cmp)
		}
		modes[mode]++
	}
	sort.Strings(ids)
	return ids, modes
}

// shards is name -> the `playwright test` option lines of each e2e-ui shard in the CI workflow.
func (t tool) shards() map[string][]string {
	text := t.readText(ciFile)
	start := strings.Index(text, "  e2e-ui:")
	if start < 0 {
		panic(fatal("substring not found"))
	}
	out := map[string][]string{}
	for _, m := range shardRe.FindAllStringSubmatch(text[start:], -1) {
		var lines []string
		for _, line := range strings.Split(m[2], "\n") {
			if line = pyre.Strip(line); line != "" {
				lines = append(lines, line)
			}
		}
		out[m[1]] = lines
	}
	return out
}

// specSelected says whether a shard's option lines select a spec file, judged by its file name or its tags. A
// per-spec approximation: Playwright matches each test title, so a spec with one selected tag counts as selected.
func specSelected(tags map[string]bool, name string, options []string) bool {
	for _, line := range options {
		if strings.HasPrefix(line, "--grep") {
			wanted := ""
			if strings.Contains(line, " ") {
				if i := strings.IndexFunc(line, pyre.IsSpace); i >= 0 {
					wanted = strings.TrimLeftFunc(line[i:], pyre.IsSpace)
				}
			}
			for _, m := range tagRe.FindAllStringSubmatch(wanted, -1) {
				if tags[m[1]] {
					return true
				}
			}
		} else if strings.HasSuffix(line, name) || strings.HasSuffix(line, "/"+name) {
			return true
		}
	}
	return false
}

// testTitles are the titles of the test( calls in a spec, the way a lazy pattern with a back-reference on the
// opening quote finds them (Go's patterns have no back-reference).
func testTitles(text string) []string {
	var titles []string
	pos := 0
	for _, m := range testPrefix.FindAllStringSubmatchIndex(text, -1) {
		if m[0] < pos {
			continue
		}
		quote := text[m[2]:m[3]]
		for k := m[1]; k < len(text) && text[k] != '\n'; k++ {
			// the title is lazy: the first closing quote that a comma follows ends it
			if text[k:k+1] != quote {
				continue
			}
			if c := commaRe.FindStringIndex(text[k+1:]); c != nil {
				titles = append(titles, text[m[1]:k])
				pos = k + 1 + c[1]
				break
			}
		}
	}
	return titles
}

type spec struct {
	tests  int
	titles []string
	tags   []string
	shards []string
}

func (t tool) playwright() (map[string]*spec, []string) {
	shardOptions := t.shards()
	dir, err := t.root.Open(specDir)
	if err != nil {
		panic(fatal(err.Error()))
	}
	names, err := dir.Readdirnames(-1)
	_ = dir.Close()
	if err != nil {
		panic(fatal(err.Error()))
	}
	sort.Strings(names)
	specs := map[string]*spec{}
	for _, name := range names {
		if !strings.HasSuffix(name, ".spec.ts") {
			continue
		}
		text := t.readText(specDir + "/" + name)
		tags := map[string]bool{}
		for _, m := range tagRe.FindAllStringSubmatch(text, -1) {
			tags[m[1]] = true
		}
		delete(tags, "cov")
		delete(tags, "playwright")
		titles := testTitles(text)
		unique := map[string]bool{}
		for _, ti := range titles {
			unique[ti] = true
		}
		s := &spec{tests: len(titles), titles: sortedSet(unique), tags: sortedSet(tags)}
		for shard, opts := range shardOptions {
			if specSelected(tags, name, opts) {
				s.shards = append(s.shards, shard)
			}
		}
		sort.Strings(s.shards)
		specs[name] = s
	}
	shardNames := make([]string, 0, len(shardOptions))
	for k := range shardOptions {
		shardNames = append(shardNames, k)
	}
	sort.Strings(shardNames)
	return specs, shardNames
}

func (t tool) gates() []string {
	seen := map[string]bool{}
	for _, m := range gateRe.FindAllStringSubmatch(t.readText(gateScript), -1) {
		seen[m[1]] = true
	}
	return sortedSet(seen)
}

type data struct {
	cases         []registry.Case
	cells         []string
	shapes        []string
	pages         []string
	qsm           []string
	playwrightC   []string
	claimCells    []string
	gates         []string
	consumers     counter
	pathOnly      int
	shapeCovers   int
	pageKinds     counter
	qsmModes      counter
	claiming      counter
	wiredItems    any
	unwired       int
	specs         map[string]*spec
	shardNames    []string
	claimingTests int
}

func (t tool) build() *data {
	d := &data{}
	cases, problems, err := registry.LoadAll(filepath.Join(t.dir, registryRoot))
	if err != nil {
		panic(fatal(err.Error()))
	}
	if len(problems) > 0 {
		panic(fatal("registry cases do not load strictly:\n" + strings.Join(problems, "\n")))
	}
	d.cases = cases
	d.cells = caseCells(cases)
	d.shapes, d.pathOnly, d.shapeCovers = t.shapeCells()
	d.pages, d.pageKinds = t.pageCells()
	d.qsm, d.qsmModes = t.qsmCells()
	d.specs, d.shardNames = t.playwright()
	wiring := obj(t.loadJSON(wiringFile))
	d.claiming = counter{}
	testToItems := obj(wiring["test_to_items"])
	for p := range testToItems {
		if strings.HasSuffix(p, ".go") {
			d.claiming["go"]++
		} else {
			d.claiming["playwright"]++
		}
	}
	d.claimingTests = len(testToItems)
	for name, s := range d.specs {
		for _, title := range s.titles {
			d.playwrightC = append(d.playwrightC, name+" | "+title)
		}
		for _, shard := range s.shards {
			d.playwrightC = append(d.playwrightC, name+" | shard:"+shard)
		}
	}
	sort.Strings(d.playwrightC)
	for p, items := range testToItems {
		for _, item := range arr(items) {
			d.claimCells = append(d.claimCells, p+" | "+pyStr(item))
		}
	}
	sort.Strings(d.claimCells)
	d.gates = t.gates()
	d.wiredItems = wiring["wired_items"]
	d.unwired = len(arr(wiring["unwired_items"]))
	d.consumers = counter{}
	for _, c := range cases {
		d.consumers[pyStr(c.Doc["consumer"])]++
	}
	return d
}

func (d *data) document() map[string]any {
	return map[string]any{
		"cases": toAny(d.cells), "shapes": toAny(d.shapes), "pages": toAny(d.pages), "qsm": toAny(d.qsm),
		"playwright_cells": toAny(d.playwrightC), "claim_cells": toAny(d.claimCells), "gates": toAny(d.gates),
		"counts": map[string]any{
			"case_consumers":   d.consumers.toMap(),
			"shapes_path_only": num(d.pathOnly), "shape_covers_distinct": num(d.shapeCovers),
			"page_kinds": d.pageKinds.toMap(), "qsm_modes": d.qsmModes.toMap(),
			"claiming_tests": d.claiming.toMap(), "wired_items": d.wiredItems, "unwired_items": num(d.unwired),
		},
	}
}

func (d *data) render() string {
	cases := d.cases
	modeSet := map[string]bool{}
	rows := map[string]counter{}
	for _, c := range cases {
		mode := pyStr(obj(c.Doc["compare"])["mode"])
		modeSet[mode] = true
		consumer := pyStr(c.Doc["consumer"])
		if rows[consumer] == nil {
			rows[consumer] = counter{}
		}
		rows[consumer][mode]++
	}
	modes := sortedSet(modeSet)
	kinds, status := counter{}, counter{}
	locked := 0
	for _, cell := range d.cells {
		_, after, _ := strings.Cut(cell, " | ")
		kinds[strings.SplitN(after, ":", 2)[0]]++
		if strings.Contains(cell, " | gap:") {
			status[after]++
		}
		if strings.HasSuffix(cell, " | perf:locked") {
			locked++
		}
	}
	var gapParts []string
	for _, k := range status.keys() {
		gapParts = append(gapParts, fmt.Sprintf("%s %d", strings.SplitN(k, ":", 2)[1], status[k]))
	}
	lines := []string{"# Census", "",
		"Generated by `conformance/scripts/census.py`. The baseline of what the proof pipeline claims: a change to " +
			"the registry, its runners or its reports is compared against these counts, and " +
			"`conformance/registry/generated/census.json` lists every cell so two censuses can be diffed " +
			"(`python3 conformance/scripts/census.py --diff OLD.json NEW.json`).", "",
		"## Registry cases", "",
		fmt.Sprintf("- Case files: **%d**, all loaded by the strict loader (`go run ./test/registry/cmd/regload check`)", len(cases)),
		fmt.Sprintf("- Case x mode cells: **%d** (compare %d, query %d, perf %d incl. locked, applies_to %d, gap %d)",
			len(d.cells), kinds["compare"], kinds["query"], kinds["perf"], kinds["applies_to"], kinds["gap"]),
		fmt.Sprintf("- Locked perf rows: **%d**", locked),
		"- Gap status: " + strings.Join(gapParts, ", "), "",
		"| Consumer | " + strings.Join(modes, " | ") + " | Total |", "|---|" + strings.Repeat("---:|", len(modes)+1)}
	consumers := make([]string, 0, len(rows))
	for c := range rows {
		consumers = append(consumers, c)
	}
	sort.Strings(consumers)
	for _, c := range consumers {
		var cols []string
		total := 0
		for _, m := range modes {
			cols = append(cols, strconv.Itoa(rows[c][m]))
			total += rows[c][m]
		}
		lines = append(lines, fmt.Sprintf("| %s | %s | %d |", c, strings.Join(cols, " | "), total))
	}
	var all []string
	for _, m := range modes {
		n := 0
		for _, c := range consumers {
			n += rows[c][m]
		}
		all = append(all, strconv.Itoa(n))
	}
	lines = append(lines, "| **all** | "+strings.Join(all, " | ")+fmt.Sprintf(" | %d |", len(cases)))
	lines = append(lines, "", "## Other runners' inputs", "",
		"| Source | Count | Detail |", "|---|---:|---|",
		fmt.Sprintf("| `%s` shapes | %d | %d path-only; %d distinct `covers` ids |", shapesFile, len(d.shapes), d.pathOnly, d.shapeCovers),
		fmt.Sprintf("| `%s` pages | %d | %s |", visualFile, len(d.pages), d.pageKinds.listing()),
		fmt.Sprintf("| `%s` cases | %d | %s |", qsmFile, len(d.qsm), d.qsmModes.listing()),
		fmt.Sprintf("| Tests claiming registry items | %d | %s; %d test x item claims; items wired %s, unwired %d |",
			d.claimingTests, d.claiming.listing(), len(d.claimCells), pyStr(d.wiredItems), d.unwired),
		fmt.Sprintf("| `%s` gates | %d | |", gateScript, len(d.gates)), "",
		"## Playwright specs and the e2e-ui shards", "",
		"A spec counts as selected by a shard when a `--grep` tag of the shard appears in the spec or the shard names "+
			"the file; Playwright matches each test title, so this is a per-spec reading of "+
			fmt.Sprintf("`%s`. Shards: ", ciFile)+quoted(d.shardNames)+".", "",
		"| Spec | Tests | Tags | Shards |", "|---|---:|---|---|")
	unselected, total := 0, 0
	names := make([]string, 0, len(d.specs))
	for n := range d.specs {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		s := d.specs[n]
		tags, shards := strings.Join(s.tags, ", "), strings.Join(s.shards, ", ")
		if tags == "" {
			tags = "—"
		}
		if shards == "" {
			shards = "**none**"
		}
		lines = append(lines, fmt.Sprintf("| `%s` | %d | %s | %s |", n, s.tests, tags, shards))
		total += s.tests
		if len(s.shards) == 0 {
			unselected += s.tests
		}
	}
	lines = append(lines, "", fmt.Sprintf("Playwright tests: **%d**; in specs no shard selects: **%d**.", total, unselected), "", "## Gates", "")
	for _, g := range d.gates {
		lines = append(lines, "- "+g)
	}
	return strings.Join(lines, "\n") + "\n"
}

func quoted(names []string) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = "`" + n + "`"
	}
	return strings.Join(parts, ", ")
}

// readDiffInput reads one census given as a path: relative to the directory the command runs in, or absolute (the older
// and newer census the gate compares are temporary files).
func (t tool) readDiffInput(p string) any {
	if !filepath.IsAbs(p) {
		return t.loadOrdered(p)
	}
	root, err := os.OpenRoot(filepath.Dir(p))
	if err != nil {
		panic(fatal(err.Error()))
	}
	defer func() { _ = root.Close() }()
	return tool{root: root}.loadOrdered(filepath.Base(p))
}

func object(v any) *pyjson.Object {
	o, ok := v.(*pyjson.Object)
	if !ok {
		panic(fatal("expected a JSON object, got " + pyre.Repr(v)))
	}
	return o
}

// asNumber is a value Python compares as a number: a number, or a bool (True == 1).
func asNumber(v any) (float64, bool) {
	switch x := v.(type) {
	case json.Number:
		f, _ := x.Float64()
		return f, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func equal(a, b any) bool {
	if fa, ok := asNumber(a); ok {
		fb, ok := asNumber(b)
		return ok && fa == fb
	}
	switch x := a.(type) {
	case *pyjson.Object:
		y, ok := b.(*pyjson.Object)
		if !ok || len(x.Map) != len(y.Map) {
			return false
		}
		for k, v := range x.Map {
			w, ok := y.Map[k]
			if !ok || !equal(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equal(x[i], y[i]) {
				return false
			}
		}
		return true
	}
	return a == b
}

func strSet(v []any) map[string]bool {
	m := map[string]bool{}
	for _, e := range v {
		s, ok := e.(string)
		if !ok {
			panic(fatal("unhashable or non-string cell " + pyre.Repr(e)))
		}
		m[s] = true
	}
	return m
}

func missingFrom(a, b map[string]bool) []string {
	var out []string
	for s := range a {
		if !b[s] {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// Diff is the cell lists gate: a cell the new census lacks is a failure (a cell may only move under another id, which
// the caller maps by hand). The "counts" dict is information: a change is printed, never a failure.
func (t tool) diff(oldPath, newPath string, stdout io.Writer) int {
	oldDoc, newDoc := object(t.readDiffInput(oldPath)), object(t.readDiffInput(newPath))
	keySet := map[string]bool{}
	for k := range oldDoc.Map {
		keySet[k] = true
	}
	for k := range newDoc.Map {
		keySet[k] = true
	}
	missing := 0
	for _, key := range sortedSet(keySet) {
		before, after := oldDoc.Map[key], newDoc.Map[key]
		bm, bok := before.(*pyjson.Object)
		am, aok := after.(*pyjson.Object)
		if bok && aok {
			names := map[string]bool{}
			for n := range bm.Map {
				names[n] = true
			}
			for n := range am.Map {
				names[n] = true
			}
			for _, n := range sortedSet(names) {
				if !equal(bm.Map[n], am.Map[n]) {
					_, _ = fmt.Fprintf(stdout, "%s.%s: %s -> %s (information)\n", key, n, pyStr(bm.Map[n]), pyStr(am.Map[n]))
				}
			}
			continue
		}
		bl, bok := before.([]any)
		al, aok := after.([]any)
		if !bok || !aok {
			continue
		}
		bs, as := strSet(bl), strSet(al)
		gone, added := missingFrom(bs, as), missingFrom(as, bs)
		_, _ = fmt.Fprintf(stdout, "%s: %d -> %d (removed %d, added %d)\n", key, len(bl), len(al), len(gone), len(added))
		for _, c := range gone {
			_, _ = fmt.Fprintf(stdout, "  - %s\n", c)
		}
		for _, c := range added {
			_, _ = fmt.Fprintf(stdout, "  + %s\n", c)
		}
		missing += len(gone)
	}
	if missing > 0 {
		return 1
	}
	return 0
}

// Generate writes the report and the cell list under base and returns the exit status.
func Generate(base string, stdout io.Writer) int {
	root, err := os.OpenRoot(base)
	if err != nil {
		panic(fatal(err.Error()))
	}
	defer func() { _ = root.Close() }()
	t := tool{root: root, dir: base}
	d := t.build()
	t.write(mdOut, d.render())
	t.write(jsonOut, string(pyjson.Marshal(d.document())))
	_, _ = fmt.Fprintf(stdout, "%s: %d cases, %d case x mode cells, %d shapes, %d pages, %d qsm cases\n",
		mdOut, len(d.cases), len(d.cells), len(d.shapes), len(d.pages), len(d.qsm))
	return 0
}

// parsed is what argparse made of the arguments.
type parsed struct {
	diff   []string
	help   bool
	extras []string
	err    string
}

var negativeNumber = regexp.MustCompile(`^-\d+$|^-\d*\.\d+$`)

func looksLikeOption(a string) bool {
	return strings.HasPrefix(a, "-") && a != "-" && !negativeNumber.MatchString(a) && !strings.Contains(a, " ")
}

// matchOption is argparse's abbreviation rule for this tool's two long options.
func matchOption(name string) string {
	switch {
	case name == "--help", name == "--diff":
		return name
	case len(name) > 2 && strings.HasPrefix("--help", name):
		return "--help"
	case len(name) > 2 && strings.HasPrefix("--diff", name):
		return "--diff"
	}
	return ""
}

// parse reads the arguments as argparse does for `-h` and `--diff OLD NEW`: an error stops it where it is, an
// argument nothing takes is reported once the whole line has been read.
func parse(args []string) parsed {
	var out parsed
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" { // everything from here on is a positional argument, the marker included
			out.extras = append(out.extras, args[i:]...)
			return out
		}
		if strings.HasPrefix(a, "-h") && !strings.HasPrefix(a, "--") {
			out.help = true
			return out
		}
		if !looksLikeOption(a) {
			out.extras = append(out.extras, a)
			continue
		}
		name, explicit, hasExplicit := a, "", false
		if strings.HasPrefix(a, "--") {
			name, explicit, hasExplicit = strings.Cut(a, "=")
		}
		opt := ""
		if strings.HasPrefix(a, "--") {
			opt = matchOption(name)
		}
		switch opt {
		case "--help":
			if hasExplicit {
				out.err = "argument -h/--help: ignored explicit argument " + pyre.ReprString(explicit)
				return out
			}
			out.help = true
			return out
		case "--diff":
			if hasExplicit {
				out.err = "argument --diff: expected 2 arguments"
				return out
			}
			var vals []string
			j := i + 1
			for j < len(args) && !looksLikeOption(args[j]) && len(vals) < 2 {
				vals = append(vals, args[j])
				j++
			}
			if len(vals) < 2 {
				out.err = "argument --diff: expected 2 arguments"
				return out
			}
			out.diff = vals
			i = j - 1
		default:
			out.extras = append(out.extras, a)
		}
	}
	return out
}

// Run is the command: no arguments writes the census, `--diff OLD NEW` compares two.
func Run(base string, args []string, stdout, stderr io.Writer) (code int) {
	defer func() {
		if r := recover(); r != nil {
			_, _ = fmt.Fprintln(stderr, "census:", r)
			code = 1
		}
	}()
	pa := parse(args)
	switch {
	case pa.err != "":
		_, _ = fmt.Fprint(stderr, usage+"census.py: error: "+pa.err+"\n")
		return 2
	case pa.help:
		_, _ = fmt.Fprint(stdout, usageHelp)
		return 0
	case len(pa.extras) > 0:
		_, _ = fmt.Fprint(stderr, usage+"census.py: error: unrecognized arguments: "+strings.Join(pa.extras, " ")+"\n")
		return 2
	case pa.diff != nil:
		root, err := os.OpenRoot(base)
		if err != nil {
			panic(fatal(err.Error()))
		}
		defer func() { _ = root.Close() }()
		return tool{root: root, dir: base}.diff(pa.diff[0], pa.diff[1], stdout)
	}
	return Generate(base, stdout)
}

const usage = "usage: census.py [-h] [--diff OLD NEW]\n"

const usageHelp = usage + "\noptions:\n  -h, --help      show this help message and exit\n  --diff OLD NEW\n"
