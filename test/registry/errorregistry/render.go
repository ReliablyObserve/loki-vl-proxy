package errorregistry

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// yamlList is a flow sequence wrapped to 110 columns and indented under its key; "[]" when empty.
func yamlList(list []string, indent int) string {
	if len(list) == 0 {
		return "[]"
	}
	pad := strings.Repeat(" ", indent+2)
	var lines []string
	current := "["
	for n, v := range list {
		token := pyjson.QuoteRaw(v)
		if n < len(list)-1 {
			token += ","
		} else {
			token += "]"
		}
		if utf8.RuneCountInString(current)+utf8.RuneCountInString(token)+1+indent > 108 && strings.Trim(current, "[") != "" {
			lines = append(lines, strings.TrimRightFunc(current, isPySpace))
			current = pad
		}
		if pyStrip(current) != "" && !strings.HasSuffix(current, "[") && current != pad {
			current += " "
		}
		current += token
	}
	lines = append(lines, current)
	return strings.Join(lines, "\n")
}

func yamlStr(s string) string { return pyjson.QuoteRaw(s) }

func errType(status int) string { return errorType(status) }

func itemYAML(it *item, spec map[string]any) string {
	cov := it.state
	lines := []string{strings.TrimRight(header, "\n"), "id: " + it.item, "message: " + it.id, "source: " + it.source}
	if it.source == "lokierr" {
		lines = append(lines, "const: "+it.kconst, "constructors: "+yamlList(it.constructors, 0))
	}
	lines = append(lines, "summary: "+yamlStr(it.summary), "templates:")
	if len(it.templates) == 0 {
		lines = append(lines, "  []")
	}
	for _, t := range it.templates {
		lines = append(lines, "  - "+yamlStr(t))
	}
	lines = append(lines, "kind: "+it.kind, "status: "+strconv.Itoa(it.status), "error_type: "+errType(it.status), "shape: "+it.shape,
		"routes: "+yamlList(it.routes, 0), "body_shapes: "+yamlList(it.bodyShapes, 0))
	if it.hasStage {
		lines = append(lines, "check_order:", "  stage: "+it.stage, "  rank: "+pyjson.Number(spec["stage_rank"].(map[string]any)[it.stage].(json.Number)),
			"  wins_over: "+yamlList(it.winsOver, 0), "  loses_to: "+yamlList(it.losesTo, 0), "  rows: "+yamlList(it.orderRows, 2))
	}
	lines = append(lines, "recorded:", "  rows: "+strconv.Itoa(len(it.rows)), "  comparable_rows: "+strconv.Itoa(it.comparable),
		"  matching_rows: "+strconv.Itoa(it.matching), "  row_ids: "+yamlList(it.rows, 2),
		"  known_difference_ids: "+yamlList(it.knownIDs, 2), "  e2e_rows: "+yamlList(it.e2eRows, 2),
		"coverage:", "  state: "+cov, "  unit: "+yamlList(it.unit, 0), "  e2e: "+yamlList(it.e2e, 0))
	if it.reason != "" {
		lines = append(lines, "  reason: "+yamlStr(it.reason))
	}
	return strings.Join(lines, "\n") + "\n"
}

func (rp repo) statusHeads(its *items, rows []*row) (names []string, heads map[string]string) {
	by := obj(obj(obj(rp.loadJSON(errorsJSON))["summary"])["by_status"])
	heads = map[string]string{}
	for _, name := range rp.listDir(itemsDir) {
		if !strings.HasPrefix(name, "status-") || !strings.HasSuffix(name, ".yaml") {
			continue
		}
		key := name[len("status-") : len(name)-len(".yaml")]
		info := map[string]any{}
		if v, ok := by[key]; ok {
			info = obj(v)
		}
		status, isStatus := 0, false
		if n, err := strconv.Atoi(key); err == nil && key != "" && key[0] != '+' && key[0] != '-' {
			status, isStatus = n, true
		}
		var mine []*item
		rowIDs := map[string]bool{}
		if isStatus {
			for _, id := range its.order {
				if it := its.byID[id]; it.status == status {
					mine = append(mine, it)
					for _, rid := range it.rows {
						rowIDs[rid] = true
					}
				}
			}
		}
		cmp, match := 0, 0
		for _, r := range rows {
			if rowIDs[r.id] && r.comparable {
				cmp++
				if r.matches {
					match++
				}
			}
		}
		var msgs []string
		if l, ok := info["messages"]; ok {
			for n, m := range arr(l) {
				if n == 40 {
					break
				}
				msgs = append(msgs, "    - "+pyjson.Quote(str(m)))
			}
		}
		literal := " []"
		if len(msgs) > 0 {
			literal = "\n" + strings.Join(msgs, "\n")
		}
		var itemNames []string
		for _, i := range mine {
			itemNames = append(itemNames, i.item)
		}
		sort.Strings(itemNames)
		count, dyn := "0", "0"
		if v, ok := info["count"]; ok {
			count = pyjson.Number(v.(json.Number))
		}
		if v, ok := info["dynamic_sites"]; ok {
			dyn = pyjson.Number(v.(json.Number))
		}
		et := "null"
		if isStatus {
			et = errType(status)
		}
		head := "id: status-" + key + "\nstatus: " + key + "\nerror_type: " + et + "\n" +
			"generated:   # rewritten by conformance/scripts/error_registry.py\n" +
			"  proxy_call_sites: " + count + "\n  dynamic_sites: " + dyn + "\n" +
			"  literal_messages:" + literal + "\n" +
			"  loki_messages: " + yamlList(itemNames, 0) + "\n" +
			"  recorded_rows: " + strconv.Itoa(len(rowIDs)) + "\n  comparable_rows: " + strconv.Itoa(cmp) + "\n  matching_rows: " + strconv.Itoa(match) + "\n"
		names = append(names, name)
		heads[name] = head
	}
	return names, heads
}

func pct(r float64) string { return fmt.Sprintf("%.1f%%", r*100) }

func gfmt(f float64) string {
	s := strconv.FormatFloat(f, 'g', 6, 64)
	return s
}

func sym(c *outCell) string {
	if c == nil {
		return ""
	}
	switch c.state {
	case "gap":
		return "gap"
	case "not-comparable":
		return fmt.Sprintf("not comparable (%d)", c.rows)
	}
	flags := ""
	if c.unitGate {
		flags += "U"
	}
	if c.e2e {
		flags += "E"
	}
	n := "gate"
	if c.comparable > 0 {
		n = fmt.Sprintf("%d/%d", c.matching, c.comparable)
	}
	if c.state == "differs" {
		return "differs " + n + " " + flags
	}
	return "match " + n + " " + flags
}

func renderDoc(spec map[string]any, its *items, b *built) string {
	s := b.summary
	kinds := arr(spec["kinds"])
	var kindIDs []string
	labels := map[string]string{}
	for _, k := range kinds {
		ko := obj(k)
		kindIDs = append(kindIDs, str(ko["id"]))
		labels[str(ko["id"])] = str(ko["label"])
	}
	cells := map[[2]string]*outCell{}
	routeSet := map[string]bool{}
	for _, c := range b.cells {
		cells[[2]string{c.route, c.kind}] = c
		routeSet[c.route] = true
	}
	routes := sortedKeys(routeSet)
	special := func(r string) bool { return r == "unknown_path" || r == "other_routes" }
	sort.SliceStable(routes, func(i, j int) bool {
		if special(routes[i]) != special(routes[j]) {
			return !special(routes[i])
		}
		return routes[i] < routes[j]
	})
	i := func(k string) int { return s[k].(int) }
	f := func(k string) float64 { return s[k].(float64) }
	lines := []string{
		"---", "sidebar_label: Error Compatibility", "description: Which Loki error answers the proxy matches, route by route and error kind by error kind, and what checks them.", "---", "",
		"# Error Compatibility Coverage", "",
		"Generated by `conformance/scripts/error_registry.py` from the recorded answers of a real Loki, the error-layer gates and the registry. Do not edit by hand.", "",
		fmt.Sprintf("The answers are those of Grafana Loki %s, recorded over HTTP on %s. Every comparable row is replayed against the proxy by `TestLokiErrorAnswersReplay` ", s["recorded_loki"], s["recorded_on"]) +
			"(status, Content-Type, X-Content-Type-Options and body, byte for byte), and a live Loki is asked one representative row of every route, error kind and message by " +
			"`TestCompat_ErrorAnswersLikeLoki` on the end-to-end stack. Rows the proxy still answers differently are listed in " +
			"`conformance/registry/error-layer-known-differences.json`; that list may only shrink, and the replay test holds it equal to what the proxy really answers, " +
			"which is what makes the percentages below measured and not declared.", "",
		"## Scores", "",
		"| Score | Value | Meaning |", "|---|---|---|",
		fmt.Sprintf("| Errors that match Loki | %s (%d/%d) | recorded Loki answers the proxy reproduces exactly, of the rows that can be compared |", pct(f("match_ratio")), i("matching_rows"), i("comparable_rows")),
		fmt.Sprintf("| Matrix coverage | %s (%d/%d) | route x error kind cells with a recorded or documented Loki answer, a unit gate and an end-to-end comparison |", pct(f("coverage_ratio")), i("covered_cells"), i("cells")),
		fmt.Sprintf("| Cells that match | %d/%d | cells where every comparable row matches and no known leak remains |", i("cells_matching"), i("cells")),
		fmt.Sprintf("| Messages recorded | %d/%d | typed Loki messages (`internal/lokierr`) with at least one recorded answer; the rest have a documented reason |", i("messages_recorded"), i("messages")), "",
		fmt.Sprintf("%d recorded rows are not comparable (the recorded Loki ran with authentication disabled, or its answer depends on its own configuration) and are replayed but not counted.", i("not_comparable_rows")), "",
		"## Matrix", "",
		"Each cell shows whether the proxy matches (`match` or `differs`), the matching and comparable recorded rows, and the checks that cover it: `U` the proxy unit replay or error-layer gate, `E` the end-to-end comparison with Loki. `gate` means the answer is Loki's documented one for a failure that cannot be recorded for one request, held by the error-layer gate.", ""}
	var head []string
	for _, k := range kindIDs {
		head = append(head, labels[k])
	}
	lines = append(lines, "| Route | "+strings.Join(head, " | ")+" |", "|---|"+strings.Repeat("---|", len(kindIDs)))
	routeLabels := obj(spec["route_labels"])
	for _, route := range routes {
		label := "`" + route + "`"
		if v, ok := routeLabels[route]; ok {
			label = str(v)
		}
		var syms []string
		for _, k := range kindIDs {
			syms = append(syms, sym(cells[[2]string{route, k}]))
		}
		lines = append(lines, "| "+label+" | "+strings.Join(syms, " | ")+" |")
	}
	lines = append(lines, "", "Error kinds:", "")
	for _, k := range kinds {
		ko := obj(k)
		lines = append(lines, fmt.Sprintf("- **%s**: %s", str(ko["label"]), str(ko["about"])))
	}
	lines = append(lines, "", "## Order of Loki's checks", "")
	order := map[string][]string{}
	for _, id := range its.order {
		if it := its.byID[id]; it.hasStage {
			order[it.stage] = append(order[it.stage], id)
		}
	}
	stageRank := obj(spec["stage_rank"])
	rankKeys := orderedKeys(b.specText, "stage_rank")
	sort.SliceStable(rankKeys, func(a, c int) bool { return num(stageRank[rankKeys[a]]) < num(stageRank[rankKeys[c]]) })
	notes := obj(spec["stage_notes"])
	for _, stage := range rankKeys {
		_, inOrder := order[stage]
		note, hasNote := notes[stage]
		if inOrder && hasNote {
			var ids []string
			for _, id := range sortedUnique(order[stage]) {
				ids = append(ids, "`"+id+"`")
			}
			lines = append(lines, fmt.Sprintf("%s. **%s**: %s Messages: %s.", gfmt(num(stageRank[stage])), strings.ReplaceAll(stage, "_", " "), str(note), strings.Join(ids, ", ")))
		}
	}
	lines = append(lines, "", fmt.Sprintf("The order was observed by sending %d requests that carry two errors each to a real Loki (`internal/lokierr/testdata/loki_check_order.jsonl`) and is held in each message item.", i("check_order_rows")), "",
		"## Messages", "",
		"| Message | Status | Kind | Recorded rows | Match | State | Unit | End to end |", "|---|---:|---|---:|---:|---|---|---|")
	for _, id := range sortedKeys(its.byID) {
		it := its.byID[id]
		match := "-"
		if it.comparable > 0 {
			match = fmt.Sprintf("%d/%d", it.matching, it.comparable)
		}
		unit, e2e := strings.Join(it.unit, ", "), strings.Join(it.e2e, ", ")
		if unit == "" {
			unit = "-"
		}
		if e2e == "" {
			e2e = "-"
		}
		lines = append(lines, fmt.Sprintf("| `%s` | %d | %s | %d | %s | %s | %s | %s |", it.item, it.status, it.kind, len(it.rows), match, it.state, unit, e2e))
	}
	lines = append(lines, "", "A message with no recorded row carries the reason in its registry item (`conformance/registry/loki/errors/`).", "",
		"## Ratchets", "",
		"- `error-layer-known-differences.json`: the rows that still differ; its ceiling may only fall.",
		"- `error-layer-known-leaks.json`: the backend-failure cells that still leak; its ceiling may only fall.",
		"- `conformance/registry/baseline.json`: the two scores above may not drop, and `scripts/ci/check_conformance.py` fails when a message has no item, an item has neither a recorded answer nor a documented reason, or a matrix cell loses a check it had on the base branch. A re-recording that adds rows can lower a percentage without any regression: the recorder (`test/errorrecord`) only rewrites answers of existing rows.",
		"- The pull request quality report shows both scores for the base and the pull request and fails on a drop.", "",
		"## Regenerating", "",
		"```bash", "python3 conformance/scripts/error_registry.py        # items, matrix, scores and this page",
		"LVP_LOKI_ERROR_ANSWERS_UPDATE=1 go test ./internal/proxy -run TestLokiErrorAnswersReplay   # after a proxy change, the known differences",
		"go run ./test/errorrecord -loki http://localhost:13101   # re-record Loki's answers from a running stack", "```", "")
	return strings.Join(lines, "\n")
}

type output struct{ path, text string }

func (rp repo) outputs() ([]output, *built) {
	b := rp.build()
	var files []output
	index := map[string]int{}
	put := func(p, t string) {
		if n, ok := index[p]; ok {
			files[n].text = t
			return
		}
		index[p] = len(files)
		files = append(files, output{p, t})
	}
	for _, id := range b.items.order {
		it := b.items.byID[id]
		put(itemsDir+"/"+it.item+".yaml", itemYAML(it, b.spec))
	}
	names, heads := rp.statusHeads(b.items, b.rows)
	for _, name := range names {
		p := itemsDir + "/" + name
		current := rp.readText(p)
		tail := ""
		if n := strings.Index(current, statusHead); n >= 0 {
			tail = current[n+1:]
		}
		if tail != "" {
			put(p, heads[name]+"\n"+tail)
		} else {
			put(p, heads[name])
		}
	}
	put(outJSON, string(pyjson.Marshal(b.doc)))
	put(outDoc, renderDoc(b.spec, b.items, b))
	return files, b
}

func (rp repo) statusProblems() []string {
	var problems []string
	for _, name := range rp.listDir(itemsDir) {
		if strings.HasPrefix(name, "status-") && strings.Contains(rp.readText(itemsDir+"/"+name), "TODO") {
			problems = append(problems, fmt.Sprintf("%s/%s still holds TODO text: write what Loki answers for this status", itemsDir, name))
		}
	}
	return problems
}

func truthyKey(m map[string]any, k string) bool { return truthy(m[k]) }

func regressions(baseText string, b *built) []string {
	v, err := pyjson.Decode([]byte(baseText))
	if err != nil {
		panic(fatal(err.Error()))
	}
	base := obj(v)
	now := map[[2]string]*outCell{}
	for _, c := range b.cells {
		now[[2]string{c.route, c.kind}] = c
	}
	var out []string
	for _, cv := range arr(base["cells"]) {
		c := obj(cv)
		key := [2]string{str(c["route"]), str(c["kind"])}
		cur, ok := now[key]
		if !ok {
			out = append(out, fmt.Sprintf("cell %s x %s is gone", key[0], key[1]))
			continue
		}
		curFlags := map[string]bool{"recorded": cur.recorded, "unit_gate": cur.unitGate, "e2e": cur.e2e, "covered": cur.covered,
			"proxy_matches": cur.proxyMatches != nil && *cur.proxyMatches}
		for _, flag := range []string{"recorded", "proxy_matches", "unit_gate", "e2e", "covered"} {
			if truthyKey(c, flag) && !curFlags[flag] {
				out = append(out, fmt.Sprintf("cell %s x %s lost %s", key[0], key[1], flag))
			}
		}
	}
	baseSummary := obj(base["summary"])
	for _, name := range []string{"match_ratio", "coverage_ratio"} {
		nowV, baseV := b.summary[name].(float64), num(baseSummary[name])
		if nowV+1e-9 < baseV {
			out = append(out, fmt.Sprintf("%s fell from %.4f to %.4f (a re-recording that added rows can do this; "+
				"then accept the new baseline in conformance/registry/baseline.json with ratchet.py --accept)", name, baseV, nowV))
		}
	}
	return out
}

func (rp repo) run(check bool, baseText string, stdout, stderr io.Writer) int {
	files, b := rp.outputs()
	problems := append(append([]string(nil), b.problems...), rp.statusProblems()...)
	s := b.summary
	if check {
		for _, f := range files {
			if !rp.exists(f.path) || rp.readText(f.path) != f.text {
				problems = append(problems, fmt.Sprintf("%s is stale; run python3 %s", f.path, scriptsPath))
			}
		}
		known := map[string]bool{}
		for _, id := range b.items.order {
			known[itemsDir+"/"+b.items.byID[id].item+".yaml"] = true
		}
		for _, name := range rp.listDir(itemsDir) {
			p := itemsDir + "/" + name
			if (strings.HasPrefix(name, "msg-") || strings.HasPrefix(name, "unmapped-")) && !known[p] {
				problems = append(problems, fmt.Sprintf("%s is an item of no lokierr message or recorded Loki message; delete it", p))
			}
		}
		if baseText != "" {
			problems = append(problems, regressions(readBase(rp, baseText), b)...)
		}
		for _, p := range problems {
			_, _ = fmt.Fprintf(stdout, "error registry: %s\n", p)
		}
		if len(problems) == 0 {
			_, _ = fmt.Fprintf(stdout, "error registry: %d messages, %d cells (%d covered), %d/%d recorded answers match Loki\n",
				s["messages"], s["cells"], s["covered_cells"], s["matching_rows"], s["comparable_rows"])
			return 0
		}
		return 1
	}
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintf(stderr, "error registry: %s\n", p)
		}
		return 1
	}
	for _, f := range files {
		rp.writeText(f.path, f.text)
	}
	_, _ = fmt.Fprintf(stdout, "error registry: %d messages, %d items, %d cells (%d covered), %d/%d recorded answers match Loki\n",
		s["messages"], len(b.items.order), s["cells"], s["covered_cells"], s["matching_rows"], s["comparable_rows"])
	return 0
}

// readBase reads the base branch's coverage file: a path inside the repository or, as the conformance gate passes it,
// a temporary file next to nothing else; either way through a root opened on its directory.
func readBase(rp repo, p string) string {
	if !filepath.IsAbs(p) {
		return rp.readText(p)
	}
	root, err := os.OpenRoot(filepath.Dir(p))
	if err != nil {
		panic(fatal(err.Error()))
	}
	defer func() { _ = root.Close() }()
	return repo{root}.readText(filepath.Base(p))
}
