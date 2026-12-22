package errorregistry

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

type built struct {
	spec     map[string]any
	specText string
	items    *items
	doc      map[string]any
	cells    []*outCell
	problems []string
	messages map[string]*message
	rows     []*row
	summary  map[string]any
}

// checkOrder is per message its stage, who it beats and who beats it in the recorded combinations, and the problems
// for any recorded pair that contradicts the stage ranks.
func checkOrder(spec map[string]any, orderRows []*row) (wins, loses map[string]map[string]bool, evidence map[string][]string, problems []string) {
	wins, loses, evidence = map[string]map[string]bool{}, map[string]map[string]bool{}, map[string][]string{}
	prefixes := []string{"instant-metric-", "instant-bad-", "instant-", "labels-", "series-", "stats-", "volume-", "tail-up-", "tail-"}
	issueStage, messageStage := obj(spec["issue_stage"]), obj(spec["message_stage"])
	stageRank := func(route, stage string) float64 {
		if per, ok := obj(spec["route_stage_rank"])[route]; ok {
			if v, ok := obj(per)[stage]; ok {
				return num(v)
			}
		}
		return num(obj(spec["stage_rank"])[stage])
	}
	for _, r := range orderRows {
		_, after, _ := strings.Cut(str(r.raw["trigger"]), ":")
		tokens := strings.Split(after, "+")
		issues := strList(r.raw["issues"])
		var stages []string
		missing := false
		for n := 0; n < len(tokens) && n < len(issues); n++ {
			base := tokens[n]
			for _, prefix := range prefixes {
				if strings.HasPrefix(tokens[n], prefix) {
					base = tokens[n][len(prefix):]
					if prefix == "instant-bad-" {
						base = "bad-" + base
					}
					break
				}
			}
			v, ok := issueStage[base]
			if !ok {
				v, ok = messageStage[issues[n]]
			}
			if !ok || v == nil {
				missing = true
				stages = append(stages, "")
				continue
			}
			stages = append(stages, str(v))
		}
		if missing {
			continue
		}
		winner := str(r.raw["wins"])
		id := str(r.raw["id"])
		route := str(r.raw["route"])
		if !containsStr(issues, winner) {
			problems = append(problems, fmt.Sprintf("%s: the answer %s is none of the request's errors %s", id, pyRepr(winner), pyList(issues)))
			continue
		}
		winRank, first := 0.0, true
		for n, st := range stages {
			if issues[n] == winner {
				if rk := stageRank(route, st); first || rk < winRank {
					winRank, first = rk, false
				}
			}
		}
		for n, st := range stages {
			ident := issues[n]
			if ident == winner && stageRank(route, st) == winRank {
				continue
			}
			if stageRank(route, st) < winRank {
				problems = append(problems, fmt.Sprintf("%s: %s was answered before %s, which the stage ranks of %s put first", id, winner, ident, specPath))
			}
			if ident != winner {
				add(wins, winner, ident)
				add(loses, ident, winner)
			}
		}
		evidence[winner] = append(evidence[winner], id)
		for _, ident := range issues {
			if ident != winner {
				evidence[ident] = append(evidence[ident], id)
			}
		}
	}
	return wins, loses, evidence, problems
}

func pyList(l []string) string {
	parts := make([]string, len(l))
	for i, x := range l {
		parts[i] = pyRepr(x)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func add(m map[string]map[string]bool, k, v string) {
	if m[k] == nil {
		m[k] = map[string]bool{}
	}
	m[k][v] = true
}

func (rp repo) build() *built {
	b := &built{}
	b.specText = rp.readText(specPath)
	b.spec = obj(rp.loadJSON(specPath))
	spec := b.spec
	byConst, order := parseMessages(rp.readText(messagesGo), rp.readText(kindsGo))
	b.messages = map[string]*message{}
	for _, c := range order {
		if m := byConst[c]; m.ID != "none" {
			b.messages[m.ID] = m // the last message of an id wins, as in the script's dictionary
		}
	}
	header, rows := loadRows(rp, answersPath)
	_, orderRows := loadRows(rp, orderPath)
	knownText := rp.readText(knownDiffs)
	known := obj(rp.loadJSON(knownDiffs))
	knownRows := obj(known["rows"])
	limitMsgs := map[string]bool{}
	for id, m := range b.messages {
		if m.Kind == "limit" {
			limitMsgs[id] = true
		}
	}
	readRows(rows)
	var comparable []*row
	for _, r := range rows {
		if r.comparable {
			comparable = append(comparable, r)
		}
	}
	problems := knownProblems(knownText, rows, b.messages)
	for _, r := range rows {
		r.route = routeOf(r)
		r.kind = kindOf(r, spec, limitMsgs)
		r.item = r.msg
		if r.item == "" {
			if u := unmappedID(r, spec); u != "" {
				r.item = "unmapped-" + u
			}
		}
		_, differs := knownRows[r.id]
		r.matches = !differs
	}
	e2eRows := representativeRows(rows)
	outCells := b.cellsOf(rp, rows, e2eRows)
	wins, loses, evidence, orderProblems := checkOrder(spec, orderRows)
	problems = append(problems, orderProblems...)
	its, itemProblems := rp.buildItems(b, rows, e2eRows, wins, loses, evidence)
	problems = append(problems, itemProblems...)
	problems = append(problems, rp.specTestProblems(spec)...)
	b.doc, b.summary = buildDoc(spec, header, rows, comparable, outCells, b.messages, its, e2eRows, len(orderRows), known)
	b.items, b.cells, b.problems, b.rows = its, outCells, problems, rows
	return b
}

// readRows takes the fields the registry works with out of each recorded row.
func readRows(rows []*row) {
	for _, r := range rows {
		r.id = str(r.raw["id"])
		r.msg, _ = r.raw["msg"].(string)
		loki := obj(r.raw["loki"])
		r.status, r.body = integer(loki["status"]), str(loki["body"])
		r.ctype, _ = loki["content_type"].(string)
		r.nosniff = truthy(loki["nosniff"])
		_, nc := r.raw["not_comparable"]
		r.comparable = !nc
	}
}

// knownProblems is what is wrong with the known-differences file and with the messages the rows name.
func knownProblems(knownText string, rows []*row, messages map[string]*message) []string {
	rowIDs := map[string]bool{}
	for _, r := range rows {
		rowIDs[r.id] = true
	}
	var problems []string
	for _, rid := range orderedKeys(knownText, "rows") {
		if !rowIDs[rid] {
			problems = append(problems, fmt.Sprintf("%s: row %s is not a recorded row", knownDiffs, rid))
			continue
		}
		for _, r := range rows {
			if r.id == rid && !r.comparable {
				problems = append(problems, fmt.Sprintf("%s: row %s is not comparable, so it cannot differ", knownDiffs, rid))
				break
			}
		}
	}
	for _, r := range rows {
		if r.msg != "" {
			if _, ok := messages[r.msg]; !ok {
				problems = append(problems, fmt.Sprintf("%s: row %s names the unknown message %s", answersPath, r.id, pyRepr(r.msg)))
			}
		}
	}
	return problems
}

// representativeRows are the rows for the end-to-end run: the first comparable row of every route x kind x message.
func representativeRows(rows []*row) []string {
	sorted := append([]*row(nil), rows...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].id < sorted[j].id })
	var e2eRows []string
	reps := map[string]bool{}
	for _, r := range sorted {
		if !r.comparable || r.status == 101 {
			continue
		}
		it := r.item
		if it == "" {
			it = "-"
		}
		key := r.route + "\x00" + r.kind + "\x00" + it
		if !reps[key] {
			reps[key] = true
			e2eRows = append(e2eRows, r.id)
		}
	}
	return e2eRows
}

// cellsOf is the route x error kind matrix: the cells of the recorded rows and of the backend failure gates.
func (b *built) cellsOf(rp repo, rows []*row, e2eRows []string) []*outCell {
	spec := b.spec
	modes, gateRoutes, gateNames := rp.gateCells(spec)
	leaks := obj(obj(rp.loadJSON(knownLeaks))["leaks"])
	e2eBackend := obj(spec["e2e_backend"])
	cells := map[[2]string]*cellAcc{}
	cell := func(route, kind string) *cellAcc {
		k := [2]string{route, kind}
		if c, ok := cells[k]; ok {
			return c
		}
		c := &cellAcc{route: route, kind: kind, messages: map[string]bool{}, modes: map[string]*modeAcc{}}
		cells[k] = c
		return c
	}
	for route, kinds := range obj(spec["route_kinds"]) {
		list := strList(spec["all_kinds"])
		if s, ok := kinds.(string); !ok || s != "all" {
			list = strList(kinds)
		}
		for _, kind := range list {
			cell(route, kind)
		}
	}
	for _, r := range rows {
		c := cell(r.route, r.kind)
		c.rows = append(c.rows, r.id)
		if r.item != "" {
			c.messages[r.item] = true
		}
		if r.comparable {
			c.comparable++
			if r.matches {
				c.matching++
			} else {
				c.knownIDs = append(c.knownIDs, r.id)
			}
		}
	}
	for _, rid := range e2eRows {
		for _, r := range rows {
			if r.id == rid {
				c := cell(r.route, r.kind)
				c.e2eRows = append(c.e2eRows, rid)
				break
			}
		}
	}
	leakIDs := map[[2]string]map[string]bool{}
	modeKinds := obj(spec["gate_mode_kinds"])
	for _, name := range gateNames {
		route := gateRoutes[name]
		for _, mode := range modes {
			kind := str(modeKinds[mode])
			c := cell(route, kind)
			m, ok := c.modes[mode]
			if !ok {
				m = &modeAcc{}
				if cl, ok := obj(e2eBackend["cells"])[route]; ok {
					m.e2e = containsStr(strList(cl), mode)
				}
				c.modes[mode] = m
			}
			m.gateCells++
			if l, ok := leaks[name+" "+mode]; ok {
				for _, cs := range strList(l) {
					m.leaks = append(m.leaks, cs)
					k := [2]string{route, kind}
					if leakIDs[k] == nil {
						leakIDs[k] = map[string]bool{}
					}
					leakIDs[k][cs] = true
				}
			}
		}
	}
	for k, ids := range leakIDs {
		c := cell(k[0], k[1])
		c.knownIDs = append(c.knownIDs, sortedKeys(ids)...)
	}
	keys := make([][2]string, 0, len(cells))
	for k := range cells {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i][0] != keys[j][0] {
			return keys[i][0] < keys[j][0]
		}
		return keys[i][1] < keys[j][1]
	})
	var out []*outCell
	for _, k := range keys {
		out = append(out, b.finishCell(cells[k], spec))
	}
	return out
}

// buildItems is one item per message and per unmapped answer, with what the rows and the check order say about it.
func (rp repo) buildItems(b *built, rows []*row, e2eRows []string, wins, loses map[string]map[string]bool,
	evidence map[string][]string) (*items, []string) {
	spec := b.spec
	var problems []string
	its := &items{byID: map[string]*item{}}
	messageStage := obj(spec["message_stage"])
	for _, ident := range sortedKeys(b.messages) {
		m := b.messages[ident]
		its.set(ident, &item{id: ident, item: "msg-" + ident, source: "lokierr", kconst: m.Const, constructors: m.Constructors,
			templates: m.Templates, summary: m.Summary, kind: m.Kind, status: m.Status, shape: m.Shape})
	}
	for _, rr := range arr(spec["unmapped_messages"]) {
		rule := obj(rr)
		id := "unmapped-" + str(rule["id"])
		its.set(id, &item{id: id, item: id, source: "recorded", templates: []string{str(rule["template"])}, summary: str(rule["about"]),
			kind: "unmapped", status: integer(rule["status"]), shape: "route"})
	}
	var testText string
	noRecorded := obj(spec["no_recorded_answer"])
	for _, ident := range its.order {
		it := its.byID[ident]
		var mine []*row
		for _, r := range rows {
			if r.item == ident {
				mine = append(mine, r)
			}
		}
		fillFromRows(it, mine, e2eRows)
		if st, ok := messageStage[ident]; ok && st != nil {
			it.stage, it.hasStage = str(st), true
		}
		it.winsOver, it.losesTo = sortedKeys(wins[ident]), sortedKeys(loses[ident])
		it.orderRows = sortedUnique(evidence[ident])
		recorded := len(mine) > 0
		doc, documented := noRecorded[ident]
		_, isMessage := b.messages[ident]
		if isMessage && !recorded && !documented {
			problems = append(problems, fmt.Sprintf("message %s has no recorded Loki answer and no entry in no_recorded_answer of %s", ident, specPath))
		}
		if recorded && documented {
			problems = append(problems, fmt.Sprintf("message %s has recorded rows, so it must not be listed in no_recorded_answer of %s", ident, specPath))
		}
		if _, ok := messageStage[ident]; isMessage && !ok {
			problems = append(problems, fmt.Sprintf("message %s has no stage in message_stage of %s", ident, specPath))
		}
		fillCoverage(it, spec, recorded, documented, doc)
		if documented && isMessage {
			for _, t := range strList(obj(doc)["tests"]) {
				if !funcDefined(rp.proxyTestText(&testText), t) {
					problems = append(problems, fmt.Sprintf("message %s: the test %s named in no_recorded_answer does not exist", ident, t))
				}
			}
		}
	}
	for _, ident := range sortedKeys(b.messages) {
		if _, ok := its.byID[ident]; !ok {
			problems = append(problems, fmt.Sprintf("message %s has no item", ident))
		}
	}
	return its, problems
}

// fillFromRows records on an item what its recorded rows show.
func fillFromRows(it *item, mine []*row, e2eRows []string) {
	routes, shapes := map[string]bool{}, map[string]bool{}
	for _, r := range mine {
		it.rows = append(it.rows, r.id)
		if r.comparable {
			it.comparable++
			if r.matches {
				it.matching++
			} else {
				it.knownIDs = append(it.knownIDs, r.id)
			}
		}
		routes[r.route] = true
		ct := r.ctype
		if ct == "" {
			ct = "no Content-Type"
		}
		shape := fmt.Sprintf("%d %s", r.status, ct)
		if r.nosniff {
			shape += "; nosniff"
		}
		switch {
		case strings.HasSuffix(r.body, "\n"):
			shape += "; trailing newline"
		case r.body != "":
			shape += "; no trailing newline"
		default:
			shape += "; no body"
		}
		shapes[shape] = true
	}
	sort.Strings(it.rows)
	sort.Strings(it.knownIDs)
	it.routes, it.bodyShapes = sortedKeys(routes), sortedKeys(shapes)
	for _, rid := range e2eRows {
		if containsStr(it.rows, rid) {
			it.e2eRows = append(it.e2eRows, rid)
		}
	}
}

// fillCoverage sets the checks and the state of an item.
func fillCoverage(it *item, spec map[string]any, recorded, documented bool, doc any) {
	if it.comparable > 0 {
		it.unit = []string{str(spec["unit_gate_test"])}
	} else if documented {
		if t, ok := obj(doc)["tests"]; ok {
			it.unit = strList(t)
		}
	}
	if len(it.e2eRows) > 0 {
		it.e2e = []string{str(spec["e2e_test"])}
	}
	if documented {
		if r, ok := obj(doc)["reason"]; ok {
			it.reason = str(r)
		}
	}
	switch {
	case it.comparable > 0 && len(it.knownIDs) == 0:
		it.state = "matches"
	case it.comparable > 0:
		it.state = "differs"
	case recorded:
		it.state = "recorded-not-comparable"
	case documented:
		it.state = "documented"
	default:
		it.state = "gap"
	}
}

// specTestProblems checks that the tests and markers the spec names exist.
func (rp repo) specTestProblems(spec map[string]any) []string {
	var problems []string
	e2eBackend := obj(spec["e2e_backend"])
	e2eText := rp.readText("test/e2e-compat/error_layer_like_loki_test.go")
	test := str(e2eBackend["test"])
	if !funcDefined(e2eText, test) {
		problems = append(problems, fmt.Sprintf("the e2e test %s named in e2e_backend does not exist", test))
	}
	for _, marker := range strList(e2eBackend["markers"]) {
		if !strings.Contains(e2eText, `"`+marker+`"`) {
			problems = append(problems, fmt.Sprintf("%s has no subtest %s (e2e_backend.markers)", test, pyRepr(marker)))
		}
	}
	for _, pair := range [][2]string{{str(spec["e2e_test"]), "test/e2e-compat/error_answers_like_loki_test.go"},
		{str(spec["unit_gate_test"]), "internal/proxy/loki_error_answers_replay_test.go"}} {
		if !rp.exists(pair[1]) || !funcDefined(rp.readText(pair[1]), pair[0]) {
			problems = append(problems, fmt.Sprintf("the test %s named in the spec does not exist in %s", pair[0], pair[1]))
		}
	}
	return problems
}

// funcDefined is the script's re.search(rf"^func {name}\(", text, re.M); a plain name is searched for as text.
func funcDefined(text, name string) bool {
	if regexp.QuoteMeta(name) == name {
		lit := "func " + name + "("
		return strings.HasPrefix(text, lit) || strings.Contains(text, "\n"+lit)
	}
	re, err := regexp.Compile(`(?m)^func ` + name + `\(`)
	if err != nil {
		panic(fatal(err.Error()))
	}
	return re.MatchString(text)
}

func (b *built) finishCell(c *cellAcc, spec map[string]any) *outCell {
	backend := len(c.modes) > 0
	recorded := c.comparable > 0
	modeInfo := map[string]any{}
	anyLeak, anyE2E := false, false
	for _, name := range sortedKeys(c.modes) {
		v := c.modes[name]
		l := sortedUnique(v.leaks)
		if len(l) > 0 {
			anyLeak = true
		}
		if v.e2e {
			anyE2E = true
		}
		modeInfo[name] = map[string]any{"gate_cells": v.gateCells, "leaks": anyStrs(l), "e2e": v.e2e}
	}
	unit := recorded || backend
	e2e := len(c.e2eRows) > 0 || anyE2E
	reason := ""
	if !recorded && backend {
		reason = str(spec["backend_cells_reason"])
	} else if !recorded && c.kind == "tenant" && len(c.rows) > 0 {
		reason = str(spec["tenant_cells_reason"])
	}
	var matches *bool
	set := func(v bool) { matches = &v }
	switch {
	case recorded && backend:
		set(c.matching == c.comparable && !anyLeak)
	case recorded:
		set(c.matching == c.comparable)
	case backend:
		set(!anyLeak)
	}
	covered := (recorded || reason != "") && unit && e2e && (recorded || backend)
	state := "gap"
	switch {
	case (recorded || backend) && matches != nil:
		state = "differs"
		if *matches {
			state = "match"
		}
	case len(c.rows) > 0:
		state = "not-comparable"
	}
	return &outCell{route: c.route, kind: c.kind, state: state, recorded: recorded, comparable: c.comparable, matching: c.matching,
		rows: len(c.rows), proxyMatches: matches, unitGate: unit, e2e: e2e, covered: covered, knownIDs: sortedUnique(c.knownIDs),
		messages: sortedKeys(c.messages), e2eRows: nilToEmpty(c.e2eRows), modes: modeInfo, reason: reason}
}

func nilToEmpty(l []string) []string {
	if l == nil {
		return []string{}
	}
	return l
}

func buildDoc(spec map[string]any, header string, rows, comparable []*row, cells []*outCell, messages map[string]*message, its *items,
	e2eRows []string, orderRows int, known map[string]any) (map[string]any, map[string]any) {
	match := 0
	for _, r := range comparable {
		if r.matches {
			match++
		}
	}
	covered, matching, recorded, e2e := 0, 0, 0, 0
	for _, c := range cells {
		if c.covered {
			covered++
		}
		if c.proxyMatches != nil && *c.proxyMatches {
			matching++
		}
		if c.recorded {
			recorded++
		}
		if c.e2e {
			e2e++
		}
	}
	mrec, mdoc, unmapped := 0, 0, 0
	for id := range messages {
		if len(its.byID[id].rows) > 0 {
			mrec++
		}
		if its.byID[id].state == "documented" {
			mdoc++
		}
	}
	for _, id := range its.order {
		if strings.HasPrefix(id, "unmapped-") {
			unmapped++
		}
	}
	matchRatio, coverRatio := 0.0, 0.0
	if len(comparable) > 0 {
		matchRatio = ratio(float64(match) / float64(len(comparable)))
	}
	if len(cells) > 0 {
		coverRatio = ratio(float64(covered) / float64(len(cells)))
	}
	loki, on := "", ""
	if m := versionRe.FindStringSubmatch(header); m != nil {
		loki = m[1]
	}
	if m := recordedRe.FindStringSubmatch(header); m != nil {
		on = m[1]
	}
	summary := map[string]any{
		"recorded_rows": len(rows), "comparable_rows": len(comparable), "matching_rows": match, "differing_rows": len(comparable) - match,
		"not_comparable_rows": len(rows) - len(comparable), "match_ratio": matchRatio,
		"cells": len(cells), "covered_cells": covered, "coverage_ratio": coverRatio, "cells_matching": matching,
		"cells_recorded": recorded, "cells_e2e": e2e, "messages": len(messages), "messages_recorded": mrec,
		"messages_documented": mdoc, "unmapped_items": unmapped, "e2e_rows": len(e2eRows), "check_order_rows": orderRows,
		"recorded_loki": loki, "recorded_on": on,
	}
	cellMaps := make([]any, len(cells))
	for i, c := range cells {
		cellMaps[i] = c.toMap()
	}
	msgs := map[string]any{}
	for _, id := range its.order {
		it := its.byID[id]
		var stage any
		if it.hasStage {
			stage = it.stage
		}
		msgs[id] = map[string]any{"item": it.item, "source": it.source, "kind": it.kind, "status": it.status, "state": it.state,
			"rows": anyStrs(nilToEmpty(it.rows)), "comparable_rows": it.comparable, "matching_rows": it.matching,
			"routes": anyStrs(nilToEmpty(it.routes)), "e2e_rows": anyStrs(nilToEmpty(it.e2eRows)), "stage": stage}
	}
	doc := map[string]any{
		"description": "Generated by conformance/scripts/error_registry.py. Do not edit. The error compatibility matrix: every route x error kind with whether Loki's answer is recorded, whether the proxy matches it, the unit gate and the end-to-end comparison that cover it, and the known differences; the items for every Loki error message; the scores.",
		"summary":     summary, "kinds": spec["kinds"], "cells": cellMaps, "messages": msgs, "e2e_rows": anyStrs(e2eRows),
		"known_differences": map[string]any{"rows": len(obj(known["rows"])), "ceiling": known["ceiling"]},
	}
	return doc, summary
}
