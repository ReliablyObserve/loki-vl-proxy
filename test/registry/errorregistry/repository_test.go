package errorregistry

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

// These tests hold the registry to the repository itself (what the script's unit tests did): the generated files
// are current, every message has an item, the scores follow the rows.

func repoRoot(t *testing.T) repo {
	t.Helper()
	root, err := os.OpenRoot("../../..")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return repo{root}
}

// conformance: quality/error-registry-go, error-registry-report
func TestGoExpressionsRenderAsTemplates(t *testing.T) {
	texts := map[string]string{"textFixed": "fixed text"}
	for expr, want := range map[string]string{
		`"a"+name+"b"`: "a<name>b",
		`"cannot parse "+strconv.Quote(raw)+" to a valid duration"`: `cannot parse "<raw>" to a valid duration`,
		`"n="+strconv.Itoa(limit)`:                                  "n=<limit>",
		"textFixed":                                                 "fixed text",
		"err.Error()":                                               "<err>",
		`"limit: "+FormatDuration(limit)+")"`:                       "limit: <limit>)",
		`"x"+d.String()`:                                            "x<d>",
	} {
		if got, ok := templateOf(expr, texts); !ok || got != want {
			t.Errorf("%s: got %q (%v), want %q", expr, got, ok, want)
		}
	}
	for _, expr := range []string{"b.String(1, 2)", "fmt.Sprintf(x)"} {
		if got, ok := templateOf(expr, texts); ok {
			t.Errorf("%s has the template %q, want none", expr, got)
		}
	}
}

// conformance: quality/error-registry-go, error-registry-report
func TestEveryTypedMessageIsParsedWithItsConstructorAndStatus(t *testing.T) {
	rp := repoRoot(t)
	goText := rp.readText(messagesGo)
	msgs, _ := parseMessages(goText, rp.readText(kindsGo))
	if want := len(regexp.MustCompile(`(?m)^\s*Msg\w+:\s*\{"`).FindAllString(goText, -1)); len(msgs) != want {
		t.Fatalf("%d messages parsed, %d in the source", len(msgs), want)
	}
	byID := map[string]*message{}
	for _, m := range msgs {
		byID[m.ID] = m
		if len(m.Constructors) == 0 {
			t.Errorf("%s has no constructor", m.ID)
		}
	}
	for id, status := range map[string]int{"step-not-positive": 400, "canceled": 499, "method-not-allowed": 405, "limit-index-series": 500} {
		if byID[id].Status != status {
			t.Errorf("%s: status %d, want %d", id, byID[id].Status, status)
		}
	}
	if byID["method-not-allowed"].Shape != "bodyless" {
		t.Errorf("method-not-allowed shape %q", byID["method-not-allowed"].Shape)
	}
	if got := byID["param-number"].Constructors; len(got) != 1 || got[0] != "ParamNumber" {
		t.Errorf("param-number constructors %v", got)
	}
	if !contains(byID["param-number"].Templates, "could not parse '<name>' parameter: <err>") {
		t.Errorf("param-number templates %v", byID["param-number"].Templates)
	}
	if !contains(byID["parse"].Templates, "parse error : <detail>") {
		t.Errorf("parse templates %v", byID["parse"].Templates)
	}
}

// conformance: quality/error-registry-go, error-registry-report
func TestEveryRecordedBodyFitsTheTemplateOfItsMessage(t *testing.T) {
	rp := repoRoot(t)
	msgs, _ := parseMessages(rp.readText(messagesGo), rp.readText(kindsGo))
	byID := map[string]*message{}
	for _, m := range msgs {
		byID[m.ID] = m
	}
	_, rows := loadRows(rp, answersPath)
	placeholder := regexp.MustCompile(`<[A-Za-z0-9_]+>`)
	checked := 0
	for _, r := range rows {
		msg, _ := r.raw["msg"].(string)
		m := byID[msg]
		if m == nil || len(m.Templates) == 0 {
			continue
		}
		body := strings.TrimRight(str(obj(r.raw["loki"])["body"]), "\n")
		ok := false
		for _, tpl := range m.Templates {
			re := regexp.MustCompile(`(?s)\A(?:` + placeholder.ReplaceAllString(regexp.QuoteMeta(tpl), ".*") + `)\z`)
			if re.MatchString(body) {
				ok = true
				break
			}
		}
		if !ok {
			t.Errorf("%s (%s): %q fits none of %v", str(r.raw["id"]), m.ID, body, m.Templates)
		}
		checked++
	}
	if checked <= 150 {
		t.Fatalf("only %d rows checked", checked)
	}
}

// conformance: quality/error-registry-go, error-registry-report
func TestTheCommittedOutputsAreWhatTheGeneratorWrites(t *testing.T) {
	rp := repoRoot(t)
	files, b := rp.outputs()
	if len(b.problems) > 0 || len(rp.statusProblems()) > 0 {
		t.Fatalf("problems: %v %v", b.problems, rp.statusProblems())
	}
	for _, f := range files {
		if rp.readText(f.path) != f.text {
			t.Errorf("%s is stale; run go run ./test/registry/cmd/errorregistry", f.path)
		}
	}
}

// conformance: quality/error-registry-go, error-registry-report
func TestEveryMessageHasExactlyOneItemAndNoItemIsOrphaned(t *testing.T) {
	rp := repoRoot(t)
	_, b := rp.outputs()
	onDisk := map[string]bool{}
	for _, n := range rp.listDir(itemsDir) {
		if strings.HasPrefix(n, "msg-") && strings.HasSuffix(n, ".yaml") {
			onDisk[n[len("msg-"):len(n)-len(".yaml")]] = true
		}
	}
	ids := map[string]bool{}
	for id := range b.messages {
		ids[id] = true
		if !onDisk[id] {
			t.Errorf("message %s has no item file", id)
		}
	}
	for id := range onDisk {
		if !ids[id] {
			t.Errorf("item msg-%s is orphaned", id)
		}
	}
	for _, id := range b.items.order {
		it := b.items.byID[id]
		switch it.state {
		case "matches", "differs", "documented", "recorded-not-comparable":
		default:
			t.Errorf("%s is in state %q", id, it.state)
		}
	}
}

// conformance: quality/error-registry-go, error-registry-report
func TestScoresFollowTheRecordedRowsAndTheKnownDifferences(t *testing.T) {
	rp := repoRoot(t)
	_, b := rp.outputs()
	s := b.summary
	var known struct {
		Rows map[string]any `json:"rows"`
	}
	if err := json.Unmarshal([]byte(rp.readText(knownDiffs)), &known); err != nil {
		t.Fatal(err)
	}
	if s["matching_rows"].(int) != s["comparable_rows"].(int)-len(known.Rows) {
		t.Errorf("matching %v, comparable %v, known %d", s["matching_rows"], s["comparable_rows"], len(known.Rows))
	}
	if s["match_ratio"].(float64) != ratio(float64(s["matching_rows"].(int))/float64(s["comparable_rows"].(int))) {
		t.Errorf("match ratio %v", s["match_ratio"])
	}
	if s["coverage_ratio"].(float64) != ratio(float64(s["covered_cells"].(int))/float64(s["cells"].(int))) {
		t.Errorf("coverage ratio %v", s["coverage_ratio"])
	}
	if s["cells"].(int) != len(b.cells) {
		t.Errorf("cells %v, %d in the matrix", s["cells"], len(b.cells))
	}
	ids := map[string]bool{}
	for _, r := range b.rows {
		ids[r.id] = true
	}
	for _, rid := range b.doc["e2e_rows"].([]any) {
		if !ids[rid.(string)] {
			t.Errorf("e2e row %v is not recorded", rid)
		}
	}
}

// conformance: quality/error-registry-go, error-registry-report
func TestACellIsCoveredOnlyWithAUnitGateAndAnE2ECheck(t *testing.T) {
	rp := repoRoot(t)
	_, b := rp.outputs()
	tenantCovered := true
	for _, c := range b.cells {
		if c.covered && (!c.unitGate || !c.e2e || (!c.recorded && c.reason == "")) {
			t.Errorf("cell %s x %s is covered without its checks", c.route, c.kind)
		}
		if c.kind == "tenant" && c.route == "query_range" {
			tenantCovered = c.covered
		}
	}
	if tenantCovered {
		t.Error("tenant answers are not recorded, so the cell may not count as covered")
	}
}
