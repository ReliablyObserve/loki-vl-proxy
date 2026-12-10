package querycorpus_test

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// The oracle tests that run only by hand.
//
// A test that skips without LVP_RUN_ORACLES=1 runs the live Loki or VictoriaLogs oracles (a heavy build, no stack).
// It guards nothing until a workflow runs it, so every such test is either named in a workflow (the PR quality
// report, the query-corpus workflow, the daily performance workflow) or listed in
// conformance/registry/oracle-tests.json under local_only with the reason it cannot run there. The list may only
// shrink: a test that is listed and no longer skips, or is named by a workflow now, fails until it is dropped from
// the list; a test that skips and is neither named nor listed fails.
//
// Tests that skip only when -short is set and CI is not (the recorded-answer replays) run in CI and are not
// counted; neither are the sites that read the variable to record answers (== "1").

const oracleTestsPath = "../../conformance/registry/oracle-tests.json"

type oracleTestList struct {
	LocalOnly []struct {
		Test   string `json:"test"`
		Reason string `json:"reason"`
	} `json:"local_only"`
}

// oracleSkippingTests are the top-level tests (package-relative file, name) whose body skips when
// LVP_RUN_ORACLES is not "1" (the whole condition, or one operand of an ||).
func oracleSkippingTests(t *testing.T) map[string]string {
	t.Helper()
	root := filepath.Join("..", "..")
	out := map[string]string{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules", "vendor", "website":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return nil
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil || !strings.HasPrefix(fn.Name.Name, "Test") {
				continue
			}
			if skipsWithoutOracles(fn.Body) {
				out[fn.Name.Name] = strings.TrimPrefix(filepath.ToSlash(path), "../../")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// skipsWithoutOracles is whether a function body has a top-level statement that skips the test when
// LVP_RUN_ORACLES is not "1".
func skipsWithoutOracles(body *ast.BlockStmt) bool {
	for _, stmt := range body.List {
		ifs, ok := stmt.(*ast.IfStmt)
		if !ok || !oracleNotSet(ifs.Cond) {
			continue
		}
		skips := false
		ast.Inspect(ifs.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && strings.HasPrefix(sel.Sel.Name, "Skip") {
					skips = true
				}
			}
			return !skips
		})
		if skips {
			return true
		}
	}
	return false
}

// oracleNotSet is whether a condition holds when LVP_RUN_ORACLES is not "1": the comparison alone or an operand of
// a ||. An && with the comparison (-short and not CI) skips only on a laptop, so it does not count.
func oracleNotSet(e ast.Expr) bool {
	switch v := e.(type) {
	case *ast.ParenExpr:
		return oracleNotSet(v.X)
	case *ast.BinaryExpr:
		switch v.Op {
		case token.LOR:
			return oracleNotSet(v.X) || oracleNotSet(v.Y)
		case token.NEQ:
			call, ok := v.X.(*ast.CallExpr)
			lit, ok2 := v.Y.(*ast.BasicLit)
			if !ok || !ok2 || lit.Value != `"1"` || len(call.Args) != 1 {
				return false
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			arg, ok2 := call.Args[0].(*ast.BasicLit)
			return ok && ok2 && sel.Sel.Name == "Getenv" && arg.Value == `"LVP_RUN_ORACLES"`
		}
	}
	return false
}

// workflowTestNames are the identifiers that start with Test in the workflow files.
func workflowTestNames(t *testing.T) map[string]bool {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", ".github", "workflows", "*.y*ml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no workflow files: %v", err)
	}
	re := regexp.MustCompile(`\bTest[A-Za-z0-9_]+`)
	names := map[string]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllString(string(b), -1) {
			names[m] = true
		}
	}
	return names
}

// TestOracleTestsRunInCIOrAreListed holds every test that skips without LVP_RUN_ORACLES=1 to a workflow or to the
// local-only list, and the list to the tests that still need it.
//
// conformance: architecture-syntax-package-layering
func TestOracleTestsRunInCIOrAreListed(t *testing.T) {
	skipping := oracleSkippingTests(t)
	if len(skipping) < 20 {
		t.Fatalf("%d tests found that skip without LVP_RUN_ORACLES=1, expected many more: the scan is broken", len(skipping))
	}
	b, err := os.ReadFile(oracleTestsPath)
	if err != nil {
		t.Fatal(err)
	}
	var list oracleTestList
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, e := range list.LocalOnly {
		if e.Reason == "" {
			t.Errorf("%s is listed local-only without a reason", e.Test)
		}
		if listed[e.Test] {
			t.Errorf("%s is listed twice", e.Test)
		}
		listed[e.Test] = true
	}
	inWorkflow := workflowTestNames(t)
	var names []string
	for name := range skipping {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		switch {
		case inWorkflow[name] && listed[name]:
			t.Errorf("%s runs in a workflow: drop it from the local-only list in %s", name, strings.TrimPrefix(oracleTestsPath, "../../"))
		case !inWorkflow[name] && !listed[name]:
			t.Errorf("%s (%s) skips without LVP_RUN_ORACLES=1 and no workflow runs it: add it to a workflow's -run list, or to local_only in %s with the reason",
				name, skipping[name], strings.TrimPrefix(oracleTestsPath, "../../"))
		}
	}
	for name := range listed {
		if _, ok := skipping[name]; !ok {
			t.Errorf("%s is listed local-only but no longer skips without LVP_RUN_ORACLES=1: drop it from the list", name)
		}
	}
}

// TestOracleTestScanSeesASkip holds the scan to the two forms it must read, and to the one it must not.
//
// conformance: architecture-syntax-package-layering
func TestOracleTestScanSeesASkip(t *testing.T) {
	parse := func(src string) *ast.BlockStmt {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", "package x\nfunc F(t T) {\n"+src+"\n}", 0)
		if err != nil {
			t.Fatal(err)
		}
		return f.Decls[0].(*ast.FuncDecl).Body
	}
	for src, want := range map[string]bool{
		`if os.Getenv("LVP_RUN_ORACLES") != "1" { t.Skip("x") }`:                                             true,
		`if corpus == "" || os.Getenv("LVP_RUN_ORACLES") != "1" { t.Skip("x") }`:                             true,
		`if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" { t.Skip("x") }`: false,
		`if os.Getenv("LVP_RUN_ORACLES") == "1" { record() }`:                                                false,
		`if os.Getenv("LVP_RUN_ORACLES") != "1" { return }`:                                                  false,
	} {
		if got := skipsWithoutOracles(parse(src)); got != want {
			t.Errorf("%s: %v, want %v", src, got, want)
		}
	}
}
