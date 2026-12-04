package proxy

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// The log sites guard: every line body and every key a log site of this package writes is in the table of
// docs/logging.md, every key is a flat, scalar-valued, lower-case name (dotted OpenTelemetry style or snake_case),
// and a query is logged only through a redaction helper, or at a site that is listed here. It follows the pattern
// of TestErrorLayerSites: the sites are read from the source, so a new line or key that is not in the docs table
// fails the test, with the text to add.

var logDocPath = filepath.Join("..", "..", "docs", "logging.md")

// logKeyStyle is a key's shape: lower case words joined by "_", and groups joined by ".".
var logKeyStyle = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$`)

// logQueryKey names the keys that hold a query's text.
var logQueryKey = regexp.MustCompile(`(^|\.)(query|logql|logsql|expr)$`)

// logQueryHelpers are the calls that make a query safe to log: its hash and length, or its text cut to a bound.
var logQueryHelpers = map[string]bool{"redactQuery": true, "truncateQuery": true, "slowQueryText": true, "redactedQueryForLog": true}

// rawQueryLogSites are the log sites that write a query's text on purpose, as file:key (a count). Each is a line the
// docs table says carries text (request: its first 200 bytes; slow lines: up to 8 KB, -slow-query-log-raw-queries).
// A new site is not added here to pass the test: log the query through a helper in logQueryHelpers.
var rawQueryLogSites = map[string]int{
	"slow_query_log.go:loki.query": 1, // the slow line: its text, capped at 8 KB, or its hash with -slow-query-log-raw-queries=false
	"delete_api.go:query":          1, // the DELETE audit line
	"../cache/warmer.go:query":     1, // a cache warm error
}

// logKeyTables are the variables that hold a line's key names as interface values (every element is a key).
var logKeyTables = map[string]bool{"flowInventoryNames": true, "inventorySlowNames": true}

type logSites struct {
	messages map[string]string   // message -> file
	levels   map[string]string   // message -> level (info, warn, error, debug, or the level expression of a Log call)
	keys     map[string][]string // key -> files
	rawQuery map[string]int      // file:key -> count of a query key written without a helper
	badStyle []string
}

func (s *logSites) addKey(file, key string) {
	s.keys[key] = append(s.keys[key], file)
	if !logKeyStyle.MatchString(key) {
		s.badStyle = append(s.badStyle, file+": "+key)
	}
}

func stringLit(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	v, err := strconv.Unquote(lit.Value)
	return v, err == nil
}

func exprText(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return exprText(x.X) + "." + x.Sel.Name
	case *ast.CallExpr:
		return exprText(x.Fun) + "()"
	}
	return ""
}

// helperCall reports whether a value is a call of a redaction helper.
func helperCall(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch f := call.Fun.(type) {
	case *ast.Ident:
		return logQueryHelpers[f.Name]
	case *ast.SelectorExpr:
		return logQueryHelpers[f.Sel.Name]
	}
	return false
}

// pairs reads key, value arguments from args[from:] and adds each literal key.
func (s *logSites) pairs(file string, args []ast.Expr, from int) {
	for i := from; i < len(args); i += 2 {
		key, ok := stringLit(args[i])
		if !ok {
			continue
		}
		s.addKey(file, key)
		if logQueryKey.MatchString(key) && i+1 < len(args) && !helperCall(args[i+1]) {
			s.rawQuery[file+":"+key]++
		}
	}
}

func isAttrsName(name string) bool { return strings.Contains(strings.ToLower(name), "attrs") }

func scanLogSites(t *testing.T, dirs ...string) *logSites {
	t.Helper()
	s := &logSites{messages: map[string]string{}, levels: map[string]string{}, keys: map[string][]string{}, rawQuery: map[string]int{}}
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			f, err := parser.ParseFile(token.NewFileSet(), path, src, 0)
			if err != nil {
				t.Fatal(err)
			}
			name := filepath.ToSlash(path)
			ast.Inspect(f, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.CallExpr:
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok {
						recv := exprText(sel.X)
						isLogger := recv == "log" || recv == "logger" || strings.HasSuffix(recv, ".log")
						switch {
						case isLogger && (sel.Sel.Name == "Info" || sel.Sel.Name == "Warn" || sel.Sel.Name == "Error" || sel.Sel.Name == "Debug") && len(x.Args) > 0:
							if msg, ok := stringLit(x.Args[0]); ok {
								s.messages[msg], s.levels[msg] = name, strings.ToLower(sel.Sel.Name)
								s.pairs(name, x.Args, 1)
							}
						case isLogger && sel.Sel.Name == "Log" && len(x.Args) > 2:
							if msg, ok := stringLit(x.Args[2]); ok {
								s.messages[msg], s.levels[msg] = name, exprText(x.Args[1])
							}
							s.pairs(name, x.Args, 3)
						}
					}
					if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "append" && len(x.Args) > 1 {
						if first, ok := x.Args[0].(*ast.Ident); ok && isAttrsName(first.Name) {
							s.pairs(name, x.Args, 1)
						}
					}
				case *ast.FuncDecl:
					// A function that makes a line's attributes: its returned literal is a key, value list.
					if x.Body != nil && isAttrsName(x.Name.Name) {
						ast.Inspect(x.Body, func(m ast.Node) bool {
							if ret, ok := m.(*ast.ReturnStmt); ok {
								for _, r := range ret.Results {
									if lit, ok := r.(*ast.CompositeLit); ok {
										s.pairs(name, lit.Elts, 0)
									}
								}
							}
							return true
						})
					}
				case *ast.ValueSpec:
					// A table of key names held as interface values (every element is a key).
					for i, id := range x.Names {
						if i < len(x.Values) && logKeyTables[id.Name] {
							if lit, ok := x.Values[i].(*ast.CompositeLit); ok {
								for _, e := range lit.Elts {
									if key, ok := stringLit(e); ok {
										s.addKey(name, key)
									}
								}
							}
						}
					}
				case *ast.AssignStmt:
					for i, rhs := range x.Rhs {
						lit, ok := rhs.(*ast.CompositeLit)
						if !ok || i >= len(x.Lhs) {
							continue
						}
						if id, ok := x.Lhs[i].(*ast.Ident); ok && isAttrsName(id.Name) {
							s.pairs(name, lit.Elts, 0)
						}
					}
				}
				return true
			})
		}
	}
	return s
}

var docBacktick = regexp.MustCompile("`([^`]+)`")

// logDocCells returns the backticked names in the first cell of every table row of docs/logging.md: the line
// bodies of its tables and the keys of its key index. A mention in prose is not a row.
func logDocCells(t *testing.T) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(logDocPath)
	if err != nil {
		t.Fatalf("the log docs page is missing: %v", err)
	}
	cells := map[string]bool{}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "| `") {
			continue
		}
		first, _, _ := strings.Cut(strings.TrimPrefix(line, "| "), " | ")
		for _, m := range docBacktick.FindAllStringSubmatch(first, -1) {
			cells[m[1]] = true
		}
	}
	return cells
}

func logSiteDirs() []string {
	return []string{".", filepath.Join("..", "cache"), filepath.Join("..", "middleware"), filepath.Join("..", "observability")}
}

// Every line body a log site writes is in docs/logging.md, as a backticked table cell.
// conformance: observability-slow-query-log
func TestLogSitesLineBodiesAreInTheDocs(t *testing.T) {
	doc := logDocCells(t)
	sites := scanLogSites(t, logSiteDirs()...)
	var missing []string
	for msg, file := range sites.messages {
		if !doc[msg] {
			missing = append(missing, fmt.Sprintf("| `%s` | (level) | (when) | (sampled or not, flag) | (keys) | (OTel convention)   <- %s", msg, file))
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("%d log line bodies are not in docs/logging.md; add a row to the table of log lines for each:\n%s", len(missing), strings.Join(missing, "\n"))
	}
}

// Every key a log site writes is in docs/logging.md (the key index) and has a flat, lower-case, dotted or
// snake_case name. A key is a scalar: a value that is a slice, a map or a struct is flattened first (the one
// exception, proxy.steps, is the documented trace of a slow request).
// conformance: observability-slow-query-log
func TestLogSitesKeysAreInTheDocsAndFlat(t *testing.T) {
	doc := logDocCells(t)
	sites := scanLogSites(t, logSiteDirs()...)
	if len(sites.badStyle) > 0 {
		sort.Strings(sites.badStyle)
		t.Fatalf("log keys that are not lower case snake_case or dotted names:\n%s", strings.Join(sites.badStyle, "\n"))
	}
	var missing []string
	for key, files := range sites.keys {
		if !doc[key] {
			sort.Strings(files)
			missing = append(missing, fmt.Sprintf("| `%s` | (lines) | (OTel convention)   <- %s", key, files[0]))
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("%d log keys are not in docs/logging.md; add a row to the key index for each:\n%s", len(missing), strings.Join(missing, "\n"))
	}
}

// A query is logged through a redaction helper, or at a site this test lists: no new line writes a raw query.
// conformance: observability-slow-query-log
func TestLogSitesWriteNoRawQuery(t *testing.T) {
	sites := scanLogSites(t, logSiteDirs()...)
	var bad []string
	for site, n := range sites.rawQuery {
		if rawQueryLogSites[site] != n {
			bad = append(bad, fmt.Sprintf("%s: %d site(s) write a query without redactQuery or truncateQuery (listed: %d)", site, n, rawQueryLogSites[site]))
		}
	}
	for site, n := range rawQueryLogSites {
		if sites.rawQuery[site] != n {
			bad = append(bad, fmt.Sprintf("%s: listed %d, found %d: update rawQueryLogSites", site, n, sites.rawQuery[site]))
		}
	}
	sort.Strings(bad)
	if len(bad) > 0 {
		t.Fatalf("raw query text in a log line:\n%s", strings.Join(bad, "\n"))
	}
}

// The scanner reads the sites it must: a literal message and keys of a call, of a Log call, of an append to an
// attribute list and of an attribute list literal; a helper call makes a query safe.
// conformance: observability-slow-query-log
func TestLogSiteScannerReadsTheForms(t *testing.T) {
	dir := t.TempDir()
	src := `package x
func f() {
	p.log.Info("a_line", "k.one", 1, "query", redactQuery(q))
	p.log.Log(ctx, lvl, "b_line", "k_two", 2, "vl.query", q)
	attrs := []any{"k_three", 3}
	attrs = append(attrs, "K_Bad", 4)
}
`
	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	s := scanLogSites(t, dir)
	for _, k := range []string{"k.one", "query", "k_two", "vl.query", "k_three", "K_Bad"} {
		if len(s.keys[k]) == 0 {
			t.Errorf("key %q not read", k)
		}
	}
	if len(s.messages) != 2 || len(s.badStyle) != 1 || len(s.rawQuery) != 1 {
		t.Fatalf("messages %v, bad style %v, raw query %v", s.messages, s.badStyle, s.rawQuery)
	}
}
