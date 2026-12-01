package proxy

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A name added to a set taken for a prefix, or to the walk's own set after the
// copy was taken, never shows in the other, whichever of the two adds first.
//
// conformance: profiles/stage-field-exposure
func TestExposedNamesAddsNeverShowInAnotherSet(t *testing.T) {
	list := func(s exposedNames) string {
		var names []string
		for name := range namesIn(s) {
			names = append(names, name)
		}
		sort.Strings(names)
		if len(names) != s.n {
			t.Fatalf("set of size %d holds %v", s.n, names)
		}
		return strings.Join(names, ",")
	}
	check := func(step string, want string, s exposedNames) {
		t.Helper()
		if got := list(s); got != want {
			t.Errorf("%s: %q, want %q", step, got, want)
		}
	}
	for _, viewFirst := range []bool{true, false} {
		var running exposedNames
		running.add("a")
		early := running
		running.add("b")
		late, twin := running, running
		if viewFirst {
			early.add("x")
			late.add("y")
			twin.add("z")
			running.add("c")
		} else {
			running.add("c")
			early.add("x")
			late.add("y")
			twin.add("z")
		}
		// A name the walk added after the view was taken is not in the view,
		// and the view can add it itself.
		check("early", "a,x", early)
		early.add("c")
		check("early", "a,c,x", early)
		check("late", "a,b,y", late)
		check("twin", "a,b,z", twin)
		check("running", "a,b,c", running)
		running.add("y")
		check("running", "a,b,c,y", running)
		check("late", "a,b,y", late)
		check("twin", "a,b,z", twin)
	}
}

// keepStageNames reads the names of an earlier keep and never writes into
// them: a snapshot shares that map.
//
// conformance: profiles/stage-field-exposure
func TestKeepStageNamesLeavesPriorUnchanged(t *testing.T) {
	prior := map[string]bool{"a": true, "b": false}
	for _, stage := range mustPipeline(t, `{app="x"} | keep a, c, b="1"`) {
		got := keepStageNames(stage.(*logqlpkg.KeepStage), prior)
		got["written"] = true
	}
	if want := map[string]bool{"a": true, "b": false}; !reflect.DeepEqual(prior, want) {
		t.Errorf("prior %v, want %v", prior, want)
	}
}

// The snapshots of a pipeline's stages share the walk's kept map, regexps and
// names map instead of holding copies, so no code may write into one in place:
// no element assignment, delete, clear or copy on those fields in the
// package's own sources. The names map is written by exposedNames.addName
// alone, which copies it first when another set added to it. The check reads
// the selector at the write; a write through a local alias of the map or slice
// is not seen by it.
//
// conformance: profiles/stage-field-exposure
func TestExposureSharedStateIsNeverWrittenInPlace(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	shared := func(e ast.Expr) string {
		for {
			switch x := e.(type) {
			case *ast.ParenExpr:
				e = x.X
			case *ast.SliceExpr:
				e = x.X
			case *ast.SelectorExpr:
				if slices.Contains([]string{"kept", "regexps", "namePos"}, x.Sel.Name) {
					return x.Sel.Name
				}
				return ""
			default:
				return ""
			}
		}
	}
	var writes []string
	files := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files++
		for _, decl := range file.Decls {
			function := ""
			if fn, ok := decl.(*ast.FuncDecl); ok {
				function = fn.Name.Name
			}
			note := func(field string) {
				if field != "" {
					writes = append(writes, name+" "+function+" "+field)
				}
			}
			element := func(e ast.Expr) {
				if index, ok := e.(*ast.IndexExpr); ok {
					note(shared(index.X))
				}
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				switch s := n.(type) {
				case *ast.AssignStmt:
					for _, lhs := range s.Lhs {
						element(lhs)
					}
				case *ast.IncDecStmt:
					element(s.X)
				case *ast.CallExpr:
					called, argument := "", 0
					switch fn := s.Fun.(type) {
					case *ast.Ident:
						called = fn.Name
					case *ast.SelectorExpr:
						if pkg, ok := fn.X.(*ast.Ident); ok {
							called = pkg.Name + "." + fn.Sel.Name
						}
					}
					switch called {
					case "delete", "clear", "copy", "maps.Copy", "maps.DeleteFunc", "maps.Insert", "slices.Sort", "slices.SortFunc", "slices.Reverse":
						if len(s.Args) > argument {
							note(shared(s.Args[argument]))
						}
					}
				}
				return true
			})
		}
	}
	if files < 100 {
		t.Fatalf("read %d source files, want the whole package", files)
	}
	if want := []string{"log_line.go addName namePos"}; !slices.Equal(writes, want) {
		t.Errorf("writes into state the snapshots share: %v, want %v", writes, want)
	}
}
