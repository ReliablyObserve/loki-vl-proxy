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
// names map instead of holding copies, so no code may write into one in place.
// sharedStateUses reads the package's own sources for every way a write can
// reach that state: an element assignment, delete, clear or copy, a sort or
// slices mutator, an append to a slice that is not capped at its length, a
// local alias of the field, and the field passed to any other function. The
// names map is written by exposedNames.addName alone, which copies it first
// when another set added to it. A write the source scan cannot see (a helper
// reached through an interface, a closure over an alias) is caught by the
// runtime comparison with a fresh walk in sameObservableAnswers.
//
// conformance: profiles/stage-field-exposure
func TestExposureSharedStateIsNeverWrittenInPlace(t *testing.T) {
	uses, files := sharedStateUsesIn(t, ".", nil)
	if files < 100 {
		t.Fatalf("read %d source files, want the whole package", files)
	}
	want := []string{
		"log_line.go addName namePos write",
		"loki_profile.go pipelineAddsLabels kept passed keepStageNames",
	}
	if !slices.Equal(uses, want) {
		t.Errorf("uses of state the snapshots share: %v, want %v", uses, want)
	}
}

// Each way of writing into the shared state is seen by the scan.
//
// conformance: profiles/stage-field-exposure
func TestExposureSharedStateScanSeesEveryKindOfWrite(t *testing.T) {
	cases := map[string]string{
		"element":  `func f(e *x) { e.kept["a"] = true }`,
		"delete":   `func f(e *x) { delete(e.kept, "a") }`,
		"clear":    `func f(e *x) { clear(e.kept) }`,
		"copy":     `func f(e *x) { copy(e.regexps, nil) }`,
		"sort":     `func f(e *x) { sort.Slice(e.regexps, nil) }`,
		"sort2":    `func f(e *x) { sort.Sort(e.regexps) }`,
		"insert":   `func f(e *x) { slices.Insert(e.regexps, 0, nil) }`,
		"delete2":  `func f(e *x) { slices.Delete(e.regexps, 0, 1) }`,
		"replace":  `func f(e *x) { slices.Replace(e.regexps, 0, 1, nil) }`,
		"compact":  `func f(e *x) { slices.Compact(e.regexps) }`,
		"resliced": `func f(e *x) { _ = append(e.regexps[:1], nil) }`,
		"alias":    `func f(e *x) { k := e.kept; k["a"] = true }`,
		"passed":   `func f(e *x) { mutate(e.kept) }`,
	}
	for name, source := range cases {
		uses, _ := sharedStateUsesIn(t, "", map[string]string{name + ".go": "package proxy\n" + source})
		if len(uses) == 0 {
			t.Errorf("%s: a write into shared state is not seen by the scan", name)
		}
	}
	for name, source := range map[string]string{
		"read":      `func f(e *x) { _ = len(e.regexps); _ = e.kept["a"]; for range e.regexps {} }`,
		"capped":    `func f(e *x) { _ = append(e.regexps[:1:1], nil); e.regexps = append(e.regexps, nil) }`,
		"own field": `func f(e, b *x) { b.regexps = e.regexps[:1:1] }`,
	} {
		if uses, _ := sharedStateUsesIn(t, "", map[string]string{name + ".go": "package proxy\n" + source}); len(uses) != 0 {
			t.Errorf("%s: a read is flagged: %v", name, uses)
		}
	}
}

// sharedStateUsesIn lists the uses of the shared fields in the non-test
// sources of dir (or in the given sources) that could write through them.
func sharedStateUsesIn(t *testing.T, dir string, sources map[string]string) ([]string, int) {
	t.Helper()
	fields := []string{"kept", "regexps", "namePos"}
	shared := func(e ast.Expr) string {
		for {
			switch x := e.(type) {
			case *ast.ParenExpr:
				e = x.X
			case *ast.SliceExpr:
				e = x.X
			case *ast.SelectorExpr:
				if slices.Contains(fields, x.Sel.Name) {
					return x.Sel.Name
				}
				return ""
			default:
				return ""
			}
		}
	}
	mutators := []string{"delete", "clear", "copy", "maps.Copy", "maps.DeleteFunc", "maps.Insert",
		"slices.Sort", "slices.SortFunc", "slices.SortStableFunc", "slices.Reverse", "slices.Insert", "slices.Delete",
		"slices.DeleteFunc", "slices.Replace", "slices.Compact", "slices.CompactFunc",
		"sort.Slice", "sort.SliceStable", "sort.Sort", "sort.Stable", "sort.Strings", "sort.Ints"}
	readers := []string{"len", "cap", "append"}
	if sources == nil {
		sources = map[string]string{}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			data, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			sources[name] = string(data)
		}
	}
	var uses []string
	names := make([]string, 0, len(sources))
	for name := range sources {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		file, err := parser.ParseFile(token.NewFileSet(), name, sources[name], 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			function := ""
			if fn, ok := decl.(*ast.FuncDecl); ok {
				function = fn.Name.Name
			}
			note := func(field, kind string) {
				if field != "" {
					uses = append(uses, name+" "+function+" "+field+" "+kind)
				}
			}
			element := func(e ast.Expr) {
				if index, ok := e.(*ast.IndexExpr); ok {
					note(shared(index.X), "write")
				}
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				switch s := n.(type) {
				case *ast.AssignStmt:
					for _, lhs := range s.Lhs {
						element(lhs)
					}
					for i, rhs := range s.Rhs {
						if shared(rhs) == "" || i >= len(s.Lhs) {
							continue
						}
						// A field set from a field of another record (the
						// capped copy of the walk's regexps) is not an alias.
						if _, ok := s.Lhs[i].(*ast.SelectorExpr); !ok {
							note(shared(rhs), "alias")
						}
					}
				case *ast.IncDecStmt:
					element(s.X)
				case *ast.CallExpr:
					called := ""
					switch fn := s.Fun.(type) {
					case *ast.Ident:
						called = fn.Name
					case *ast.SelectorExpr:
						if pkg, ok := fn.X.(*ast.Ident); ok {
							called = pkg.Name + "." + fn.Sel.Name
						}
					}
					for i, arg := range s.Args {
						field := shared(arg)
						switch {
						case field == "":
						case slices.Contains(mutators, called):
							note(field, "write")
						case called == "append" && i == 0:
							// An append writes into the array behind a slice that
							// has room: only a slice capped at its length is safe.
							if slice, ok := arg.(*ast.SliceExpr); ok && !slice.Slice3 {
								note(field, "write")
							}
						case !slices.Contains(readers, called):
							note(field, "passed "+called)
						}
					}
				}
				return true
			})
		}
	}
	return uses, len(sources)
}
