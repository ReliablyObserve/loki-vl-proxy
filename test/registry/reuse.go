package registry

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Reuse records direct calls separately from possible consumers. Neither a
// call nor a case link implies a cache hit on a particular request.
type Reuse struct {
	Mechanism string
	Package   string
	Helper    string
	Uses      []Use
	Reviews   []Review
}

type Use struct {
	Family  string
	Callers []string
	Case    string
	Test    string
}

type Review struct {
	Family string
	Status string
	Reason string
	Case   string
}

type sourceIndex struct {
	funcs, tests map[string]bool
	calls        map[string]map[string]bool
}

func indexPackage(dir string) (sourceIndex, error) {
	idx := sourceIndex{map[string]bool{}, map[string]bool{}, map[string]map[string]bool{}}
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return idx, err
	}
	for _, path := range files {
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return idx, err
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if strings.HasSuffix(path, "_test.go") {
				if fn.Recv == nil && strings.HasPrefix(name, "Test") && fn.Type.Params.NumFields() == 1 {
					idx.tests[name] = true
				}
				continue
			}
			caller := filepath.Base(path) + "#" + name
			idx.funcs[name] = true
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				var target string
				switch fun := call.Fun.(type) {
				case *ast.Ident:
					target = fun.Name
				case *ast.SelectorExpr:
					target = fun.Sel.Name
				default:
					return true
				}
				if idx.calls[target] == nil {
					idx.calls[target] = map[string]bool{}
				}
				idx.calls[target][caller] = true
				return true
			})
		}
	}
	return idx, nil
}

func checkReuse(row Reuse, idx sourceIndex, ids map[string]bool) []string {
	var problems []string
	add := func(msg string) { problems = append(problems, row.Mechanism+": "+msg) }
	if strings.TrimSpace(row.Mechanism) == "" || !idx.funcs[row.Helper] || len(row.Uses) == 0 {
		add("missing mechanism, helper or uses")
	}
	seen := map[string]bool{}
	families := map[string]bool{}
	for _, u := range row.Uses {
		if strings.TrimSpace(u.Family) == "" || families[u.Family] || len(u.Callers) == 0 || !ids[u.Case] || !idx.tests[u.Test] {
			add(fmt.Sprintf("invalid or duplicate use %q, case %q, test %q", u.Family, u.Case, u.Test))
		}
		families[u.Family] = true
		for _, caller := range u.Callers {
			if seen[caller] || !idx.calls[row.Helper][caller] {
				add("duplicate or stale caller " + caller)
			}
			seen[caller] = true
		}
	}
	for caller := range idx.calls[row.Helper] {
		if !seen[caller] {
			add("unregistered caller " + caller)
		}
	}
	for _, r := range row.Reviews {
		if (r.Status != "candidate" && r.Status != "excluded") || strings.TrimSpace(r.Reason) == "" || strings.TrimSpace(r.Family) == "" || families[r.Family] || !ids[r.Case] {
			add("invalid review " + r.Family)
		}
		families[r.Family] = true
	}
	return problems
}

// A case can cover several routes. These are selection links, never proof
// that the runtime chose the registered implementation.
func caseBenchmarks() (map[string]string, error) {
	var catalog struct {
		Sets map[string]struct {
			Shapes []struct {
				Name   string
				Covers []string
			}
		}
	}
	data, err := os.ReadFile("bench/ab/shapes.json")
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &catalog); err != nil {
		return nil, err
	}
	rows := map[string][]string{}
	for set, group := range catalog.Sets {
		for _, shape := range group.Shapes {
			for _, id := range shape.Covers {
				rows[id] = append(rows[id], set+"/"+shape.Name)
			}
		}
	}
	links := map[string]string{}
	for id, names := range rows {
		sort.Strings(names)
		links[id] = strings.Join(names, " | ")
	}
	return links, nil
}

// ReuseReport validates the catalog against the same case IDs as regload.
// Run from the repository root. Locations are package-relative Go functions.
func ReuseReport(root string, cases []Case, w io.Writer) error {
	file, err := os.Open(filepath.Join(root, "optimization-reuse.json"))
	if err != nil {
		return err
	}
	defer file.Close()
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	var rows []Reuse
	if err := dec.Decode(&rows); err != nil {
		return err
	}
	if len(rows) == 0 || dec.Decode(new(any)) != io.EOF {
		return fmt.Errorf("empty or trailing reuse catalog")
	}
	ids := map[string]bool{}
	for _, c := range cases {
		ids[c.ID] = true
	}
	links, err := caseBenchmarks()
	if err != nil {
		return err
	}
	indices := map[string]sourceIndex{}
	helpers := map[string]bool{}
	names := map[string]bool{}
	var problems []string
	fmt.Fprintln(w, "mechanism\tstatus\tfamily\tcase\thelper\tcallers / reason\ttest\tcase A/B shapes")
	for _, row := range rows {
		key := row.Package + "#" + row.Helper
		if !filepath.IsLocal(row.Package) || !strings.HasPrefix(filepath.Clean(row.Package), "internal/") || helpers[key] || names[row.Mechanism] {
			return fmt.Errorf("invalid or duplicate reuse entry %q (%s)", row.Mechanism, key)
		}
		helpers[key], names[row.Mechanism] = true, true
		idx, ok := indices[row.Package]
		if !ok {
			idx, err = indexPackage(row.Package)
			if err != nil {
				return err
			}
			indices[row.Package] = idx
		}
		problems = append(problems, checkReuse(row, idx, ids)...)
		for _, u := range row.Uses {
			fmt.Fprintf(w, "%s\tused\t%s\t%s\t%s\t%s\t%s\t%s\n", row.Mechanism, u.Family, u.Case, key, strings.Join(u.Callers, ","), u.Test, links[u.Case])
		}
		for _, r := range row.Reviews {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t-\t%s\n", row.Mechanism, r.Status, r.Family, r.Case, key, r.Reason, links[r.Case])
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("%s", strings.Join(problems, "\n"))
	}
	return nil
}
