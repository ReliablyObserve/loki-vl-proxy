package casefixtures

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"testing"
)

// The list is what the seed's source says: the service of every stream literal marked VLOnly, less the services a
// stream literal without the mark carries.
func TestVictoriaLogsOnlyServicesAreTheSeeds(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../e2e-compat/testdata.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	only, both := map[string]bool{}, map[string]bool{}
	ast.Inspect(file, func(n ast.Node) bool {
		lit, ok := n.(*ast.CompositeLit)
		if id, isID := litType(lit, ok); !isID || id != "streamDef" {
			return true
		}
		vlOnly, service := false, ""
		for _, e := range lit.Elts {
			kv, _ := e.(*ast.KeyValueExpr)
			if kv == nil {
				continue
			}
			switch key, _ := kv.Key.(*ast.Ident); {
			case key == nil:
			case key.Name == "VLOnly":
				v, _ := kv.Value.(*ast.Ident)
				vlOnly = v != nil && v.Name == "true"
			case key.Name == "Labels":
				service = serviceOf(kv.Value)
			}
		}
		if vlOnly {
			if service == "" {
				t.Errorf("a VLOnly stream names no service the test can read")
			}
			only[service] = true
		} else {
			both[service] = true
		}
		return true
	})
	var want []string
	for s := range only {
		if !both[s] {
			want = append(want, s)
		}
	}
	slices.Sort(want)
	if !slices.Equal(want, VictoriaLogsOnlyServices) {
		t.Errorf("the seed writes %q to VictoriaLogs only, the list says %q", want, VictoriaLogsOnlyServices)
	}
	if !only["otel-collector"] || !both["otel-collector"] {
		t.Error("otel-collector is written to both sides by one stream and to VictoriaLogs alone by another: it is not on the list")
	}
}

func litType(lit *ast.CompositeLit, ok bool) (string, bool) {
	if !ok {
		return "", false
	}
	id, isID := lit.Type.(*ast.Ident)
	if !isID {
		return "", false
	}
	return id.Name, true
}

// serviceOf is the service of a stream's labels, as both sides derive it: service_name, service.name, app.
func serviceOf(v ast.Expr) string {
	lit, _ := v.(*ast.CompositeLit)
	if lit == nil {
		return ""
	}
	labels := map[string]string{}
	for _, e := range lit.Elts {
		kv, _ := e.(*ast.KeyValueExpr)
		if kv == nil {
			continue
		}
		k, _ := kv.Key.(*ast.BasicLit)
		s, _ := kv.Value.(*ast.BasicLit)
		if k == nil || s == nil {
			continue
		}
		name, _ := strconv.Unquote(k.Value)
		labels[name], _ = strconv.Unquote(s.Value)
	}
	for _, name := range []string{"service_name", "service.name", "app"} {
		if labels[name] != "" {
			return labels[name]
		}
	}
	return ""
}
