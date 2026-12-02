package proxy

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// aliasFreeMembers are the members of LabelTranslator that read its settings only, never a learned alias: a request
// path may read them on the configured translator.
var aliasFreeMembers = map[string]bool{
	"ToLoki": true, "IsPassthrough": true, "listsAliases": true, "answersBothNames": true, "addBothNames": true,
	"addBothNamesFJ": true, "withBothNamesBody": true, "style": true, "vlToLoki": true, "lokiToVL": true,
	"translateOTel": true, "labelMode": true, "listing": true, "metadataFieldExposures": true,
	"ResolveMetadataCandidates": true, "firstLabelCandidate": true, "isAliasLabel": true, "aliasField": true,
	"bothBaseName": true, "answerName": true, "baseName": true, "isMappingName": true, "fieldAlias": true,
	"keepsMappedValue": true, "setMetadata": true, "namesMappedField": true, "listedNames": true,
	"mappedMetadataExposures": true, "addRequestedNames": true, "otherListedNames": true, "aliasAnswer": true,
	"mappings": true, "aliases": true,
}

// aliasFreeCallees take a label translator and read only its settings.
var aliasFreeCallees = map[string]bool{
	"shouldExposeStructuredField": true, "filterNativeDetectedFields": true, "nativeFieldFilterNeedsStreamLabels": true,
	"scanDetectedLabelSummariesStream": true, "buildDeclaredLabelFields": true, "buildRoutingNamespace": true,
}

// aliasUnscopedAllowed are the functions that may read the configured translator as a whole, and why.
var aliasUnscopedAllowed = map[string]string{
	"labelsFor":             "resolves the request's view from it",
	"routingForContext":     "carries it in the request's routing",
	"keepUnwrapIdentity":    "the lowering's verdict, the same for every tenant (TestLoweringVerdictsReadNoLearnedAlias)",
	"lowersDynamicIdentity": "the lowering's verdict, remembered per query (TestLoweringVerdictsReadNoLearnedAlias)",
	"ReloadFieldMappings":   "builds the next translator",
	"New":                   "builds the first translator",
	"translateQueryOpts":    "compares it at cache time (cacheTranslation)",
	"cacheTranslation":      "compares it at cache time",
	"translateVolumeMetric": "translates names only for a request without a view (volumeRequest.labels nil); the configured translator learns nothing",
}

// The configured translator reads and learns no alias: a request path reads aliases through labelsFor, the view of
// its scope. This scan of the package's syntax fails on a site that reads p.labelTranslator for anything but its
// settings (aliasFreeMembers): a call of an alias-reading or alias-learning method on it, a local name bound to it and
// used so, or the translator handed to a function that is not known to read settings only.
//
// conformance: label-aliases-per-tenant
func TestNoRequestPathReadsAliasesUnscoped(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var problems []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if _, allowed := aliasUnscopedAllowed[fn.Name.Name]; allowed {
				continue
			}
			problems = append(problems, unscopedAliasUses(fset, fn)...)
		}
	}
	sort.Strings(problems)
	for _, p := range problems {
		t.Errorf("%s: read aliases through p.labelsFor(ctx)", p)
	}
}

// unscopedAliasUses lists the uses in fn of the configured translator (x.labelTranslator, or a local name bound to it)
// that may read or learn an alias.
func unscopedAliasUses(fset *token.FileSet, fn *ast.FuncDecl) []string {
	isConfigured := func(e ast.Expr, locals map[string]bool) bool {
		switch v := e.(type) {
		case *ast.SelectorExpr:
			return v.Sel.Name == "labelTranslator"
		case *ast.Ident:
			return locals[v.Name]
		}
		return false
	}
	locals := map[string]bool{}
	// Local names bound to the configured translator (lt := p.labelTranslator).
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if as, ok := n.(*ast.AssignStmt); ok && len(as.Lhs) == len(as.Rhs) {
			for i, rhs := range as.Rhs {
				if sel, ok := rhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "labelTranslator" {
					if id, ok := as.Lhs[i].(*ast.Ident); ok {
						locals[id.Name] = true
					}
				}
			}
		}
		return true
	})
	var out []string
	var stack []ast.Node
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		defer func() { stack = append(stack, n) }()
		e, ok := n.(ast.Expr)
		if !ok || !isConfigured(e, locals) || len(stack) == 0 {
			return true
		}
		if id, ok := e.(*ast.Ident); ok && !locals[id.Name] {
			return true
		}
		switch parent := stack[len(stack)-1].(type) {
		case *ast.SelectorExpr:
			if parent.X == e && !aliasFreeMembers[parent.Sel.Name] {
				out = append(out, fset.Position(parent.Pos()).String()+" "+fn.Name.Name+" reads ."+parent.Sel.Name)
			}
		case *ast.CallExpr:
			callee := ""
			switch c := parent.Fun.(type) {
			case *ast.Ident:
				callee = c.Name
			case *ast.SelectorExpr:
				callee = c.Sel.Name
			}
			if parent.Fun != e && !aliasFreeCallees[callee] {
				out = append(out, fset.Position(e.Pos()).String()+" "+fn.Name.Name+" hands the configured translator to "+callee)
			}
		case *ast.BinaryExpr, *ast.AssignStmt, *ast.KeyValueExpr:
			// a nil check, the binding of a local name (checked by its uses), a struct field
		default:
			out = append(out, fset.Position(e.Pos()).String()+" "+fn.Name.Name+" uses the configured translator")
		}
		return true
	})
	return out
}

// The verdicts keepUnwrapIdentity and lowersDynamicIdentity give read no learned alias, and are shared by every
// tenant: whether the typed lowering writes a query must not depend on the names its labels are read under. Every
// plan-corpus query and a set of reserved-name shapes that reach either verdict is lowered with the configured
// profile and with a profile that reads every underscore name as a dotted field (an alias learned for each): no
// verdict may differ.
//
// conformance: label-aliases-per-tenant
func TestLoweringVerdictsReadNoLearnedAlias(t *testing.T) {
	queries, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"x_y_z", "_time", "_stream", "_msg", "a__b", "_x", "x_", "level", "detected_level", "service_name"} {
		queries = append(queries,
			`sum by (`+label+`) (max_over_time({app="a"} | logfmt | keep `+label+`, latency | unwrap latency [5m]))`,
			`max_over_time({app="a"} | json | keep `+label+`, latency | unwrap latency [5m])`,
			`sum(max_over_time({app="a"} | logfmt | `+label+`="v" | unwrap latency [5m]))`,
			`avg_over_time({app="a"} | json `+label+`="a.b" | unwrap `+label+` [1m])`,
		)
	}
	p := newTestProxy(t, "http://unused")
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
	configured := p.labelTranslator.ToVL
	aliased := func(name string) string {
		if strings.Contains(name, "_") && !strings.HasPrefix(name, "_") {
			return strings.ReplaceAll(name, "_", ".")
		}
		return configured(name)
	}
	profile := func(label translate.LabelTranslateFunc) lower.Profile {
		return p.labelTranslator.withAliases(loweringProfile(translate.WithStreamLabels(label, nil), p.streamFieldsMap, p.logsqlCapabilities(), false))
	}
	checked := 0
	for _, q := range queries {
		q = dynamicQuery(q)
		plan := resolvedPlan(q)
		if plan == nil {
			continue
		}
		_, keep := lower.KeepUnwrapIdentity(plan)
		if !keep && !lower.DynamicUnwrapIdentity(plan) {
			continue
		}
		checked++
		canon := logqlpkg.CanonicalizeLogRanges(q)
		_, errConfigured := lower.PlanQuery(canon, plan, profile(configured))
		_, errAliased := lower.PlanQuery(canon, plan, profile(aliased))
		if (errConfigured == nil) != (errAliased == nil) {
			t.Errorf("%s: the lowering's verdict depends on learned aliases (configured: %v, aliased: %v)", q, errConfigured, errAliased)
		}
	}
	if checked < 10 {
		t.Fatalf("only %d queries reached a verdict: the corpus or the shapes no longer exercise them", checked)
	}
	t.Logf("%d queries reach a verdict, none depends on learned aliases", checked)
}

// The scan finds the shapes it guards against.
func TestUnscopedAliasScanFindsItsShapes(t *testing.T) {
	src := `package proxy
func (p *Proxy) direct() { _ = p.labelTranslator.ToVL("a") }
func (p *Proxy) local() { lt := p.labelTranslator; _ = lt.ToVL("a") }
func (p *Proxy) handed() { f(p.labelTranslator) }
func (p *Proxy) learns() { p.labelTranslator.LearnFieldAliases(nil) }
func (p *Proxy) settings() { _ = p.labelTranslator.ToLoki("a"); if p.labelTranslator == nil { return } }
func (p *Proxy) scoped(lt *LabelTranslator) { _ = lt.ToVL("a") }
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]int{}
	for _, decl := range f.Decls {
		fn := decl.(*ast.FuncDecl)
		found[fn.Name.Name] = len(unscopedAliasUses(fset, fn))
	}
	for name, want := range map[string]int{"direct": 1, "local": 1, "handed": 1, "learns": 1, "settings": 0, "scoped": 0} {
		if found[name] != want {
			t.Errorf("%s: %d findings, want %d", name, found[name], want)
		}
	}
}
