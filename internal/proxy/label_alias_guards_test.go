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
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// aliasFreeMembers are the members of LabelTranslator that read its settings only, never a learned alias: a request
// path may read them on the configured translator.
var aliasFreeMembers = map[string]bool{
	"ToLoki": true, "ToLokiStream": true, "nameOf": true, "IsPassthrough": true, "listsAliases": true, "answersBothNames": true, "addBothNames": true,
	"addBothNamesFJ": true, "withBothNamesBody": true, "style": true, "vlToLoki": true, "lokiToVL": true,
	"translateOTel": true, "labelMode": true, "listing": true, "metadataFieldExposures": true,
	"ResolveMetadataCandidates": true, "firstLabelCandidate": true, "isAliasLabel": true, "aliasField": true,
	"bothBaseName": true, "answerName": true, "baseName": true, "isMappingName": true, "fieldAlias": true,
	"keepsMappedValue": true, "setMetadata": true, "namesMappedField": true, "listedNames": true,
	"mappedMetadataExposures": true, "addRequestedNames": true, "otherListedNames": true, "aliasAnswer": true,
	"mappings": true, "aliases": true, "withAliases": true, "bothNamesOf": true, "bothNameSurvives": true,
	"keepNamedBothNames": true, "withStoredSpellings": true,
	// Derived once from configured field mappings in NewLabelTranslator.
	"reservedRegexpMappings": true,
}

// aliasReadingMembers are the members of LabelTranslator that read or teach learned aliases, or change the settings:
// a request path calls them on its view (labelsFor) only. Every member of LabelTranslator is in exactly one of the two
// lists (TestLabelTranslatorMembersAreClassified).
var aliasReadingMembers = map[string]bool{
	"ToVL": true, "LearnFieldAliases": true, "learnFieldAliasesFromMap": true, "ResolveLabelCandidates": true,
	"TranslateLabelsList": true, "TranslateLabelsMap": true, "TranslateLabelsMapInto": true, "resolveLearnedAlias": true,
	"TranslateStreamLabelsMap": true, "TranslateStreamLabelsMapInto": true, "TranslateRowLabelsMap": true,
	"translateLabelsMap": true, "translateLabelsMapInto": true, "LearnStreamFieldAliases": true, "learnAliases": true,
	"forAliasScope": true, "aliasMemoKey": true, "SetTranslateOTel": true, "SetFieldMappingLabelMode": true,
	"learnedScopes": true, "learned": true, "scopeKey": true,
}

// aliasFreeCallees take a label translator and read only its settings.
var aliasFreeCallees = map[string]bool{
	"shouldExposeStructuredField": true, "filterNativeDetectedFields": true, "nativeFieldFilterNeedsStreamLabels": true,
	"scanDetectedLabelSummariesStream": true, "buildDeclaredLabelFields": true, "buildRoutingNamespace": true,
	"cacheTranslation": true, "observeLearnedAliases": true,
}

// aliasUnscopedAllowed are the functions that may read the configured translator as a whole, and why.
var aliasUnscopedAllowed = map[string]string{
	"labelsFor":             "resolves the request's view from it",
	"routingForContext":     "carries it in the request's routing",
	"ReloadFieldMappings":   "builds the next translator",
	"New":                   "builds the first translator",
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
			// the configured translator, or the request routing's copy of it (routing.translator)
			return v.Sel.Name == "labelTranslator" || v.Sel.Name == "translator"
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
				if sel, ok := rhs.(*ast.SelectorExpr); ok && (sel.Sel.Name == "labelTranslator" || sel.Sel.Name == "translator") {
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

// The verdicts keepUnwrapIdentity and dynamicUnwrapIdentity give read the request's view: a reserved name lowers
// or not depending on the field it is read from (a filter on _stream_id after a stage is not lowered; on a learned
// stored field _stream.id it is), so the handlers decide as the translation of the same request does. Every
// plan-corpus query and a set of reserved-name shapes that reach either verdict is decided with the configured
// translator and with a view that learned a dotted field for every underscore name, each held to the lowering run
// with that view's own profile, in an order that interleaves the two views (the remembered verdicts are kept apart).
//
// conformance: label-aliases-per-tenant
func TestLoweringVerdictsReadTheRequestsView(t *testing.T) {
	queries, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	labels := []string{"x_y_z", "_time", "_stream", "_stream_id", "_time_x", "_msg_body", "_msg", "a__b", "_x", "x_", "level", "detected_level", "service_name"}
	for _, label := range labels {
		queries = append(queries,
			`sum by (`+label+`) (max_over_time({app="a"} | logfmt | keep `+label+`, latency | unwrap latency [5m]))`,
			`max_over_time({app="a"} | json | keep `+label+`, latency | unwrap latency [5m])`,
			`sum(max_over_time({app="a"} | logfmt | `+label+`="v" | unwrap latency [5m]))`,
			`avg_over_time({app="a"} | json `+label+`="a.b" | unwrap `+label+` [1m])`,
		)
	}
	p := newTestProxy(t, "http://unused")
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
	// A learned alias names a stored field whose -label-style name is the label: every underscore after a leading run
	// of them stands for a dot (x_y_z -> x.y.z, _stream_id -> _stream.id).
	var dotted []string
	for _, label := range append(labels, "latency_ms", "request_id", "client_ip") {
		lead := len(label) - len(strings.TrimLeft(label, "_"))
		if rest := label[lead:]; strings.Contains(rest, "_") {
			dotted = append(dotted, label[:lead]+strings.ReplaceAll(rest, "_", "."))
		}
	}
	key := aliasScopeKey{account: "7", project: "0"}
	p.labelTranslator.forAliasScope(key).LearnFieldAliases(dotted)
	views := map[string]*LabelTranslator{"configured": p.labelTranslator, "aliased": p.labelTranslator.forAliasScope(key)}
	if views["aliased"].ToVL("_stream_id") != "_stream.id" {
		t.Fatal("the view did not learn its aliases")
	}
	want := func(lt *LabelTranslator, q string, plan *queryplan.Plan) bool {
		prof := lt.withAliases(loweringProfileWith(translate.WithStreamLabels(lt.ToVL, nil), p.streamFieldsMap, p.logsqlCapabilities(), false, 0))
		_, err := lower.PlanQuery(logqlpkg.CanonicalizeLogRanges(q), plan, prof)
		return err == nil
	}
	checked, differ := 0, 0
	for _, q := range queries {
		q = dynamicQuery(q)
		plan := resolvedPlan(q)
		if plan == nil {
			continue
		}
		_, keep := lower.KeepUnwrapIdentity(plan)
		dynamic := lower.DynamicUnwrapIdentity(plan) && dynamicIdentityScreen(q) && len(q) <= validationCacheMaxQueryBytes
		keep = keep && strings.Contains(q, "keep") && strings.Contains(q, "unwrap")
		if !keep && !dynamic {
			continue
		}
		checked++
		verdicts := map[string]bool{}
		for _, name := range []string{"configured", "aliased", "configured", "aliased"} {
			lt := views[name]
			w := want(lt, q, plan)
			verdicts[name] = w
			if keep {
				if _, got := p.keepUnwrapIdentity(lt, q); got != w {
					t.Errorf("%s with the %s view: keepUnwrapIdentity %v, the lowering %v", q, name, got, w)
				}
			}
			if dynamic {
				if got := p.dynamicUnwrapIdentity(lt, q); got != w {
					t.Errorf("%s with the %s view: dynamicUnwrapIdentity %v, the lowering %v", q, name, got, w)
				}
			}
		}
		if verdicts["configured"] != verdicts["aliased"] {
			differ++
		}
	}
	if checked < 10 || differ == 0 {
		t.Fatalf("%d queries reach a verdict and %d differ between the views: the case no longer exercises the verdicts", checked, differ)
	}
	t.Logf("%d queries reach a verdict, %d depend on the view, every one decided with the request's view", checked, differ)
}

// The scan finds the shapes it guards against.
func TestUnscopedAliasScanFindsItsShapes(t *testing.T) {
	src := `package proxy
func (p *Proxy) direct() { _ = p.labelTranslator.ToVL("a") }
func (p *Proxy) local() { lt := p.labelTranslator; _ = lt.ToVL("a") }
func (p *Proxy) handed() { f(p.labelTranslator) }
func (p *Proxy) learns() { p.labelTranslator.LearnFieldAliases(nil) }
func (p *Proxy) settings() { _ = p.labelTranslator.ToLoki("a"); if p.labelTranslator == nil { return } }
func (p *Proxy) routed(ctx context.Context) { _ = p.routingForContext(ctx).translator.ToVL("a") }
func (p *Proxy) routedLocal(ctx context.Context) { lt := p.routingForContext(ctx).translator; _ = lt.ToVL("a") }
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
	for name, want := range map[string]int{"direct": 1, "local": 1, "handed": 1, "learns": 1, "settings": 0, "scoped": 0, "routed": 1, "routedLocal": 1} {
		if found[name] != want {
			t.Errorf("%s: %d findings, want %d", name, found[name], want)
		}
	}
}

// labelsFor may read the routing under configMu (routingForContext), so no function calls it while it holds that lock:
// a read lock taken twice by one goroutine deadlocks once a reload waits for the write lock.
//
// conformance: label-aliases-per-tenant
func TestLabelsForIsNotCalledUnderConfigMu(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range labelsForUnderConfigMu(fset, f) {
			t.Errorf("%s: call labelsFor before taking configMu", p)
		}
	}
}

// labelsForUnderConfigMu lists the calls of labelsFor between a configMu lock and its unlock in one block.
func labelsForUnderConfigMu(fset *token.FileSet, f *ast.File) []string {
	lockCall := func(st ast.Stmt) string {
		es, ok := st.(*ast.ExprStmt)
		if !ok {
			return ""
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok {
			return ""
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return ""
		}
		if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "configMu" {
			return sel.Sel.Name
		}
		return ""
	}
	var out []string
	ast.Inspect(f, func(n ast.Node) bool {
		block, ok := n.(*ast.BlockStmt)
		if !ok {
			return true
		}
		locked := false
		for _, st := range block.List {
			switch lockCall(st) {
			case "RLock", "Lock":
				locked = true
				continue
			case "RUnlock", "Unlock":
				locked = false
				continue
			}
			if !locked {
				continue
			}
			ast.Inspect(st, func(m ast.Node) bool {
				if call, ok := m.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "labelsFor" {
						out = append(out, fset.Position(call.Pos()).String())
					}
				}
				return true
			})
		}
		return true
	})
	return out
}

func TestLabelsForUnderConfigMuScanFindsIt(t *testing.T) {
	src := `package proxy
func (p *Proxy) bad(ctx context.Context) { p.configMu.RLock(); lt := p.labelsFor(ctx); p.configMu.RUnlock(); _ = lt }
func (p *Proxy) good(ctx context.Context) { lt := p.labelsFor(ctx); p.configMu.RLock(); p.configMu.RUnlock(); _ = lt }
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := labelsForUnderConfigMu(fset, f); len(got) != 1 || !strings.HasPrefix(got[0], "x.go:2:") {
		t.Fatalf("findings %v, want the one in bad", got)
	}
}

// Every member of LabelTranslator (method or field) is classified as reading settings only (aliasFreeMembers) or as
// reading or teaching learned aliases (aliasReadingMembers), so a new member cannot slip past the scan; and a member
// classified as settings-only reads no alias-reading member of its receiver.
//
// conformance: label-aliases-per-tenant
func TestLabelTranslatorMembersAreClassified(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	members := map[string]bool{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok || ts.Name.Name != "LabelTranslator" {
						continue
					}
					for _, field := range ts.Type.(*ast.StructType).Fields.List {
						for _, n := range field.Names {
							members[n.Name] = true
						}
					}
				}
			case *ast.FuncDecl:
				if d.Recv == nil || len(d.Recv.List) != 1 {
					continue
				}
				star, ok := d.Recv.List[0].Type.(*ast.StarExpr)
				if !ok || star.X.(*ast.Ident).Name != "LabelTranslator" {
					continue
				}
				members[d.Name.Name] = true
				if !aliasFreeMembers[d.Name.Name] || len(d.Recv.List[0].Names) == 0 {
					continue
				}
				recv := d.Recv.List[0].Names[0].Name
				ast.Inspect(d.Body, func(n ast.Node) bool {
					if sel, ok := n.(*ast.SelectorExpr); ok {
						if id, ok := sel.X.(*ast.Ident); ok && id.Name == recv && aliasReadingMembers[sel.Sel.Name] {
							t.Errorf("%s is listed as settings-only but reads %s", d.Name.Name, sel.Sel.Name)
						}
					}
					return true
				})
			}
		}
	}
	for m := range members {
		if aliasFreeMembers[m] == aliasReadingMembers[m] {
			t.Errorf("LabelTranslator.%s is in neither or both of aliasFreeMembers and aliasReadingMembers", m)
		}
	}
	for m := range aliasFreeMembers {
		if !members[m] {
			t.Errorf("aliasFreeMembers lists %s, which LabelTranslator no longer has", m)
		}
	}
	for m := range aliasReadingMembers {
		if !members[m] {
			t.Errorf("aliasReadingMembers lists %s, which LabelTranslator no longer has", m)
		}
	}
}
