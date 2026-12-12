package proxy

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// regexpExactKeyExempt are the key builders that take a query and need no regexp fence, each with why: its query
// is the LogsQL text sent (written in the exact form under the gate, so it differs from the inexact one by itself),
// a selector with no line filter, a part of a fenced key, or a key that lives in this process only.
var regexpExactKeyExempt = map[string]string{
	"flightNamesKey":                  "the stream label names of a query, a part of the fenced response keys",
	"listedChunkSizeKey":              "a chunk size learned for the query, no answer",
	"slidingChunkSizeKey":             "a chunk size learned for the query, no answer",
	"inventoryCountCacheKey":          "a metadata inventory count of a stream selector, no line filter",
	"inventoryCountSlowKey":           "a metadata inventory count of a stream selector, no line filter",
	"responseKey":                     "builds its key with buildResponseKey, which reads the fence chain",
	"patternWindowCacheKey":           "keyed by the LogsQL text sent, or the typed filter of it",
	"responseNamesCacheKey":           "a part of queryRangeCacheKey and buildResponseKey, which read the fence chain",
	"queryStepsBaseKey":               "builds its key with queryRangeCacheKey, which reads the fence chain",
	"queryRangeWindowHasHitsCacheKey": "keyed by the LogsQL text sent",
	"queryRangeWindowCacheKey":        "keyed by the LogsQL text sent",
	"meanLineKey":                     "the mean line size of the query stats estimate, no answer rows",
	"verdictKey":                      "a step verdict hashed with this process's seed, never shared or stored",
	"dynamicIdentityVerdictKey":       "a verdict keyed by this proxy's address, never shared or stored",
	"exactTranslationKey":             "the translation cache's part of the gate itself: this process's text cache, never shared or stored",
}

// Every cache key builder of the proxy that takes a query either reads the regexp fence
// (regexpExactResponseKeyVersion, alone or through responseKeyFences) or is listed in regexpExactKeyExempt with why
// it needs none. A new key builder over a LogQL query with no fence would share entries a build or a release that
// sends an inexact regexp wrote (the mixed fleet of semantics/regexp-line-filter-exact-below-vl-1-56): it fails
// here until it reads the fence or names why it needs none.
//
// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestRegexpExactKeyBuildersReadTheFence(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fs := token.NewFileSet()
	seen := map[string]bool{}
	var unfenced []string
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		af, err := parser.ParseFile(fs, f, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil || !strings.HasSuffix(fd.Name.Name, "Key") || !takesQuery(fd) {
				continue
			}
			name := fd.Name.Name
			seen[name] = true
			body := string(src[fs.Position(fd.Body.Pos()).Offset:fs.Position(fd.Body.End()).Offset])
			fenced := strings.Contains(body, "responseKeyFences(") || strings.Contains(body, "regexpExactResponseKeyVersion(")
			if _, exempt := regexpExactKeyExempt[name]; !fenced && !exempt {
				unfenced = append(unfenced, f+": "+name)
			}
		}
	}
	sort.Strings(unfenced)
	for _, u := range unfenced {
		t.Errorf("%s takes a query and reads no regexp fence: add regexpExactResponseKeyVersion(query), or list it in regexpExactKeyExempt with why", u)
	}
	for name := range regexpExactKeyExempt {
		if !seen[name] {
			t.Errorf("regexpExactKeyExempt lists %s, which no longer is a key builder that takes a query", name)
		}
	}
	if len(seen) < 10 {
		t.Fatalf("only %d key builders found", len(seen))
	}
}

// takesQuery is whether a function has a parameter named like a query.
func takesQuery(fd *ast.FuncDecl) bool {
	for _, field := range fd.Type.Params.List {
		for _, n := range field.Names {
			l := strings.ToLower(n.Name)
			if strings.Contains(l, "query") || l == "q" || l == "expr" || l == "logql" {
				return true
			}
		}
	}
	return false
}
