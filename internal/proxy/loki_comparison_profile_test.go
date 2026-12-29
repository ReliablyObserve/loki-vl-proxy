package proxy

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// lokiComparisonConfig is the proxy configuration a comparison with Loki runs on: every setting at the default of its
// flag (testdata/drilldown_gate_defaults.json, which cmd/proxy TestDrilldownGateDefaultsMatchFlags holds equal to the
// flags), so a comparison cannot drift from what a replica started without flags answers. Only what ties the proxy to
// the test's backend is the test's own: its address, a memory cache, a version check without the feature probes, and no
// request rate limit (a comparison asks hundreds of requests at once; a refused one says nothing about its answer).
func lokiComparisonConfig(t testing.TB, backendURL string) Config {
	t.Helper()
	cfg := ddLoadDefaults(t).Config
	cfg.BackendURL, cfg.LogLevel = backendURL, "error"
	cfg.Cache = cache.New(60*time.Second, 1000)
	cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = "v1.40.0", time.Second
	cfg.BackendFeatureProbesDisabled = true
	cfg.RatePerSecond, cfg.RateBurst = 0, 0
	return cfg
}

// lokiComparisonProfilesFile names each function of a Loki comparison that builds a proxy without the settings that
// decide its label names and series (LabelStyle and MetadataFieldMode), and why.
const lokiComparisonProfilesFile = "testdata/loki_comparison_profiles.json"

var lokiComparisonFile = regexp.MustCompile(`(_loki|_differential|_reference)_test\.go$`)

// lokiComparisonProfileSites are the functions of f that build a proxy without naming its profile: a Config literal
// that leaves LabelStyle or MetadataFieldMode out, or a shared constructor that does (newTestProxy, newGapTestProxy).
// A file is a comparison when its name says so or it reads recorded Loki answers.
func lokiComparisonProfileSites(name string, f *ast.File) []string {
	compares := lokiComparisonFile.MatchString(name)
	ast.Inspect(f, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && (id.Name == "lokiEngineAnswers" || id.Name == "compareRowsWithLoki") {
			compares = true
		}
		return !compares
	})
	if !compares {
		return nil
	}
	var out []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		unnamed := false
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.CallExpr:
				if id, ok := v.Fun.(*ast.Ident); ok && (id.Name == "newTestProxy" || id.Name == "newGapTestProxy") {
					unnamed = true
				}
			case *ast.CompositeLit:
				if id, ok := v.Type.(*ast.Ident); !ok || id.Name != "Config" {
					return true
				}
				set := map[string]bool{}
				for _, e := range v.Elts {
					if kv, ok := e.(*ast.KeyValueExpr); ok {
						if id, ok := kv.Key.(*ast.Ident); ok {
							set[id.Name] = true
						}
					}
				}
				unnamed = unnamed || !set["LabelStyle"] || !set["MetadataFieldMode"]
			}
			return true
		})
		if unnamed {
			out = append(out, name+" "+fn.Name.Name)
		}
	}
	return out
}

// Each comparison with Loki runs on the shipped defaults (lokiComparisonConfig), names its profile, or is listed with
// the reason it does not: a comparison on settings nobody deploys can pass where a replica answers otherwise, and fail
// where it is right. The list only shrinks: an entry whose function names its profile now fails until it is dropped.
//
// conformance: quality/loki-comparison-on-other-settings
func TestLokiComparisonsNameTheirProfile(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var sites []string
	for _, name := range files {
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		sites = append(sites, lokiComparisonProfileSites(name, f)...)
	}
	b, err := os.ReadFile(lokiComparisonProfilesFile)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]string{}
	if err := json.Unmarshal(b, &listed); err != nil {
		t.Fatal(err)
	}
	for _, s := range sites {
		if strings.TrimSpace(listed[s]) == "" {
			t.Errorf("%s compares with Loki on a proxy that does not name its profile: build it from lokiComparisonConfig", s)
		}
	}
	for s := range listed {
		if !slices.Contains(sites, s) {
			t.Errorf("%s is listed in %s and names its profile now, or is gone: drop it", s, lokiComparisonProfilesFile)
		}
	}
	if len(files) < 100 {
		t.Errorf("read %d test files", len(files))
	}
}

// The scan reads what it says it reads.
func TestLokiComparisonProfileSites(t *testing.T) {
	const src = `package proxy
func unnamed() { New(Config{BackendURL: "x"}) }
func half() { New(Config{LabelStyle: LabelStyleUnderscores}) }
func shared() { newTestProxy(t, "x") }
func named() { New(Config{LabelStyle: LabelStylePassthrough, MetadataFieldMode: MetadataFieldModeNative}) }
func shipped() { New(lokiComparisonConfig(t, "x")) }
`
	for _, tc := range []struct{ file, src, want string }{
		{"a_loki_test.go", src, "a_loki_test.go unnamed,a_loki_test.go half,a_loki_test.go shared"},
		{"a_differential_test.go", src, "a_differential_test.go unnamed,a_differential_test.go half,a_differential_test.go shared"},
		{"a_test.go", src, ""},
		{"a_test.go", src + "func reads() { lokiEngineAnswers(t, `a`, nil) }\n", "a_test.go unnamed,a_test.go half,a_test.go shared"},
	} {
		f, err := parser.ParseFile(token.NewFileSet(), tc.file, tc.src, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(lokiComparisonProfileSites(tc.file, f), ","); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.file, got, tc.want)
		}
	}
}

// The configuration is the shipped one.
func TestLokiComparisonConfigIsTheShippedProfile(t *testing.T) {
	cfg := lokiComparisonConfig(t, "http://unused")
	if cfg.LabelStyle != LabelStyleUnderscores || cfg.MetadataFieldMode != MetadataFieldModeTranslated || !cfg.EmitStructuredMetadata {
		t.Errorf("label style %q, metadata field mode %q, structured metadata %v: not what a replica without flags runs",
			cfg.LabelStyle, cfg.MetadataFieldMode, cfg.EmitStructuredMetadata)
	}
}
