package proxy

import (
	"encoding/json"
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

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// limitSitesPath holds the ratchet of limit decisions made outside the limit resolver, counted from the source by
// TestLimitSites.
var limitSitesPath = filepath.Join("..", "..", "conformance", "registry", "limit-sites.json")

// limitSiteDirs are the packages whose production code the ratchet reads.
var limitSiteDirs = []string{".", filepath.Join("..", "queryplan"), filepath.Join("..", "queryplan", "physical"), filepath.Join("..", "queryplan", "lower")}

// limitResolverFiles are the resolver and its constructor table: the limit answers they build are the resolver's.
var limitResolverFiles = map[string]bool{"limit_resolver.go": true, "limit_errors.go": true}

// limitConstructors build a limit answer: Loki's (internal/lokierr) and the proxy's own (limit_errors.go).
var limitConstructors = map[string]bool{
	"SeriesLimitOf": true, "SeriesLimit": true, "IndexSeriesLimit": true, "LimitReached": true, "QueryTooComplex": true,
	"PlanTimeExceeded": true, "ResponseTooLarge": true, "QueueFull": true, "QueueFullAt": true, "TooManyPoints": true,
	"QueryLength": true, "InputTooLong": true, "PostTooLarge": true,
	"newBufferLimitError": true, "newBackendBodyTooLarge": true, "newLabelValuesTooLarge": true, "newRowLimitError": true,
	"newBinaryBudgetError": true, "newHeavyQueueFull": true, "newManualMetricResponseTooLarge": true,
}

// limitFallbackPredicates decide locally on a limit answer: each is a fallback branch the resolver's chains replace.
var limitFallbackPredicates = map[string]bool{
	"isRowLimitError": true, "isSeriesLimitError": true, "isBinaryBudgetError": true, "isHeavyQueryQueueFull": true,
	"isPlanTimeError": true,
}

// limitFallbackSentinels are the limit sentinels an errors.Is branch decides on.
var limitFallbackSentinels = map[string]bool{"errBodyTooLarge": true, "errManualMetricResponseTooLarge": true}

var limitConstName = regexp.MustCompile(`(?i)max|limit|budget|cap|threshold`)

// statusName is an operand an HTTP status is compared with; such a comparison with 100-599 is not a bound.
var statusName = regexp.MustCompile(`(?i)status|code`)

// limitInternalCapacities are constants a comparison may use without a registry entry, each with the reason it never
// changes a client answer (memo sizes, log gates, probe depths, batch sizes). Review every addition.
var limitInternalCapacities = map[string]string{
	"traceRateMax":     "startup validation of the local export sampling rate, never checked against client traffic",
	"traceClientLimit": "maximum completed VictoriaLogs spans exported per trace, extra calls are counted and their results are unchanged",
	// rootSpelledExtrema is optional. None of these select a client error or
	// truncate an answer. The ordinary stats and spelling reads remain available.
	"rootSpellingRepeatThreshold": "minimum repetition to try grouping on the next range read",
	"rootSpellingMaxLineBytes":    "a longer line leaves naming to the selective read",
	"rootSpellingMaxGroups":       "a wider projection is discarded and read by canonical labels",
	// A full level-chain memo or an oversized entry only triggers another parse.
	// The guarded query and the answer are identical on a miss.
	"maxLevelChainLocations":      "number of cached level-chain locations",
	"maxLevelChainLocationBytes":  "length of each cached query or phase",
	"maxLevelChainEntryBytes":     "aggregate bytes retained by one level-chain memo entry",
	"AnswerSettledDeleteQuietMax": "the upper bound of a start-up flag value (-cache-answer-settled-delete-quiet-period): checked once at start, never against a request",
	"answerSettledEpochMemoMax":   "the size of a per-tenant memo of delete epochs; past it, tenants without a delete are dropped and read again; no client answer depends on it",
	"listedProjectionMemoMax":     "the size of the projected-row memo of one read; past it, a row builds its labels again; no client answer depends on it",
	"deleteTombstoneGenMemoMax":   "the size of the per-tenant memo of delete generations (delete_tombstones.go); past it, tenants with no delete known are dropped and read again from the cache; no client answer depends on it",
	// The memo of structured-metadata series filters (metadata_series.go): a full memo drops an expired or the oldest entry;
	// a filter missing from it is built again, so no request is refused and no answer changes.
	"seriesSpecCacheMax": "memo size of rebuilt series filters",
	// The largest failed answer a request flight holds or hands to a follower (error_flights.go); the fleet flight's
	// owner relays a failure up to it (fleet_flight.go). A larger failure is not shared: the follower or the asking
	// replica answers the request itself, with the same answer, so no client answer changes.
	"errorFlightMaxAnswerBytes": "largest failed answer a flight shares; a larger one is answered by each request itself",
	"maxCanonicalLabelsKeyHint": "room reserved before a series key is written (labels.go); a longer key grows as it is written; no client answer depends on it",
	// The sources a replica keeps a request rate for as the owner of fleet flight keys (fleet_flight_guard.go): past it
	// the sources share one rate, so a peer is held to a common budget at worst and no answer changes.
	"fleetFlightMaxSources": "size of the per-source rate table of the fleet flight route",
	// The byte count of a trunc read from counts and short lines (template_trunc_bytes.go): a larger trunc is read
	// entry by entry, with the same answer.
	"templateTruncMaxBytes": "the largest trunc a regular expression finds the short lines of (RE2 repeats at most 1000 times)",
	// The memo of projected unpack trees and texts (numeric_unpack_projection.go): a text past it is built again from
	// its tree, so no request is refused and no answer changes.
	"numericProjectionMemoMax": "memo size of projected unpack trees and texts",
	// The listing times and cut counts of the inventory count budget (metadata_inventory_count_budget.go), in each
	// replica's memory: a full map drops one entry, and that scope's next count waits only the -inventory-count-budget
	// floor until its next listing. A count only confirms a bucket, so no label answer depends on it.
	"inventoryScanTimesMax": "memo size of listing times and cut counts of the inventory count budget",
}

// limitSiteCategories are the ratchet's categories:
//   - constructor_calls: limit answers built outside the resolver;
//   - bound_comparisons: a value compared with an integer literal of at least 64, or with a constant named like a
//     limit (max, limit, budget, cap, threshold): a bound the registry may not know;
//   - fallback_branches: a local decision on a limit answer (the predicates above, errors.Is on a limit sentinel).
var limitSiteCategories = []string{"constructor_calls", "bound_comparisons", "fallback_branches"}

type limitSitesFile struct {
	Description string                    `json:"description"`
	Totals      map[string]int            `json:"totals"`
	Files       map[string]map[string]int `json:"files"`
	// UnrecordedLimitAnswers are the route cells of TestLimitHitsCountedOnEveryRoute whose limit answer is not counted
	// in loki_vl_proxy_limit_hits_total: a list that may only shrink.
	UnrecordedLimitAnswers []string `json:"unrecorded_limit_answers"`
}

type limitSiteCounts map[string]map[string]int

func (c limitSiteCounts) add(cat, file string) {
	if c[cat] == nil {
		c[cat] = map[string]int{}
	}
	c[cat][file]++
}

func (c limitSiteCounts) total(cat string) int {
	n := 0
	for _, v := range c[cat] {
		n += v
	}
	return n
}

// countLimitSites walks the production code of limitSiteDirs. It also returns the resolver IDs named at a check site
// (a call of limitExceeded, Check or Value with a limitspec ID).
func countLimitSites(t *testing.T) (limitSiteCounts, map[string]bool) {
	t.Helper()
	counts := limitSiteCounts{}
	checked := map[string]bool{}
	for _, dir := range limitSiteDirs {
		fset := token.NewFileSet()
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		var parsed []*ast.File
		var names []string
		consts := map[string]bool{}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			parsed, names = append(parsed, f), append(names, path)
			for _, decl := range f.Decls {
				if gd, ok := decl.(*ast.GenDecl); ok && gd.Tok == token.CONST {
					for _, spec := range gd.Specs {
						for _, name := range spec.(*ast.ValueSpec).Names {
							consts[name.Name] = true
						}
					}
				}
			}
		}
		for i, f := range parsed {
			rel := filepath.ToSlash(filepath.Join("internal", "proxy", names[i]))
			resolver := dir == "." && limitResolverFiles[filepath.Base(names[i])]
			ast.Inspect(f, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.CallExpr:
					name := calleeName(n.Fun)
					switch {
					case limitConstructors[name] && !resolver:
						counts.add("constructor_calls", rel)
					case limitFallbackPredicates[name]:
						counts.add("fallback_branches", rel)
					case name == "Is" && len(n.Args) == 2 && limitFallbackSentinels[calleeName(n.Args[1])]:
						counts.add("fallback_branches", rel)
					case name == "limitExceeded" || name == "Check" || name == "Value":
						for _, arg := range n.Args {
							if sel, ok := arg.(*ast.SelectorExpr); ok {
								if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "limitspec" {
									checked[sel.Sel.Name] = true
								}
							}
						}
					}
				case *ast.BinaryExpr:
					switch n.Op {
					case token.GTR, token.GEQ, token.LSS, token.LEQ:
						if isStatusComparison(n) {
							break
						}
						if isBoundOperand(n.X, consts) || isBoundOperand(n.Y, consts) {
							counts.add("bound_comparisons", rel)
						}
					}
				}
				return true
			})
		}
	}
	return counts, checked
}

// calleeName is the name a call or argument names: f, pkg.F or x.f.
func calleeName(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return e.Sel.Name
	case *ast.IndexExpr:
		return calleeName(e.X)
	}
	return ""
}

// isStatusComparison is an HTTP status (an operand named status or code) compared with a literal in 100-599.
func isStatusComparison(n *ast.BinaryExpr) bool {
	status := func(lit, other ast.Expr) bool {
		b, ok := lit.(*ast.BasicLit)
		if !ok || b.Kind != token.INT {
			return false
		}
		v, err := strconv.Atoi(b.Value)
		return err == nil && v >= 100 && v <= 599 && statusName.MatchString(calleeName(other))
	}
	return status(n.X, n.Y) || status(n.Y, n.X)
}

func isBoundOperand(e ast.Expr, consts map[string]bool) bool {
	switch e := e.(type) {
	case *ast.BasicLit:
		if e.Kind != token.INT {
			return false
		}
		v, err := strconv.ParseInt(strings.ReplaceAll(e.Value, "_", ""), 0, 64)
		return err == nil && v >= 64
	case *ast.Ident:
		_, internal := limitInternalCapacities[e.Name]
		return consts[e.Name] && limitConstName.MatchString(e.Name) && !internal
	case *ast.ParenExpr:
		return isBoundOperand(e.X, consts)
	case *ast.CallExpr:
		// A conversion such as int64(maxX) is the constant it converts.
		if len(e.Args) == 1 {
			if _, ok := e.Fun.(*ast.Ident); ok {
				return isBoundOperand(e.Args[0], consts)
			}
		}
	}
	return false
}

// TestLimitSites holds the limit decisions made outside the limit resolver (limit_resolver.go) to the counts committed
// in conformance/registry/limit-sites.json: a category that grows fails, naming the files that grew, and one that falls
// fails until the file holds the new count (LVP_LIMIT_SITES_UPDATE=1 rewrites it). Every resolver bound has a check
// site. Each category goes to 0 as the routes move their bounds behind the resolver; a new limit goes through it.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver, operator-configurable-limits
func TestLimitSites(t *testing.T) {
	counts, checked := countLimitSites(t)
	for id := limitspec.None + 1; id < limitspec.Count; id++ {
		if !checked[limitspecIDName(id)] {
			t.Errorf("resolver bound %s has no check site (limitExceeded, Check or Value)", id.Name())
		}
	}
	got := limitSitesFile{Totals: map[string]int{}, Files: map[string]map[string]int{}}
	for _, cat := range limitSiteCategories {
		got.Totals[cat] = counts.total(cat)
		got.Files[cat] = counts[cat]
		if got.Files[cat] == nil {
			got.Files[cat] = map[string]int{}
		}
	}
	var want limitSitesFile
	raw, err := os.ReadFile(limitSitesPath)
	if err == nil {
		err = json.Unmarshal(raw, &want)
	}
	if os.Getenv("LVP_LIMIT_SITES_UPDATE") == "1" {
		got.Description, got.UnrecordedLimitAnswers = want.Description, want.UnrecordedLimitAnswers
		out, err := json.MarshalIndent(got, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(limitSitesPath, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %s: %v", limitSitesPath, got.Totals)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", limitSitesPath, err)
	}
	const update = "run LVP_LIMIT_SITES_UPDATE=1 go test ./internal/proxy -run '^TestLimitSites$' and commit conformance/registry/limit-sites.json"
	for _, cat := range limitSiteCategories {
		have, limit := got.Totals[cat], want.Totals[cat]
		grown := grownFiles(got.Files[cat], want.Files[cat])
		switch {
		case have > limit:
			t.Errorf("%s grew from %d to %d (declare the bound in the limits registry and check it through the limit resolver, limit_resolver.go); files above their committed count: %s",
				cat, limit, have, grown)
		case grown != "":
			t.Errorf("%s gained sites in %s although its total did not grow: check the bound through the limit resolver", cat, grown)
		case have < limit:
			t.Errorf("%s fell from %d to %d: %s", cat, limit, have, update)
		}
	}
}

// limitspecIDName is the Go name of a limitspec ID, as a check site spells it.
func limitspecIDName(id limitspec.ID) string {
	names := map[limitspec.ID]string{
		limitspec.BinaryEvaluations:      "BinaryEvaluations",
		limitspec.BinaryDepth:            "BinaryDepth",
		limitspec.BinaryOperandSamples:   "BinaryOperandSamples",
		limitspec.BinaryOutputSamples:    "BinaryOutputSamples",
		limitspec.MetricEvalPoints:       "MetricEvalPoints",
		limitspec.LokiPointsPerSeries:    "LokiPointsPerSeries",
		limitspec.JSONErrorProbes:        "JSONErrorProbes",
		limitspec.JSONErrorProbeDepth:    "JSONErrorProbeDepth",
		limitspec.JSONErrorHits:          "JSONErrorHits",
		limitspec.JSONErrorLookups:       "JSONErrorLookups",
		limitspec.JSONErrorLookupRows:    "JSONErrorLookupRows",
		limitspec.JSONErrorMemoEntries:   "JSONErrorMemoEntries",
		limitspec.JSONErrorMemoBytes:     "JSONErrorMemoBytes",
		limitspec.JSONErrorMemoTextBytes: "JSONErrorMemoTextBytes",
		limitspec.JSONErrorCensusRows:    "JSONErrorCensusRows",
		limitspec.MetadataSeriesReadRows: "MetadataSeriesReadRows",
		limitspec.QuerySeries:            "QuerySeries",
		limitspec.TemplateFunctionBytes:  "TemplateFunctionBytes",
		limitspec.TemplateRegexpWork:     "TemplateRegexpWork",
		limitspec.InventoryCountBudget:   "InventoryCountBudget",
		limitspec.InventoryCountSlowFor:  "InventoryCountSlowFor",
		limitspec.LogOrderRows:           "LogOrderRows",
		limitspec.LogOrderKeyBytes:       "LogOrderKeyBytes",
		limitspec.DeleteTasksPerTenant:   "DeleteTasksPerTenant",
	}
	name, ok := names[id]
	if !ok {
		return "unnamed " + strconv.Itoa(int(id)) + ": add it to limitspecIDName"
	}
	return name
}

// TestLimitSitesCountsWhatItNames: the scan finds a site of every category in a sample of each, so a scan that stops
// seeing a category cannot pass as a fall.
// conformance: semantics/limits-group-d-known-difference, limits-group-d-resolver
func TestLimitSitesCountsWhatItNames(t *testing.T) {
	src := `package x
const maxThings = 3
func f(err error, n int) {
	_ = lokierr.LimitReached("-f", 1, nil)
	_ = newRowLimitError(1, "rows", 2)
	if isRowLimitError(err) || errors.Is(err, errBodyTooLarge) {}
	if n > 1000 || n >= maxThings || n < int64(maxThings) || n > 63 {}
	if resp.StatusCode >= 400 || w.status < 500 {}
}`
	f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	consts := map[string]bool{"maxThings": true}
	got := map[string]int{}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			name := calleeName(n.Fun)
			switch {
			case limitConstructors[name]:
				got["constructor_calls"]++
			case limitFallbackPredicates[name], name == "Is" && len(n.Args) == 2 && limitFallbackSentinels[calleeName(n.Args[1])]:
				got["fallback_branches"]++
			}
		case *ast.BinaryExpr:
			if (n.Op == token.GTR || n.Op == token.GEQ || n.Op == token.LSS) && !isStatusComparison(n) && (isBoundOperand(n.X, consts) || isBoundOperand(n.Y, consts)) {
				got["bound_comparisons"]++
			}
		}
		return true
	})
	want := map[string]int{"constructor_calls": 2, "fallback_branches": 2, "bound_comparisons": 3}
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if got[k] != want[k] {
			t.Errorf("%s: %d, want %d", k, got[k], want[k])
		}
	}
}
