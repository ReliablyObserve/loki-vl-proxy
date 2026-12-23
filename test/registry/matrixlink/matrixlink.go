// Package matrixlink ties the compatibility matrix to the registry: it joins the versions each track runs against
// (test/e2e-compat/compatibility-matrix.json) with what the registry proves, and writes
// conformance/reports/compatibility-matrix.md and conformance/registry/generated/matrix-link.json.
//
// It is the Go form of conformance/scripts/matrix_link.py and writes the same bytes. Check mode fails when a track
// names a score test that no longer exists, or when a pinned version is not among the versions the matrix runs.
package matrixlink

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// Config locates the inputs and outputs; every path is relative to Base.
type Config struct {
	Base      string // the repository root (the script ran with it as the working directory)
	Registry  string // conformance/registry
	Matrix    string // test/e2e-compat/compatibility-matrix.json
	Workflows string // .github/workflows
	Report    string // conformance/reports/compatibility-matrix.md
	Check     bool
}

// Default is the repository layout.
func Default(base string) Config {
	return Config{Base: base, Registry: "conformance/registry", Matrix: "test/e2e-compat/compatibility-matrix.json",
		Workflows: ".github/workflows", Report: "conformance/reports/compatibility-matrix.md"}
}

func (c Config) path(p string) string { return filepath.Join(c.Base, p) }

func readJSON(path string) (any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return pyjson.Decode(data)
}

// jsonOrDefault reads a JSON file when it exists, else def.
func jsonOrDefault(path string, def any) (any, error) {
	if _, err := os.Stat(path); err != nil {
		return def, nil
	}
	return readJSON(path)
}

func obj(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// scoreTestExists is the first file under test/ and internal/ (sorted) that defines the function, or "". Each tree is
// opened as a root, so a read can never leave it.
func (c Config) scoreTestExists(name string) string {
	needle := []byte("func " + name + "(")
	for _, dir := range []string{"test", "internal"} {
		root, err := os.OpenRoot(c.path(dir))
		if err != nil {
			continue
		}
		found := ""
		_ = fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil || found != "" || d.IsDir() || d.Type()&fs.ModeSymlink != 0 {
				return nil
			}
			if data, err := root.ReadFile(p); err == nil && bytes.Contains(data, needle) {
				found = dir + "/" + p
			}
			return nil
		})
		_ = root.Close()
		if found != "" {
			return found
		}
	}
	return ""
}

func isTrue(v any) bool {
	b, _ := v.(bool)
	return b
}

func verdictCount(cases map[string]any, verdict string) int {
	n := 0
	for _, c := range cases {
		if m := obj(c); m != nil && m["verdict"] == verdict {
			n++
		}
	}
	return n
}

// liveWorkflows lists the CI workflows that run the live proof.
func (c Config) liveWorkflows() []string {
	entries, err := os.ReadDir(c.path(c.Workflows))
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		n := e.Name()
		if !strings.HasSuffix(n, ".yml") && !strings.HasSuffix(n, ".yaml") {
			continue
		}
		if data, err := os.ReadFile(filepath.Join(c.path(c.Workflows), n)); err == nil && bytes.Contains(data, []byte("live_proof.py")) {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func casesDefined(root string) int {
	total := 0
	_ = filepath.WalkDir(filepath.Join(root, "cases"), func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".yaml") {
			total++
		}
		return nil
	})
	return total
}

type track struct {
	name string
	meta map[string]any
}

// orderedTracks reads the "tracks" object of the matrix in file order.
func orderedTracks(data []byte) ([]track, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, fmt.Errorf("the matrix is not an object")
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if key == "tracks" {
			tok, err := dec.Token()
			if err != nil || tok != json.Delim('{') {
				return nil, fmt.Errorf("tracks is not an object")
			}
			var out []track
			seen := map[string]int{}
			for dec.More() {
				name, err := dec.Token()
				if err != nil {
					return nil, err
				}
				var meta map[string]any
				if err := dec.Decode(&meta); err != nil {
					return nil, err
				}
				// A repeated key keeps its first position and its last value, as a Python dict does.
				if i, dup := seen[name.(string)]; dup {
					out[i].meta = meta
					continue
				}
				seen[name.(string)] = len(out)
				out = append(out, track{name.(string), meta})
			}
			_, _ = dec.Token()
			return out, nil
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("the matrix has no tracks")
}

func percent(v any) string {
	var f float64
	switch x := v.(type) {
	case json.Number:
		f, _ = strconv.ParseFloat(string(x), 64)
	case nil:
		f = 0
	}
	return strconv.FormatFloat(f*100, 'f', 0, 64) + "%"
}

func jsonString(v any, def string) string {
	if s, ok := v.(string); ok {
		return s
	}
	return def
}

// Run writes the two reports and the summary to out and returns the exit code.
func (c Config) Run(out io.Writer) (int, error) {
	matrixData, err := os.ReadFile(c.path(c.Matrix))
	if err != nil {
		return 1, err
	}
	tracks, err := orderedTracks(matrixData)
	if err != nil {
		return 1, err
	}
	matrixDoc, err := pyjson.Decode(matrixData)
	if err != nil {
		return 1, err
	}
	stack := obj(obj(matrixDoc)["stack"])
	if stack == nil {
		return 1, fmt.Errorf("the matrix has no stack")
	}
	root := c.path(c.Registry)
	summaryDoc, err := jsonOrDefault(filepath.Join(root, "generated/summary.json"), map[string]any{})
	if err != nil {
		return 1, err
	}
	summary := obj(summaryDoc)
	liveDoc, err := jsonOrDefault(filepath.Join(root, "generated/live-evidence.json"), map[string]any{"cases": map[string]any{}})
	if err != nil {
		return 1, err
	}
	live := obj(liveDoc)
	liveCases := obj(live["cases"])
	holds, gaps := verdictCount(liveCases, "holds"), verdictCount(liveCases, "gap")
	blocked := verdictCount(liveCases, "blocked")
	recorded := any("never")
	if r, ok := live["recorded"]; ok {
		recorded = r
	}
	recordedText := jsonString(recorded, fmt.Sprint(recorded))
	total := casesDefined(root)

	workflows := c.liveWorkflows()
	runner := "run by hand against a stack; no CI workflow runs it"
	if len(workflows) > 0 {
		quoted := make([]string, len(workflows))
		for i, w := range workflows {
			quoted[i] = "`" + w + "`"
		}
		runner = "run by " + strings.Join(quoted, ", ")
	}

	var problems []string
	var rows []any
	var text []rowText
	for _, t := range tracks {
		test := jsonString(t.meta["score_test"], "")
		where := ""
		if test != "" {
			where = c.scoreTestExists(test)
		}
		if test != "" && where == "" {
			problems = append(problems, fmt.Sprintf("track %s: score test %s does not exist", t.name, test))
		}
		workflow := jsonString(t.meta["workflow"], "—")
		edges, _ := t.meta["edge_cases"].([]any)
		rows = append(rows, map[string]any{"track": t.name, "workflow": workflow, "score_test": test, "where": where,
			"runtime_matrix": isTrue(t.meta["runtime_matrix"]), "edge_cases": len(edges)})
		text = append(text, rowText{t.name, workflow, test, len(edges)})
	}
	versions, components, vproblems := collectVersions(stack)
	problems = append(problems, vproblems...)

	readAPI := obj(summary["read_api"])
	if readAPI == nil {
		readAPI = summary
	}
	scores := obj(readAPI["scores"])
	if scores == nil {
		scores = map[string]any{}
	}
	link := map[string]any{"tracks": append([]any{}, rows...), "versions": versions,
		"registry": map[string]any{"scores": scores, "live_cases_hold": holds, "live_cases_gap": gaps,
			"live_cases_blocked": blocked, "live_cases_recorded": len(liveCases), "cases_defined": total, "live_recorded": recorded}}
	if err := os.WriteFile(filepath.Join(root, "generated/matrix-link.json"), pyjson.Marshal(link), 0o644); err != nil {
		return 1, err
	}

	lines := renderReport(components, versions, text, scores, runner, recordedText, len(liveCases), total, holds, gaps, blocked)
	report := c.path(c.Report)
	if err := os.MkdirAll(filepath.Dir(report), 0o755); err != nil {
		return 1, err
	}
	if err := os.WriteFile(report, []byte(strings.Join(lines, "\n")), 0o644); err != nil {
		return 1, err
	}
	fmt.Fprintf(out, "%s: %d tracks, %d components, %d problems\n", c.Report, len(rows), len(versions), len(problems))
	for _, p := range problems {
		fmt.Fprintln(out, "  "+p)
	}
	if c.Check && len(problems) > 0 {
		return 1, nil
	}
	return 0, nil
}

// collectVersions reads the stack components: their pinned and matrix versions, their sorted names and the
// components whose pinned version the matrix does not run.
func collectVersions(stack map[string]any) (map[string]any, []string, []string) {
	var problems []string
	versions := map[string]any{}
	var components []string
	for component, m := range stack {
		meta := obj(m)
		pinned, _ := meta["pinned_version"].(string)
		listed, _ := meta["matrix_versions"].([]any)
		if listed == nil {
			listed = []any{}
		}
		var pinnedV any
		if pv, ok := meta["pinned_version"]; ok {
			pinnedV = pv
		}
		versions[component] = map[string]any{"pinned": pinnedV, "matrix": listed}
		components = append(components, component)
		if pinned != "" && len(listed) > 0 {
			in := false
			for _, v := range listed {
				if v == pinned {
					in = true
				}
			}
			if !in {
				problems = append(problems, fmt.Sprintf("%s: pinned %s is not in matrix_versions", component, pinned))
			}
		}
	}
	sort.Strings(components)
	return versions, components, problems
}

type rowText struct {
	track, workflow, test string
	edge                  int
}

// renderReport is the markdown report, one string per line.
func renderReport(components []string, versions map[string]any, text []rowText, scores map[string]any, runner, recordedText string,
	recorded, total, holds, gaps, blocked int) []string {
	lines := []string{"# Compatibility matrix", "",
		"Generated by `conformance/scripts/matrix_link.py`. Versions come from `test/e2e-compat/compatibility-matrix.json`; the evidence columns come from the conformance registry.", "",
		"## Versions under test", "",
		"| Component | Pinned | Also tested |", "|---|---|---|"}
	for _, component := range components {
		meta := obj(versions[component])
		pinned := meta["pinned"]
		var also []string
		for _, v := range meta["matrix"].([]any) {
			if v != pinned {
				also = append(also, fmt.Sprint(v))
			}
		}
		alsoText := "—"
		if len(also) > 0 {
			alsoText = strings.Join(also, ", ")
		}
		pinnedText := "—"
		if p, ok := pinned.(string); ok && p != "" {
			pinnedText = p
		}
		lines = append(lines, fmt.Sprintf("| %s | `%s` | %s |", component, pinnedText, alsoText))
	}
	lines = append(lines, "", "## Tracks and their evidence", "",
		"| Track | Workflow | Score test | Edge-case groups |", "|---|---|---|---:|")
	for _, r := range text {
		test := "—"
		if r.test != "" {
			test = "`" + r.test + "`"
		}
		lines = append(lines, fmt.Sprintf("| %s | `%s` | %s | %d |", r.track, r.workflow, test, r.edge))
	}
	lines = append(lines, "", "## Registry state behind the matrix", "",
		"- Read endpoints with a test comparing the proxy against Loki: **"+percent(scores["coverage"])+"**",
		"- Read endpoints the proxy routes: **"+percent(scores["implementation"])+"**",
		"- Implemented endpoints answered natively by VictoriaLogs: **"+percent(scores["native_share_of_implemented"])+"**",
		fmt.Sprintf("- Live case proof (`conformance/scripts/live_proof.py`, %s), last run %s: %d of %d registry cases recorded: **%d hold**, **%d gaps**, **%d blocked** (one side errored or answered nothing, so nothing is proven)",
			runner, recordedText, recorded, total, holds, gaps, blocked), "")
	return lines
}
