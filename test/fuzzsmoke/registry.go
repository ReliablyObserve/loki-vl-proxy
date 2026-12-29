package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

const (
	shardJob = "fuzz-smoke-shard"
	// maxUnscheduled: the unscheduled list may only shrink; lower it when a target moves to `smoke`.
	maxUnscheduled = 1
	registryName   = "fuzz_smoke_targets.tsv"
	inputsName     = "fuzz_smoke_inputs.tsv"
	registryDir    = "scripts/ci"
)

var (
	fuzzFunc     = pyre.Pattern(`(?m)^func (Fuzz\w*)\(\s*\w+\s+\*testing\.F\s*\)`)
	fuzztimeForm = pyre.Pattern(`\A\d+[smh]\z`)
	skipDirs     = map[string]bool{".git": true, "node_modules": true, "vendor": true}
)

// Target is one row of fuzz_smoke_targets.tsv.
type Target struct {
	Status, Package, Name, Fuzztime, Timeout, Description string
}

// Ident is the (package, name) pair a row is known by.
func (t Target) Ident() [2]string { return [2]string{t.Package, t.Name} }

// Command is the go test command line that fuzzes the target.
func (t Target) Command() []string {
	cmd := []string{"go", "test", "./" + t.Package, "-run", "^$", "-fuzz=^" + t.Name + "$", "-fuzztime=" + t.Fuzztime}
	if t.Timeout != "-" {
		cmd = append(cmd, "-timeout="+t.Timeout)
	}
	return cmd
}

// parseRegistry reads the rows; an error names the first bad line.
func parseRegistry(text, name string) ([]Target, error) {
	var targets []Target
	for number, line := range splitLines(text) {
		if pyStrip(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cols := strings.Split(line, "\t")
		if len(cols) != 6 || (cols[0] != "smoke" && cols[0] != "unscheduled") {
			return nil, fmt.Errorf("%s:%d: want 6 tab-separated columns starting smoke|unscheduled", name, number+1)
		}
		targets = append(targets, Target{cols[0], cols[1], cols[2], cols[3], cols[4], cols[5]})
	}
	return targets, nil
}

func loadRegistry(path string) ([]Target, error) {
	text, err := readStrict(path)
	if err != nil {
		return nil, err
	}
	return parseRegistry(text, path)
}

// discover returns every Fuzz function in the tree's test files, as package -> names.
func discover(root string) (map[[2]string]bool, error) {
	found := map[[2]string]bool{}
	var walk func(dir string) error
	walk = func(dir string) error {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil // os.walk skips what it cannot list
		}
		for _, e := range entries {
			full := filepath.Join(dir, e.Name())
			isDir, isLink := e.IsDir(), e.Type()&fs.ModeSymlink != 0
			if isLink {
				if st, err := statAt(root, full); err == nil && st.IsDir() {
					continue // a link to a directory is listed with the directories, never entered
				}
			}
			if isDir {
				if !skipDirs[e.Name()] {
					if err := walk(full); err != nil {
						return err
					}
				}
				continue
			}
			if !strings.HasSuffix(e.Name(), "_test.go") {
				continue
			}
			text, err := readTextIn(root, full)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, dir)
			pkg := filepath.ToSlash(rel)
			for _, m := range fuzzFunc.FindAllStringSubmatch(text, -1) {
				found[[2]string{pkg, m[1]}] = true
			}
		}
		return nil
	}
	return found, walk(root)
}

var (
	shardJobBody = regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(shardJob) + `:\n`)
	nextJob      = regexp.MustCompile(`(?m)^  [A-Za-z0-9_-]+:\n`)
	shardMatrix  = pyre.Pattern(`shard:\s*\[([^\]]*)\]`)
)

// shardCount is the number of shards the CI matrix runs, read from the workflow text.
func shardCount(workflow, name string) (int, error) {
	text := pyre.UniversalNewlines(workflow)
	var matrix []string
	if h := shardJobBody.FindStringIndex(text); h != nil {
		body := text[h[1]:]
		if n := nextJob.FindStringIndex(body); n != nil {
			body = body[:n[0]]
		}
		if m := shardMatrix.FindStringSubmatch(body); m != nil {
			matrix = []string{m[1]}
		}
	}
	if matrix == nil {
		return 0, fmt.Errorf("%s has no `shard: [...]` matrix in %s", shardJob, name)
	}
	var shards []string
	for _, s := range strings.Split(matrix[0], ",") {
		if s = pyStrip(s); s != "" {
			shards = append(shards, s)
		}
	}
	for i, s := range shards {
		if s != fmt.Sprint(i+1) {
			return 0, fmt.Errorf("%s matrix must be 1..N, got %s", shardJob, pyListRepr(shards))
		}
	}
	return len(shards), nil
}

func pyListRepr(items []string) string {
	parts := make([]string, len(items))
	for i, s := range items {
		parts[i] = pyre.ReprString(s)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func smokeTargets(targets []Target) []Target {
	var out []Target
	for _, t := range targets {
		if t.Status == "smoke" {
			out = append(out, t)
		}
	}
	return out
}

// assign is the shard (1-based) of each smoke target: row order modulo the shard count.
func assign(targets []Target, shards int) map[[2]string]int {
	out := map[[2]string]int{}
	for i, t := range smokeTargets(targets) {
		out[t.Ident()] = i%shards + 1
	}
	return out
}

func shardTargets(targets []Target, shard, shards int) []Target {
	mine := assign(targets, shards)
	var out []Target
	for _, t := range smokeTargets(targets) {
		if mine[t.Ident()] == shard {
			out = append(out, t)
		}
	}
	return out
}

// check returns every violation: dead rows, unaccounted functions and sharding gaps.
func check(targets []Target, tree map[[2]string]bool, shards int) []string {
	var problems []string
	seen := map[[2]string]bool{}
	for _, t := range targets {
		if seen[t.Ident()] {
			problems = append(problems, fmt.Sprintf("%s %s: listed twice", t.Package, t.Name))
		}
		seen[t.Ident()] = true
		if !tree[t.Ident()] {
			problems = append(problems, fmt.Sprintf("%s %s: dead row, no such Fuzz function in the tree", t.Package, t.Name))
		}
		if t.Status == "smoke" && !fuzztimeForm.MatchString(t.Fuzztime) {
			problems = append(problems, fmt.Sprintf("%s %s: smoke row needs a fuzztime like 12s, got %s", t.Package, t.Name, pyre.ReprString(t.Fuzztime)))
		}
	}
	var missing [][2]string
	for id := range tree {
		if !seen[id] {
			missing = append(missing, id)
		}
	}
	sort.Slice(missing, func(i, j int) bool {
		if missing[i][0] != missing[j][0] {
			return missing[i][0] < missing[j][0]
		}
		return missing[i][1] < missing[j][1]
	})
	for _, id := range missing {
		problems = append(problems, fmt.Sprintf("%s %s: in the tree but not in %s; add it as `smoke` (or, to leave it a seed-corpus test, `unscheduled`)", id[0], id[1], registryName))
	}
	var unscheduled []Target
	for _, t := range targets {
		if t.Status == "unscheduled" {
			unscheduled = append(unscheduled, t)
		}
	}
	for _, t := range unscheduled {
		if pyStrip(t.Description) == "" || t.Description == "-" {
			problems = append(problems, fmt.Sprintf("%s %s: an unscheduled row needs the reason in its description", t.Package, t.Name))
		}
	}
	if len(unscheduled) > maxUnscheduled {
		problems = append(problems, fmt.Sprintf("%d unscheduled targets, the list may only shrink (cap %d): make the new target `smoke`", len(unscheduled), maxUnscheduled))
	}
	if shards < 1 {
		return append(problems, "shard count must be at least 1")
	}
	var placed, expected []string
	for k := 1; k <= shards; k++ {
		for _, t := range shardTargets(targets, k, shards) {
			placed = append(placed, t.Package+"\x00"+t.Name)
		}
	}
	for _, t := range smokeTargets(targets) {
		expected = append(expected, t.Package+"\x00"+t.Name)
	}
	distinct := map[string]bool{}
	for _, p := range placed {
		distinct[p] = true
	}
	sort.Strings(placed)
	sort.Strings(expected)
	if strings.Join(placed, "\n") != strings.Join(expected, "\n") || len(placed) != len(distinct) {
		problems = append(problems, "every smoke target must be assigned to exactly one shard")
	}
	return problems
}

var errDoubt = errors.New("no key")
