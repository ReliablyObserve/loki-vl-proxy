package main

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

// The check of fuzz_smoke_inputs.tsv: what a seed run of each listed package reads against what its key covers.

const writeSitesCommand = "go run ./test/fuzzsmoke verify --write-sites"

// verifyParallel is how many listed packages are built and run at once.
const verifyParallel = 4

type access struct{ op, path string }

// readLog is the (op, absolute path) of each open and stat in a -test.testlogfile log.
func readLog(logPath, cwd string) ([]access, error) {
	text, err := readText(logPath)
	if err != nil {
		return nil, err
	}
	var accesses []access
	for _, line := range splitLines(text) {
		op, arg, _ := strings.Cut(line, " ")
		switch op {
		case "chdir":
			cwd = normpath(joinPath(cwd, arg))
		case "open", "stat":
			accesses = append(accesses, access{op, normpath(joinPath(cwd, arg))})
		}
	}
	return accesses, nil
}

func under(p, base string) bool {
	return p == base || strings.HasPrefix(p, strings.TrimRight(base, "/")+"/")
}

func relpath(p, root string) string {
	if p == root {
		return "."
	}
	return strings.TrimPrefix(p, strings.TrimRight(root, "/")+"/")
}

// checkReads are the problems with the logged accesses, and the declared inputs never accessed. Paths outside
// the repository are not repository inputs; inside it a path must lie in an allowed directory or file, and a
// stat may also name an ancestor of one.
func checkReads(accesses []access, root string, allowed, declared []string) (problems, unused []string) {
	used := map[string]bool{}
	seen := map[string]bool{}
	for _, a := range accesses {
		if !under(a.path, root) {
			continue
		}
		rel := relpath(a.path, root)
		for _, d := range declared {
			if under(a.path, joinPath(root, d)) {
				used[d] = true
			}
		}
		skipped := false
		for _, part := range pyParts(rel) {
			if skipDirs[part] {
				skipped = true
			}
		}
		if skipped {
			seen[fmt.Sprintf("%s %s: below a directory the key never hashes", a.op, rel)] = true
			continue
		}
		ok := false
		for _, al := range allowed {
			if under(a.path, al) {
				ok = true
			}
		}
		if ok {
			continue
		}
		if a.op == "stat" {
			for _, al := range allowed {
				if under(al, a.path) {
					ok = true
				}
			}
		}
		if ok {
			continue
		}
		seen[fmt.Sprintf("%s %s: outside the package's directories and its declared inputs", a.op, rel)] = true
	}
	for p := range seen {
		problems = append(problems, p)
	}
	sort.Strings(problems)
	for _, d := range declared {
		if !used[d] {
			unused = append(unused, d)
		}
	}
	return problems, unused
}

func modulePath(root string) (string, error) {
	text, err := readStrict(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}
	for _, line := range splitLines(text) {
		if strings.HasPrefix(line, "module ") {
			f := pySplit(line)
			if len(f) < 2 {
				return "", fmt.Errorf("go.mod: no module path in %q", line)
			}
			return f[1], nil
		}
	}
	return "", fmt.Errorf("go.mod has no module line")
}

type site struct {
	rel  string
	line int
}

// unloggedSites is the (file, line) of every unlogged call in the binary's non-test files.
func (k *Keyer) unloggedSites(dirs []string, own string) ([]site, error) {
	var found []site
	err := binaryFiles(dirs, own, func(p string) (bool, error) {
		if isTestFile(p) {
			return true, nil
		}
		text, err := readText(p)
		if err != nil {
			return false, err
		}
		rel, err := k.relUnder(p)
		if err != nil {
			return false, err
		}
		for _, m := range siteMatches(unlogged, text) {
			found = append(found, site{rel, strings.Count(text[:m[0]], "\n") + 1})
		}
		return true, nil
	})
	return found, err
}

var coverageLine = pyre.Pattern(`\A(.+):(\d+)\.\d+,(\d+)\.\d+ \d+ (\d+)\z`)

// checkCoverage are the problems for unlogged call sites the seed run executed or coverage cannot place.
func checkCoverage(profile, module string, sites []site) ([]string, error) {
	text, err := readStrict(profile)
	if err != nil {
		return nil, err
	}
	type block struct{ start, end, count int }
	blocks := map[string][]block{}
	lines := splitLines(text)
	if len(lines) > 0 {
		lines = lines[1:]
	}
	num := func(s string) int {
		n := 0
		for _, r := range s {
			n = n*10 + digitValue(r)
		}
		return n
	}
	for _, line := range lines {
		m := coverageLine.FindStringSubmatch(pyStrip(line))
		if m != nil && strings.HasPrefix(m[1], module+"/") {
			rel := m[1][len(module)+1:]
			blocks[rel] = append(blocks[rel], block{num(m[2]), num(m[3]), num(m[4])})
		}
	}
	var problems []string
	for _, s := range sites {
		var counts []int
		for _, b := range blocks[s.rel] {
			if b.start <= s.line && s.line <= b.end {
				counts = append(counts, b.count)
			}
		}
		ran := false
		for _, c := range counts {
			if c != 0 {
				ran = true
			}
		}
		switch {
		case len(counts) == 0:
			problems = append(problems, fmt.Sprintf("%s:%d: coverage cannot show whether this process start ran", s.rel, s.line))
		case ran:
			problems = append(problems, fmt.Sprintf("%s:%d: ran in the seed run; a child process's reads are not logged", s.rel, s.line))
		}
	}
	return problems, nil
}

func tail400(s string) string {
	s = pyStrip(s)
	r := []rune(s)
	if len(r) > 400 {
		r = r[len(r)-400:]
	}
	return string(r)
}

// verifyPackage are the problems with the package's row in the inputs list; empty when it holds. It builds the
// package's test binary, runs the seed corpus of its smoke targets with -test.testlogfile (the read log `go
// test` uses to decide whether a cached result still holds) and requires every repository path it opened or
// stat'ed to lie in a directory the key hashes or in a declared input, and every declared input to be read.
// Process starts in non-test files must not run: the binary is built with coverage of their packages and each
// call's block must show zero.
func (k *Keyer) verifyPackage(pkg string, targets []Target, checkSites bool) ([]string, error) {
	packages, sites, err := loadInputs(k.Inputs)
	if err != nil {
		return nil, err
	}
	declared, listed := packages[pkg]
	if !listed {
		return []string{fmt.Sprintf("%s: not listed in %s", pkg, filepath.Base(k.Inputs))}, nil
	}
	var names []string
	for _, t := range smokeTargets(targets) {
		if t.Package == pkg {
			names = append(names, t.Name)
		}
	}
	if len(names) == 0 {
		return []string{pkg + ": no smoke target"}, nil
	}
	dirs, err := k.packageDirs(pkg)
	if err != nil {
		return nil, err
	}
	if dirs == nil {
		return []string{pkg + ": a dependency outside the module and the module cache"}, nil
	}
	root := k.root
	own := resolve(filepath.Join(root, pkg))
	var problems []string
	if checkSites {
		narrow, err := k.narrowProblems(dirs, own, sites)
		if err != nil {
			return nil, err
		}
		for _, p := range narrow {
			problems = append(problems, fmt.Sprintf("%s: %s (if the seed run still reads only what the key covers, `%s` records it)", pkg, p, writeSitesCommand))
		}
	}
	for _, d := range declared {
		if _, err := statAt(root, filepath.Join(root, d)); err != nil {
			problems = append(problems, fmt.Sprintf("%s: declared input %s does not exist", pkg, d))
		}
	}
	unl, err := k.unloggedSites(dirs, own)
	if err != nil {
		return nil, err
	}
	tmp, err := os.MkdirTemp("", "fuzzsmoke")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	binary, log, profile := filepath.Join(tmp, "pkg.test"), filepath.Join(tmp, "read.log"), filepath.Join(tmp, "cover.out")
	build := []string{"test", "-c", "-o", binary, "./" + pkg}
	run := []string{"-test.run=^(" + strings.Join(names, "|") + ")$", "-test.count=1", "-test.testlogfile=" + log}
	if len(unl) > 0 {
		set := map[string]bool{}
		for _, s := range unl {
			set["./"+path.Dir(s.rel)] = true
		}
		var covered []string
		for c := range set {
			covered = append(covered, c)
		}
		sort.Strings(covered)
		build = append(build, "-cover", "-covermode=count", "-coverpkg="+strings.Join(covered, ","))
		run = append(run, "-test.coverprofile="+profile)
	}
	cmd, err := goCmd(root, build...)
	if err != nil {
		return nil, err
	}
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return append(problems, fmt.Sprintf("%s: the test binary does not build: %s", pkg, tail400(errb.String()))), nil
	}
	cmd, err = testBinaryCmd(tmp, binary, own, run...)
	if err != nil {
		return nil, err
	}
	out.Reset()
	errb.Reset()
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return append(problems, fmt.Sprintf("%s: the seed run failed: %s", pkg, tail400(out.String()+errb.String()))), nil
	}
	allowed := append([]string{}, dirs...)
	for _, d := range declared {
		allowed = append(allowed, filepath.Join(root, d))
	}
	allowed = append(allowed, filepath.Join(root, "go.mod"), filepath.Join(root, "go.sum"))
	accesses, err := readLog(log, own)
	if err != nil {
		return nil, err
	}
	bad, unused := checkReads(accesses, root, allowed, declared)
	for _, p := range bad {
		problems = append(problems, pkg+": "+p)
	}
	for _, d := range unused {
		problems = append(problems, fmt.Sprintf("%s: declared input %s is not read; remove it", pkg, d))
	}
	if len(unl) > 0 {
		module, err := modulePath(root)
		if err != nil {
			return nil, err
		}
		cov, err := checkCoverage(profile, module, unl)
		if err != nil {
			return nil, err
		}
		for _, p := range cov {
			problems = append(problems, pkg+": "+p)
		}
	}
	return problems, nil
}

// verify checks every listed package; with writeSites it records the current escape sites once all hold.
func (k *Keyer) verify(targets []Target, writeSites bool) ([]string, error) {
	packages, _, err := loadInputs(k.Inputs)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(packages))
	for p := range packages {
		names = append(names, p)
	}
	sort.Strings(names)
	// The go tool's answers are asked for once, in order; the seed runs of the packages are independent builds and
	// runs, so a few go at once, and their problems are put back in the order of the packages.
	dirsOf := make([][]string, len(names))
	for i, pkg := range names {
		d, err := k.packageDirs(pkg)
		if err != nil {
			return nil, err
		}
		dirsOf[i] = d
	}
	type result struct {
		problems []string
		err      error
	}
	results := make([]result, len(names))
	var wg sync.WaitGroup
	slots := make(chan struct{}, verifyParallel)
	for i, pkg := range names {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			p, err := k.verifyPackage(pkg, targets, !writeSites)
			results[i] = result{p, err}
		}()
	}
	wg.Wait()
	var problems []string
	counts := map[string]int{}
	for i, pkg := range names {
		if results[i].err != nil {
			return nil, results[i].err
		}
		problems = append(problems, results[i].problems...)
		if len(dirsOf[i]) > 0 {
			c, err := k.siteCounts(dirsOf[i], resolve(filepath.Join(k.root, pkg)))
			if err != nil {
				return nil, err
			}
			for rel, n := range c {
				counts[rel] = n
			}
		}
	}
	if writeSites && len(problems) == 0 {
		text, err := readText(k.Inputs)
		if err != nil {
			return nil, err
		}
		var kept []string
		for _, line := range splitLines(text) {
			if !strings.HasPrefix(line, "sites\t") {
				kept = append(kept, line)
			}
		}
		rels := make([]string, 0, len(counts))
		for rel := range counts {
			rels = append(rels, rel)
		}
		sort.Strings(rels)
		for _, rel := range rels {
			kept = append(kept, fmt.Sprintf("sites\t%s\t%d", rel, counts[rel]))
		}
		if err := os.WriteFile(k.Inputs, []byte(strings.Join(kept, "\n")+"\n"), 0o644); err != nil {
			return nil, err
		}
	}
	return problems, nil
}
