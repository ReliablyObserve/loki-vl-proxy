package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

// The skip decision: a content key of what a fuzz target's test binary is built from and can read.

var (
	// escapes: code that can read the repository outside its own package directory, or whose behaviour
	// depends on the host.
	escapes = regexp.MustCompile(`"\.\./|\.\./\.\./|runtime\.Caller|os\.Getwd|os\.Executable|exec\.Command`)
	// unlogged: code whose reads the test binary's read log cannot show. Two of its branches end in \b, which
	// Python reads over Unicode word characters, so they carry that check by hand (see unloggedMatches).
	unlogged   = regexp.MustCompile(`exec\.Command|os\.StartProcess|syscall\.(?:Exec|ForkExec|Open)|unix\.Open`)
	sitesRe    = regexp.MustCompile(escapes.String() + "|" + unlogged.String())
	boundaryRe = regexp.MustCompile(`^(?:syscall\.(?:Exec|ForkExec|Open)|unix\.Open)$`)
)

// siteMatches is the match positions of re over text as Python's finditer reads the pattern with the \b the
// two syscall/unix branches end in: a branch that matches without a word boundary after it does not match,
// and the search goes on one character later.
func siteMatches(re *regexp.Regexp, text string) [][2]int {
	var found [][2]int
	for pos := 0; pos <= len(text); {
		loc := re.FindStringIndex(text[pos:])
		if loc == nil {
			break
		}
		start, end := pos+loc[0], pos+loc[1]
		if boundaryRe.MatchString(text[start:end]) {
			if r, _ := utf8.DecodeRuneInString(text[end:]); end < len(text) && pyre.IsWord(r) {
				pos = start + 1
				continue
			}
		}
		found = append(found, [2]int{start, end})
		pos = end
	}
	return found
}

func hasUnlogged(text string) bool { return len(siteMatches(unlogged, text)) > 0 }

// sha is the length-prefixed digest of parts, each a string or bytes.
func sha(parts ...any) string {
	h := sha256.New()
	for _, part := range parts {
		var data []byte
		switch p := part.(type) {
		case []byte:
			data = p
		case string:
			data = []byte(p)
		}
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(data)))
		h.Write(n[:])
		h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Env is everything the keys read from outside the repository tree: the Go tool, git and the bytes of the
// tool itself. Tests replace it with recorded answers.
type Env struct {
	Root       string
	KeyVersion string
	Self       []byte
	// Go runs the go tool in the root and returns its standard output.
	Go func(root string, args ...string) (string, error)
	// Tracked lists the files git tracks, NUL separated.
	Tracked func(root string) ([]byte, error)
}

// DefaultEnv runs the real go and git commands.
func DefaultEnv(root string, self []byte) Env {
	return Env{
		Root: root, KeyVersion: hashScheme, Self: self,
		Go: func(root string, args ...string) (string, error) {
			cmd, err := goCmd(root, args...)
			if err != nil {
				return "", err
			}
			var out, errb bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &errb
			if err := cmd.Run(); err != nil {
				return "", fmt.Errorf("go %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errb.String()))
			}
			return out.String(), nil
		},
		Tracked: func(root string) ([]byte, error) {
			cmd, err := gitCmd(root, "ls-files", "-z")
			if err != nil {
				return nil, err
			}
			return cmd.Output()
		},
	}
}

type memo[T any] struct {
	done bool
	val  T
	err  error
}

func (m *memo[T]) get(f func() (T, error)) (T, error) {
	if !m.done {
		m.val, m.err = f()
		m.done = true
	}
	return m.val, m.err
}

// Keyer computes target keys. What a key reads is the same for every target of a package and of the shared
// directories, so each answer is computed once per Keyer: the tree is not changed while a shard runs, and
// the replay holds every key equal to the one the script gave with no sharing.
type Keyer struct {
	Env     Env
	Inputs  string
	root    string
	goEnv   memo[string]
	modc    memo[string]
	tracked memo[string]
	dirs    map[string]*memo[[]string]
	trees   map[string]*memo[string]
	escape  map[string]*memo[bool]
	narrow  map[string]*memo[bool]
	loaded  map[string]*memo[loadedInputs]
}

type loadedInputs struct {
	Packages map[string][]string
	Sites    map[string]*big.Int
}

// NewKeyer resolves the root once.
func NewKeyer(env Env, inputs string) *Keyer {
	return &Keyer{
		Env: env, Inputs: inputs, root: resolve(env.Root),
		dirs: map[string]*memo[[]string]{}, trees: map[string]*memo[string]{}, escape: map[string]*memo[bool]{},
		narrow: map[string]*memo[bool]{}, loaded: map[string]*memo[loadedInputs]{},
	}
}

// resolve is Path.resolve(): an absolute path with the links it can follow replaced.
func resolve(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if real, err := filepath.EvalSymlinks(abs); err == nil {
		return real
	}
	return abs
}

func cached[T any](m map[string]*memo[T], key string) *memo[T] {
	if m[key] == nil {
		m[key] = &memo[T]{}
	}
	return m[key]
}

// packageDirs lists the in-module directories of the package, its test files and everything they import.
// nil with no error is doubt: a dependency outside the module and the module cache.
func (k *Keyer) packageDirs(pkg string) ([]string, error) {
	return cached(k.dirs, pkg).get(func() ([]string, error) {
		mod, err := k.modc.get(func() (string, error) {
			out, err := k.Env.Go(k.root, "env", "GOMODCACHE")
			return resolve(pyStrip(out)), err
		})
		if err != nil {
			return nil, err
		}
		listed, err := k.Env.Go(k.root, "list", "-deps", "-test", "-f", "{{if not .Standard}}{{.Dir}}{{end}}", "./"+pkg)
		if err != nil {
			return nil, err
		}
		set := map[string]bool{}
		for _, line := range pySplit(listed) {
			d := resolve(line)
			switch {
			case isPathUnder(d, k.root):
				set[d] = true
			case d == mod || !isPathUnder(d, mod):
				return nil, nil
			}
		}
		dirs := make([]string, 0, len(set))
		for d := range set {
			dirs = append(dirs, d)
		}
		sort.Slice(dirs, func(i, j int) bool { return comparePathParts(dirs[i], dirs[j]) < 0 })
		return dirs, nil
	})
}

// relUnder is Path.relative_to(root).as_posix(); an error when the path is not under the root.
func (k *Keyer) relUnder(p string) (string, error) {
	if !isPathUnder(p, k.root) {
		return "", errDoubt
	}
	if p == k.root {
		return ".", nil
	}
	return strings.TrimPrefix(p, strings.TrimRight(k.root, "/")+"/"), nil
}

// entryKind reports how os.walk sorts one directory entry: its directories (a link to one included) and files.
func entryKind(root, dir string, e os.DirEntry) (isDir, isLink bool) {
	full := filepath.Join(dir, e.Name())
	isLink = e.Type()&os.ModeSymlink != 0
	if isLink {
		st, err := statAt(root, full)
		return err == nil && st.IsDir(), true
	}
	return e.IsDir(), false
}

// treeDigest is the content digest of every file below dir: relative paths and bytes, a directory's files
// before its subdirectories, both in name order, links to files by their target text.
func (k *Keyer) treeDigest(dir string) (string, error) {
	return cached(k.trees, dir).get(func() (string, error) {
		h := sha256.New()
		var walk func(d string) error
		walk = func(d string) error {
			entries, err := os.ReadDir(d)
			if err != nil {
				return nil
			}
			var files, subdirs []string
			for _, e := range entries {
				isDir, isLink := entryKind(k.root, d, e)

				switch {
				case isDir && isLink:
				case isDir:
					if !skipDirs[e.Name()] {
						subdirs = append(subdirs, e.Name())
					}
				default:
					files = append(files, e.Name())
				}
			}
			sort.Strings(files)
			sort.Strings(subdirs)
			for _, name := range files {
				full := filepath.Join(d, name)
				rel, err := k.relUnder(full)
				if err != nil || !utf8.ValidString(rel) {
					return errDoubt
				}
				var data []byte
				if target, err := os.Readlink(full); err == nil {
					if !utf8.ValidString(target) {
						return errDoubt
					}
					data = []byte(target)
				} else if data, err = readAt(k.root, full); err != nil {
					return err
				}
				h.Write([]byte(rel + "\x00"))
				h.Write(data)
				h.Write([]byte{0})
			}
			for _, name := range subdirs {
				if err := walk(filepath.Join(d, name)); err != nil {
					return err
				}
			}
			return nil
		}
		if err := walk(dir); err != nil {
			return "", err
		}
		return hex.EncodeToString(h.Sum(nil)), nil
	})
}

// trackedDigest is the digest of every tracked file, in the byte order of its name.
func (k *Keyer) trackedDigest() (string, error) {
	return k.tracked.get(func() (string, error) {
		list, err := k.Env.Tracked(k.root)
		if err != nil {
			return "", err
		}
		var names [][]byte
		for _, f := range bytes.Split(list, []byte{0}) {
			if len(f) > 0 {
				names = append(names, f)
			}
		}
		sort.Slice(names, func(i, j int) bool { return bytes.Compare(names[i], names[j]) < 0 })
		h := sha256.New()
		for _, raw := range names {
			if !utf8.Valid(raw) {
				return "", errDoubt
			}
			h.Write(raw)
			h.Write([]byte{0})
			st, err := statAt(k.root, filepath.Join(k.root, string(raw)))
			switch {
			case err != nil:
				h.Write([]byte("<missing>"))
			case st.IsDir():
				return "", errors.New("is a directory")
			default:
				data, err := readAt(k.root, filepath.Join(k.root, string(raw)))
				if err != nil {
					return "", err
				}
				h.Write(data)
			}
			h.Write([]byte{0})
		}
		return hex.EncodeToString(h.Sum(nil)), nil
	})
}

// binaryFiles are the Go files of the package's test binary: every directory's non-test files and the
// package's own tests. The visit stops when f returns false.
func binaryFiles(dirs []string, own string, f func(path string) (bool, error)) error {
	for _, d := range dirs {
		entries, err := os.ReadDir(d)
		if err != nil {
			continue // a glob over a directory it cannot list finds nothing
		}
		var names []string
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".go") {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
		for _, name := range names {
			if d != own && strings.HasSuffix(name, "_test.go") {
				continue
			}
			more, err := f(filepath.Join(d, name))
			if err != nil || !more {
				return err
			}
		}
	}
	return nil
}

func isTestFile(path string) bool { return strings.HasSuffix(path, "_test.go") }

// siteCounts is {file: number of escape and unlogged matches} for the binary's files that have any.
func (k *Keyer) siteCounts(dirs []string, own string) (map[string]int, error) {
	counts := map[string]int{}
	err := binaryFiles(dirs, own, func(path string) (bool, error) {
		text, err := readText(path)
		if err != nil {
			return false, err
		}
		if n := len(siteMatches(sitesRe, text)); n > 0 {
			rel, err := k.relUnder(path)
			if err != nil {
				return false, err
			}
			counts[rel] = n
		}
		return true, nil
	})
	return counts, err
}

// narrowProblems say why a listed package must still be keyed on the whole tree; empty when it need not.
func (k *Keyer) narrowProblems(dirs []string, own string, sites map[string]*big.Int) ([]string, error) {
	var problems []string
	counts, err := k.siteCounts(dirs, own)
	if err != nil {
		return nil, err
	}
	rels := make([]string, 0, len(counts))
	for rel := range counts {
		rels = append(rels, rel)
	}
	sort.Strings(rels)
	for _, rel := range rels {
		recorded := sites[rel]
		if recorded == nil {
			recorded = new(big.Int)
		}
		if big.NewInt(int64(counts[rel])).Cmp(recorded) > 0 {
			problems = append(problems, fmt.Sprintf("%s: %d escape sites, %d recorded", rel, counts[rel], recorded))
		}
	}
	err = binaryFiles(dirs, own, func(path string) (bool, error) {
		if !isTestFile(path) {
			return true, nil
		}
		text, err := readText(path)
		if err != nil {
			return false, err
		}
		if hasUnlogged(text) {
			rel, err := k.relUnder(path)
			if err != nil {
				return false, err
			}
			problems = append(problems, rel+": a test file that starts processes or makes raw system calls")
		}
		return true, nil
	})
	return problems, err
}

func (k *Keyer) inputDigest(rel string) (any, error) {
	path := filepath.Join(k.root, rel)
	st, err := statAt(k.root, path)
	if err == nil && st.IsDir() {
		return k.treeDigest(path)
	}
	if err == nil && st.Mode().IsRegular() {
		data, err := readAt(k.root, path)
		if err != nil {
			return nil, err
		}
		return sha(rel, data), nil
	}
	return sha(rel, "<missing>"), nil
}

// Key is the content key of a fuzz target's inputs. ok is false when it cannot be computed (doubt): the target
// then runs.
//
// It covers the Go version and platform, go.mod and go.sum, the content of every in-module directory the
// package's test binary is built from (sources, test files, embedded files, the fuzz corpus under testdata), the
// tool itself and the target's registry row. A package whose code can read outside those directories (escapes)
// is keyed on the whole tracked tree, unless the inputs list names it and none of its files has an escape site
// the list did not record. A listed package is keyed on those directories plus its declared inputs and the
// list itself.
func (k *Keyer) Key(t Target) (key string, ok bool) {
	key, err := k.key(t)
	return key, err == nil && key != ""
}

func (k *Keyer) key(t Target) (string, error) {
	dirs, err := k.packageDirs(t.Package)
	if err != nil || dirs == nil {
		return "", errDoubt
	}
	own := resolve(filepath.Join(k.root, t.Package))
	esc, err := cached(k.escape, t.Package).get(func() (bool, error) {
		found := false
		err := binaryFiles(dirs, own, func(path string) (bool, error) {
			text, err := readText(path)
			if err != nil {
				return false, err
			}
			found = escapes.MatchString(text)
			return !found, nil
		})
		return found, err
	})
	if err != nil {
		return "", err
	}
	in, err := cached(k.loaded, k.Inputs).get(func() (loadedInputs, error) {
		packages, sites, err := loadInputs(k.Inputs)
		return loadedInputs{packages, sites}, err
	})
	if err != nil {
		return "", err
	}
	declared, listed := in.Packages[t.Package]
	narrow := false
	if listed {
		problems, err := cached(k.narrow, t.Package).get(func() (bool, error) {
			p, err := k.narrowProblems(dirs, own, in.Sites)
			return len(p) > 0, err
		})
		if err != nil {
			return "", err
		}
		narrow = !problems
	}
	goEnv, err := k.goEnv.get(func() (string, error) {
		return k.Env.Go(k.root, "env", "GOVERSION", "GOOS", "GOARCH", "CGO_ENABLED")
	})
	if err != nil {
		return "", err
	}
	gomod, err := os.ReadFile(filepath.Join(k.root, "go.mod"))
	if err != nil {
		return "", err
	}
	gosum, err := os.ReadFile(filepath.Join(k.root, "go.sum"))
	if err != nil {
		return "", err
	}
	parts := []any{k.Env.KeyVersion, goEnv, gomod, gosum, k.Env.Self, t.Package, t.Name, t.Fuzztime, t.Timeout}
	if narrow {
		list, err := os.ReadFile(k.Inputs)
		if err != nil {
			return "", err
		}
		parts = append(parts, list)
		for _, rel := range declared {
			d, err := k.inputDigest(rel)
			if err != nil {
				return "", err
			}
			parts = append(parts, d)
		}
	}
	if esc && !narrow {
		d, err := k.trackedDigest()
		if err != nil {
			return "", err
		}
		parts = append(parts, d)
	} else {
		var digests []string
		for _, d := range dirs {
			s, err := k.treeDigest(d)
			if err != nil {
				return "", err
			}
			digests = append(digests, s)
		}
		parts = append(parts, strings.Join(digests, "|"))
	}
	return sha(parts...), nil
}

// loadInputs reads the packages the inputs list names and the reviewed escape sites; a missing file lists
// nothing.
func loadInputs(path string) (packages map[string][]string, sites map[string]*big.Int, err error) {
	packages, sites = map[string][]string{}, map[string]*big.Int{}
	text, err := readStrict(path)
	if errors.Is(err, os.ErrNotExist) {
		return packages, sites, nil
	}
	if err != nil {
		return nil, nil, err
	}
	for number, line := range splitLines(text) {
		if pyStrip(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cols := strings.Split(line, "\t")
		switch {
		case len(cols) == 3 && cols[0] == "package":
			inputs := []string{}
			if cols[2] != "-" {
				inputs = pySplit(cols[2])
			}
			for _, rel := range inputs {
				for _, part := range pyParts(rel) {
					if part == ".." {
						return nil, nil, fmt.Errorf("%s:%d: an input is a path inside the repository, got %s", path, number+1, pyre.ReprString(rel))
					}
				}
				if strings.HasPrefix(rel, "/") {
					return nil, nil, fmt.Errorf("%s:%d: an input is a path inside the repository, got %s", path, number+1, pyre.ReprString(rel))
				}
			}
			packages[cols[1]] = inputs
		case len(cols) == 3 && cols[0] == "sites" && pyIsDigit(cols[2]):
			n, err := pyInt(cols[2])
			if err != nil {
				return nil, nil, fmt.Errorf("%s:%d: %w", path, number+1, err)
			}
			sites[cols[1]] = n
		default:
			return nil, nil, fmt.Errorf("%s:%d: want `package<TAB>pkg<TAB>inputs|-` or `sites<TAB>file<TAB>count`", path, number+1)
		}
	}
	return packages, sites, nil
}
