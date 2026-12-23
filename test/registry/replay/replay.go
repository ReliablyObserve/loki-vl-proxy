// Package replay holds what the equivalence tests of the Go forms of the conformance scripts share. The answers of a
// Python script are committed as test data (a gzip file): a frozen copy of the inputs, and for each case the edits made
// to them, the arguments, the exit status, what the script printed and the hash of every file it wrote or changed. The
// Go command must give the same, byte for byte. To record again, point the package's test at the directory holding the
// old script (the variable each test names); recording is the only time Python runs.
package replay

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Case is one recorded run.
type Case struct {
	Name   string             `json:"name"`
	Args   []string           `json:"args"`
	Patch  map[string]*string `json:"patch"`
	Code   int                `json:"code"`
	Stdout string             `json:"stdout"`
	Stderr string             `json:"stderr"`
	Files  map[string]string  `json:"files"`
}

// Reference is the frozen inputs and the recorded cases.
type Reference struct {
	Base  map[string]string `json:"base"`
	Cases []Case            `json:"cases"`
}

// Tree is a set of files, path to text.
type Tree map[string]string

// Clone copies the tree.
func (t Tree) Clone() Tree {
	c := Tree{}
	for k, v := range t {
		c[k] = v
	}
	return c
}

// Replace changes the first occurrence of old in a file; it panics when the file or the text is not there, so a
// case that no longer edits what it means to fails loudly.
func (t Tree) Replace(path, old, repl string) {
	text, ok := t[path]
	if !ok || !strings.Contains(text, old) {
		panic(fmt.Sprintf("%s has no %q", path, old))
	}
	t[path] = strings.Replace(text, old, repl, 1)
}

// JSONEdit changes a JSON file through its decoded form (keys come out sorted).
func (t Tree) JSONEdit(path string, fn func(m map[string]any)) {
	dec := json.NewDecoder(strings.NewReader(t[path]))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		panic(err)
	}
	fn(m)
	out, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		panic(err)
	}
	t[path] = string(out) + "\n"
}

// Write puts the tree under dir.
func Write(dir string, t Tree) {
	for p, text := range t {
		full := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			panic(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			panic(err)
		}
	}
}

// Hashes is the sha256 of every file under dir, read through a root so a link cannot lead the walk out of it.
func Hashes(dir string) map[string]string {
	out := map[string]string{}
	root, err := os.OpenRoot(dir)
	if err != nil {
		panic(err)
	}
	defer func() { _ = root.Close() }()
	_ = fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		b, _ := root.ReadFile(p)
		sum := sha256.Sum256(b)
		out[p] = hex.EncodeToString(sum[:])
		return nil
	})
	return out
}

func changed(before, after map[string]string) map[string]string {
	out := map[string]string{}
	for p, h := range after {
		if before[p] != h {
			out[p] = h
		}
	}
	for p := range before {
		if _, ok := after[p]; !ok {
			out[p] = ""
		}
	}
	return out
}

// Runner runs the Go command in dir with the arguments and returns its exit status.
type Runner func(dir string, args []string, stdout, stderr io.Writer) int

func expand(args []string, dir string) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = strings.ReplaceAll(a, "{{dir}}", dir)
	}
	return out
}

// RunGo runs the Go command on a tree and returns the facts a recorded case holds.
func RunGo(tr Tree, args []string, run Runner) Case {
	dir, err := os.MkdirTemp("", "replay")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	Write(dir, tr)
	before := Hashes(dir)
	var out, errb bytes.Buffer
	code := run(dir, expand(args, dir), &out, &errb)
	return Case{Code: code, Stdout: out.String(), Stderr: errb.String(), Files: changed(before, Hashes(dir))}
}

// Command builds the command that runs the old script for one case: the directory it runs in (its working
// directory) and the arguments, with {{dir}} already replaced.
type Command func(dir string, args []string) *exec.Cmd

// RunPython runs the old script on a tree and returns the same facts.
func RunPython(t *testing.T, tr Tree, build Command, args []string) Case {
	t.Helper()
	dir := t.TempDir()
	Write(dir, tr)
	before := Hashes(dir)
	cmd := build(dir, expand(args, dir))
	cmd.Dir = dir
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	code := 0
	if err := cmd.Run(); err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatal(err)
		}
		code = ee.ExitCode()
	}
	return Case{Code: code, Stdout: out.String(), Stderr: errb.String(), Files: changed(before, Hashes(dir))}
}

// DiffPatch is the edits that turn base into t.
func DiffPatch(base, t Tree) map[string]*string {
	patch := map[string]*string{}
	for p, text := range t {
		if base[p] != text {
			s := text
			patch[p] = &s
		}
	}
	for p := range base {
		if _, ok := t[p]; !ok {
			patch[p] = nil
		}
	}
	return patch
}

// ApplyPatch is base with the edits made.
func ApplyPatch(base Tree, patch map[string]*string) Tree {
	t := base.Clone()
	for p, text := range patch {
		if text == nil {
			delete(t, p)
		} else {
			t[p] = *text
		}
	}
	return t
}

// Def is one case to record: its arguments and how it edits the base tree.
type Def struct {
	Name string
	Args []string
	Mut  func(t Tree)
}

// Record runs the Python script on every definition and returns the reference. A case on which the script crashes
// with a traceback is skipped (outside its contract) and logged.
func Record(t *testing.T, base Tree, defs []Def, build Command) Reference {
	ref := Reference{Base: base}
	for _, d := range defs {
		tr := base.Clone()
		d.Mut(tr)
		rec := RunPython(t, tr, build, d.Args)
		if strings.Contains(rec.Stderr, "Traceback") {
			lines := strings.Split(strings.TrimSpace(rec.Stderr), "\n")
			t.Logf("skipped %q: the script crashed on it (outside its contract): %s", d.Name, lines[len(lines)-1])
			continue
		}
		rec.Name, rec.Args, rec.Patch = d.Name, d.Args, DiffPatch(base, tr)
		ref.Cases = append(ref.Cases, rec)
	}
	return ref
}

// WriteReference stores the reference, compressed.
func WriteReference(t *testing.T, path string, ref Reference) {
	var raw bytes.Buffer
	enc := json.NewEncoder(&raw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(ref); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&out, gzip.BestCompression)
	_, _ = zw.Write(raw.Bytes())
	_ = zw.Close()
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// ReadReference loads a stored reference.
func ReadReference(t *testing.T, path string) Reference {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var ref Reference
	if err := json.NewDecoder(zr).Decode(&ref); err != nil {
		t.Fatal(err)
	}
	return ref
}

// Verify runs every recorded case through the Go command and compares exit status, both streams and the hash of
// every file written.
func Verify(t *testing.T, ref Reference, minCases int, run Runner) {
	if len(ref.Cases) < minCases {
		t.Fatalf("the reference holds %d cases, expected at least %d", len(ref.Cases), minCases)
	}
	for _, c := range ref.Cases {
		t.Run(c.Name, func(t *testing.T) {
			got := RunGo(ApplyPatch(ref.Base, c.Patch), c.Args, run)
			if got.Code != c.Code {
				t.Errorf("exit status %d, the script's %d\nstdout: %s\nstderr: %s", got.Code, c.Code, got.Stdout, got.Stderr)
			}
			if got.Stdout != c.Stdout {
				t.Errorf("stdout differs\n got: %q\nwant: %q", got.Stdout, c.Stdout)
			}
			if got.Stderr != c.Stderr {
				t.Errorf("stderr differs\n got: %q\nwant: %q", got.Stderr, c.Stderr)
			}
			paths := map[string]bool{}
			for p := range got.Files {
				paths[p] = true
			}
			for p := range c.Files {
				paths[p] = true
			}
			var names []string
			for p := range paths {
				names = append(names, p)
			}
			sort.Strings(names)
			for _, p := range names {
				if got.Files[p] != c.Files[p] {
					t.Errorf("file %s: hash %q, the script's %q", p, got.Files[p], c.Files[p])
				}
			}
		})
	}
}
