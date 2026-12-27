package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Every file the command reads or writes goes through one of the helpers below. Each opens the directory it works
// in as an os.Root and names the file relative to it, so a path (or a link inside the tree) can never reach a
// file outside that directory.

// split names p relative to base when p lies below it, else relative to p's own directory.
func split(base, p string) (dir, name string) {
	if base != "" {
		if rel, err := filepath.Rel(base, p); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return base, rel
		}
	}
	return filepath.Dir(p), filepath.Base(p)
}

// withRoot opens dir and runs fn with the root and the name of p inside it.
func withRoot[T any](base, p string, fn func(r *os.Root, name string) (T, error)) (T, error) {
	dir, name := split(base, p)
	r, err := os.OpenRoot(dir)
	if err != nil {
		var zero T
		return zero, err
	}
	defer func() { _ = r.Close() }()
	return fn(r, name)
}

// statAt is os.Stat for p, a path below base (or any path, then relative to its own directory).
func statAt(base, p string) (fs.FileInfo, error) {
	return withRoot(base, p, func(r *os.Root, name string) (fs.FileInfo, error) { return r.Stat(name) })
}

// readAt is os.ReadFile for p, read the same way.
func readAt(base, p string) ([]byte, error) {
	return withRoot(base, p, func(r *os.Root, name string) ([]byte, error) { return r.ReadFile(name) })
}

// writeFileAt creates the directories of p that are missing and writes p. The nearest directory that exists is
// the root; the missing ones are created below it.
func writeFileAt(p string, data []byte, perm fs.FileMode) error {
	p = filepath.Clean(p)
	anc := filepath.Dir(p)
	var r *os.Root
	for {
		var err error
		if r, err = os.OpenRoot(anc); err == nil {
			break
		}
		next := filepath.Dir(anc)
		if next == anc {
			return err
		}
		anc = next
	}
	defer func() { _ = r.Close() }()
	rel, err := filepath.Rel(anc, p)
	if err != nil {
		return err
	}
	if dir := filepath.Dir(rel); dir != "." {
		if err := r.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return r.WriteFile(rel, data, perm)
}
