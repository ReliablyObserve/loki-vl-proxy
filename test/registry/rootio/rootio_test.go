package rootio

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestReadWriteAppend(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "a.txt")
	if err := WriteFile(filepath.Join(dir, "none", "a.txt"), nil, 0o600); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing directory: %v", err)
	}
	if _, err := ReadFile(p); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing file: %v", err)
	}
	for _, step := range []struct {
		write func(string, []byte, fs.FileMode) error
		text  string
		want  string
	}{{AppendFile, "one", "one"}, {AppendFile, "two", "onetwo"}, {WriteFile, "x", "x"}} {
		if err := step.write(p, []byte(step.text), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := ReadFile(p); err != nil || string(got) != step.want {
			t.Errorf("%q, %v; want %q", got, err, step.want)
		}
	}
}

// A link that leads out of the directory is not followed.
func TestLinksStayInside(t *testing.T) {
	outside, dir := filepath.Join(t.TempDir(), "secret"), t.TempDir()
	if err := WriteFile(outside, []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(outside, link); err != nil {
		t.Skip(err)
	}
	if _, err := ReadFile(link); err == nil {
		t.Error("read through the link")
	}
	if WriteFile(link, []byte("x"), 0o600) == nil || AppendFile(link, []byte("x"), 0o600) == nil {
		t.Error("wrote through the link")
	}
	if got, err := ReadFile(outside); err != nil || string(got) != "s" {
		t.Errorf("the file outside is now %q, %v", got, err)
	}
}
