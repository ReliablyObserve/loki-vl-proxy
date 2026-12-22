package replay

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestPatchRoundTripAndEdits(t *testing.T) {
	base := Tree{"a": "1", "b": "2", "j.json": `{"k": 1}`}
	edited := base.Clone()
	edited["a"] = "changed"
	delete(edited, "b")
	edited["c"] = "new"
	edited.Replace("c", "new", "newer")
	edited.JSONEdit("j.json", func(m map[string]any) { m["z"] = "x" })
	patch := DiffPatch(base, edited)
	if patch["b"] != nil || *patch["a"] != "changed" || len(patch) != 4 {
		t.Fatalf("patch: %v", patch)
	}
	again := ApplyPatch(base, patch)
	for p, text := range edited {
		if again[p] != text {
			t.Errorf("%s: %q, want %q", p, again[p], text)
		}
	}
	if _, ok := again["b"]; ok {
		t.Error("b should be gone")
	}
	defer func() {
		if recover() == nil {
			t.Error("a Replace that finds nothing must panic")
		}
	}()
	base.Replace("a", "absent", "x")
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestVerifyReplaysARecordedReference(t *testing.T) {
	base := Tree{"in.txt": "hello"}
	run := func(dir string, args []string, stdout, stderr io.Writer) int {
		b, err := os.ReadFile(filepath.Join(dir, "in.txt"))
		if err != nil {
			return 2
		}
		_, _ = fmt.Fprintf(stdout, "%s %v\n", b, args)
		if err := os.WriteFile(filepath.Join(dir, "out.txt"), bytes.ToUpper(b), 0o644); err != nil {
			return 3
		}
		_, _ = fmt.Fprint(stderr, "done\n")
		return 0
	}
	edited := base.Clone()
	edited["in.txt"] = "changed"
	rec := RunGo(edited, []string{"x"}, run)
	if rec.Code != 0 || rec.Stderr != "done\n" || len(rec.Files) != 1 || rec.Stdout != "changed [x]\n" {
		t.Fatalf("recorded: %+v", rec)
	}
	rec.Name, rec.Args, rec.Patch = "edited", []string{"x"}, DiffPatch(base, edited)
	ref := Reference{Base: base, Cases: []Case{rec}}
	path := filepath.Join(t.TempDir(), "ref.json.gz")
	WriteReference(t, path, ref)
	Verify(t, ReadReference(t, path), 1, run)
}
