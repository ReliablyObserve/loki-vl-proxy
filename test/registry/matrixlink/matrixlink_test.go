package matrixlink

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// A case is one tree of input files, the arguments and what the Python script wrote and printed for it.
// The answers are recorded from the script this package replaced (testdata/reference.json.gz); to record
// again: LVP_MATRIX_REFERENCE=<directory holding the old matrix_link.py and registry_io.py> go test.
type recordedCase struct {
	Name    string            `json:"name"`
	Files   map[string]string `json:"files"`
	Check   bool              `json:"check"`
	Code    int               `json:"code"`
	Stdout  string            `json:"stdout"`
	Outputs map[string]string `json:"outputs"`
}

const (
	referenceFile = "testdata/reference.json.gz"
	mdPath        = "conformance/reports/compatibility-matrix.md"
	jsonPath      = "conformance/registry/generated/matrix-link.json"
)

var recording = os.Getenv("LVP_MATRIX_REFERENCE")

const goTest = "package e2e\n\nfunc TestLokiTrackScore(t *testing.T) {}\nfunc TestVLTrackScore(t *testing.T) {}\n"

func matrix(tracks, stack string) string {
	return `{"tracks": ` + tracks + `, "stack": ` + stack + `}`
}

// inputs builds the trees: the repository's real inputs and hostile variants of each input.
func inputs(t *testing.T) []recordedCase {
	read := func(p string) string {
		b, err := os.ReadFile(filepath.Join("../../..", p))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	base := func() map[string]string {
		return map[string]string{
			"test/e2e-compat/compatibility-matrix.json": matrix(`{"loki": {"workflow": "compat-loki.yaml", "score_test": "TestLokiTrackScore", "runtime_matrix": true, "edge_cases": [1, 2]}}`,
				`{"loki": {"pinned_version": "3.7.9", "matrix_versions": ["3.7.8", "3.7.9"]}}`),
			"test/e2e-compat/score_test.go":                     goTest,
			"conformance/registry/generated/summary.json":       `{"read_api": {"scores": {"coverage": 0.7037, "implementation": 0.9259, "native_share_of_implemented": 0.56}}}`,
			"conformance/registry/generated/live-evidence.json": `{"recorded": "2026-09-22T09:56:52+00:00", "cases": {"a/b": {"verdict": "blocked"}, "a/c": {"verdict": "holds"}, "a/d": {"verdict": "gap"}}}`,
			"conformance/registry/cases/a/b.yaml":               "id: a/b\n",
			"conformance/registry/cases/a/c.yaml":               "id: a/c\n",
			"conformance/registry/cases/a/notes.txt":            "not a case",
			".github/workflows/live.yaml":                       "run: python3 conformance/scripts/live_proof.py\n",
			".github/workflows/other.yml":                       "run: echo\n",
			"internal/x/x_test.go":                              "package x\nfunc TestOther() {}\n",
		}
	}
	with := func(name string, mut func(f map[string]string)) recordedCase {
		f := base()
		mut(f)
		return recordedCase{Name: name, Files: f}
	}
	var cases []recordedCase
	cases = append(cases, with("basic", func(f map[string]string) {}))
	real := map[string]string{
		"test/e2e-compat/compatibility-matrix.json":         read("test/e2e-compat/compatibility-matrix.json"),
		"test/e2e-compat/track_scores_test.go":              read("test/e2e-compat/track_scores_test.go"),
		"conformance/registry/generated/summary.json":       read("conformance/registry/generated/summary.json"),
		"conformance/registry/generated/live-evidence.json": read("conformance/registry/generated/live-evidence.json"),
		"conformance/registry/cases/q/a.yaml":               "id: q/a\n",
	}
	cases = append(cases, recordedCase{Name: "repository inputs", Files: real})
	cases = append(cases, recordedCase{Name: "repository inputs check", Files: real, Check: true})
	cases = append(cases, with("check ok", func(f map[string]string) {}))
	cases[len(cases)-1].Check = true
	bad := with("check pinned missing", func(f map[string]string) {
		f["test/e2e-compat/compatibility-matrix.json"] = matrix(`{}`, `{"loki": {"pinned_version": "3.7.9", "matrix_versions": ["3.7.8"]}}`)
	})
	bad.Check = true
	cases = append(cases, bad)
	cases = append(cases, with("pinned missing without check", func(f map[string]string) {
		f["test/e2e-compat/compatibility-matrix.json"] = matrix(`{}`, `{"loki": {"pinned_version": "3.7.9", "matrix_versions": ["3.7.8"]}}`)
	}))
	missing := with("check missing score test", func(f map[string]string) {
		f["test/e2e-compat/compatibility-matrix.json"] = matrix(`{"loki": {"workflow": "w", "score_test": "TestNoSuchScoreTestAnywhere"}}`, `{}`)
	})
	missing.Check = true
	cases = append(cases, missing)
	cases = append(cases, with("track order and duplicate key", func(f map[string]string) {
		f["test/e2e-compat/compatibility-matrix.json"] = `{"tracks": {"zeta": {"score_test": "TestVLTrackScore"}, "alpha": {"workflow": "x"}, "zeta": {"workflow": "y", "edge_cases": [1]}}, "stack": {"b": {"pinned_version": "1"}, "a": {"pinned_version": "2", "matrix_versions": ["2", "1", "3"]}, "c": {"matrix_versions": ["9"]}, "d": {"pinned_version": null, "matrix_versions": []}}}`
	}))
	cases = append(cases, with("unicode and escapes", func(f map[string]string) {
		f["test/e2e-compat/compatibility-matrix.json"] = `{"tracks": {"é\u2028\ud83d\ude00": {"workflow": "w\"\\\t", "runtime_matrix": true, "edge_cases": []}}, "stack": {"ü": {"pinned_version": "é", "matrix_versions": ["é", "ü"]}}}`
	}))
	for i, scores := range []string{
		`{"read_api": {"scores": {"coverage": 0.005, "implementation": 0.995, "native_share_of_implemented": 1}}}`,
		`{"read_api": {"scores": {"coverage": 0.125, "implementation": 0.375, "native_share_of_implemented": 0.625, "extra": 1e16}}}`,
		`{"scores": {"coverage": 1.0e-5, "implementation": 100, "native_share_of_implemented": 0.0}}`,
		`{"read_api": {}}`, `{}`, `{"read_api": {"scores": {"coverage": 123456789.123456789, "implementation": 1e-7, "native_share_of_implemented": -0.0, "list": [1, 2.50, {"k": null, "b": true}], "big": 12345678901234567890}}}`,
	} {
		scores := scores
		cases = append(cases, with(fmt.Sprintf("scores %d", i), func(f map[string]string) { f["conformance/registry/generated/summary.json"] = scores }))
	}
	cases = append(cases, with("no summary no live evidence", func(f map[string]string) {
		delete(f, "conformance/registry/generated/summary.json")
		delete(f, "conformance/registry/generated/live-evidence.json")
	}))
	cases = append(cases, with("live evidence without recorded", func(f map[string]string) {
		f["conformance/registry/generated/live-evidence.json"] = `{"cases": {"x": {"verdict": "holds"}, "z": {}}}`
	}))
	cases = append(cases, with("no workflows", func(f map[string]string) {
		delete(f, ".github/workflows/live.yaml")
		delete(f, ".github/workflows/other.yml")
	}))
	cases = append(cases, with("several workflows", func(f map[string]string) {
		f[".github/workflows/b.yml"] = "live_proof.py"
		f[".github/workflows/a.yaml"] = "x live_proof.py y"
		f[".github/workflows/c.txt"] = "live_proof.py"
	}))
	cases = append(cases, with("score test in internal only", func(f map[string]string) {
		delete(f, "test/e2e-compat/score_test.go")
		f["internal/x/x_test.go"] = goTest
	}))
	cases = append(cases, with("score test in a text file", func(f map[string]string) {
		delete(f, "test/e2e-compat/score_test.go")
		f["test/notes.txt"] = "func TestLokiTrackScore(t"
	}))
	cases = append(cases, with("score test definition needs the bracket", func(f map[string]string) {
		f["test/e2e-compat/score_test.go"] = "func TestLokiTrackScoreMore(t *testing.T) {}\nfunc TestLokiTrackScore (t *testing.T) {}\n"
	}))
	cases = append(cases, with("no tracks object", func(f map[string]string) { f["test/e2e-compat/compatibility-matrix.json"] = `{"stack": {}}` }))
	cases = append(cases, with("no stack", func(f map[string]string) { f["test/e2e-compat/compatibility-matrix.json"] = `{"tracks": {}}` }))
	cases = append(cases, with("matrix not json", func(f map[string]string) { f["test/e2e-compat/compatibility-matrix.json"] = `{` }))
	cases = append(cases, with("no matrix", func(f map[string]string) { delete(f, "test/e2e-compat/compatibility-matrix.json") }))
	cases = append(cases, with("report directory missing is created", func(f map[string]string) {}))
	return cases
}

func materialize(t *testing.T, files map[string]string) string {
	dir := t.TempDir()
	for p, body := range files {
		full := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The script writes the JSON beside inputs that always exist in the repository.
	if err := os.MkdirAll(filepath.Join(dir, "conformance/registry/generated"), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func readOutputs(dir string) map[string]string {
	out := map[string]string{}
	for _, p := range []string{mdPath, jsonPath} {
		if b, err := os.ReadFile(filepath.Join(dir, p)); err == nil {
			out[p] = string(b)
		}
	}
	return out
}

func record(t *testing.T, c recordedCase) recordedCase {
	dir := materialize(t, c.Files)
	args := []string{"-B", filepath.Join(recording, "matrix_link.py")}
	if c.Check {
		args = append(args, "--check")
	}
	cmd := exec.Command("python3", args...)
	cmd.Dir = dir
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = new(bytes.Buffer)
	err := cmd.Run()
	c.Code = 0
	if ee, ok := err.(*exec.ExitError); ok {
		c.Code = ee.ExitCode()
	}
	c.Stdout = stdout.String()
	c.Outputs = readOutputs(dir)
	return c
}

// conformance: quality/matrix-link-go, matrix-link-report
func TestReplayMatchesTheRecordedScript(t *testing.T) {
	var cases []recordedCase
	if recording != "" {
		abs, _ := filepath.Abs(recording)
		recording = abs
		for _, c := range inputs(t) {
			cases = append(cases, record(t, c))
		}
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
		enc := json.NewEncoder(zw)
		enc.SetIndent("", " ")
		_ = enc.Encode(cases)
		_ = zw.Close()
		if err := os.WriteFile(referenceFile, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	} else {
		f, err := os.Open(referenceFile)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		zr, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.NewDecoder(zr).Decode(&cases); err != nil {
			t.Fatal(err)
		}
	}
	if len(cases) < 20 {
		t.Fatalf("only %d recorded cases", len(cases))
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			dir := materialize(t, c.Files)
			cfg := Default(dir)
			cfg.Check = c.Check
			var out bytes.Buffer
			code, err := cfg.Run(&out)
			if err != nil {
				code = 1
				out.Reset()
			}
			if code != c.Code {
				t.Fatalf("exit %d, script %d (err %v)", code, c.Code, err)
			}
			if c.Code != 0 && len(c.Outputs) == 0 {
				return // the script stopped on its input before writing anything
			}
			if err == nil && out.String() != c.Stdout {
				t.Fatalf("stdout %q, script %q", out.String(), c.Stdout)
			}
			got := readOutputs(dir)
			for p, want := range c.Outputs {
				if got[p] != want {
					t.Fatalf("%s differs\nscript:\n%s\ngo:\n%s", p, want, got[p])
				}
			}
			if len(got) != len(c.Outputs) {
				t.Fatalf("go wrote %d files, script %d", len(got), len(c.Outputs))
			}
		})
	}
}

// conformance: quality/matrix-link-go, matrix-link-report
func TestTheRepositoryRunWritesTheCommittedFormat(t *testing.T) {
	// The generated files of the repository keep the shape the script wrote: a header, one row per track.
	data, err := os.ReadFile("../../../conformance/registry/generated/matrix-link.json")
	if err != nil {
		t.Fatal(err)
	}
	v, err := decodeAndRewrite(data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(v, data) {
		t.Fatal("the committed matrix-link.json is not what the writer produces from its own content")
	}
	if !strings.HasSuffix(string(v), "}\n") {
		t.Fatal("no trailing newline")
	}
}

func decodeAndRewrite(data []byte) ([]byte, error) {
	v, err := pyjson.Decode(data)
	if err != nil {
		return nil, err
	}
	return pyjson.Marshal(v), nil
}
