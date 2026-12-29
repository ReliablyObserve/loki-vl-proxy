package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

// The test runner of a failing release validation shard: a passing test that logs more lines than the step used to
// print, and then the failing test's own message.
const failingValidationRunner = `#!/usr/bin/env bash
for i in $(seq 80); do
  echo '{"Action":"output","Package":"p","Test":"TestTalks","Output":"    talks_test.go:1: noise\n"}'
done
echo '{"Action":"pass","Package":"p","Test":"TestTalks"}'
echo '{"Action":"output","Package":"p","Test":"TestBroken","Output":"    broken_test.go:7: got 1, want 2\n"}'
echo '{"Action":"output","Package":"p","Test":"TestBroken","Output":"--- FAIL: TestBroken (0.00s)\n"}'
echo '{"Action":"fail","Package":"p","Test":"TestBroken"}'
echo '{"Action":"fail","Package":"p"}'
echo "exit status 1" >&2
exit 1
`

// A passing shard: a test, a subtest, a skipped test and their output.
const passingValidationRunner = `#!/usr/bin/env bash
echo '{"Action":"run","Package":"p","Test":"TestA"}'
echo '{"Action":"output","Package":"p","Test":"TestA","Output":"ok\n"}'
echo '{"Action":"pass","Package":"p","Test":"TestA/sub"}'
echo '{"Action":"pass","Package":"p","Test":"TestA","Elapsed":0.5}'
echo '{"Action":"skip","Package":"p","Test":"TestB"}'
echo '{"Action":"pass","Package":"p","Elapsed":1}'
`

// runValidationShard runs the release-tests step with runner standing for scripts/ci/go_test_unit.sh and python3 for
// the printer of failing tests (which has its own tests, scripts/ci/tests/test_failing_test_output.py).
func runValidationShard(t *testing.T, runner string) (string, string, error) {
	t.Helper()
	for _, tool := range []string{"bash", "jq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
	jobs, _ := loadJobs(t, "auto-release.yaml")
	_, script := jobs["release-tests"].step(t, "Run release validation tests")
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	for path, body := range map[string]string{
		filepath.Join(dir, "scripts", "ci", "go_test_unit.sh"): runner,
		filepath.Join(bin, "python3"):                          "#!/usr/bin/env bash\necho \"called: $*\"\ngrep -c TestBroken \"$2\"\n",
	} {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	out, err := stepscript.Run(dir, script, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "UNIT_SHARD=3")
	return dir, string(out), err
}

// Eleven release runs of December 2026 failed in their tests, and their logs showed only what passing tests had logged.
func TestReleaseValidationShowsTheFailedTests(t *testing.T) {
	dir, log, err := runValidationShard(t, failingValidationRunner)
	if err == nil {
		t.Error("the step passed although a test failed")
	}
	if _, err := os.Stat(filepath.Join(dir, "shard-out", "unit-results.json")); !os.IsNotExist(err) {
		t.Errorf("a failed shard wrote its results for the release metrics (%v)", err)
	}
	for _, want := range []string{"unit tests of shard 3 failed", "called: scripts/ci/failing_test_output.py test-results.json\n3\n", "exit status 1"} {
		if !strings.Contains(log, want) {
			t.Errorf("the log lacks %q", want)
		}
	}
	if strings.Contains(log, "noise") {
		t.Error("the log shows what a passing test wrote")
	}
	if t.Failed() {
		t.Log(log)
	}
}

// A passing shard keeps the outcome of every test, its subtests included (the count of the release metadata), and
// no output.
func TestReleaseValidationShardKeepsEveryOutcome(t *testing.T) {
	dir, log, err := runValidationShard(t, passingValidationRunner)
	if err != nil {
		t.Fatalf("%v\n%s", err, log)
	}
	got, err := os.ReadFile(filepath.Join(dir, "shard-out", "unit-results.json"))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"Action":"pass","Package":"p","Test":"TestA/sub","Elapsed":null}
{"Action":"pass","Package":"p","Test":"TestA","Elapsed":0.5}
{"Action":"skip","Package":"p","Test":"TestB","Elapsed":null}
`
	if string(got) != want {
		t.Errorf("unit-results.json:\n%s\nwant:\n%s", got, want)
	}
}

// The fan-in writes the release metrics from the merged shards: the passed tests of every package (subtests
// included, skips not), the total of the merged coverage profile and the Go lines of the commit. python3 stands for
// merge_unit_shards.py (scripts/ci/tests/test_test_shards.py), go for `go tool cover` and git for ls-files.
func TestReleaseMetricsComeFromTheMergedShards(t *testing.T) {
	for _, tool := range []string{"bash", "jq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
	jobs, _ := loadJobs(t, "auto-release.yaml")
	validate := jobs["validate-release"]
	at, script := validate.step(t, "Collect the release metrics")
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	fakes := map[string]string{
		// Records its arguments and writes what a merge of the shards gives.
		"python3": `#!/usr/bin/env bash
echo "$*" > "$ROOT/merge-args"
while [ $# -gt 0 ]; do [ "$1" = --out-dir ] && out="$2"; shift; done
mkdir -p "$out"
printf '%s\n' '{"Action":"pass","Package":"p","Test":"TestA"}' '{"Action":"pass","Package":"p","Test":"TestA/sub"}' \
  '{"Action":"skip","Package":"p","Test":"TestB"}' '{"Action":"pass","Package":"q","Test":"TestC"}' > "$out/unit-results.json"
echo "mode: set" > "$out/coverage.out"
`,
		"go": `#!/usr/bin/env bash
[ "$1 $2 $3" = "tool cover -func=$MERGED/coverage.out" ] && [ "$PWD" = "$TREE" ] || { echo "go $* in $PWD" >&2; exit 2; }
printf 'p/a.go:1:\tf\t100.0%%\ntotal:\t\t\t(statements)\t91.6%%\n'
`,
		// git and go answer only in the release tree.
		"git": "#!/usr/bin/env bash\n[ \"$*\" = \"ls-files *.go\" ] && [ \"$PWD\" = \"$TREE\" ] || exit 2\necho a.go\n",
	}
	for name, body := range fakes {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	tree := filepath.Join(dir, "tree")
	if err := os.MkdirAll(tree, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tree, "a.go"), []byte("package a\n\nfunc f() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "output")
	env := validate.Steps[at].Env
	out, err := stepscript.Run(dir, script, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "GITHUB_OUTPUT="+output,
		"ROOT="+dir, "TREE="+tree, "SHARDS="+env["SHARDS"], "FROM="+filepath.Join(dir, "from"), "MERGED="+filepath.Join(dir, "merged"))
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	got, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if want := "tests=3\ncoverage_pct=91.6\ncode_lines=3\n"; string(got) != want {
		t.Errorf("metrics %q, want %q", got, want)
	}
	args, err := os.ReadFile(filepath.Join(dir, "merge-args"))
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"scripts/ci/merge_unit_shards.py", "--shards-dir " + filepath.Join(dir, "from"), "--shards rest 1 2 3 4 5 6", "--require-complete"} {
		if !strings.Contains(string(args), part) {
			t.Errorf("the merge ran with %q, lacking %q", args, part)
		}
	}
}
