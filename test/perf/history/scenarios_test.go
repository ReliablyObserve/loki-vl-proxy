package history

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
)

// TestScenarios holds this package to bench/ab/history.py on the states the script's own unit tests built: the
// synthetic histories that the replay of the real one never meets (two runs of one date, a profile that stopped
// running, a row above 2× Loki on one run only, broken ratchets, cut-down runs and the like). Before the script and
// its tests were deleted, every call those tests made to its alerts, trend, last_commit and acceptance read a state
// that was captured with the spec, bounds and sets of the call; the script's commands then ran on each state, as
// TestReplay's do, and testdata/scenarios.tar.gz keeps what they wrote, or that they refused the state. Every append
// of those tests is kept too: the summary, the file before it and the line the script added. The capture is fixed:
// the script is gone.
const scenariosArchive = "testdata/scenarios.tar.gz"

type scenario struct {
	Test   string                   `json:"test"`
	Files  map[string]string        `json:"files"` // name -> blob
	Spec   json.RawMessage          `json:"spec"`
	Blocks map[string]registry.Perf `json:"blocks"`
	Covers []struct {
		Set, Shape string
		IDs        []string `json:"ids"`
	} `json:"covers"`
	Sets  *[]string         `json:"sets"` // nil: all of them
	Error string            `json:"error"`
	Want  map[string]string `json:"want"` // file -> blob
}

type scriptAppend struct {
	Test    string `json:"test"`
	Summary string `json:"summary"`
	Commit  string `json:"commit"`
	File    string `json:"file"`
	Before  string `json:"before"`
	Added   bool   `json:"added"`
	Line    string `json:"line"`
	Error   string `json:"error"`
}

func TestScenarios(t *testing.T) {
	files := unpackFile(t, scenariosArchive)
	var captured struct {
		Scenarios []scenario     `json:"scenarios"`
		Appends   []scriptAppend `json:"appends"`
	}
	if err := json.Unmarshal(files["scenarios.json"], &captured); err != nil {
		t.Fatal(err)
	}
	blob := func(h string) []byte {
		t.Helper()
		b, ok := files["blobs/"+h]
		if !ok {
			t.Fatalf("no blob %s", h)
		}
		return b
	}
	if len(captured.Scenarios) < 100 || len(captured.Appends) < 100 {
		t.Fatalf("the archive holds %d states and %d appends", len(captured.Scenarios), len(captured.Appends))
	}
	refused := 0
	for i, sc := range captured.Scenarios {
		name := scenarioName(i, sc.Test)
		var spec judge.Spec
		if err := json.Unmarshal(sc.Spec, &spec); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		bounds := &judge.Bounds{Blocks: sc.Blocks, Covers: map[[2]string][]string{}}
		for _, c := range sc.Covers {
			bounds.Covers[[2]string{c.Set, c.Shape}] = c.IDs
		}
		s := step{name: name, files: map[string][]byte{}}
		for f, h := range sc.Files {
			s.files[f] = blob(h)
		}
		if sc.Sets != nil {
			s.sets, s.noSets = strings.Join(*sc.Sets, ","), len(*sc.Sets) == 0
		}
		got, err := tryGo(t, s, &spec, bounds)
		if sc.Error != "" {
			refused++
			if err == nil {
				t.Errorf("%s: the script refused the state (%s), this package did not", name, sc.Error)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if names(got) != names(sc.Want) {
			t.Errorf("%s: wrote %s, the script %s", name, names(got), names(sc.Want))
		}
		for f, h := range sc.Want {
			if want := blob(h); !bytes.Equal(decodeError.ReplaceAll(got[f], decodeErrorAs), decodeError.ReplaceAll(want, decodeErrorAs)) {
				t.Errorf("%s: %s differs, %s", name, f, firstDifference(got[f], want))
			}
		}
	}
	for i, a := range captured.Appends {
		name := scenarioName(i, a.Test)
		dir := t.TempDir()
		before := blob(a.Before)
		if len(before) > 0 {
			mustWrite(t, filepath.Join(dir, a.File), before)
		}
		path, added, err := Append(dir, blob(a.Summary), a.Commit)
		if a.Error != "" {
			if err == nil {
				t.Errorf("append %s: the script refused the summary (%s), this package did not", name, a.Error)
			}
			continue
		}
		if err != nil || added != a.Added || filepath.Base(path) != a.File {
			t.Errorf("append %s: %s added %v (%v), the script %s added %v", name, filepath.Base(path), added, err, a.File, a.Added)
			continue
		}
		after := mustRead(t, path)
		if !bytes.HasPrefix(after, before) {
			t.Errorf("append %s: the file before it was changed", name)
			continue
		}
		if line := after[len(before):]; added && !bytes.Equal(asScript(t, a.File, line), blob(a.Line)) {
			t.Errorf("append %s: the line differs, %s", name, firstDifference(asScript(t, a.File, line), blob(a.Line)))
		}
	}
	t.Logf("%d states (%d refused by both) and %d appends of the script's tests", len(captured.Scenarios), refused, len(captured.Appends))
}

// The text of a JSON decoder's error is the language's own (Go: "invalid character 'n' looking for beginning of object
// key string"; Python: "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"). A file that
// cannot be read is reported with it in parentheses; the states compare the reports without it.
var (
	decodeError   = regexp.MustCompile(`(cannot be read \().*?(\); (?:the ratchet|it) is left alone this run)`)
	decodeErrorAs = []byte("${1}decoder error${2}")
)

func scenarioName(i int, test string) string {
	return fmt.Sprintf("%s#%03d", test[strings.LastIndex(test, ".")+1:], i)
}

func names(o any) string {
	var out []string
	switch m := o.(type) {
	case outputs:
		for k := range m {
			out = append(out, k)
		}
	case map[string]string:
		for k := range m {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return strings.Join(out, " ")
}

// firstDifference shows the first line two texts differ in.
func firstDifference(got, want []byte) string {
	g, w := strings.Split(string(got), "\n"), strings.Split(string(want), "\n")
	for i := range g {
		if i >= len(w) || g[i] != w[i] {
			return fmt.Sprintf("line %d:\n  go     %.600s\n  python %.600s", i+1, g[i], strings.Join(w[min(i, len(w)):min(i+1, len(w))], ""))
		}
	}
	return fmt.Sprintf("go has %d lines, python %d", len(g), len(w))
}
