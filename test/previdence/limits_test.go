package main

import (
	"archive/zip"
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"strings"
	"testing"
)

var anyMember = []member{{"small.json", objectMember}, {"snapshot.json", snapshotMember}, {"notes.txt", textMember},
	{"events.json", streamMember}, {"more.json", streamMember}, {"last.json", streamMember}, {"summary-*.json", objectMember}}

// claims makes an archive whose directory states sizes that its members do not have.
func claims(t *testing.T, compressed uint64, sizes map[string]uint64) []byte {
	t.Helper()
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	for _, name := range []string{"small.json", "snapshot.json", "notes.txt", "events.json", "more.json", "last.json"} {
		size, ok := sizes[name]
		if !ok {
			continue
		}
		if _, err := w.CreateRaw(&zip.FileHeader{Name: name, Method: zip.Store, UncompressedSize64: size, CompressedSize64: max(compressed, size/100)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func wantFailure(t *testing.T, err error, kind, text string) {
	t.Helper()
	var f *failure
	if !errors.As(err, &f) || f.kind != kind || !strings.Contains(f.text, text) {
		t.Errorf("got %v, want %s: … %s …", err, kind, text)
	}
}

func TestArtifactLimits(t *testing.T) {
	many := map[string]string{}
	for i := range maxMembers + 1 {
		many[fmt.Sprintf("other-%d", i)] = ""
	}
	for name, c := range map[string]struct {
		raw        []byte
		kind, text string
	}{
		"archive size":      {make([]byte, maxArchive+1), "limit", "larger than 32 MiB"},
		"not an archive":    {[]byte("PK, or not"), "format", "not a ZIP archive"},
		"number of members": {archive(many), "limit", "more than 1000 members"},
		"duplicate name":    {archive(map[string]string{"a/small.json": "{}", "b/small.json": "{}"}), "format", "two members are named small.json"},
		"small object":      {claims(t, 0, map[string]uint64{"small.json": maxJSON + 1}), "limit", "small.json is larger than 2 MiB"},
		"snapshot":          {claims(t, 0, map[string]uint64{"snapshot.json": maxSnapshot + 1}), "limit", "snapshot.json is larger than 32 MiB"},
		"text":              {claims(t, 0, map[string]uint64{"notes.txt": maxText + 1}), "limit", "notes.txt is larger than 12 MiB"},
		"stream":            {claims(t, 0, map[string]uint64{"events.json": maxStream + 1}), "limit", "events.json is larger than 256 MiB"},
		"all members": {claims(t, 0, map[string]uint64{"events.json": maxStream, "more.json": maxStream, "last.json": 1}),
			"limit", "larger than 512 MiB together"},
		"compression ratio": {archive(map[string]string{"events.json": strings.Repeat(" ", 2*mib)}), "limit", "events.json is compressed more than 200 times"},
		"impossible size":   {claims(t, 0, map[string]uint64{"events.json": 1 << 63}), "limit", "an impossible size"},
		"broken JSON":       {archive(map[string]string{"small.json": `{"a":`}), "format", "small.json is not a JSON document"},
		"not finite":        {archive(map[string]string{"small.json": `{"a":NaN}`}), "format", "small.json is not a JSON document"},
		"not UTF-8":         {archive(map[string]string{"small.json": "{\"a\":\"\xff\"}"}), "format", "small.json is not a JSON document"},
		"deep nesting":      {archive(map[string]string{"small.json": strings.Repeat("[", 50000) + strings.Repeat("]", 50000)}), "format", "not a JSON document"},
		"not an object":     {archive(map[string]string{"summary-<b>.json": "[]"}), "format", "summary-*.json is not a JSON object"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readArtifact(c.raw, anyMember)
			wantFailure(t, err, c.kind, c.text)
		})
	}
	// Names that point elsewhere and names nobody asked for are passed over.
	got, err := readArtifact(archive(map[string]string{"/small.json": "[", "../small.json": "[", `x\small.json`: "[", "x/other.sh": "exit 1",
		"in/small.json": `{"a":1}`, "summary-a.json": `{}`}), anyMember)
	if err != nil || len(got.objects) != 2 || text(got.objects["small.json"].get("a")) != "1" {
		t.Errorf("allowed members: %+v, %v", got, err)
	}
}

// A member that does not hold what its header states is damaged, whatever its first bytes say.
func TestDamagedMembers(t *testing.T) {
	const content = `{"Action":"pass","Package":"p","Test":"T"}` + "\n"
	build := func(size uint64, sum uint32) *stream {
		var b bytes.Buffer
		w := zip.NewWriter(&b)
		f, err := w.CreateRaw(&zip.FileHeader{Name: "events.json", Method: zip.Store, UncompressedSize64: size, CompressedSize64: uint64(len(content)), CRC32: sum})
		if err == nil {
			_, err = io.WriteString(f, content)
		}
		if err = errors.Join(err, w.Close()); err != nil {
			t.Fatal(err)
		}
		got, err := readArtifact(b.Bytes(), anyMember)
		if err != nil {
			t.Fatal(err)
		}
		return got.streams["events.json"]
	}
	sum := crc32.ChecksumIEEE([]byte(content))
	if c, err := unitTests(build(uint64(len(content)), sum)); err != nil || c.Passed != 1 {
		t.Errorf("a sound member: %+v, %v", c, err)
	}
	for name, s := range map[string]*stream{"checksum": build(uint64(len(content)), sum+1), "longer": build(10, sum), "shorter": build(1000, sum)} {
		t.Run(name, func(t *testing.T) {
			_, err := unitTests(s)
			wantFailure(t, err, "format", "events.json is damaged")
		})
	}
}

func streamOf(t *testing.T, content string) *stream {
	t.Helper()
	r, err := zip.NewReader(bytes.NewReader(archive(map[string]string{"x": content})), int64(len(archive(map[string]string{"x": content}))))
	if err != nil {
		t.Fatal(err)
	}
	return &stream{r.File[0], "x", int64(len(content))}
}

func lowerIdentities(t *testing.T, n int) {
	old := maxIdentities
	maxIdentities = n
	t.Cleanup(func() { maxIdentities = old })
}

// The large files are bounded by the distinct tests they name, not by their size.
func TestKeptIdentitiesAreBounded(t *testing.T) {
	lowerIdentities(t, 2)
	event := func(name string) string { return `{"Action":"pass","Package":"p","Test":"` + name + `"}` + "\n" }
	if c, err := unitTests(streamOf(t, strings.Repeat(event("A")+event("B"), 100))); err != nil || c.Passed != 2 {
		t.Errorf("two tests, many times: %+v, %v", c, err)
	}
	_, err := unitTests(streamOf(t, event("A")+event("B")+event("C")))
	wantFailure(t, err, "limit", "more than 2 tests")
	if _, err := coverage(streamOf(t, "mode: set\na:1 1 0\nb:1 1 0\na:1 1 1\n")); err != nil {
		t.Error(err)
	}
	_, err = coverage(streamOf(t, "mode: set\na:1 1 0\nb:1 1 0\nc:1 1 1\n"))
	wantFailure(t, err, "limit", "more than 2 blocks")
	row := func(name string, children ...string) string {
		var list []string
		for _, c := range children {
			list = append(list, `{"test":"`+name+"/"+c+`","outcome":"pass","seconds":0}`)
		}
		return `{"commit":"c","recorded":"now","package":"p","test":"` + name + `","outcome":"pass","seconds":0.1,"subtests":[` + strings.Join(list, ",") + "]}"
	}
	document := func(rows ...string) string {
		return `{"commit":"c","items":{"i":[` + strings.Join(rows, ",") + `]},"recorded":"now"}`
	}
	if _, err := conformanceSummary(streamOf(t, document(row("A", "x"), row("A", "x"))), "c"); err != nil {
		t.Error(err)
	}
	_, err = conformanceSummary(streamOf(t, document(row("A", "x"), row("B"))), "c")
	wantFailure(t, err, "limit", "more than 2 tests")
	_, err = conformanceSummary(streamOf(t, document(row("A", "x", "y", "z"))), "c")
	wantFailure(t, err, "limit", "more than 2 subtests")
}

func TestLongLine(t *testing.T) {
	_, err := unitTests(streamOf(t, strings.Repeat(" ", maxLine+1)))
	wantFailure(t, err, "limit", "a line longer than 4 MiB")
}

func TestMalformedLargeFiles(t *testing.T) {
	for _, line := range []string{"", "[]", "null", "{", `{"Action":"pass","Test":"T"}`, `{"Action":1}`, "\xff"} {
		if _, err := unitTests(streamOf(t, line+"\n")); err == nil {
			t.Errorf("test event %q was accepted", line)
		}
	}
	for _, line := range []string{"a:1", "a:1 1", "a:1 x 1", "a:1 1 -1", "a:1 -1 1", "a:1 1 1\na:1 2 1"} {
		if _, err := coverage(streamOf(t, "mode: set\n"+line+"\n")); err == nil {
			t.Errorf("coverage line %q was accepted", line)
		}
	}
	if p, err := coverage(streamOf(t, "mode: set\n")); err != nil || p != nil {
		t.Errorf("an empty profile: %v, %v", p, err)
	}
	const good = `{"commit":"c","recorded":"now","package":"p","test":"T","outcome":"pass","seconds":0,"subtests":[{"test":"T/a","outcome":"pass","seconds":0}]}`
	whole := func(row string) string {
		return `{"commit":"c","recorded":"now","items":{"a/b":[` + row + `]},"other":{}}`
	}
	if c, err := conformanceSummary(streamOf(t, whole(good)), "c"); err != nil || c.Parents["pass"] != 1 || c.Subtests["pass"] != 1 {
		t.Fatalf("a good document: %+v, %v", c, err)
	}
	for name, document := range map[string]string{
		"another commit":         strings.Replace(whole(good), `"c"`, `"d"`, 1),
		"a row of another":       whole(strings.Replace(good, `"c"`, `"d"`, 1)),
		"no items":               `{"commit":"c","recorded":"now"}`,
		"items twice":            `{"commit":"c","recorded":"now","items":{},"items":{}}`,
		"no recording time":      `{"commit":"c","recorded":"","items":{}}`,
		"an item outside":        strings.Replace(whole(good), "a/b", "../b", 1),
		"an unknown outcome":     whole(strings.Replace(good, `"pass"`, `"fine"`, 1)),
		"a subtest not run":      whole(strings.Replace(good, `"T/a","outcome":"pass"`, `"T/a","outcome":"not-run"`, 1)),
		"a stranger's subtest":   whole(strings.Replace(good, "T/a", "U/a", 1)),
		"negative seconds":       whole(strings.Replace(good, `"seconds":0`, `"seconds":-1`, 1)),
		"no seconds":             whole(strings.Replace(good, `"seconds":0`, `"x":0`, 1)),
		"a list":                 "[]",
		"cut short":              whole(good)[:120],
		"something after it":     whole(good) + "{}",
		"an item without a list": `{"commit":"c","recorded":"now","items":{"a":{}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := conformanceSummary(streamOf(t, document), "c")
			wantFailure(t, err, "format", "x: ")
		})
	}
	for _, line := range []string{"1 5 ns/op 1 B/op", "0 5 ns/op 1 B/op 2 allocs/op", "1 -5 ns/op 1 B/op 2 allocs/op", "1 5 ns/op 5 ns/op 2 allocs/op", "1 5 ns/op 1 B/op 2 x/op", "1 NaN ns/op 1 B/op 2 allocs/op"} {
		if _, err := handlerBenchmarks(streamOf(t, "BenchmarkProxy_Labels_X "+line+"\n")); err == nil {
			t.Errorf("benchmark %q was accepted", line)
		}
	}
	_, err := handlerBenchmarks(streamOf(t, strings.Repeat("BenchmarkProxy_Labels_X 1 5 ns/op 1 B/op 2 allocs/op\n", maxSamples+1)))
	wantFailure(t, err, "limit", "32 samples")
}

// Failures come first in the list, a case lists all its items although it is met many times, and the list is short.
func TestConformanceListsFailuresFirst(t *testing.T) {
	var rows []string
	for i := range 60 {
		outcome := "pass"
		if i == 55 {
			outcome = "fail"
		}
		rows = append(rows, fmt.Sprintf(`{"commit":"c","recorded":"now","package":"p","test":"T%02d","outcome":%q,"seconds":0}`, i, outcome))
	}
	list := strings.Join(rows, ",")
	c, err := conformanceSummary(streamOf(t, `{"commit":"c","recorded":"now","items":{"b":[`+list+`],"a":[`+list+`],"e":[`+list+`],"d":[`+list+`],"c":[`+list+`]}}`), "c")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Cases) != shownCases || c.Observed != 60 || c.Cases[0].Test != "T55" || c.Cases[1].Test != "T00" || strings.Join(c.Cases[39].Items, "") != "abcd" {
		t.Errorf("%d cases of %d: %+v", len(c.Cases), c.Observed, c.Cases)
	}
}
