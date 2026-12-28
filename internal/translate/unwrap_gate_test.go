package translate

import (
	"regexp"
	"strings"
	"testing"
	"unicode"
)

// conformance: semantics/unwrap-stream-label-dropped-from-series
func TestUnwrapStreamLabelDropWritten(t *testing.T) {
	if got := UnwrapStreamLabelDrop("pod"); !strings.HasPrefix(got, UnwrapStreamLabelDropMarker) || !strings.HasSuffix(got, ", \"$1\") at _stream") {
		t.Fatalf("drop pipe %q", got)
	}
	// a label name with regexp syntax is quoted
	if got := UnwrapStreamLabelDrop("a.b"); !strings.Contains(got, `a\.b=`) {
		t.Fatalf("name not quoted: %q", got)
	}
}

// The regexp removes the label wherever it stands, an escaped quote in a value included, and merges streams that
// differ only in it.
func TestUnwrapStreamLabelDropRemovesTheLabel(t *testing.T) {
	re := regexp.MustCompile(strings.Trim(strings.TrimSuffix(strings.TrimPrefix(UnwrapStreamLabelDrop("pod"), "| replace_regexp ("), `, "$1") at _stream`), "`"))
	for in, want := range map[string]string{
		`{app="a",pod="3",svc="x"}`:       `{app="a",svc="x"}`,
		`{pod="3",svc="x"}`:               `{svc="x"}`,
		`{app="a",pod="3"}`:               `{app="a"}`,
		`{pod="3"}`:                       `{}`,
		`{app="a",pod="x\",y\\",svc="x"}`: `{app="a",svc="x"}`,
		`{app="a",mypod="3"}`:             `{app="a",mypod="3"}`,
		`{app="a",pod2="3"}`:              `{app="a",pod2="3"}`,
		`{app="a",svc="pod=\"x\""}`:       `{app="a",svc="pod=\"x\""}`,
	} {
		if got := re.ReplaceAllString(in, "$1"); got != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
	}
}

// FuzzUnwrapStreamLabelDrop holds the pipe's pattern to an independent reference: a stream text is built from label
// pairs (values escaped as VictoriaLogs writes them), the pattern is applied, and the result must be the stream
// without the named label, whatever its place, its value (quotes, backslashes, commas, braces, unicode, the name
// itself) or the labels around it.
func FuzzUnwrapStreamLabelDrop(f *testing.F) {
	f.Add("pod", "3", "app", "a", "svc", "x")
	f.Add("a.b", `x",pod="y`, "pod", `\`, "mypod", "é")
	f.Add("pod", "pod=\"1\"", "pod2", "{}", "app", ",")
	f.Fuzz(func(t *testing.T, name, v1, n2, v2, n3, v3 string) {
		valid := func(s string) bool {
			if s == "" {
				return false
			}
			for _, r := range s {
				if r == '"' || r == ',' || r == '{' || r == '}' || r == '=' || r == '\\' || r == '`' || r == '\uFFFD' || !unicode.IsPrint(r) {
					return false
				}
			}
			return true
		}
		if !valid(name) || !valid(n2) || !valid(n3) || n2 == n3 || n2 == name || n3 == name {
			t.Skip()
		}
		esc := func(v string) string {
			return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(strings.ToValidUTF8(v, ""))
		}
		pair := func(n, v string) string { return n + `="` + esc(v) + `"` }
		pipe := UnwrapStreamLabelDrop(name)
		const open = "| replace_regexp ("
		const closing = `, "$1") at _stream`
		if !strings.HasPrefix(pipe, open) || !strings.HasSuffix(pipe, closing) {
			t.Fatalf("pipe shape %q", pipe)
		}
		re, err := regexp.Compile(strings.Trim(pipe[len(open):len(pipe)-len(closing)], "`"))
		if err != nil {
			t.Fatalf("pattern of %q does not compile: %v", name, err)
		}
		pairs := [][2]string{{name, v1}, {n2, v2}, {n3, v3}}
		for pos := 0; pos < 3; pos++ { // the label first, in the middle, last
			order := make([][2]string, 0, 3)
			rest := [][2]string{pairs[1], pairs[2]}
			order = append(order, rest[:pos%3]...)
			order = append(order, pairs[0])
			order = append(order, rest[pos%3:]...)
			var in, want []string
			for _, p := range order {
				in = append(in, pair(p[0], p[1]))
				if p[0] != name {
					want = append(want, pair(p[0], p[1]))
				}
			}
			got := re.ReplaceAllString("{"+strings.Join(in, ",")+"}", "$1")
			if w := "{" + strings.Join(want, ",") + "}"; got != w {
				t.Fatalf("name %q: %s -> %s, want %s", name, "{"+strings.Join(in, ",")+"}", got, w)
			}
		}
	})
}
