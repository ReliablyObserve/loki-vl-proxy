package lower

import (
	"regexp"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtAlikeKeyCandidates(t *testing.T) {
	re := func(groups ...string) *regexp.Regexp {
		f, ok := LogfmtAlikeKeyCandidates(groups)
		if !ok {
			t.Fatalf("%v not named", groups)
		}
		return regexp.MustCompile(f.(logsql.FieldFilter).Value)
	}
	for _, c := range []struct {
		group string
		line  string
		want  bool
	}{
		{"zone_code", "zone_code=west zone.code=east n=1", true},
		{"zone_code", "zone.code=east zone_code=west n=2", true},
		{"zone_code", "zone-code=x zone_code=z k=c", true},
		{"zone_code", "zone_code=solo k=d", false},
		{"zone_code", "zone.code=east duration_ms=11", false},
		{"zone_code", "zone_code=a zone_code=b", true},
		{"zone_code", "zone_code= zone_code=b", true},
		{"zone_code", "zoneécode=u zone_code=v", true},
		{"zone_code", "zone:code=u zone/code=v", true},
		{"zone_code", `"zone_code"=u zone.code=v`, true},
		{"zone_code", "a=1\tzone_code=u zone.code=v", true},
		{"zone_code", "xzone_code=a zone_code=b", true}, // a candidate: the first occurrence has no word edge, the exact read clears it
		{"zone_code", "zone_codex=a zone_code=b", false},
		{"zone_code", "zone__code=a zone_code=b", false},
		{"k", "k=a k=b", true},
		{"k", `k="2" k`, true},
		{"k", `k="2" k tail=1`, true},
		{"k", "k=a kk=b", false},
		{"k", "k=a k_x=b", false},
		{"k", "k= k=b", true},
		{"k", "k=b k=", true},
		{"k", "ok=1 k=2", true}, // as above
		{"k", "ok=1 xk=2", false},
		{"k", "k=1", false},
		{"_1x", "1x=a _1x=b", true},
		{"_1x", ".1x=a _1x=b", true},
		{"_1x", "1x=a", false},
	} {
		if got := re(c.group).MatchString(c.line); got != c.want {
			t.Errorf("%s over %q: matched %v, want %v", c.group, c.line, got, c.want)
		}
	}
	for _, bad := range []string{"", "a.b", "1a", "é"} {
		if _, ok := LogfmtAlikeKeyCandidates([]string{bad}); ok {
			t.Errorf("%q named", bad)
		}
	}
	if _, ok := LogfmtAlikeKeyCandidates(nil); ok {
		t.Error("no group named")
	}
}

// Any label name either is not named (the window is then not screened) or yields a pattern that compiles, holds no
// backtick, stays bounded, and matches a line writing the label twice in its plain spelling and in the spelling with
// each `_` replaced by `.`, `-` or a multibyte rune; a line writing it once never matches.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func FuzzLogfmtAlikeKeyPattern(f *testing.F) {
	for _, s := range []string{"zone_code", "k", "_1x", "a_b_c", "é", "a.b", "", "9", "__", "zone_code_"} {
		f.Add(s, "a", "b")
	}
	f.Fuzz(func(t *testing.T, label, v1, v2 string) {
		pattern, ok := LogfmtAlikeKeyPattern([]string{label})
		plain := regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`).MatchString(label)
		if ok != plain {
			t.Fatalf("label %q: named=%v, plain name=%v", label, ok, plain)
		}
		if !ok {
			return
		}
		if strings.Contains(pattern, "`") || len(pattern) > 256+len(label)*96 {
			t.Fatalf("label %q: pattern %q", label, pattern)
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			t.Fatalf("label %q: %v", label, err)
		}
		clean := func(v string) string { return strings.NewReplacer(" ", "", "\n", "", "=", "", "\"", "").Replace(v) }
		v1, v2 = clean(v1), clean(v2)
		for _, r := range []string{"_", ".", "-", "é"} {
			key := strings.ReplaceAll(label, "_", r)
			for _, line := range []string{
				label + "=" + v1 + " " + key + "=" + v2,
				key + "=" + v1 + " " + label + "=" + v2,
				key + "=" + v1 + " " + key,
			} {
				if !re.MatchString(line) {
					t.Fatalf("label %q: %q not matched by %q", label, line, pattern)
				}
			}
		}
		if re.MatchString(label + "=1") {
			t.Fatalf("label %q: a single write matched", label)
		}
	})
}

// FuzzLogfmtFirstWinsRead holds the read of FirstWinsPipes to a reference of the behaviour (the first non-empty value, in
// line order, among the keys a line writes that the sanitizing turns into the label): on every plain line the
// alike-key pattern names, the label's regexp finds that value.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func FuzzLogfmtFirstWinsRead(f *testing.F) {
	for _, s := range []string{"zone_code|zone.code=east zone_code=west", "zone_code|zone_code= zone.code=east", "k|k=a k=b", "_1x|1x=a _1x=b", "k|k=a k", "k|x=1  k=a\tk=b"} {
		label, line, _ := strings.Cut(s, "|")
		f.Add(label, line)
	}
	simple := regexp.MustCompile(LogfmtSimpleLine)
	f.Fuzz(func(t *testing.T, label, line string) {
		pipes, ok := FirstWinsPipes(label)
		if !ok {
			return
		}
		start, end := strings.Index(pipes, "`"), strings.LastIndex(pipes, "`")
		read, err := regexp.Compile(pipes[start+1 : end])
		if err != nil {
			t.Fatalf("label %q: %v", label, err)
		}
		alike, _ := LogfmtAlikeKeyPattern([]string{label})
		if !simple.MatchString(line) || !regexp.MustCompile(alike).MatchString(line) {
			return
		}
		want := ""
		for _, token := range strings.FieldsFunc(line, func(r rune) bool { return r <= ' ' }) {
			key, value, _ := strings.Cut(token, "=")
			var b strings.Builder
			for i, r := range key {
				switch {
				case r >= '0' && r <= '9' && i == 0:
					b.WriteByte('_')
					b.WriteRune(r)
				case r >= '0' && r <= '9', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
					b.WriteRune(r)
				default:
					b.WriteByte('_')
				}
			}
			if b.String() == label && value != "" {
				want = value
				break
			}
		}
		got := ""
		if m := read.FindStringSubmatch(line); m != nil {
			got = m[1]
		}
		if got != want {
			t.Fatalf("label %q line %q: read %q, Loki keeps %q", label, line, got, want)
		}
	})
}

// TestFirstWinsPipesOffWritesNothing holds the lowering's text of a sum by over a bare logfmt unpack: with the option off
// it is the text written before it existed (no extraction), with it on the extraction follows the fold of the spellings.
//
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstWinsPipesOffWritesNothing(t *testing.T) {
	const q = `sum by (zone_code) (count_over_time({job="kf"} | logfmt [5m]))`
	textOff, textOn := vectorAggText(t, q, Profile{}), vectorAggText(t, q, Profile{LogfmtFirstWins: true})
	if strings.Contains(textOff, "extract_regexp") {
		t.Fatalf("option off writes an extraction: %s", textOff)
	}
	if !strings.Contains(textOn, "extract_regexp") || !strings.Contains(textOn, "(?P<zone_code>") {
		t.Fatalf("option on writes none: %s", textOn)
	}
	if !strings.HasPrefix(textOn, strings.TrimSuffix(textOff, " | stats by (zone_code) count()")) {
		t.Fatalf("option on changes the text before the extraction:\noff %s\non  %s", textOff, textOn)
	}
}
