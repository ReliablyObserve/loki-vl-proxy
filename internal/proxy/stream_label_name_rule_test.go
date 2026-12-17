package proxy

import (
	"regexp"
	"testing"
)

var lokiStreamNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// A stream label Loki can hold is answered as it was written, every run and edge of underscores included, where a
// structured metadata name is renamed at ingest; a name it cannot hold (a dot, a dash, a leading digit) is renamed to
// one it can.
//
// conformance: semantics/stream-label-names-renamed
func TestStreamLabelNameKeepsWhatLokiKeeps(t *testing.T) {
	kept := []string{"app", "a_b", "a__b", "a___b", "a_", "a__", "_", "__", "_x", "__x", "__x__", "__name__", "A_B", "a1", "_1", "k__"}
	for _, name := range kept {
		if got := StreamLabelName(name); got != name {
			t.Errorf("StreamLabelName(%q) = %q, want it as written", name, got)
		}
	}
	renamed := map[string]string{
		"a.b":          "a_b",
		"a-b":          "a_b",
		"service.name": "service_name",
		"1a":           "key_1a",
		"":             "key_empty",
	}
	for name, want := range renamed {
		if got := StreamLabelName(name); got != want {
			t.Errorf("StreamLabelName(%q) = %q, want %q", name, got, want)
		}
	}
	// The stored flavour still renames what Loki renames at ingest.
	for name, want := range map[string]string{"a__b": "a_b", "a_": "a", "__x": "_x"} {
		if got := SanitizeLabelName(name); got != want {
			t.Errorf("SanitizeLabelName(%q) = %q, want %q (the structured metadata rule)", name, got, want)
		}
	}
}

func FuzzStreamLabelName(f *testing.F) {
	for _, s := range []string{"a__b", "a_", "__x", "a.b", "a-b", "1a", "", "ü", "a\x00b", "__name__", "k8s.pod.name"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, name string) {
		got := StreamLabelName(name)
		if lokiStreamNameRE.MatchString(name) {
			if got != name {
				t.Fatalf("StreamLabelName(%q) = %q: a name Loki holds as a stream label is kept", name, got)
			}
			return
		}
		if !lokiStreamNameRE.MatchString(got) {
			t.Fatalf("StreamLabelName(%q) = %q: not a label name Loki holds", name, got)
		}
		if again := StreamLabelName(got); again != got {
			t.Fatalf("StreamLabelName is not stable: %q -> %q -> %q", name, got, again)
		}
	})
}

// A name Loki cannot hold as a stream label is renamed as the proxy renamed every field before stream labels were told
// from stored fields (the rule is held here by value, not through SanitizeLabelName, whose rule is the ingest rule of
// structured metadata names): runs of other characters are one underscore, a trailing underscore goes, a leading digit
// gets key_.
//
// conformance: semantics/stream-label-names-renamed
func TestHoldableStreamNameRule(t *testing.T) {
	for name, want := range map[string]string{
		"a.b": "a_b", "a-b": "a_b", "a..b": "a_b", "a._b": "a_b", "a.": "a", "a_.": "a", ".a": "_a", "__a.b": "_a_b", "1a": "key_1a",
		"é": "key_empty", "aéb": "a_b", "": "key_empty", "k8s.pod.name": "k8s_pod_name", "9": "key_9",
	} {
		if got := StreamLabelName(name); got != want {
			t.Errorf("StreamLabelName(%q) = %q, want %q", name, got, want)
		}
	}
}
