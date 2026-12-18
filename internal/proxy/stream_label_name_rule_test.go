package proxy

import (
	"encoding/json"
	"os"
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
	// The stored flavour still renames what Loki renames at ingest (a run of underscores is one). The edges of a name
	// (a trailing or a leading underscore) are the stored rule's own business and are not asserted here.
	for name, want := range map[string]string{"a__b": "a_b", "a___b": "a_b"} {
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

// The names Loki answers, recorded from a live Loki 3.7.10 (testdata/loki_stream_label_names.json): a label pushed
// through the push API is kept as written and a name outside [A-Za-z_][A-Za-z0-9_]* is refused; a resource attribute
// configured as an OTLP index label is normalized to the name Loki answers (a run of other characters is one
// underscore, a trailing one stays, a leading digit gets key_). StreamLabelName is Loki's answer for every pushed name,
// and for every OTLP name the push API cannot carry. An OTLP attribute that is already an identifier but holds a run or a
// leading run of underscores (a__b, a___b, __x) is normalized by Loki and kept by the proxy: VictoriaLogs stores both
// origins under the same field name, so the proxy answers the one the push API produces (listed here, not hidden).
//
// conformance: semantics/stream-label-names-renamed
func TestStreamLabelNameMatchesRecordedLoki(t *testing.T) {
	raw, err := os.ReadFile("testdata/loki_stream_label_names.json")
	if err != nil {
		t.Fatal(err)
	}
	var rec struct {
		Names []struct {
			Path     string `json:"path"`
			Name     string `json:"name"`
			Accepted bool   `json:"accepted"`
			LokiName string `json:"loki_name"`
		} `json:"names"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil || len(rec.Names) < 40 {
		t.Fatalf("recording: %d names, %v", len(rec.Names), err)
	}
	knownOTLPDifference := map[string]string{"a__b": "a_b", "a___b": "a_b", "__x": "_x"}
	seen := map[string]bool{}
	for _, n := range rec.Names {
		got := StreamLabelName(n.Name)
		switch {
		case n.Path == "push" && n.Accepted:
			if got != n.LokiName || n.LokiName != n.Name {
				t.Errorf("push %q: Loki answers %q, StreamLabelName %q", n.Name, n.LokiName, got)
			}
			if !lokiStreamNameRE.MatchString(n.Name) {
				t.Errorf("push %q was accepted but is no identifier", n.Name)
			}
		case n.Path == "push":
			if lokiStreamNameRE.MatchString(n.Name) {
				t.Errorf("push %q was refused but is an identifier", n.Name)
			}
		case n.Path == "otlp" && n.Accepted:
			if want, differs := knownOTLPDifference[n.Name]; differs {
				seen[n.Name] = true
				if n.LokiName != want || got != n.Name {
					t.Errorf("otlp %q: Loki %q, proxy %q, want Loki %q and the name kept", n.Name, n.LokiName, got, want)
				}
				continue
			}
			if got != n.LokiName {
				t.Errorf("otlp %q: Loki answers %q, StreamLabelName %q", n.Name, n.LokiName, got)
			}
		}
	}
	for name := range knownOTLPDifference {
		if !seen[name] {
			t.Errorf("the recording holds no OTLP row for %q", name)
		}
	}
}

// BenchmarkStreamLabelNames is the cost of naming one stream label: a plain name, a name a stream keeps and a stored
// field renames, and a name Loki cannot hold. The stored rule on the same names is the reference.
func BenchmarkStreamLabelNames(b *testing.B) {
	for _, name := range []string{"service_name", "a__b", "k8s.pod.name"} {
		b.Run("stream/"+name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = StreamLabelName(name)
			}
		})
		b.Run("stored/"+name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = SanitizeLabelName(name)
			}
		})
	}
	lt := NewLabelTranslator(LabelStyleUnderscores, nil).forAliasScope(aliasKeyOf(1))
	stream := map[string]string{"service_name": "x", "a__b": "y", "a_": "z", "app": "w", "k8s.pod.name": "p"}
	b.Run("TranslateStreamLabelsMap", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = lt.TranslateStreamLabelsMap(stream)
		}
	})
	b.Run("TranslateLabelsMap", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = lt.TranslateLabelsMap(stream)
		}
	})
}
