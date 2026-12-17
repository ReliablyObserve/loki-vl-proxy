package proxy

import (
	"regexp"
	"strings"
	"testing"
)

// sanitizeLabelNameRef is a regex-based statement of Loki's ingest renaming of a structured metadata name, kept here
// as a reference for parity testing. It must never be called in production.
var sanitizeLabelNameRefRE = regexp.MustCompile(`[^a-zA-Z0-9]+`)

func sanitizeLabelNameRef(name string) string {
	inner, wrap := name, ""
	if len(name) >= 4 && strings.HasPrefix(name, "__") && strings.HasSuffix(name, "__") {
		inner, wrap = name[2:len(name)-2], "__"
	}
	sanitized := wrap + sanitizeLabelNameRefRE.ReplaceAllString(inner, "_") + wrap
	if strings.Trim(sanitized, "_") == "" {
		return "key_empty"
	}
	if sanitized[0] >= '0' && sanitized[0] <= '9' {
		sanitized = "key_" + sanitized
	}
	return sanitized
}

var sanitizeParityInputs = []string{
	"",
	"a",
	"abc",
	"service.name",
	"k8s.pod.uid",
	"a.b.c",
	"a..b",
	"a...b",
	"__leading",
	"trailing__",
	"middle__underscore",
	"123abc",
	"1",
	"___",
	"a___b___c",
	"a!@#$%^b",
	"valid_name_already",
	strings.Repeat(".", 50),
	strings.Repeat("a.b", 20),
	"a" + strings.Repeat(".", 100) + "b",
	"über",
	"café",
	"http.request.method",
	"deployment.environment.name",
	"telemetry.sdk.version",
	"__name__",
	"__a__b__",
	"a_",
	"_",
	"____",
	"__.__",
	"_odd",
}

func TestOPT4_SanitizeLabelName_ParityWithReference(t *testing.T) {
	for _, tc := range sanitizeParityInputs {
		want := sanitizeLabelNameRef(tc)
		got := SanitizeLabelName(tc)
		if got != want {
			t.Errorf("SanitizeLabelName(%q): got %q, want %q", tc, got, want)
		}
	}
}

func BenchmarkOPT4_SanitizeLabelName_OnePass(b *testing.B) {
	inputs := []string{"service.name", "k8s.pod.uid", "a.b.c.d.e.f.g", "valid_name_already"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, n := range inputs {
			_ = SanitizeLabelName(n)
		}
	}
}

func BenchmarkOPT4_SanitizeLabelName_Reference(b *testing.B) {
	inputs := []string{"service.name", "k8s.pod.uid", "a.b.c.d.e.f.g", "valid_name_already"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, n := range inputs {
			_ = sanitizeLabelNameRef(n)
		}
	}
}

// BenchmarkOPT4_SanitizeLabelName_Pathological guards against O(n²) regression.
// The old loop was quadratic on strings with many consecutive invalid chars.
// Threshold: must stay under 5000 ns/op on any modern hardware.
func BenchmarkOPT4_SanitizeLabelName_Pathological(b *testing.B) {
	name := strings.Repeat(".", 200)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = SanitizeLabelName(name)
	}
}

// FuzzSanitizeLabelNameMatchesReference holds SanitizeLabelName, fast path and slow path, to the regex statement of
// Loki's ingest renaming for any name: the fast path only returns a name the renaming leaves unchanged.
//
// conformance: semantics/stored-label-names-as-loki
func FuzzSanitizeLabelNameMatchesReference(f *testing.F) {
	for _, s := range sanitizeParityInputs {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, name string) {
		got, want := SanitizeLabelName(name), sanitizeLabelNameRef(name)
		if name == "" {
			want = "key_empty"
		}
		if got != want {
			t.Fatalf("SanitizeLabelName(%q) = %q, reference %q", name, got, want)
		}
		if name != "" && isValidLabelName(name) && got != name {
			t.Fatalf("fast path of %q answers %q", name, got)
		}
	})
}
