package translate

import (
	"slices"
	"strings"
	"testing"
)

// StoredDottedSpelling holds for a translation that spells the label with dots where it has underscores, and for no
// other: the same name, service_name, another name, a dotted label, adjacent or trailing dots, a leading underscore.
//
// conformance: semantics/otel-name-label-filter-after-parser
func TestStoredDottedSpelling(t *testing.T) {
	for _, tc := range []struct {
		label, translated string
		want              bool
	}{
		{"host_id", "host.id", true},
		{"k8s_pod_name", "k8s.pod.name", true},
		{"cloud_availability_zone", "cloud.availability_zone", true},
		{"a_b_c_d_e_f_g_h", "a.b.c.d.e.f.g.h", true},
		{"host_id", "host_id", false},
		{"service_name", "service.name", false},
		{"detected_level", "level", false},
		{"trace_id", "traceID", false},
		{"a__b", "a..b", false},
		{"a_", "a.", false},
		{"_a_b", ".a.b", false},
		{"a.b_c", "a.b.c", false},
		{"a-b_c", "a-b.c", false},
		{"", "", false},
	} {
		if got := StoredDottedSpelling(tc.label, tc.translated); got != tc.want {
			t.Errorf("StoredDottedSpelling(%q, %q) = %v, want %v", tc.label, tc.translated, got, tc.want)
		}
		// Every spelling it accepts is one a parser can store the label under (ParsedKeyVariants), up to the bound on
		// the underscores a name's variants are listed for.
		if tc.want && strings.Count(tc.label, "_") <= maxParsedKeyUnderscores && !slices.Contains(ParsedKeyVariants(tc.label), tc.translated) {
			t.Errorf("%q is not a variant of %q", tc.translated, tc.label)
		}
	}
}
