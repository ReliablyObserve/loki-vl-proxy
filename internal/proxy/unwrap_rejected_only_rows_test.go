package proxy

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// A raw-row read whose plain gate is followed by the filter that keeps only the rejected samples reads the rows the
// counting gate flags; any other read is left as it is.
//
// conformance: semantics/unwrap-conversion-error-rejected-only-filters
func TestUnwrapRejectedOnlyRows(t *testing.T) {
	const base = `app:="x" | unpack_json`
	for _, conv := range []string{"", "duration", "bytes"} {
		for _, stringify := range []bool{false, true} {
			gate := translator.UnwrapGateForForm("v", conv, stringify)
			got := unwrapRejectedOnlyRows(base + gate + translate.UnwrapRejectedOnlyPipe)
			want := base + unwrapCountedGateMode("v", conv, true, stringify) + translate.UnwrapRejectedOnlyPipe
			if got != want {
				t.Errorf("conv %q stringify %v:\n got %q\nwant %q", conv, stringify, got, want)
			}
			// The plain gate alone, or the filter elsewhere, is not the rejected-only read.
			for _, q := range []string{
				base + gate,
				base + gate + " | stats max(__lvp_v)",
				base + translate.UnwrapRejectedOnlyPipe + gate,
			} {
				if got := unwrapRejectedOnlyRows(q); got != q {
					t.Errorf("conv %q stringify %v: %q rewritten to %q", conv, stringify, q, got)
				}
			}
		}
	}
	if q := `app:="x"` + translate.UnwrapRejectedOnlyPipe; unwrapRejectedOnlyRows(q) != q {
		t.Errorf("a read without a gate was rewritten")
	}
	if !strings.Contains(unwrapCountedGateMode("v", "", true, false), `"1" as `+translate.UnwrapRejectedField) {
		t.Errorf("the counting gate does not flag the rejected rows %s=1", translate.UnwrapRejectedField)
	}
}
