package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// BenchmarkStoredDottedLabelLowering is the lowering of a label filter after a parser on an OpenTelemetry-named label
// (semantics/otel-name-label-filter-after-parser) and of one on another label, with the default label translation's
// mapping of the OpenTelemetry names.
func BenchmarkStoredDottedLabelLowering(b *testing.B) {
	otel := func(s string) string {
		if s == "host_id" {
			return "host.id"
		}
		return s
	}
	for _, bc := range []struct{ name, q string }{
		{"otel_label", `sum by (host_id) (count_over_time({app="a"} | logfmt | drop __error__, __error_details__ | host_id!="" [1m]))`},
		{"other_label", `sum by (caller) (count_over_time({app="a"} | logfmt | drop __error__, __error_details__ | caller!="" [1m]))`},
	} {
		expr, err := logql.Parse(bc.q)
		if err != nil {
			b.Fatal(err)
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			b.Fatal(err)
		}
		queryplan.Resolve(p)
		prof := Profile{Label: otel, Caps: logsql.CapabilitiesFor("v1.54.0")}
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := Plan(p, prof); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
