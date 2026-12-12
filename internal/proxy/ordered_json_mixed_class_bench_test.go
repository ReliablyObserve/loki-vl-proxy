package proxy

import (
	"testing"
)

// BenchmarkMixedJSONRowClassCertifiedQuery measures what the proxy does per request to choose the guards of the
// native count: derive the class for the parser order, certify it for the window's field names and measured lengths
// (the mixed workload's fourteen stored fields), and write the native count's backend query.
//
// conformance: quality/mixed-explicit-order-guard-cost
func BenchmarkMixedJSONRowClassCertifiedQuery(b *testing.B) {
	others := []string{"app", "cluster", "container", "env", "generator_profile", "generator_run", "level", "namespace",
		"owner_team", "pod", "region", "service_name", "version", "workload_scope"}
	names := append([]string{"_msg", "_stream", "_stream_id", "_time"}, others...)
	lengths := mixedClassLengths{"_msg": 857, "_stream": 401}
	for _, name := range others {
		lengths[name] = 20
	}
	base := `{app="api-gateway",env="production"}`
	for _, order := range []struct {
		name     string
		explicit bool
	}{{"explicit", true}, {"bare", false}} {
		b.Run(order.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				class, _ := newMixedJSONRowClassFor("user_id", order.explicit)
				cert, ok := class.certifiedFor(names, lengths)
				if !ok {
					b.Fatal("not certified")
				}
				if q, _ := mixedJSONStatsQuery(base, cert, "user_id"); q == "" {
					b.Fatal("no query")
				}
			}
		})
	}
}
