package proxy

import (
	"context"
	"net/http/httptest"
	"testing"
)

// BenchmarkStreamLabelProof exercises a six-hour proof against a local HTTP
// server. Bypass the response cache so both stream probes run on every lookup.
func BenchmarkStreamLabelProof(b *testing.B) {
	for _, tc := range []struct{ name, query string }{
		{"exact", `env:="prod"`},
		{"other", `app:="api"`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			f := &proofFakeVL{candidates: []string{"prod"}, streams: map[string]bool{"prod": true}}
			srv := httptest.NewServer(f)
			defer srv.Close()
			p := newMappingProxy(b, srv.URL, nil, Config{MetadataInventoryParallelism: 4})
			params := proofParams(tc.query)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, ok := p.streamLabelValuesByProof(context.Background(), "env", params)
				if !ok || len(got) != 1 || got[0] != "prod" {
					b.Fatalf("got %v, proof %v", got, ok)
				}
			}
			b.StopTimer()
			probes := f.count("/select/logsql/query")
			if probes != 2*b.N {
				b.Fatalf("got %d probes for %d proofs", probes, b.N)
			}
			b.ReportMetric(float64(probes+f.count("/select/logsql/field_values"))/float64(b.N), "VL-calls/op")
		})
	}
}
