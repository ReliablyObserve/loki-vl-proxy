package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// BenchmarkBuildRoutingNamespace is the routing namespace digest a proxy
// computes at start-up and on every configuration reload.
func BenchmarkBuildRoutingNamespace(b *testing.B) {
	for _, style := range []LabelStyle{LabelStyleUnderscores, LabelStylePassthrough} {
		b.Run(string(style), func(b *testing.B) {
			p := credentialTestProxy(b, func(c *Config) {
				c.LabelStyle = style
				c.TenantMap = map[string]TenantMapping{"team-a": {AccountID: "7", ProjectID: "3"}}
			})
			routing := p.routingForContext(context.Background())
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = p.buildRoutingNamespace(routing)
			}
		})
	}
}

// BenchmarkTenantStreamLabelNames is the per-query read of a tenant's last
// known stream label names (a query with a parser stage, the Loki-compatible
// profile).
func BenchmarkTenantStreamLabelNames(b *testing.B) {
	p := credentialTestProxy(b, func(c *Config) {
		c.LabelStyle, c.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
	})
	b.Cleanup(p.stopStreamLabelNames)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-Scope-OrgID", "team-a")
	ctx := p.withRequestScope(r).Context()
	p.tenantStreamLabelNames(ctx)
	p.streamLabelNames.wg.Wait()
	p.streamLabelNames.mu.Lock()
	for _, e := range p.streamLabelNames.byKey {
		e.names, e.fresh, e.tried = []string{"app", "level"}, time.Now().Add(time.Hour), time.Now().Add(time.Hour)
	}
	p.streamLabelNames.mu.Unlock()
	// A request reads the names it first read (streamLabelNamesView): the reads below are of a request that starts
	// after the names are known.
	ctx = p.withRequestScope(r).Context()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(p.tenantStreamLabelNames(ctx)) != 2 {
			b.Fatal("names not served")
		}
	}
}
