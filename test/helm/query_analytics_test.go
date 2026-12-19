//go:build helm

package helm

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// conformance: observability-slow-query-log
func TestQueryAnalyticsChartExample(t *testing.T) {
	if strings.Contains(renderChart(t), "-server.enable-query-analytics=true") {
		t.Fatal("query analytics must be opt-in")
	}
	readme, err := os.ReadFile("../../charts/loki-vl-proxy/README.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(readme), "### Query analytics\n")
	if !ok {
		t.Fatal("missing query analytics section")
	}
	section, _, _ = strings.Cut(section, "\n## ")
	_, block, ok := strings.Cut(section, "```yaml\n")
	values, _, closed := strings.Cut(block, "\n```")
	if !ok || !closed {
		t.Fatal("missing query analytics values")
	}
	path := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(path, []byte(values), 0600); err != nil {
		t.Fatal(err)
	}
	rendered := renderChart(t, "-f", path)
	for _, want := range []string{
		"-server.enable-query-analytics=true", "-server.register-instrumentation=true",
		"-admin-listen=127.0.0.1:3101", "-server.metrics-max-concurrency=1",
		"-metrics.export-sensitive-labels=false", "-slow-query-log-raw-queries=false",
		"-log-compact=true", "-log-rate-threshold=10", "kind: ServiceMonitor", "interval: 60s",
	} {
		if strings.Count(rendered, want) != 1 {
			t.Errorf("expected exactly one %q", want)
		}
	}
}
