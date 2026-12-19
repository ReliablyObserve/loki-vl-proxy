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
	defaults := renderChart(t)
	if strings.Contains(defaults, "-server.query-analytics-mode=") || strings.Contains(defaults, "-server.enable-query-analytics=true") {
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
	if strings.Contains(rendered, "-server.enable-query-analytics=") {
		t.Fatal("basic example also sets the legacy flag")
	}
	for _, flag := range []string{"server.query-analytics-mode=detailed", "server.query-analytics-mode=off", "server.enable-query-analytics=true"} {
		if !strings.Contains(renderChart(t, "--set-string", "extraArgs."+strings.ReplaceAll(flag, ".", "\\.")), "-"+flag) {
			t.Errorf("missing %s", flag)
		}
	}
	for _, want := range []string{
		"-server.query-analytics-mode=basic", "-server.register-instrumentation=true",
		"-admin-listen=127.0.0.1:3101", "-server.metrics-max-concurrency=1",
		"-metrics.export-sensitive-labels=false", "-slow-query-log-raw-queries=false",
		"-log-compact=true", "-log-rate-threshold=10", "kind: ServiceMonitor", "interval: 60s",
	} {
		if strings.Count(rendered, want) != 1 {
			t.Errorf("expected exactly one %q", want)
		}
	}
}
