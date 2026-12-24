package ab

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestABLokiConfigIsTheBaseWithPatternRetention holds the A/B stack's Loki config (bench/ab/loki-ab-config.yaml) to
// the base stack's (test/e2e-compat/loki-local-config.yaml): the same file but for the pattern ingester's retain_for.
func TestABLokiConfigIsTheBaseWithPatternRetention(t *testing.T) {
	base, err := os.ReadFile(filepath.Join("..", "..", "test", "e2e-compat", "loki-local-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	ab, err := os.ReadFile("loki-ab-config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	skip := false
	for _, line := range strings.Split(string(ab), "\n") {
		if strings.HasPrefix(line, "  # A/B stack only") {
			skip = true
		}
		if skip && strings.HasPrefix(line, "  retain_for: 48h") {
			skip = false
			continue
		}
		if !skip {
			kept = append(kept, line)
		}
	}
	if got := strings.Join(kept, "\n"); got != string(base) {
		t.Fatalf("the A/B Loki config differs from the base stack's beyond pattern_ingester.retain_for; regenerate it from %s", "test/e2e-compat/loki-local-config.yaml")
	}
	if !strings.Contains(string(ab), "\n  retain_for: 48h\n") {
		t.Fatal("the A/B Loki config does not set pattern_ingester.retain_for: 48h")
	}
}
