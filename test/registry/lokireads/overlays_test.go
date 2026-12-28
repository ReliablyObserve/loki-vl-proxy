package lokireads

import (
	"os"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

// The overlays replace the base stack's Loki command, so each repeats it; one that drifts would measure another Loki.
// Every measured Loki runs without the write-ahead log (lokireads: with it a new process holds the seed twice).
func TestLokiOverlaysAreTheBaseCommandAndTheirOwnFlags(t *testing.T) {
	command := func(path string) []string {
		raw, err := os.ReadFile("../../../" + path)
		if err != nil {
			t.Fatal(err)
		}
		var file struct {
			Services map[string]struct {
				Command yaml.Node `yaml:"command"`
			} `yaml:"services"`
		}
		if err := yaml.Unmarshal(raw, &file); err != nil {
			t.Fatal(err)
		}
		var args []string
		loki := file.Services["loki"].Command
		if err := loki.Decode(&args); err != nil || len(args) == 0 {
			t.Fatalf("%s: no loki command (%v)", path, err)
		}
		return args
	}
	base := append(command("test/e2e-compat/docker-compose.yml"), "-ingester.wal-enabled=false")
	for path, flags := range map[string][]string{
		"bench/ab/docker-compose.ab.yml":               nil,
		"bench/ab/docker-compose.ab-loki-defaults.yml": {"-querier.align-querier-with-step=false", "-frontend.max-cache-freshness=10m"},
		"bench/ab/docker-compose.ab-loki-uncached.yml": {"-querier.cache-results=false", "-querier.cache-index-stats-results=false",
			"-querier.cache-volume-results=false", "-querier.cache-instant-metric-results=false",
			"-querier.cache-series-results=false", "-querier.cache-label-results=false"},
	} {
		if got, want := command(path), slices.Concat(base, flags); !slices.Equal(got, want) {
			t.Errorf("%s:\n got %q\nwant %q", path, got, want)
		}
	}
}
