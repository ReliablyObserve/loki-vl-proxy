package main

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The query corpus of main is recorded by parallel jobs: one process for all of internal/proxy took 19 to 29 minutes
// and passed its 30 minute limit on December 28, 2026. The jobs, the split and the join must name the same shards, or
// tests would be lost.
func TestQueryCorpusShards(t *testing.T) {
	jobs, raw := loadJobs(t, "query-corpus.yaml")
	var doc struct {
		Jobs map[string]struct {
			Strategy struct {
				Matrix struct {
					Shard []string `yaml:"shard"`
				} `yaml:"matrix"`
			} `yaml:"strategy"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	shards := doc.Jobs["record"].Strategy.Matrix.Shard
	record, corpus := jobs["record"], jobs["corpus"]

	at, run := record.step(t, "Record the queries this shard's tests send in")
	env := record.Steps[at].Env
	count, err := strconv.Atoi(env["UNIT_SHARDS"])
	if err != nil {
		t.Fatalf("UNIT_SHARDS %q", env["UNIT_SHARDS"])
	}
	want := []string{"rest"}
	for i := range count {
		want = append(want, strconv.Itoa(i+1))
	}
	if !slices.Equal(shards, want) {
		t.Errorf("the jobs run the shards %v, UNIT_SHARDS=%d needs %v", shards, count, want)
	}
	if env["UNIT_TAGS"] != "corpuscapture" || env["UNIT_COUNT1"] != "1" || env["LVP_QUERY_CORPUS_DIR"] == "" || !strings.Contains(run, "scripts/ci/go_test_unit.sh") {
		t.Errorf("a shard is no uncached recording run of the shared test runner: %v\n%s", env, run)
	}

	if corpus.Needs != "record" {
		t.Errorf("the corpus job needs %v, want record", corpus.Needs)
	}
	at, join := corpus.step(t, "Join the shards")
	if got := strings.Fields(corpus.Steps[at].Env["SHARDS"]); !slices.Equal(got, want) {
		t.Errorf("the join reads the shards %v, want %v", got, want)
	}
	if !strings.Contains(join, "merge_unit_shards.py") || !strings.Contains(join, "--require-complete") {
		t.Errorf("the join does not check that every test ran exactly once: %s", join)
	}
	if build, _ := corpus.step(t, "Build the corpus"); build < at {
		t.Error("the corpus is built before the shards are joined")
	}
}
