package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The workflow runs with the right to write comments, for runs of any pull request. So it checks out the default
// branch only, runs this command only, and waits for every workflow the command reads.
func TestWorkflowKeepsTheTrustSplit(t *testing.T) {
	read := func(name string) (doc struct {
		Name string
		On   struct {
			Run struct {
				Workflows, Types []string
			} `yaml:"workflow_run"`
		}
		Permissions map[string]string
		Jobs        map[string]struct {
			If          string
			Permissions map[string]string
			Steps       []struct {
				Uses string
				Run  string
				With map[string]string
			}
		}
	}) {
		data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", name))
		if err == nil {
			err = yaml.Unmarshal(data, &doc)
		}
		if err != nil && doc.Name == "" {
			t.Fatal(err)
		}
		return doc
	}
	w := read("pr-evidence-summary.yaml")
	var want []string
	for _, x := range workflows {
		want = append(want, read(x.file).Name)
	}
	slices.Sort(want)
	if got := slices.Sorted(slices.Values(w.On.Run.Workflows)); !slices.Equal(got, want) {
		t.Errorf("the workflow waits for %q, the command reads %q", got, want)
	}
	job := w.Jobs["summarize"]
	if len(w.Jobs) != 1 || len(w.Permissions) != 1 || w.Permissions["contents"] != "read" || len(job.Permissions) != 3 ||
		job.Permissions["contents"] != "read" || job.Permissions["actions"] != "read" || job.Permissions["pull-requests"] != "write" {
		t.Errorf("permissions: %v, %v", w.Permissions, job.Permissions)
	}
	if job.If != "github.event.workflow_run.event == 'pull_request'" {
		t.Errorf("the job runs if %s", job.If)
	}
	var uses, runs []string
	for _, s := range job.Steps {
		if s.Uses != "" {
			action, _, _ := strings.Cut(s.Uses, "@")
			uses = append(uses, action)
		}
		if s.Run != "" {
			runs = append(runs, s.Run)
		}
	}
	if !slices.Equal(uses, []string{"actions/checkout", "actions/setup-go", "actions/upload-artifact"}) {
		t.Errorf("actions: %q", uses)
	}
	if c := job.Steps[0].With; c["ref"] != "${{ github.sha }}" || c["persist-credentials"] != "false" || c["repository"] != "" {
		t.Errorf("the checkout is not the default branch without credentials: %v", c)
	}
	if job.Steps[1].With["cache"] != "false" {
		t.Error("the job reads or writes the shared build cache")
	}
	if len(runs) != 1 || strings.Count(runs[0], "go run ") != 1 || !strings.Contains(runs[0], "go run ./test/previdence ") || strings.Contains(runs[0], "${{") {
		t.Errorf("commands: %q", runs)
	}
}

// CI selects the handler benchmarks with the script; the report shows the same families.
func TestBenchmarkFamiliesAreTheOnesCIRuns(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "scripts", "ci", "pr_evidence.py"))
	if err != nil {
		t.Fatal(err)
	}
	_, list, _ := strings.Cut(string(data), "HANDLER_BENCHMARK_FAMILIES = (")
	list, _, _ = strings.Cut(list, ")")
	var got []string
	for _, name := range strings.Split(list, ",") {
		got = append(got, strings.Trim(name, "\" \n"))
	}
	if !slices.Equal(got, benchFamilies) {
		t.Errorf("CI runs %q, the report shows %q", got, benchFamilies)
	}
}
