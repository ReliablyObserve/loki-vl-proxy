package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// source is a workflow whose results the report shows.
type source struct {
	Name       string       `json:"name"`
	State      string       `json:"state"` // completed, pending, unavailable (no run) or error
	Conclusion string       `json:"conclusion,omitempty"`
	URL        string       `json:"url,omitempty"`
	Note       string       `json:"note,omitempty"`
	Jobs       []jobResult  `json:"jobs,omitempty"`
	Scopes     []*scope     `json:"test_scopes,omitempty"`
	CI         ciEvidence   `json:"ci,omitzero"`
	objects    contentsByID // decoded members of the other artifacts
}

type contentsByID map[string]*object

type jobResult struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion,omitempty"`
	URL        string `json:"url"`
}

// ciEvidence is what the CI workflow's artifacts are reduced to.
type ciEvidence struct {
	Tests       *testCounts    `json:"tests,omitempty"`
	Coverage    *float64       `json:"coverage_pct,omitempty"`
	CacheCover  *float64       `json:"cache_coverage_pct,omitempty"`
	Conformance *conformance   `json:"conformance,omitempty"`
	Benchmarks  []handlerBench `json:"benchmarks,omitempty"`
	BenchState  string         `json:"benchmark_state,omitempty"`
}

// evidence is everything the report is rendered from.
type evidence struct {
	Repository string    `json:"repository"`
	Number     int       `json:"number"`
	Base       string    `json:"base"`
	Head       string    `json:"head"`
	Merge      string    `json:"merge"`
	Sources    []*source `json:"sources"`
	Unread     []unread  `json:"unread,omitempty"`
}

func (e *evidence) source(name string) *source {
	for _, s := range e.Sources {
		if s.Name == name {
			return s
		}
	}
	return &source{Name: name}
}

// artifactSpec is an artifact the report reads: its members, which of them names the tested revision, the numbers that
// are missing when it cannot be read, and the job that uploads it whenever it succeeds, if there is one.
type artifactSpec struct {
	name, meta, numbers string
	members             []member
	job                 string
}

type workflowSpec struct {
	name, file, numbers string
	primary             string // the job whose skip means that nothing was measured
	artifacts           []artifactSpec
	testJobs            []string // jobs with named tests in their log; a name ending in "(" stands for its matrix
}

var workflows = []workflowSpec{
	{name: "quality", file: "pr-quality-report.yaml", numbers: "the base and PR quality snapshots", primary: "report", artifacts: []artifactSpec{
		{"pr-quality-report", "quality-meta.json", "test counts, coverage, declared inventory, query corpus, selected compatibility scores and paired handler benchmarks of base and PR",
			[]member{{"pr-base-quality.json", snapshotMember}, {"pr-head-quality.json", snapshotMember}, {"quality-meta.json", objectMember}}, "report"}}},
	{name: "perf", file: "perf-ab.yaml", numbers: "the A/B timings", primary: "perf-smoke", artifacts: []artifactSpec{
		{"perf-ab-smoke", "meta.json", "A/B timings, answer differences and rows above 2x Loki",
			[]member{{"meta.json", objectMember}, {"verdict.json", objectMember}, {"summary-*.json", objectMember}}, ""}}},
	{name: "visual", file: "visual-smoke.yaml", numbers: "the visual proofs", primary: "visual-smoke", artifacts: []artifactSpec{
		{"visual-quality-evidence", "meta.json", "visual captures, failures and Grafana runtime pairs",
			[]member{{"meta.json", objectMember}, {"plan.json", objectMember}, {"verdict.json", objectMember}}, ""}}},
	{name: "ci", file: "ci.yaml", numbers: "CI tests, coverage, conformance, benchmarks and fleet proofs", artifacts: []artifactSpec{
		{"unit-results", "quality-meta.json", "CI test counts and coverage", []member{{"unit-results.json", streamMember}, {"quality-meta.json", objectMember}}, "test"},
		{"coverage", "", "CI coverage", []member{{"coverage.out", streamMember}, {"coverage-cache.out", streamMember}}, "test"},
		{"conformance-evidence", "conformance-meta.json", "recorded conformance outcomes",
			[]member{{"conformance-evidence.json", streamMember}, {"conformance-meta.json", objectMember}}, "conformance"},
		{"benchmarks", "", "candidate handler benchmarks", []member{{"bench-results.txt", textMember}}, "bench"},
		{"fleet-peer-cache-proof-rf1", "fleet-meta.json", "distributed cache measurements at replication factor 1",
			[]member{{"fleet-peer-cache-proof-rf1.json", objectMember}, {"fleet-meta.json", objectMember}}, "e2e-fleet (rf1)"},
		{"fleet-peer-cache-proof-rf2", "fleet-meta.json", "distributed cache measurements at replication factor 2",
			[]member{{"fleet-peer-cache-proof-rf2.json", objectMember}, {"fleet-meta.json", objectMember}}, "e2e-fleet (rf2)"}},
		testJobs: []string{"e2e-compat (", "e2e-ui (", "e2e-fleet ("}},
	{name: "loki", file: "compat-loki.yaml", numbers: "the pinned Loki test outcomes", testJobs: []string{"loki-pinned"}},
	{name: "drilldown", file: "compat-drilldown.yaml", numbers: "the pinned Drilldown test outcomes",
		testJobs: []string{"drilldown-pinned-runtime", "drilldown-grafana-pr-matrix ("}},
	{name: "vl", file: "compat-vl.yaml", numbers: "the pinned VictoriaLogs test outcomes", testJobs: []string{"vl-pinned"}},
	{name: "security", file: "security-pr.yaml", numbers: "the security check results"},
}

func (w *workflowSpec) hasTests(job string) bool {
	return slices.ContainsFunc(w.testJobs, func(name string) bool {
		return job == name || strings.HasSuffix(name, "(") && strings.HasPrefix(job, name)
	})
}

type collector struct {
	api github
	pr  *pullRequest
	out *evidence
}

// collect reads the newest run of every workflow for the pull request's head. Evidence that cannot be read is named in
// the result, and takes nothing else with it.
func collect(ctx context.Context, api github, pr *pullRequest) *evidence {
	c := &collector{api, pr, &evidence{Repository: api.repository(), Number: pr.Number, Base: pr.Base.SHA, Head: pr.Head.SHA, Merge: pr.Merge}}
	for i := range workflows {
		w := &workflows[i]
		s := &source{Name: w.name, State: "unavailable", objects: contentsByID{}}
		c.out.Sources = append(c.out.Sources, s)
		if err := c.workflow(ctx, w, s); err != nil {
			*s = source{Name: s.Name, State: "error", Conclusion: s.Conclusion, URL: s.URL, objects: contentsByID{}}
			c.unread(s, "", w.numbers, err)
		}
	}
	c.catalog(ctx)
	return c.out
}

func (c *collector) unread(s *source, artifact, numbers string, err error) {
	c.out.Unread = append(c.out.Unread, newUnread(s.Name, artifact, numbers, err))
	s.note(unreadNote)
}

func (c *collector) url(format string, args ...any) string {
	return "https://github.com/" + c.api.repository() + "/actions/runs/" + fmt.Sprintf(format, args...)
}

func (c *collector) workflow(ctx context.Context, w *workflowSpec, s *source) error {
	type runPage struct {
		Runs []workflowRun `json:"workflow_runs"`
	}
	runs, err := pages(ctx, c.api, "actions/workflows/"+w.file+"/runs?event=pull_request&head_sha="+c.pr.Head.SHA, 2,
		func(p runPage) []workflowRun { return p.Runs })
	if err != nil {
		return err
	}
	runs = slices.DeleteFunc(runs, func(r workflowRun) bool { return r.HeadSHA != c.pr.Head.SHA })
	if len(runs) == 0 {
		return nil
	}
	run := slices.MaxFunc(runs, func(a, b workflowRun) int {
		return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.Attempt, b.Attempt))
	})
	run.Attempt = max(run.Attempt, 1)
	attempt := fmt.Sprintf("actions/runs/%d/attempts/%d", run.ID, run.Attempt)
	if run.Attempt > 1 {
		// The artifacts of a run are those of all its attempts: take this attempt's own start.
		var info workflowRun
		if err := call(ctx, c.api, attempt, &info); err != nil {
			return err
		}
		if info.Started == "" {
			return fail("missing", "a run attempt has no start")
		}
		run.Started = info.Started
	}
	s.State, s.Conclusion, s.URL = "pending", run.Conclusion, c.url("%d/attempts/%d", run.ID, run.Attempt)
	if run.Status == "completed" {
		s.State = "completed"
	}
	type jobPage struct {
		Jobs []workflowJob `json:"jobs"`
	}
	jobs, err := pages(ctx, c.api, attempt+"/jobs", 10, func(p jobPage) []workflowJob { return p.Jobs })
	if err != nil {
		return err
	}
	for _, j := range jobs {
		s.Jobs = append(s.Jobs, jobResult{j.Name, j.Status, j.Conclusion, c.url("%d/job/%d", run.ID, j.ID)})
		if w.primary != "" && j.Name == w.primary && j.Conclusion == "skipped" {
			s.Conclusion = "skipped"
		}
	}
	if s.State != "completed" {
		return nil
	}
	type artifactPage struct {
		Artifacts []runArtifact `json:"artifacts"`
	}
	all, err := pages(ctx, c.api, fmt.Sprintf("actions/runs/%d/artifacts", run.ID), 10, func(p artifactPage) []runArtifact { return p.Artifacts })
	if err != nil {
		return err
	}
	for i := range w.artifacts {
		spec := &w.artifacts[i]
		// Attempts share a run id: what an earlier attempt uploaded is not this one's.
		mine := slices.DeleteFunc(slices.Clone(all), func(a runArtifact) bool {
			return a.Name != spec.name || a.Expired || a.Created < run.Started
		})
		if len(mine) == 0 {
			// A job that did not run or failed may leave nothing; one that succeeded, in any attempt, left its artifact.
			maker := slices.IndexFunc(jobs, func(j workflowJob) bool { return j.Name == spec.job && j.Conclusion == "success" })
			if maker >= 0 && !slices.ContainsFunc(all, func(a runArtifact) bool { return a.Name == spec.name }) {
				c.unread(s, spec.name, spec.numbers, absent(jobs[maker]))
			}
			continue
		}
		newest := slices.MaxFunc(mine, func(a, b runArtifact) int { return cmp.Compare(a.ID, b.ID) })
		if err := c.artifact(ctx, w, s, spec, newest, run.ID, jobs); err != nil {
			c.unread(s, spec.name, spec.numbers, err)
		}
	}
	if s.CI.Tests == nil {
		s.CI.Coverage, s.CI.CacheCover = nil, nil // no artifact names the revision it was measured on
	}
	c.jobLogs(ctx, w, s, jobs)
	return nil
}

// jobLogs reads the named tests from the logs of the jobs that have them.
func (c *collector) jobLogs(ctx context.Context, w *workflowSpec, s *source, jobs []workflowJob) {
	for _, j := range jobs {
		if !w.hasTests(j.Name) || j.Status != "completed" || j.Conclusion == "skipped" {
			continue
		}
		raw, err := c.api.get(ctx, fmt.Sprintf("actions/jobs/%d/logs", j.ID))
		var got *scope
		if err == nil {
			got, err = readLog(raw, c.pr.tested())
		}
		if err != nil {
			got = &scope{State: "unavailable", Note: "Detailed job log unavailable; job conclusion remains authoritative."}
			var status *statusError
			// A cancelled job may have ended before it had a log.
			if j.Conclusion != "cancelled" || !errors.As(err, &status) || status.status != http.StatusNotFound {
				c.unread(s, "job log", "named test outcomes of one job", err)
			}
		}
		got.Name = j.Name
		s.Scopes = append(s.Scopes, got)
	}
}

// keptFor is the shortest time that a workflow asks GitHub to keep an artifact this report reads.
const keptFor = 24 * time.Hour

var now = time.Now

// absent says why the artifact of a job is not there: nobody is at fault once GitHub may have deleted it. A second
// attempt of a run lists the jobs of the first that it did not repeat, so the age is the job's own.
func absent(maker workflowJob) error {
	if t, err := time.Parse(time.RFC3339, maker.Completed); err == nil && now().Sub(t) > keptFor {
		return fail(expired, "its job succeeded more than a day ago, and GitHub no longer keeps the artifact")
	}
	return fail("missing", "its job succeeded, but the run has no such artifact")
}

const (
	staleNote  = "Some artifacts have missing or stale source identity; measurements omitted."
	unreadNote = "Some evidence could not be read; the missing numbers are listed at the top."
)

// note adds a sentence to what the report says of the source, once.
func (s *source) note(text string) {
	if !strings.Contains(s.Note, text) {
		s.Note = strings.TrimSpace(s.Note + " " + text)
	}
}

func (c *collector) artifact(ctx context.Context, w *workflowSpec, s *source, spec *artifactSpec, a runArtifact, run int64, jobs []workflowJob) error {
	if a.Size > maxArchive {
		return fail("limit", "the archive is larger than %d MiB", maxArchive/mib)
	}
	raw, err := c.api.get(ctx, fmt.Sprintf("actions/artifacts/%d/zip", a.ID))
	if err != nil {
		return err
	}
	files, err := readArtifact(raw, spec.members)
	if err != nil {
		return err
	}
	if spec.name == "benchmarks" {
		return c.benchmarks(ctx, s, files.streams["bench-results.txt"], jobs)
	}
	tested := ""
	if spec.meta != "" {
		var current bool
		if tested, current = c.current(files.objects[spec.meta], w.name); !current {
			s.note(staleNote)
			return nil
		}
	}
	switch spec.name {
	case "unit-results":
		if in := files.streams["unit-results.json"]; in != nil {
			s.CI.Tests, err = unitTests(in)
		}
	case "coverage":
		for name, into := range map[string]**float64{"coverage.out": &s.CI.Coverage, "coverage-cache.out": &s.CI.CacheCover} {
			if in := files.streams[name]; in != nil && in.file.UncompressedSize64 > 0 {
				if *into, err = coverage(in); err != nil {
					return err
				}
			}
		}
	case "conformance-evidence":
		in := files.streams["conformance-evidence.json"]
		if in == nil {
			return fail("missing", "the artifact has no conformance-evidence.json")
		}
		if s.CI.Conformance, err = conformanceSummary(in, tested); err != nil {
			s.CI.Conformance = nil
			return err
		}
		s.CI.Conformance.Artifact = c.url("%d/artifacts/%d", run, a.ID)
	default:
		for name, o := range files.objects {
			s.objects[name] = o
		}
	}
	return err
}

// current: the artifact was made for this base and for the head, or for its merge with the base. Visual captures are
// of the head itself.
func (c *collector) current(meta *object, workflow string) (tested string, ok bool) {
	if meta == nil {
		return "", false
	}
	base, _ := meta.get("base").(string)
	head, _ := meta.get("head").(string)
	heads := c.pr.tested()
	if workflow == "visual" {
		heads = []string{c.pr.Head.SHA}
	}
	return head, base != "" && base == c.pr.Base.SHA && slices.Contains(heads, head)
}

// benchmarks reads the handler benchmarks. Their file names no revision, so the log of the job that wrote it must.
func (c *collector) benchmarks(ctx context.Context, s *source, in *stream, jobs []workflowJob) error {
	s.CI.BenchState = "unavailable"
	at := slices.IndexFunc(jobs, func(j workflowJob) bool {
		return j.Name == "bench" && j.Status == "completed" && j.Conclusion != "skipped"
	})
	if at < 0 || in == nil {
		return nil
	}
	raw, err := c.api.get(ctx, fmt.Sprintf("actions/jobs/%d/logs", jobs[at].ID))
	if err != nil {
		return err
	}
	log, err := readLog(raw, c.pr.tested())
	if err != nil {
		return err
	}
	if log.Source == "" {
		return nil
	}
	if s.CI.Benchmarks, err = handlerBenchmarks(in); err == nil && len(s.CI.Benchmarks) > 0 {
		s.CI.BenchState = "available"
	}
	return err
}

// catalog reads the declared query cases of base and head from the repository when the quality snapshots do not hold
// them: a pull request of tests alone has none.
func (c *collector) catalog(ctx context.Context) {
	ran := slices.ContainsFunc(c.out.source("loki").Jobs, func(j jobResult) bool {
		return j.Name == "loki-pinned" && j.Conclusion != "skipped"
	})
	have := true
	for _, name := range []string{"pr-base-quality.json", "pr-head-quality.json"} {
		snapshot := c.out.source("quality").objects[name]
		have = have && snapshot != nil && snapshot.obj("quality_inventory").obj("query_semantics").get("state") == "available"
	}
	if !ran || have {
		return
	}
	s := &source{Name: "catalog", State: "completed", Conclusion: "success", objects: contentsByID{}}
	c.out.Sources = append(c.out.Sources, s)
	for name, commit := range map[string]string{"base": c.pr.Base.SHA, "head": c.pr.Head.SHA} {
		counts, err := queryCatalog(ctx, c.api, commit)
		if err != nil {
			*s = source{Name: s.Name, State: "unavailable", objects: contentsByID{}}
			c.unread(s, "", "the declared query cases", err)
			return
		}
		s.objects[name] = counts
	}
}
