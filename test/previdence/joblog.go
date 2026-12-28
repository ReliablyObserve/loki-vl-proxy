package main

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// scope is the named test outcomes one CI job wrote to its log.
type scope struct {
	Name     string         `json:"name"`
	State    string         `json:"state"`
	Kind     string         `json:"kind,omitempty"`
	Note     string         `json:"note,omitempty"`
	Source   string         `json:"source,omitempty"`
	Versions []imageVersion `json:"versions,omitempty"`
	Go       *testCounts    `json:"go,omitempty"`
	Matrix   *matrixCounts  `json:"query_semantics_matrix,omitempty"`
	Runs     []browserRun   `json:"runs,omitempty"`
}

type imageVersion struct {
	Name   string   `json:"name"`
	Images []string `json:"images"`
}

type matrixCounts struct {
	Passed  int      `json:"passed"`
	Failed  int      `json:"failed"`
	Skipped int      `json:"skipped"`
	Cases   []string `json:"failed_cases,omitempty"`
}

type browserRun struct {
	Passed      int `json:"passed"`
	Failed      int `json:"failed"`
	Skipped     int `json:"skipped"`
	Flaky       int `json:"flaky"`
	Interrupted int `json:"interrupted"`
	NotRun      int `json:"not_run"`
}

var (
	logColour  = regexp.MustCompile(`\x1b\[[0-9;]*m`)
	logTime    = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z\s?`)
	logCommit  = regexp.MustCompile(`^[a-f0-9]{40}$`)
	logTest    = regexp.MustCompile(`^\s*--- (PASS|FAIL|SKIP): (\S+) \(`)
	logImage   = regexp.MustCompile(`^\s*(LOKI_IMAGE|VICTORIALOGS_IMAGE|GRAFANA_IMAGE|PROXY_IMAGE):\s*(\S+)\s*$`)
	logRunning = regexp.MustCompile(`^\s*Running \d+ tests? using \d+ workers?`)
	logResult  = regexp.MustCompile(`^\s*(\d+) (passed|failed|skipped|flaky|interrupted|did not run)(?:\s|$)`)
)

const matrixTest = "TestQuerySemanticsMatrix/"

// readLog reads what a finished job wrote. The log must show that the job checked out a tested revision.
func readLog(raw []byte, tested []string) (*scope, error) {
	text := strings.ToValidUTF8(logColour.ReplaceAllString(string(raw), ""), "\ufffd")
	var lines []string
	for line := range strings.FieldsFuncSeq(text, lineEnd) {
		lines = append(lines, line[len(logTime.FindString(line)):])
	}
	out := &scope{State: "unavailable"}
	for i := 0; i+1 < len(lines); i++ {
		if strings.Contains(lines[i], "[command]") && strings.Contains(lines[i], "git log -1 --format=%H") {
			if commit := strings.TrimSpace(lines[i+1]); logCommit.MatchString(commit) {
				out.Source = commit
				break
			}
		}
	}
	if out.Source == "" {
		out.Note = "Checkout identity missing from retained log."
		return out, nil
	}
	if !slices.Contains(tested, out.Source) {
		return &scope{State: "stale", Note: "Log belongs to a different tested revision."}, nil
	}
	events, matrix := newTestEvents(), map[string]string{}
	var run browserRun
	started := false
	finish := func() {
		if started {
			out.Runs = append(out.Runs, run)
		}
		run, started = browserRun{}, false
	}
	for _, line := range lines {
		if strings.Contains(line, "--- ") {
			if m := logTest.FindStringSubmatch(line); m != nil {
				action := strings.ToLower(m[1])
				if err := events.add("job", m[2], action); err != nil {
					return nil, err
				}
				if id, ok := strings.CutPrefix(m[2], matrixTest); ok && matrix[id] != "fail" {
					matrix[id] = action
				}
			}
		}
		if strings.Contains(line, "_IMAGE:") {
			if m := logImage.FindStringSubmatch(line); m != nil {
				out.image(m[1], m[2])
			}
		}
		if strings.Contains(line, "Running ") && logRunning.MatchString(line) {
			finish()
		}
		if m := logResult.FindStringSubmatch(line); m != nil {
			n, err := strconv.Atoi(m[1])
			if err != nil {
				return nil, fail("format", "a job log has an impossible test count")
			}
			started = true
			*map[string]*int{"passed": &run.Passed, "failed": &run.Failed, "skipped": &run.Skipped, "flaky": &run.Flaky,
				"interrupted": &run.Interrupted, "did not run": &run.NotRun}[m[2]] = n
		}
	}
	if len(events.seen) > 0 {
		out.State, out.Kind, out.Go, out.Runs = "available", "Go", events.counts(), nil
		out.Go.Scope = "Go cases in one retained CI job"
		out.Matrix = countMatrix(matrix)
		return out, nil
	}
	if finish(); len(out.Runs) > 0 {
		out.State, out.Kind = "available", "Playwright"
		return out, nil
	}
	out.Note = "No recognized named-test outcomes in retained log."
	return out, nil
}

// lineEnd: the characters that end a line. Empty lines carry nothing here, so runs of them are one end.
func lineEnd(r rune) bool {
	return r >= '\n' && r <= '\r' || r >= 0x1c && r <= 0x1e || r == 0x85 || r == '\u2028' || r == '\u2029'
}

func (s *scope) image(name, version string) {
	at := slices.IndexFunc(s.Versions, func(v imageVersion) bool { return v.Name == name })
	if at < 0 {
		at = len(s.Versions)
		s.Versions = append(s.Versions, imageVersion{Name: name})
	}
	if v := &s.Versions[at]; len(v.Images) < 5 && !slices.Contains(v.Images, version) {
		v.Images = append(v.Images, version)
	}
}

func countMatrix(cases map[string]string) *matrixCounts {
	if len(cases) == 0 {
		return nil
	}
	m := &matrixCounts{}
	for id, action := range cases {
		switch action {
		case "pass":
			m.Passed++
		case "skip":
			m.Skipped++
		default:
			m.Failed++
			m.Cases = append(m.Cases, id)
		}
	}
	slices.Sort(m.Cases)
	m.Cases = first(m.Cases, 20)
	return m
}

// benchFamilies are the handler benchmarks the report shows; scripts/ci/pr_evidence.py --handler-bench-regex selects
// the same ones for the run.
var benchFamilies = []string{"QueryRange", "Labels", "Series", "DetectedFields", "DetectedFieldValues",
	"MultiTenantQueryRange", "MultiTenantLabels", "LabelKeys", "LabelValues", "Patterns"}

const maxSamples = 32

// handlerBench is the median of a benchmark's samples at one CPU setting (0: none in its name).
type handlerBench struct {
	Name    string  `json:"name"`
	CPU     int     `json:"cpu,omitempty"`
	Samples int     `json:"samples"`
	Ns      float64 `json:"ns_per_op"`
	Bytes   float64 `json:"bytes_per_op"`
	Allocs  float64 `json:"allocs_per_op"`
}

var benchName = regexp.MustCompile(`^(.+)-([1-9][0-9]{0,8})$`)

func handlerBenchmarks(s *stream) ([]handlerBench, error) {
	type key struct {
		name string
		cpu  int
	}
	bad := func() error { return fail("format", "%s has a malformed handler benchmark", s.name) }
	groups := map[key][3][]float64{}
	err := s.lines(func(line []byte) error {
		parts := strings.FieldsFunc(string(line), unicode.IsSpace)
		if len(parts) == 0 || !slices.ContainsFunc(benchFamilies, func(f string) bool {
			return strings.HasPrefix(parts[0], "BenchmarkProxy_"+f+"_")
		}) {
			return nil
		}
		if len(line) > 2048 || len(parts) < 8 || len(parts)%2 != 0 {
			return bad()
		}
		if n, err := strconv.ParseUint(parts[1], 10, 64); err != nil || n == 0 {
			return bad()
		}
		k := key{name: parts[0]}
		if m := benchName.FindStringSubmatch(parts[0]); m != nil {
			k.name = m[1]
			k.cpu, _ = strconv.Atoi(m[2])
		}
		if len(k.name) > 256 {
			return bad()
		}
		sample, given := [3]float64{}, [3]bool{}
		for i := 2; i < len(parts); i += 2 {
			axis := slices.Index([]string{"ns/op", "B/op", "allocs/op"}, parts[i+1])
			if axis < 0 {
				continue
			}
			f, err := strconv.ParseFloat(parts[i], 64)
			if err != nil || !finite(f) || f < 0 || given[axis] {
				return bad()
			}
			sample[axis], given[axis] = f, true
		}
		if given != [3]bool{true, true, true} {
			return bad()
		}
		group := groups[k]
		if len(group[0]) >= maxSamples || len(group[0]) == 0 && len(groups) >= maxBenchmarks {
			return fail("limit", "%s has more than %d benchmarks or %d samples of one", s.name, maxBenchmarks, maxSamples)
		}
		for axis, f := range sample {
			group[axis] = append(group[axis], f)
		}
		groups[k] = group
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []handlerBench
	for k, g := range groups {
		out = append(out, handlerBench{k.name, k.cpu, len(g[0]), median(g[0]), median(g[1]), median(g[2])})
	}
	slices.SortFunc(out, func(a, b handlerBench) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return a.CPU - b.CPU
	})
	return out, nil
}

const maxBenchmarks = 128

func median(list []float64) float64 {
	slices.Sort(list)
	mid := len(list) / 2
	if len(list)%2 == 1 {
		return list[mid]
	}
	return (list[mid-1] + list[mid]) / 2
}
