package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func (r *recorded) set(path string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	r.answers[path] = answer{JSON: data}
}

// member finds the recorded artifact that holds a member.
func (r *recorded) member(t *testing.T, name string) (path string, a answer) {
	t.Helper()
	for path, a := range r.answers {
		if _, ok := a.Zip[name]; ok {
			return path, a
		}
	}
	t.Fatalf("no artifact holds %s", name)
	return "", answer{}
}

func execute(t *testing.T, api *recorded) (log, body string, err error) {
	t.Helper()
	var b bytes.Buffer
	out := filepath.Join(t.TempDir(), "report.md")
	err = run(t.Context(), options{api: api, out: out, number: 1, log: &b})
	data, readErr := os.ReadFile(out)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if json, readErr := os.ReadFile(out + ".json"); readErr != nil || len(json) == 0 {
		t.Fatal("no evidence beside the report")
	}
	return b.String(), string(data), err
}

const commentsPath = "issues/1/comments?per_page=100&page=1"

func TestCommentIsUpdatedOrWritten(t *testing.T) {
	api := load(t, "tests-only")
	api.set(commentsPath, []any{map[string]any{"id": 3, "body": marker, "user": map[string]any{"login": "somebody"}},
		map[string]any{"id": 4, "body": "x " + marker, "user": map[string]any{"login": "github-actions[bot]"}}})
	log, body, err := execute(t, api)
	if err != nil || log != "" || len(api.sent) != 1 || api.sent[0] != "PATCH issues/comments/4" || api.body != body {
		t.Errorf("update: %v, %v, log %q", err, api.sent, log)
	}
	api.sent = nil
	api.set(commentsPath, []any{})
	if _, _, err := execute(t, api); err != nil || len(api.sent) != 1 || api.sent[0] != "POST issues/1/comments" {
		t.Errorf("new comment: %v, %v", err, api.sent)
	}
}

// Every kind of unreadable evidence: its numbers are named, everything else stays, and the run fails unless the pull
// request comes from a fork.
func TestUnreadEvidenceIsNamedAndFails(t *testing.T) {
	logOf := func(t *testing.T, api *recorded, prefix string) string {
		for path, a := range api.answers {
			var page struct{ Jobs []workflowJob }
			if strings.Contains(path, "/jobs?") && json.Unmarshal(a.JSON, &page) == nil {
				for _, j := range page.Jobs {
					if strings.HasPrefix(j.Name, prefix) {
						return "actions/jobs/" + text(int(j.ID)) + "/logs"
					}
				}
			}
		}
		t.Fatal("no such job")
		return ""
	}
	damage := func(name, content string) func(*testing.T, *recorded) {
		return func(t *testing.T, api *recorded) { _, a := api.member(t, name); a.Zip[name] = content }
	}
	for name, c := range map[string]struct {
		change     func(*testing.T, *recorded)
		want, gone string // the entry in the comment, and a text that must be missing
	}{
		"test events": {damage("unit-results.json", "{\n"),
			"ci / unit-results: missing CI test counts and coverage; error format: unit-results.json has a line that is not a test event", "Existing CI test evidence"},
		"conformance": {damage("conformance-evidence.json", "[]"),
			"ci / conformance-evidence: missing recorded conformance outcomes; error format: conformance-evidence.json: not the evidence document", "Recorded conformance"},
		"an archive over the limit": {func(t *testing.T, api *recorded) {
			path, a := api.member(t, "conformance-evidence.json")
			a.raw = archive(map[string]string{"conformance-evidence.json": strings.Repeat(" ", 2*mib)})
			api.answers[path] = a
		}, "error limit: member conformance-evidence.json is compressed more than 200 times", "Recorded conformance"},
		"a lost artifact": {func(t *testing.T, api *recorded) {
			path, _ := api.member(t, "fleet-peer-cache-proof-rf2.json")
			api.answers[path] = answer{Status: 502}
		}, "ci / fleet-peer-cache-proof-rf2: missing distributed cache measurements at replication factor 2; error api: GitHub answered 502", "\n| 2 / "},
		"an absent artifact": {func(t *testing.T, api *recorded) {
			for path, a := range api.answers {
				if strings.Contains(path, "/artifacts?") {
					a.JSON = bytes.ReplaceAll(a.JSON, []byte(`"unit-results"`), []byte(`"other"`))
					api.answers[path] = a
				}
			}
		}, "ci / unit-results: missing CI test counts and coverage; error missing: its job succeeded, but the run has no such artifact", "Existing CI test evidence"},
		"benchmarks": {damage("bench-results.txt", "BenchmarkProxy_Labels_X 1 x\n"),
			"ci / benchmarks: missing candidate handler benchmarks; error format: bench-results.txt has a malformed handler benchmark", "broader CI handler run"},
		"a job log": {func(t *testing.T, api *recorded) {
			api.answers[logOf(t, api, "loki-pinned")] = answer{Status: 404}
		}, "loki / job log: missing named test outcomes of one job; error api: GitHub answered 404", "Pinned Loki query matrix"},
		"a workflow": {func(t *testing.T, api *recorded) {
			for path := range api.answers {
				if strings.HasPrefix(path, "actions/workflows/compat-loki.yaml/") {
					api.answers[path] = answer{Text: new(string)}
				}
			}
		}, "loki: missing the pinned Loki test outcomes; error format: an answer of GitHub is not what its API describes", "Pinned Loki query matrix"},
		"the query catalog": {func(t *testing.T, api *recorded) {
			for path := range api.answers {
				if strings.HasPrefix(path, "contents/") {
					api.set(path, map[string]any{"type": "file", "encoding": "base64", "content": "e30=", "size": 2, "sha": strings.Repeat("0", 40)})
				}
			}
		}, "catalog: missing the declared query cases; error format: a catalog file differs from its Git object", "Query semantics catalog"},
	} {
		t.Run(name, func(t *testing.T) {
			at(t, "2026-12-28T12:00:00Z")
			whole, _ := reportOf(t, load(t, "tests-only"), 1)
			if !strings.Contains(whole, c.gone) {
				t.Fatalf("the sound report has no %q", c.gone)
			}
			api := load(t, "tests-only")
			api.set(commentsPath, []any{})
			c.change(t, api)
			log, body, err := execute(t, api)
			wantFailure(t, err, "missing", "the comment names the missing numbers")
			if len(api.sent) != 1 || api.body != body || !strings.Contains(body, c.want) || !strings.Contains(log, "::error::PR #1: ") || !strings.Contains(log, c.want) {
				t.Errorf("sent %v\nlog %s\ncomment %.1500s", api.sent, log, body)
			}
			if strings.Contains(body, c.gone) || !strings.Contains(body, "| ci | ") || !strings.Contains(body, "CI regression checks") {
				t.Error("the comment shows what it could not read, or lost what it could")
			}
			fork := load(t, "tests-only")
			fork.set(commentsPath, []any{})
			c.change(t, fork)
			var pr map[string]any
			if err := json.Unmarshal(fork.answers["pulls/1"].JSON, &pr); err != nil {
				t.Fatal(err)
			}
			pr["head"].(map[string]any)["repo"] = map[string]any{"full_name": "somebody/loki-vl-proxy"}
			fork.set("pulls/1", pr)
			if _, body, err := execute(t, fork); err != nil || !strings.Contains(body, c.want) {
				t.Errorf("a fork: %v", err)
			}
		})
	}
}

// at sets the clock: the recorded runs are of 2026-12-28.
func at(t *testing.T, moment string) {
	t.Helper()
	fixed, err := time.Parse(time.RFC3339, moment)
	if err != nil {
		t.Fatal(err)
	}
	now = func() time.Time { return fixed }
	t.Cleanup(func() { now = time.Now })
}

// CI asks GitHub to keep some artifacts for a day. After that their numbers are still named, but nothing failed.
func TestExpiredEvidenceIsNamedAndDoesNotFail(t *testing.T) {
	at(t, "2026-12-30T12:00:00Z")
	api := load(t, "tests-only")
	api.set(commentsPath, []any{})
	for path, a := range api.answers {
		if strings.Contains(path, "/artifacts?") {
			a.JSON = bytes.ReplaceAll(a.JSON, []byte(`"unit-results"`), []byte(`"other"`))
			api.answers[path] = a
		}
	}
	// The failed jobs were tried again today: the run is new, the job that made the artifact is not.
	for path, a := range api.answers {
		if strings.Contains(path, "actions/workflows/ci.yaml/runs?") {
			a.JSON = regexp.MustCompile(`"run_started_at":\s*"[^"]+"`).ReplaceAll(a.JSON, []byte(`"run_started_at":"2026-12-30T11:00:00Z"`))
			api.answers[path] = a
		}
	}
	log, body, err := execute(t, api)
	const want = "ci / unit-results: missing CI test counts and coverage; error expired: its job succeeded more than a day ago"
	if err != nil || !strings.Contains(body, want) || !strings.HasPrefix(log, "::warning::PR #1: "+want) {
		t.Errorf("%v, log %q", err, log)
	}
}

// A value of the wrong kind inside a sound file costs its source, not the report.
func TestMalformedMeasurementsAreDropped(t *testing.T) {
	api := load(t, "every-source")
	api.set(commentsPath, []any{})
	for _, a := range api.answers {
		if v, ok := a.Zip["verdict.json"]; ok && strings.Contains(v, `"captures"`) {
			a.Zip["verdict.json"] = `{"captures":1,"failures":"many"}`
		}
	}
	_, body, err := execute(t, api)
	wantFailure(t, err, "missing", "")
	if !strings.Contains(body, "- visual: missing the visual proofs; error format: a list is missing") || !strings.Contains(body, "A/B selected workload") {
		t.Errorf("%.1200s", body)
	}
}

// Two artifacts of one source, one stale and one unreadable: the report says both.
func TestStaleAndUnreadAreBothSaid(t *testing.T) {
	api := load(t, "failures") // its second fleet proof is of another base
	_, a := api.member(t, "conformance-evidence.json")
	a.Zip["conformance-evidence.json"] = "{"
	body, _ := reportOf(t, api, 1)
	if !strings.Contains(body, staleNote) || !strings.Contains(body, unreadNote) {
		t.Errorf("%.2500s", body)
	}
}

func TestMovedOrClosedPullRequestIsLeftAlone(t *testing.T) {
	api := load(t, "tests-only")
	pr := &pullRequest{}
	if err := call(t.Context(), api, "pulls/1", pr); err != nil {
		t.Fatal(err)
	}
	pr.Base.SHA = strings.Repeat("a", 40)
	if _, published, err := publish(t.Context(), options{api: api, out: filepath.Join(t.TempDir(), "r")}, pr); err != nil || published || len(api.sent) > 0 {
		t.Errorf("a moved pull request: %v, %v", err, api.sent)
	}
	api.set("pulls/1", map[string]any{"number": 1, "state": "closed"})
	api.seen = nil
	if err := run(t.Context(), options{api: api, out: filepath.Join(t.TempDir(), "r"), number: 1, log: io.Discard}); err != nil || len(api.seen) != 1 {
		t.Errorf("a closed pull request: %v, %v", err, api.seen)
	}
}

func TestTriggeredPullRequests(t *testing.T) {
	event := func(text string) string {
		path := filepath.Join(t.TempDir(), "event.json")
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	api := &recorded{answers: map[string]answer{}}
	api.set("pulls?state=open&per_page=100&page=1", []any{map[string]any{"number": 8, "head": map[string]any{"sha": "h"}}, map[string]any{"number": 9, "head": map[string]any{"sha": "g"}}})
	for text, want := range map[string]string{
		`{"workflow_run":{"event":"pull_request","head_sha":"h","pull_requests":[{"number":5},{"number":6}]}}`: "[5 6]",
		`{"workflow_run":{"event":"pull_request","head_sha":"h","pull_requests":[]}}`:                          "[8]",
		`{"workflow_run":{"event":"push"}}`: "[]",
	} {
		got, err := triggered(t.Context(), api, event(text))
		data, _ := json.Marshal(got)
		if shown := strings.NewReplacer(",", " ", "null", "[]").Replace(string(data)); err != nil || shown != want {
			t.Errorf("%s: %s, %v", text, shown, err)
		}
	}
	if _, err := triggered(t.Context(), api, event("{")); err == nil {
		t.Error("a malformed event was accepted")
	}
	if _, err := triggered(t.Context(), api, filepath.Join(t.TempDir(), "none")); err == nil {
		t.Error("a missing event was accepted")
	}
}

func TestShorten(t *testing.T) {
	short := strings.Repeat("ż", maxComment)
	if got := shorten(short, "there"); got != short {
		t.Error("a report of the allowed length was cut")
	}
	row := "| a | " + strings.Repeat("😀", 200) + " |\n"
	long := marker + "\nfirst\n<details><summary>one</summary>\n\n" + strings.Repeat(row, 300) + "\n</details>\nlast\n"
	got := shorten(long, "there")
	if commentLength(got) > maxComment || commentLength(got) < maxComment-1000 {
		t.Errorf("cut to %d", commentLength(got))
	}
	if !strings.HasPrefix(got, marker+"\nfirst\n") || strings.Count(got, "<details>") != strings.Count(got, "</details>") ||
		!strings.Contains(got, "This report was cut") || strings.Contains(got, "last") {
		t.Errorf("a bad cut: … %q", got[len(got)-300:])
	}
	for line := range strings.Lines(got) {
		if strings.HasPrefix(line, "|") && line != row {
			t.Fatalf("a cut row: %q", line)
		}
	}
}

// What a reader sees of an error never holds the error's own text: a transport error names the signed download URL.
func TestErrorTextIsOurs(t *testing.T) {
	err := &url.Error{Op: "Get", URL: "https://x.blob.core.windows.net/a?sig=secret", Err: io.ErrUnexpectedEOF}
	if got := newUnread("ci", "a", "n", err).String(); got != "ci / a: missing n; error internal: unexpected errors.errorString" {
		t.Error(got)
	}
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestREST(t *testing.T) {
	if _, err := newREST("a/b/c", "t"); err == nil {
		t.Error("an invalid repository was accepted")
	}
	if _, err := newREST("a/b", ""); err == nil {
		t.Error("an empty token was accepted")
	}
	api, err := newREST("a/b", "secret")
	if err != nil {
		t.Fatal(err)
	}
	api.pause = 0
	tries := map[string]int{}
	api.client.Transport = transport(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		tries[r.URL.Path]++
		switch r.URL.Hostname() + r.URL.Path {
		case "api.github.com/repos/a/b/zip":
			if r.Header.Get("Authorization") != "Bearer secret" {
				t.Error("the API got no token")
			}
			http.Redirect(w, r, "https://store.blob.core.windows.net/zip?sig=secret", http.StatusFound)
		case "store.blob.core.windows.net/zip":
			if r.Header.Get("Authorization") != "" {
				t.Error("the storage got the token")
			}
			_, _ = io.WriteString(w, "bytes")
		case "api.github.com/repos/a/b/away":
			http.Redirect(w, r, "https://blob.core.windows.net.example.com/", http.StatusFound)
		case "api.github.com/repos/a/b/plain":
			http.Redirect(w, r, "http://api.github.com/x", http.StatusFound)
		case "api.github.com/repos/a/b/flaky":
			if tries[r.URL.Path] < 3 {
				w.WriteHeader(http.StatusBadGateway)
			}
			_, _ = io.WriteString(w, "[]")
		case "api.github.com/repos/a/b/broken":
			return nil, io.ErrUnexpectedEOF
		case "api.github.com/repos/a/b/big":
			_, _ = w.Write(make([]byte, maxArchive+1))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
		res := w.Result()
		res.Request = r
		return res, nil
	})
	if got, err := api.get(t.Context(), "zip"); err != nil || string(got) != "bytes" {
		t.Errorf("a download: %q, %v", got, err)
	}
	if got, err := api.get(t.Context(), "flaky"); err != nil || string(got) != "[]" {
		t.Errorf("a third try: %q, %v", got, err)
	}
	for path, want := range map[string][2]string{"away": {"api", "unexpected host"}, "plain": {"api", "unexpected host"},
		"broken": {"api", "could not be reached"}, "big": {"limit", "larger than 32 MiB"}, "none": {"api", "answered 404"}} {
		_, err := api.get(t.Context(), path)
		wantFailure(t, err, want[0], want[1])
		if strings.Contains(asFailure(err).Error(), "secret") {
			t.Errorf("%s: the error shows a secret", path)
		}
	}
	if tries["/repos/a/b/none"] != 1 || tries["/repos/a/b/broken"] != 3 {
		t.Errorf("tries: %v", tries)
	}
	// A write is never repeated: the first try may have worked.
	if err := api.send(t.Context(), "POST", "broken", map[string]string{}); err == nil || tries["/repos/a/b/broken"] != 4 {
		t.Errorf("a write: %v, %v", err, tries)
	}
}

type full struct{ recorded }

func (full) get(context.Context, string) ([]byte, error) {
	return []byte("[" + strings.Repeat("{},", pageSize-1) + "{}]"), nil
}

func TestPagesAreBounded(t *testing.T) {
	_, err := pages(t.Context(), &full{}, "x", 2, func(p []workflowJob) []workflowJob { return p })
	wantFailure(t, err, "limit", "more than 200 entries")
}
