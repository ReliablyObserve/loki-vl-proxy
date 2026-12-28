package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// github is the part of GitHub's REST API the report uses. get and send take a path below the repository.
type github interface {
	repository() string
	get(ctx context.Context, path string) ([]byte, error)
	send(ctx context.Context, method, path string, body any) error
}

type restAPI struct {
	base, repo, token string
	client            *http.Client
	pause             time.Duration // before the second try of a read; doubled before the third
}

var repositoryName = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

func newREST(repo, token string) (*restAPI, error) {
	if !repositoryName.MatchString(repo) {
		return nil, fail("format", "invalid repository name")
	}
	if token == "" {
		return nil, fail("missing", "no GitHub token")
	}
	return &restAPI{"https://api.github.com/repos/", repo, token,
		&http.Client{Timeout: 60 * time.Second, CheckRedirect: checkRedirect}, 2 * time.Second}, nil
}

// checkRedirect: GitHub sends downloads to its storage. The token stays with the API.
func checkRedirect(next *http.Request, via []*http.Request) error {
	if len(via) >= 5 || !trusted(next.URL) {
		return errRedirect
	}
	if next.URL.Hostname() != "api.github.com" {
		next.Header.Del("Authorization")
	}
	return nil
}

func trusted(u *url.URL) bool {
	return u.Scheme == "https" && u.User == nil && (u.Hostname() == "api.github.com" || strings.HasSuffix(u.Hostname(), ".blob.core.windows.net"))
}

var errRedirect = fail("api", "a redirect to an unexpected host")

func (r *restAPI) repository() string { return r.repo }

// get reads an answer, and tries again when GitHub was not able to give one.
func (r *restAPI) get(ctx context.Context, path string) ([]byte, error) {
	pause := r.pause
	for try := 1; ; try++ {
		data, again, err := r.do(ctx, http.MethodGet, path, nil)
		if err == nil || !again || try == 3 {
			return data, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(pause):
		}
		pause *= 2
	}
}

func (r *restAPI) send(ctx context.Context, method, path string, body any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	_, _, err = r.do(ctx, method, path, data)
	return err
}

func (r *restAPI) do(ctx context.Context, method, path string, body []byte) (answer []byte, again bool, err error) {
	req, err := http.NewRequestWithContext(ctx, method, r.base+r.repo+"/"+path, bytes.NewReader(body))
	if err != nil {
		return nil, false, fail("api", "invalid request")
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Content-Type", "application/json")
	res, err := r.client.Do(req)
	if err != nil {
		if errors.Is(err, errRedirect) {
			return nil, false, errRedirect
		}
		return nil, true, fail("api", "GitHub could not be reached") // the error's own text holds the signed URL
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return nil, res.StatusCode >= 500 || res.StatusCode == http.StatusTooManyRequests, &statusError{res.StatusCode}
	}
	answer, err = io.ReadAll(io.LimitReader(res.Body, maxArchive+1))
	if err != nil {
		return nil, true, fail("api", "an answer broke off")
	}
	if len(answer) > maxArchive {
		return nil, false, fail("limit", "an answer is larger than %d MiB", maxArchive/mib)
	}
	return answer, false, nil
}

type statusError struct{ status int }

func (e *statusError) Error() string { return e.Unwrap().Error() }

func (e *statusError) Unwrap() error { return fail("api", "GitHub answered %d", e.status) }

func call(ctx context.Context, api github, path string, into any) error {
	data, err := api.get(ctx, path)
	if err != nil {
		return err
	}
	if json.Unmarshal(data, into) != nil {
		return fail("format", "an answer of GitHub is not what its API describes")
	}
	return nil
}

const pageSize = 100

// pages reads a list page by page; list takes the entries from one page.
func pages[T, P any](ctx context.Context, api github, path string, most int, list func(P) []T) ([]T, error) {
	separator := "?"
	if strings.Contains(path, "?") {
		separator = "&"
	}
	var out []T
	for page := 1; page <= most; page++ {
		var answer P
		if err := call(ctx, api, path+separator+"per_page="+strconv.Itoa(pageSize)+"&page="+strconv.Itoa(page), &answer); err != nil {
			return nil, err
		}
		rows := list(answer)
		if out = append(out, rows...); len(rows) < pageSize {
			return out, nil
		}
	}
	return nil, fail("limit", "a list of GitHub has more than %d entries", most*pageSize)
}

type revision struct {
	SHA  string `json:"sha"`
	Repo *struct {
		FullName string `json:"full_name"`
	} `json:"repo"`
}

type pullRequest struct {
	Number int      `json:"number"`
	State  string   `json:"state"`
	Base   revision `json:"base"`
	Head   revision `json:"head"`
	Merge  string   `json:"merge_commit_sha"`
}

// fork: the head is not in the repository itself. A deleted fork has no repository.
func (p *pullRequest) fork(repository string) bool {
	return p.Head.Repo == nil || !strings.EqualFold(p.Head.Repo.FullName, repository)
}

func (p *pullRequest) same(o *pullRequest) bool {
	return o.State == "open" && p.Base.SHA == o.Base.SHA && p.Head.SHA == o.Head.SHA && p.Merge == o.Merge
}

// tested is the revisions a job of this pull request may have checked out.
func (p *pullRequest) tested() []string {
	return slices.DeleteFunc([]string{p.Head.SHA, p.Merge}, func(s string) bool { return s == "" })
}

type workflowRun struct {
	ID         int64  `json:"id"`
	HeadSHA    string `json:"head_sha"`
	Attempt    int    `json:"run_attempt"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	Started    string `json:"run_started_at"`
}

type workflowJob struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	Completed  string `json:"completed_at"`
}

type runArtifact struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	Expired bool   `json:"expired"`
	Created string `json:"created_at"`
	Size    int64  `json:"size_in_bytes"`
}

type issueComment struct {
	ID   int64  `json:"id"`
	Body string `json:"body"`
	User struct {
		Login string `json:"login"`
	} `json:"user"`
}
