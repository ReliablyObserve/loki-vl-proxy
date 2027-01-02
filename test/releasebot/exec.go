package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
)

// commandError is a git, bash or gh command that ran and failed. prepare keeps a branch it already pushed when
// regenerating fails with one; every other error ends the run.
type commandError string

func (e commandError) Error() string { return string(e) }

// bot is one run of the command: the checkout, the repository and its token, and where to report.
type bot struct {
	env          []string // the environment the command was started with
	repo         string   // the checkout the metadata commands reset and read
	scripts      string   // scripts/ci of that checkout, as an absolute path
	commitScript string   // commit_via_api.sh: a signed commit through the GitHub API
	slug, token  string
	stdout       io.Writer
	stderr       io.Writer
}

func (b *bot) say(format string, args ...any) { _, _ = fmt.Fprintf(b.stdout, format+"\n", args...) }

// lookup is os.LookupEnv over the command's environment.
func (b *bot) lookup(name string) (string, bool) {
	for i := len(b.env) - 1; i >= 0; i-- {
		if key, value, ok := strings.Cut(b.env[i], "="); ok && key == name {
			return value, true
		}
	}
	return "", false
}

func (b *bot) getenv(name string) string {
	value, _ := b.lookup(name)
	return value
}

// process prepares args to run in dir with extra added to the environment. args[0] is git, gh or bash: each name is
// written out below, so no value read at run time chooses what starts, and any other is refused. The other args are
// handed to the program as they are, none of them as shell code: bash is given a script to run first.
func (b *bot) process(dir string, extra []string, args []string) *exec.Cmd {
	var cmd *exec.Cmd
	switch args[0] {
	case "git":
		cmd = exec.Command("git")
	case "gh":
		cmd = exec.Command("gh")
	case "bash":
		cmd = exec.Command("bash")
	default:
		return &exec.Cmd{Err: fmt.Errorf("releasebot does not start %q", args[0])}
	}
	cmd.Args = append(cmd.Args, args[1:]...)
	cmd.Dir = dir
	cmd.Env = append(append([]string{}, b.env...), extra...)
	return cmd
}

// exitStatus tells a command that ran and failed from one that could not run.
func exitStatus(err error) (int, error) {
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), nil
	}
	return 0, err
}

// command runs args and returns what they wrote and their exit status.
func (b *bot) command(dir string, extra []string, args ...string) (stdout, stderr string, exit int, err error) {
	var out, errOut bytes.Buffer
	cmd := b.process(dir, extra, args)
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if exit, err = exitStatus(cmd.Run()); err != nil {
		return "", "", 0, err
	}
	if stdout, err = decodeText(out.Bytes()); err != nil {
		return "", "", 0, fmt.Errorf("%s wrote output that is %w", args[0], err)
	}
	if stderr, err = decodeText(errOut.Bytes()); err != nil {
		return "", "", 0, fmt.Errorf("%s wrote output that is %w", args[0], err)
	}
	return stdout, stderr, exit, nil
}

// output runs args, which must succeed, and returns their stripped stdout.
func (b *bot) output(dir string, extra []string, args ...string) (string, error) {
	stdout, stderr, exit, err := b.command(dir, extra, args...)
	if err != nil {
		return "", err
	}
	if exit != 0 {
		detail := stderr
		if detail == "" {
			detail = stdout
		}
		return "", commandError(fmt.Sprintf("%s failed: %s", strings.Join(args, " "), strip(detail)))
	}
	return strip(stdout), nil
}

// passStatus runs args with their output passed through and returns the exit status.
func (b *bot) passStatus(args ...string) (int, error) {
	cmd := b.process(b.repo, nil, args)
	cmd.Stdout, cmd.Stderr = b.stdout, b.stderr
	return exitStatus(cmd.Run())
}

// ---- git -------------------------------------------------------------------

func (b *bot) git(args ...string) (string, error) {
	return b.output(b.repo, nil, append([]string{"git"}, args...)...)
}

// helperReading is a git credential helper that answers "get" with what the environment variable named variable
// holds, so the token is in no argument and no stored configuration.
func helperReading(variable string) string {
	return `!f() { test "$1" = get && printf "username=x-access-token\npassword=%s\n" "${` + variable + `}"; }; f`
}

// gitAsBot is git against the remote with the bot token.
func (b *bot) gitAsBot(args ...string) (string, error) {
	const variable = "GIT_AUTH_TOKEN"
	full := append([]string{"git", "-c", "credential.helper=", "-c", "credential.helper=" + helperReading(variable)}, args...)
	return b.output(b.repo, []string{variable + "=" + b.token}, full...)
}

// ---- gh --------------------------------------------------------------------

func (b *bot) ghEnv() []string { return []string{"GH_TOKEN=" + b.token} }

// gh runs gh, which must succeed.
func (b *bot) gh(args ...string) (string, error) {
	return b.output(".", b.ghEnv(), append([]string{"gh"}, args...)...)
}

// ghTry runs gh and lets it fail.
func (b *bot) ghTry(args ...string) error {
	_, _, _, err := b.command(".", b.ghEnv(), append([]string{"gh"}, args...)...)
	return err
}

// ghOK reports whether gh succeeded.
func (b *bot) ghOK(args ...string) (bool, error) {
	exit, err := exitStatus(b.process(".", b.ghEnv(), append([]string{"gh"}, args...)).Run())
	return err == nil && exit == 0, err
}

// pullRequest is what `gh pr list --json` answers with.
type pullRequest struct {
	Number      *int    `json:"number"`
	HeadRefName *string `json:"headRefName"`
	Author      *struct {
		Login string `json:"login"`
	} `json:"author"`
	IsCrossRepository bool   `json:"isCrossRepository"`
	CreatedAt         string `json:"createdAt"`
}

func (p pullRequest) login() string {
	if p.Author == nil {
		return ""
	}
	return asciiLower(p.Author.Login)
}

// pullRequests runs `gh pr list` and reads its answer. An answer without a number or a branch name is an error.
func (b *bot) pullRequests(args ...string) ([]pullRequest, error) {
	out, err := b.gh(args...)
	if err != nil || out == "" {
		return nil, err
	}
	var prs []pullRequest
	if err := json.Unmarshal([]byte(out), &prs); err != nil {
		return nil, fmt.Errorf("gh pr list: %w", err)
	}
	for _, p := range prs {
		if p.Number == nil || p.HeadRefName == nil {
			return nil, errors.New("gh pr list: a pull request without a number or a branch name")
		}
	}
	return prs, nil
}

// prState is the state gh reports, or "" when it reports none.
func (b *bot) prState(number int) (string, error) {
	out, err := b.gh("pr", "view", fmt.Sprint(number), "--repo", b.slug, "--json", "state")
	if err != nil || out == "" {
		return "", err
	}
	var answer *struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal([]byte(out), &answer); err != nil {
		return "", fmt.Errorf("gh pr view: %w", err)
	}
	if answer == nil {
		return "", nil
	}
	return answer.State, nil
}
