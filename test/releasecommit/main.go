// Command releasecommit tells the release workflow whether the commit it validated can still be tagged.
//
// GitHub refuses a ref from a token without the workflow scope when a workflow file of the pushed commit is not on
// another branch with the same content. The release bot's token has no such scope, on purpose. A release validates one
// commit of main and tags it about half an hour later: when a workflow file changes on main in between, the tag can be
// refused after the image was built. A commit whose workflow files are the ones main has now is never refused.
//
// Run in a clone whose refs/release/commit is the release commit. It fetches main, compares the workflow files and prints taggable=true or
// taggable=false (a line for $GITHUB_OUTPUT); what it found goes to stderr. taggable=false is no error: the push that
// changed the file started its own release run, which waits behind this one and releases the newer main. When no such
// run can exist, because every newer commit skips the workflows, the command fails instead.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
)

func main() {
	repo := flag.String("repo", ".", "clone with the release commit as refs/release/commit")
	flag.Parse()
	if err := run(*repo, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "::error::%v\n", err)
		os.Exit(1)
	}
}

func run(repo string, stdout, stderr io.Writer) error {
	s, err := read(repo)
	if err != nil {
		return err
	}
	taggable, message, err := decide(s)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintln(stderr, message); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "taggable=%t\n", taggable)
	return err
}

// state is what git says about the release commit and main.
type state struct {
	release string   // the commit the run validated
	main    string   // main now
	stale   []string // workflow files of the release commit that main changed or removed
	newer   []string // messages of the commits main has on top of the release commit
}

// skipsWorkflows matches the markers with which a commit message starts no push workflow.
var skipsWorkflows = regexp.MustCompile(`(?m)\[(skip ci|ci skip|no ci|skip actions|actions skip)\]|^skip-checks: ?true\s*$`)

func decide(s state) (taggable bool, message string, err error) {
	if len(s.stale) == 0 {
		return true, fmt.Sprintf("the workflow files of %s are the ones on main (%s)", s.release, s.main), nil
	}
	files := strings.Join(s.stale, ", ")
	for _, m := range s.newer {
		if !skipsWorkflows.MatchString(m) {
			return false, fmt.Sprintf("::notice title=Release left to the next run::main changed %s after this run chose %s. "+
				"GitHub can refuse a tag on that commit, so this run stops before it publishes anything. "+
				"The release run of the newer push validates and releases main as it is then (now %s).", files, s.release, s.main), nil
		}
	}
	return false, "", fmt.Errorf("main changed %s after this run chose %s, and no newer push started a release run: "+
		"start Auto Release by hand on main", files, s.release)
}

func read(repo string) (state, error) {
	var s state
	if _, err := output(repo, exec.Command("git", "fetch", "--quiet", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main")); err != nil {
		return s, err
	}
	// Every commit on main came after the release commit only when that commit is on main itself.
	if _, err := output(repo, exec.Command("git", "merge-base", "--is-ancestor", "refs/release/commit", "refs/remotes/origin/main")); err != nil {
		return s, fmt.Errorf("the release commit is not on main: %w", err)
	}
	for _, r := range []struct {
		into *string
		cmd  *exec.Cmd
	}{
		{&s.release, exec.Command("git", "rev-parse", "refs/release/commit")},
		{&s.main, exec.Command("git", "rev-parse", "refs/remotes/origin/main")},
	} {
		out, err := output(repo, r.cmd)
		if err != nil {
			return s, err
		}
		*r.into = strings.TrimSpace(out)
	}
	// A file only main has (filter a) is not in the pushed commit. A renamed one is: its old path counts.
	out, err := output(repo, exec.Command("git", "diff", "--name-only", "-z", "--no-renames", "--diff-filter=a",
		"refs/release/commit", "refs/remotes/origin/main", "--", ".github/workflows"))
	if err != nil {
		return s, err
	}
	s.stale = fields(out)
	out, err = output(repo, exec.Command("git", "log", "--first-parent", "-z", "--format=%B", "refs/release/commit..refs/remotes/origin/main"))
	if err != nil {
		return s, err
	}
	s.newer = fields(out)
	return s, nil
}

func fields(out string) []string {
	return strings.FieldsFunc(out, func(r rune) bool { return r == 0 })
}

func output(dir string, cmd *exec.Cmd) (string, error) {
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			err = fmt.Errorf("%w: %s", err, bytes.TrimSpace(exit.Stderr))
		}
		return "", fmt.Errorf("git %s: %w", cmd.Args[1], err)
	}
	return string(out), nil
}
