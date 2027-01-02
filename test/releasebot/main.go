// Command releasebot keeps the release bot's branches and pull requests: the release metadata branch and the
// branch of the regenerated reports.
//
//	releasebot [--repo DIR] [--scripts DIR] prepare --version A.B.C [--tests N] [--coverage P] [--lines N]
//	                                                [--github-output FILE] [--body-file FILE]
//	releasebot [--repo DIR] [--scripts DIR] refresh
//	releasebot publish-generated --base SHA --changed-from FILE [--root DIR] [--run-url URL] [--dry-run]
//	releasebot pending-generated [--max-age-hours H] [--pending-files FILE] [--now RFC3339]
//
// The release metadata (the CHANGELOG move, the chart version, the README badges) is generated against the current
// tip of main, never against the commit that was tagged. The CHANGELOG move itself reads the tagged commit
// (scripts/ci/changelog_release.py), so it carries exactly the entries that release shipped and leaves every entry
// added since in [Unreleased].
//
// prepare generates against main, commits the files on top of main, publishes them as release/metadata-vA.B.C, and
// generates again when main moved while it ran.
//
// refresh looks at the open release/metadata-v* pull requests of the release bot or the owner. It regenerates the
// newest one when what main needs differs from what the branch holds, merges main into it (GitHub's update-branch)
// when it holds the right files but is behind, and closes the older ones: the newest branch files every tag section
// main lacks, so an older pull request has nothing left to do.
//
// publish-generated commits the generated files the regenerate bot owns on the commit they were generated on and
// keeps one pull request for them; pending-generated fails when that pull request has been open too long.
//
// A new commit is built on a temporary branch off its base (an API commit, so it is signed) and the pull request
// branch is then moved once, straight to that commit: it is never set to main's tip first, where it would hold no
// change. When the move is refused (a token without the workflow scope may not move a branch across workflow-file
// changes) the branch is deleted and created again, and the pull request is reopened or opened again; a metadata
// pull request that cannot be brought back fails the run.
//
// prepare and refresh need GH_TOKEN (the bot token) and GITHUB_REPOSITORY, and run in a checkout with every tag.
// They reset the working tree to main's tip and run the scripts main has there.
//
// The command is standard library only, so a workflow builds it with GOPROXY=off and GOTOOLCHAIN=local, without the
// token in the build's environment.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const usage = "usage: releasebot [--repo DIR] [--scripts DIR] prepare|refresh|publish-generated|pending-generated [flags]"

var (
	// errUsage is a command line that cannot be read; the command exits 2.
	errUsage = errors.New(usage)
	// errRefused is a refusal the command has already explained.
	errRefused = errors.New("refused")
)

func main() { os.Exit(cli(os.Args[1:], os.Environ(), os.Stdout, os.Stderr)) }

// cli runs one command line in the environment env and returns the exit status: 0 done, 1 failed or refused,
// 2 unreadable command line. The programs it starts are found on the process's PATH and get env.
func cli(args, env []string, stdout, stderr io.Writer) int {
	ok, err := run(args, &bot{env: env, stdout: stdout, stderr: stderr})
	switch {
	case errors.Is(err, errUsage):
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	case errors.Is(err, errRefused):
		return 1
	case err != nil:
		_, _ = fmt.Fprintf(stderr, "releasebot: %s\n", err)
		return 1
	case !ok:
		return 1
	}
	return 0
}

func flags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// parse reads a command's flags; every required one must be named, and nothing may follow them.
func parse(fs *flag.FlagSet, args []string, required ...string) error {
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %s", errUsage, err)
	}
	named := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { named[f.Name] = true })
	for _, name := range required {
		if !named[name] {
			return fmt.Errorf("%w: %s needs --%s", errUsage, fs.Name(), name)
		}
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%w: unrecognized arguments: %q", errUsage, fs.Args())
	}
	return nil
}

// run returns ok=false when the command said why on stdout and the run must fail.
func run(args []string, b *bot) (ok bool, err error) {
	global := flags("releasebot", b.stderr)
	repo := global.String("repo", ".", "the checkout prepare and refresh work in")
	scripts := global.String("scripts", "", "scripts/ci of that checkout (default <repo>/scripts/ci)")
	if err := global.Parse(args); err != nil {
		return false, fmt.Errorf("%w: %s", errUsage, err)
	}
	if global.NArg() == 0 {
		return false, errUsage
	}
	command, rest := global.Arg(0), global.Args()[1:]
	b.repo = *repo
	switch command {
	case "prepare", "refresh":
		if *scripts == "" {
			*scripts = filepath.Join(*repo, "scripts", "ci")
		}
		// Absolute before anything changes: the scripts are read again after the tree is reset to main.
		if b.scripts, err = filepath.Abs(*scripts); err != nil {
			return false, err
		}
		return true, b.metadata(command, rest)
	case "publish-generated":
		return b.publishCommand(rest)
	case "pending-generated":
		return b.pendingCommand(rest)
	}
	return false, fmt.Errorf("%w: unknown command %q", errUsage, command)
}

// metadata runs prepare or refresh.
func (b *bot) metadata(command string, args []string) error {
	fs := flags(command, b.stderr)
	var version, tests, coverage, codeLines, githubOutput, bodyFile string
	var required []string
	if command == "prepare" {
		fs.StringVar(&version, "version", "", "the released version, MAJOR.MINOR.PATCH")
		fs.StringVar(&tests, "tests", "", "number of tests, for the README badge")
		fs.StringVar(&coverage, "coverage", "", "coverage percentage, for the README badge")
		fs.StringVar(&codeLines, "lines", "", "lines of code, for the README badge")
		fs.StringVar(&githubOutput, "github-output", "", "append has_changes, branch and body_file here")
		fs.StringVar(&bodyFile, "body-file", "", "write the pull request body here")
		required = []string{"version"}
	}
	if err := parse(fs, args, required...); err != nil {
		return err
	}
	for name, value := range map[string]*string{"GITHUB_REPOSITORY": &b.slug, "GH_TOKEN": &b.token} {
		set, ok := b.lookup(name)
		if !ok {
			return fmt.Errorf("%s is not set", name)
		}
		*value = set
	}
	script, ok := b.lookup("COMMIT_VIA_API")
	if !ok {
		script = filepath.Join(b.scripts, "commit_via_api.sh")
	}
	b.commitScript = script
	if command == "refresh" {
		return b.refresh()
	}
	if !versionRE.MatchString(version) {
		_, _ = fmt.Fprintf(b.stderr, "::error::release version '%s' is not MAJOR.MINOR.PATCH\n", version)
		return errRefused
	}
	changes, branch, err := b.prepare(version, tests, coverage, codeLines, bodyFile)
	if err != nil || githubOutput == "" {
		return err
	}
	outputs := fmt.Sprintf("has_changes=%t\nbranch=%s\n", changes, branch)
	if bodyFile != "" {
		if _, err := os.Stat(bodyFile); err == nil {
			outputs += "body_file=" + bodyFile + "\n"
		}
	}
	return appendText(githubOutput, outputs)
}

// publishCommand publishes the files listed in --changed-from, all of which the bot must own.
func (b *bot) publishCommand(args []string) (bool, error) {
	fs := flags("publish-generated", b.stderr)
	root := fs.String("root", ".", "the checkout the files were generated in")
	base := fs.String("base", "", "the commit of main the files were generated on")
	changedFrom := fs.String("changed-from", "", "file listing the changed files")
	runURL := fs.String("run-url", "", "the run, for the pull request body")
	dryRun := fs.Bool("dry-run", false, "print what would be done and call nothing")
	if err := parse(fs, args, "base", "changed-from"); err != nil {
		return false, err
	}
	b.repo, b.commitScript = *root, filepath.Join(*root, "scripts", "ci", "commit_via_api.sh")
	if script, ok := b.lookup("COMMIT_VIA_API"); ok {
		b.commitScript = script
	}
	var err error
	if b.commitScript, err = filepath.Abs(b.commitScript); err != nil {
		return false, err
	}
	b.slug, b.token = b.getenv("GITHUB_REPOSITORY"), b.getenv("GH_TOKEN")
	text, err := readText(*changedFrom)
	if err != nil {
		return false, err
	}
	files := listedLines(text)
	var unknown []string
	for _, f := range files {
		if !ownedFiles[f] {
			unknown = append(unknown, f)
		}
	}
	if len(unknown) > 0 {
		b.say("::error::not generated files the bot owns: %s", strings.Join(unknown, ", "))
		return false, nil
	}
	if !*dryRun && b.token == "" {
		if len(files) == 0 {
			b.say("nothing to regenerate; RELEASE_PR_TOKEN is not configured, so no bot pull request can be open")
			return true, nil
		}
		b.say("::error::RELEASE_PR_TOKEN is not configured: the regenerated files cannot be published (%d changed)", len(files))
		return false, nil
	}
	return true, b.publishGenerated(*base, files, *runURL, *dryRun)
}

func (b *bot) pendingCommand(args []string) (bool, error) {
	fs := flags("pending-generated", b.stderr)
	maxAge := fs.Float64("max-age-hours", 24, "how long the bot pull request may stay open")
	at := fs.String("now", "", "the time to judge at (default: now)")
	pendingFiles := fs.String("pending-files", "", "the owned files main's conformance gate found stale")
	if err := parse(fs, args); err != nil {
		return false, err
	}
	b.slug, b.token = b.getenv("GITHUB_REPOSITORY"), b.getenv("GH_TOKEN")
	now := time.Now().UTC()
	if *at != "" {
		var err error
		if now, err = time.Parse(time.RFC3339, *at); err != nil {
			return false, err
		}
	}
	return b.pending(*pendingFiles, now, *maxAge)
}
