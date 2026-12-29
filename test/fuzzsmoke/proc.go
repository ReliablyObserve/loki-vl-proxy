package main

import (
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
)

// The command starts three kinds of process: the go tool, git, and the test binary it built itself. Each is
// named by a fixed program here, never taken from a variable, and its arguments are checked before they are
// added.

// goSubcommands are the go tool subcommands the command asks for.
var goSubcommands = map[string]bool{"list": true, "env": true, "test": true}

// gitSubcommands are the git subcommands the command asks for.
var gitSubcommands = map[string]bool{"ls-files": true}

func checkArgs(args []string) error {
	for _, a := range args {
		if strings.ContainsRune(a, 0) {
			return errors.New("argument with a NUL byte")
		}
	}
	return nil
}

// goCmd is the go tool with args; args[0] must be one of the subcommands above.
func goCmd(dir string, args ...string) (*exec.Cmd, error) {
	if len(args) == 0 || !goSubcommands[args[0]] {
		return nil, fmt.Errorf("go: subcommand not allowed: %q", strings.Join(args, " "))
	}
	if err := checkArgs(args); err != nil {
		return nil, err
	}
	c := exec.Command("go")
	c.Args = append(c.Args, args...)
	c.Dir = dir
	return c, nil
}

// gitCmd is git with args; args[0] must be one of the subcommands above.
func gitCmd(dir string, args ...string) (*exec.Cmd, error) {
	if len(args) == 0 || !gitSubcommands[args[0]] {
		return nil, fmt.Errorf("git: subcommand not allowed: %q", strings.Join(args, " "))
	}
	if err := checkArgs(args); err != nil {
		return nil, err
	}
	c := exec.Command("git")
	c.Args = append(c.Args, args...)
	c.Dir = dir
	return c, nil
}

// testBinaryCmd runs binary, a test binary built into tmp, with args.
func testBinaryCmd(tmp, binary, dir string, args ...string) (*exec.Cmd, error) {
	rel, err := filepath.Rel(tmp, binary)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return nil, fmt.Errorf("test binary %q is not below %q", binary, tmp)
	}
	if err := checkArgs(args); err != nil {
		return nil, err
	}
	return &exec.Cmd{Path: binary, Args: append([]string{binary}, args...), Dir: dir}, nil
}
