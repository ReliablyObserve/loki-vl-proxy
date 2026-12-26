package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// readLedger is the keys of earlier green runs; an unreadable ledger holds none.
func readLedger(path string) map[string]bool {
	text, err := readStrict(path)
	set := map[string]bool{}
	if err != nil {
		return set
	}
	for _, k := range pySplit(text) {
		set[k] = true
	}
	return set
}

// shouldSkip: only when allowed, the key is known and a green run recorded it.
func shouldSkip(key string, ok bool, ledger map[string]bool, allowSkip bool) bool {
	return allowSkip && ok && key != "" && ledger[key]
}

// Runner runs one command in a directory and returns its exit code.
type Runner func(cmd []string, dir string) int

// ExecRunner runs the command with the process's own output.
func ExecRunner(cmd []string, dir string) int {
	c := exec.Command(cmd[0], cmd[1:]...)
	c.Dir = dir
	c.Stdout, c.Stderr = os.Stdout, os.Stderr
	if err := c.Run(); err != nil {
		if c.ProcessState != nil {
			return c.ProcessState.ExitCode()
		}
		fmt.Fprintln(os.Stderr, err)
		return 127
	}
	return 0
}

// RunShard fuzzes one shard's targets, skipping the ones whose key a green run recorded when allowed. The
// ledger is written only when every target passed.
func RunShard(w io.Writer, targets []Target, shard, shards int, allowSkip bool, ledgerIn, ledgerOut, root string,
	run Runner, keyFor func(Target) (string, bool), now func() time.Time) int {
	ledger := map[string]bool{}
	if ledgerIn != "" {
		ledger = readLedger(ledgerIn)
	}
	mine := shardTargets(targets, shard, shards)
	var green []string
	var failed []Target
	skipped := 0
	started := now()
	for _, t := range mine {
		key, ok := keyFor(t)
		if shouldSkip(key, ok, ledger, allowSkip) {
			fmt.Fprintf(w, "skip %s %s: inputs unchanged since a green run (%s)\n", t.Package, t.Name, firstRunes(key, 12))
			skipped++
			green = append(green, key)
			continue
		}
		fmt.Fprintf(w, "::group::Fuzz smoke %s %s (%s)\n", t.Package, t.Name, t.Description)
		code := run(t.Command(), root)
		fmt.Fprintln(w, "::endgroup::")
		if code != 0 {
			failed = append(failed, t)
		} else if ok && key != "" {
			green = append(green, key)
		}
	}
	fmt.Fprintf(w, "shard %d/%d: %d targets, %d skipped, %d failed, %.0fs\n", shard, shards, len(mine), skipped, len(failed), now().Sub(started).Seconds())
	for _, t := range failed {
		fmt.Fprintf(w, "FAILED %s %s\n", t.Package, t.Name)
	}
	if len(failed) > 0 {
		return 1
	}
	if ledgerOut != "" {
		uniq := map[string]bool{}
		for _, k := range green {
			uniq[k] = true
		}
		keys := make([]string, 0, len(uniq))
		for k := range uniq {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if err := os.MkdirAll(filepath.Dir(ledgerOut), 0o755); err == nil {
			err = os.WriteFile(ledgerOut, []byte(strings.Join(keys, "\n")+"\n"), 0o644)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
		} else {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	return 0
}

func firstRunes(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		r = r[:n]
	}
	return string(r)
}
