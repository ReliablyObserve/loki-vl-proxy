// Command fuzzsmoke shards, checks and runs the CI fuzz smoke targets.
//
//	go run ./test/fuzzsmoke check
//	go run ./test/fuzzsmoke run --shard N --of M [--allow-skip] [--ledger-in F] [--ledger-out F]
//	go run ./test/fuzzsmoke verify [--write-sites]
//	go run ./test/fuzzsmoke targets [PACKAGE...]
//
// The targets live in scripts/ci/fuzz_smoke_targets.tsv. `check` proves every Fuzz function in the tree is
// accounted for and assigned to exactly one shard. `run` fuzzes one shard's targets.
//
// On pull requests `run --allow-skip` may skip a target whose inputs are unchanged since a green run. The
// decision is conservative: a target is skipped only when its key (see Keyer.Key) is in the ledger of an
// earlier green run, and any failure to compute the key means the target runs. The ledger is written only
// when every target of the shard passed.
//
// `verify` checks scripts/ci/fuzz_smoke_inputs.tsv against what the seed runs of each listed package actually
// read; `verify --write-sites` records the current escape sites after the check passed.
//
// `targets` prints the smoke rows of the packages named (all of them with none) as package, name, fuzztime and
// timeout, tab separated, for scripts/ci/preflight.sh.
package main

import (
	"embed"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// hashScheme is hashed into every key. The tool's own source is hashed too (self), so a change to it keys every
// target again.
const hashScheme = "fuzz-smoke-go-v1"

//go:embed main.go pytext.go registry.go key.go verify.go run.go rootio.go proc.go
var sources embed.FS

func selfBytes() []byte {
	names := []string{"key.go", "main.go", "proc.go", "pytext.go", "registry.go", "rootio.go", "run.go", "verify.go"}
	sort.Strings(names)
	var all []byte
	for _, n := range names {
		b, _ := sources.ReadFile(n)
		all = append(all, b...)
	}
	return all
}

func main() { os.Exit(realMain(os.Args[1:])) }

func realMain(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: fuzzsmoke check|run|verify|targets")
		return 2
	}
	cmd, rest := args[0], args[1:]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	root := fs.String("root", ".", "repository root")
	shard := fs.Int("shard", 0, "shard to run (run)")
	of := fs.Int("of", 0, "number of shards (run)")
	allowSkip := fs.Bool("allow-skip", false, "skip a target whose inputs are unchanged since a green run (run)")
	ledgerIn := fs.String("ledger-in", "", "ledger of green keys to read (run)")
	ledgerOut := fs.String("ledger-out", "", "ledger of green keys to write (run)")
	writeSites := fs.Bool("write-sites", false, "record the current escape sites once every listed package holds (verify)")
	if err := fs.Parse(rest); err != nil {
		return 2
	}
	abs, err := filepath.Abs(*root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	registry := filepath.Join(abs, registryDir, registryName)
	inputs := filepath.Join(abs, registryDir, inputsName)
	targets, err := loadRegistry(registry)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	switch cmd {
	case "targets":
		fmt.Print(targetLines(targets, fs.Args()))
		return 0
	case "verify":
		k := NewKeyer(DefaultEnv(abs, selfBytes()), inputs)
		problems, err := k.verify(targets, *writeSites)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		for _, p := range problems {
			fmt.Fprintf(os.Stderr, "fuzz smoke inputs: %s\n", p)
		}
		if len(problems) > 0 {
			return 1
		}
		packages, _, err := loadInputs(inputs)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		fmt.Printf("fuzz smoke inputs: %d listed packages read only what their keys cover\n", len(packages))
		return 0
	case "check":
		workflow, err := readStrict(filepath.Join(abs, ".github", "workflows", "ci.yaml"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		shards, err := shardCount(workflow, filepath.Join(abs, ".github", "workflows", "ci.yaml"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		tree, err := discover(abs)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		problems := check(targets, tree, shards)
		for _, p := range problems {
			fmt.Fprintf(os.Stderr, "fuzz smoke: %s\n", p)
		}
		if len(problems) > 0 {
			return 1
		}
		n := len(smokeTargets(targets))
		fmt.Printf("fuzz smoke: %d targets in %d shards, %d unscheduled, every Fuzz function accounted for\n", n, shards, len(targets)-n)
		return 0
	case "run":
		if *shard < 1 || *shard > *of {
			fmt.Fprintln(os.Stderr, "--shard must be within 1..--of")
			return 2
		}
		k := NewKeyer(DefaultEnv(abs, selfBytes()), inputs)
		keyFor := func(t Target) (string, bool) { return k.Key(t) }
		return RunShard(os.Stdout, targets, *shard, *of, *allowSkip, *ledgerIn, *ledgerOut, abs, ExecRunner, keyFor, time.Now)
	}
	fmt.Fprintf(os.Stderr, "unknown command %q\n", strings.TrimSpace(cmd))
	return 2
}

// targetLines is the smoke rows of the packages named (every row with none) as package, name, fuzztime and
// timeout, tab separated, one per line, in the order of the list.
func targetLines(targets []Target, packages []string) string {
	want := map[string]bool{}
	for _, p := range packages {
		want[p] = true
	}
	var b strings.Builder
	for _, t := range smokeTargets(targets) {
		if len(want) == 0 || want[t.Package] {
			fmt.Fprintf(&b, "%s\t%s\t%s\t%s\n", t.Package, t.Name, t.Fuzztime, t.Timeout)
		}
	}
	return b.String()
}
