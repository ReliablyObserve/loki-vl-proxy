#!/usr/bin/env python3
"""Shard, check and run the CI fuzz smoke targets.

The targets live in scripts/ci/fuzz_smoke_targets.tsv. `check` proves every Fuzz
function in the tree is accounted for and assigned to exactly one shard. `run`
fuzzes one shard's targets.

On pull requests `run --allow-skip` may skip a target whose inputs are unchanged
since a green run. The decision is conservative: a target is skipped only when its
key (see target_key) is in the ledger of an earlier green run, and any failure to
compute the key means the target runs. The ledger is written only when every target
of the shard passed.

`verify` checks scripts/ci/fuzz_smoke_inputs.tsv against what the seed runs of each
listed package actually read (see verify_package); `verify --write-sites` records
the current escape sites after the check passed.
"""
import argparse
import hashlib
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = Path(__file__).with_name("fuzz_smoke_targets.tsv")
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yaml"
SHARD_JOB = "fuzz-smoke-shard"
# The unscheduled list may only shrink: lower this when a target moves to `smoke`.
MAX_UNSCHEDULED = 1
KEY_VERSION = "fuzz-smoke-key-v2"
INPUTS = Path(__file__).with_name("fuzz_smoke_inputs.tsv")

FUZZ_FUNC = re.compile(r"^func (Fuzz\w*)\(\s*\w+\s+\*testing\.F\s*\)", re.M)
# Code that can read the repository outside its own package directory, or whose
# behaviour depends on the host. A package that shows any of these is keyed on the
# whole tracked tree instead of its dependency directories, unless it is listed in
# fuzz_smoke_inputs.tsv (see target_key).
ESCAPES = re.compile(r'"\.\./|\.\./\.\./|runtime\.Caller|os\.Getwd|os\.Executable|exec\.Command')
# Code whose reads the test binary's read log cannot show: a child process, or a
# system call that bypasses the os package.
UNLOGGED = re.compile(r"exec\.Command|os\.StartProcess|syscall\.(?:Exec|ForkExec|Open)\b|unix\.Open\b")
SKIP_DIRS = {".git", "node_modules", "vendor"}


class Target:
    def __init__(self, status, package, name, fuzztime, timeout, description=""):
        self.status, self.package, self.name = status, package, name
        self.fuzztime, self.timeout, self.description = fuzztime, timeout, description

    @property
    def ident(self):
        return (self.package, self.name)

    def command(self):
        cmd = ["go", "test", f"./{self.package}", "-run", "^$", f"-fuzz=^{self.name}$", f"-fuzztime={self.fuzztime}"]
        if self.timeout != "-":
            cmd.append(f"-timeout={self.timeout}")
        return cmd


def load_registry(path=REGISTRY):
    targets = []
    for number, line in enumerate(Path(path).read_text().splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cols = line.split("\t")
        if len(cols) != 6 or cols[0] not in ("smoke", "unscheduled"):
            raise ValueError(f"{path}:{number}: want 6 tab-separated columns starting smoke|unscheduled")
        targets.append(Target(*cols))
    return targets


def discover(root=ROOT):
    """Return {(package, FuzzName)} for every Fuzz function in the tree's test files."""
    found = set()
    for base, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
        for name in files:
            if name.endswith("_test.go"):
                package = Path(base).relative_to(root).as_posix()
                for match in FUZZ_FUNC.finditer(Path(base, name).read_text(errors="replace")):
                    found.add((package, match.group(1)))
    return found


def shard_count(workflow=WORKFLOW):
    """The number of shards the CI matrix runs, read from the workflow."""
    text = Path(workflow).read_text()
    job = re.search(rf"(?m)^  {SHARD_JOB}:\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)", text, re.S)
    matrix = re.search(r"shard:\s*\[([^\]]*)\]", job.group(1)) if job else None
    if not matrix:
        raise ValueError(f"{SHARD_JOB} has no `shard: [...]` matrix in {workflow}")
    shards = [s.strip() for s in matrix.group(1).split(",") if s.strip()]
    if shards != [str(i) for i in range(1, len(shards) + 1)]:
        raise ValueError(f"{SHARD_JOB} matrix must be 1..N, got {shards}")
    return len(shards)


def smoke_targets(targets):
    return [t for t in targets if t.status == "smoke"]


def assign(targets, shards):
    """Shard (1-based) of each smoke target: row order modulo the shard count."""
    return {t.ident: i % shards + 1 for i, t in enumerate(smoke_targets(targets))}


def shard_targets(targets, shard, shards):
    mine = assign(targets, shards)
    return [t for t in smoke_targets(targets) if mine[t.ident] == shard]


def check(targets, tree, shards):
    """Return every violation: dead rows, unaccounted functions, and sharding gaps."""
    problems = []
    seen = {}
    for t in targets:
        if t.ident in seen:
            problems.append(f"{t.package} {t.name}: listed twice")
        seen[t.ident] = t
        if t.ident not in tree:
            problems.append(f"{t.package} {t.name}: dead row, no such Fuzz function in the tree")
        if t.status == "smoke" and not re.fullmatch(r"\d+[smh]", t.fuzztime):
            problems.append(f"{t.package} {t.name}: smoke row needs a fuzztime like 12s, got {t.fuzztime!r}")
    for package, name in sorted(tree - set(seen)):
        problems.append(f"{package} {name}: in the tree but not in {REGISTRY.name}; add it as `smoke` (or, to leave it a seed-corpus test, `unscheduled`)")
    unscheduled = [t for t in targets if t.status == "unscheduled"]
    for t in unscheduled:
        if not t.description.strip() or t.description == "-":
            problems.append(f"{t.package} {t.name}: an unscheduled row needs the reason in its description")
    if len(unscheduled) > MAX_UNSCHEDULED:
        problems.append(f"{len(unscheduled)} unscheduled targets, the list may only shrink (cap {MAX_UNSCHEDULED}): make the new target `smoke`")
    if shards < 1:
        problems.append("shard count must be at least 1")
        return problems
    placed = [t.ident for k in range(1, shards + 1) for t in shard_targets(targets, k, shards)]
    expected = [t.ident for t in smoke_targets(targets)]
    if sorted(placed) != sorted(expected) or len(placed) != len(set(placed)):
        problems.append("every smoke target must be assigned to exactly one shard")
    return problems


# --- skip decision ------------------------------------------------------------------------


def _sha(*parts):
    h = hashlib.sha256()
    for part in parts:
        data = part if isinstance(part, bytes) else str(part).encode()
        h.update(len(data).to_bytes(8, "big"))
        h.update(data)
    return h.hexdigest()


def _tree_digest(directory, root):
    """Content digest of every file below `directory` (relative paths and bytes)."""
    h = hashlib.sha256()
    for base, dirs, files in os.walk(directory):
        dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS)
        for name in sorted(files):
            path = Path(base, name)
            h.update(path.relative_to(root).as_posix().encode() + b"\0")
            h.update(path.read_bytes() if not path.is_symlink() else os.readlink(path).encode())
            h.update(b"\0")
    return h.hexdigest()


def _tracked_digest(root):
    files = subprocess.run(["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True).stdout.split(b"\0")
    h = hashlib.sha256()
    for raw in sorted(f for f in files if f):
        path = Path(root, raw.decode())
        h.update(raw + b"\0")
        h.update(path.read_bytes() if path.exists() else b"<missing>")
        h.update(b"\0")
    return h.hexdigest()


def _go(args, root):
    return subprocess.run(["go", *args], cwd=root, check=True, capture_output=True, text=True).stdout


def package_dirs(package, root):
    """In-module directories of the package, its test files and everything they import.

    Returns None (doubt) when a dependency lives outside both the module and the
    module cache, such as a local `replace`, which go.mod alone does not pin.
    """
    root = Path(root).resolve()
    modcache = Path(_go(["env", "GOMODCACHE"], root).strip()).resolve()
    listed = _go(["list", "-deps", "-test", "-f", "{{if not .Standard}}{{.Dir}}{{end}}", f"./{package}"], root)
    dirs = set()
    for line in listed.split():
        d = Path(line).resolve()
        if d == root or root in d.parents:
            dirs.add(d)
        elif modcache not in d.parents:
            return None
    return sorted(dirs)


SITES = re.compile(f"{ESCAPES.pattern}|{UNLOGGED.pattern}")


def load_inputs(path=INPUTS):
    """The packages listed in fuzz_smoke_inputs.tsv and the reviewed escape sites.

    Returns ({package: [declared input paths]}, {file: site count}); a missing
    file lists nothing, so every package keeps the rule without the list.
    """
    packages, sites = {}, {}
    try:
        text = Path(path).read_text()
    except FileNotFoundError:
        return packages, sites
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cols = line.split("\t")
        if len(cols) == 3 and cols[0] == "package":
            inputs = [] if cols[2] == "-" else cols[2].split()
            for rel in inputs:
                if Path(rel).is_absolute() or ".." in Path(rel).parts:
                    raise ValueError(f"{path}:{number}: an input is a path inside the repository, got {rel!r}")
            packages[cols[1]] = inputs
        elif len(cols) == 3 and cols[0] == "sites" and cols[2].isdigit():
            sites[cols[1]] = int(cols[2])
        else:
            raise ValueError(f"{path}:{number}: want `package<TAB>pkg<TAB>inputs|-` or `sites<TAB>file<TAB>count`")
    return packages, sites


def _binary_files(dirs, own):
    """Go files of the package's test binary: every directory's non-test files and the package's own tests."""
    for d in dirs:
        for path in sorted(d.glob("*.go")):
            if d != own and path.name.endswith("_test.go"):
                continue  # another package's tests are not part of this binary
            yield path


def site_counts(dirs, own, root):
    """{file: number of ESCAPES and UNLOGGED matches} for the binary's files that have any."""
    counts = {}
    for path in _binary_files(dirs, own):
        n = len(SITES.findall(path.read_text(errors="replace")))
        if n:
            counts[path.relative_to(root).as_posix()] = n
    return counts


def narrow_problems(dirs, own, root, sites):
    """Why a listed package must still be keyed on the whole tree; empty when it need not.

    Every escape site in the binary's files must be one the list recorded after a
    verified seed run (a file may only lose sites), and no test file may start a
    process or make a raw system call, because the read log cannot show what that
    reads and coverage does not cover test files.
    """
    problems = []
    for rel, n in sorted(site_counts(dirs, own, root).items()):
        if n > sites.get(rel, 0):
            problems.append(f"{rel}: {n} escape sites, {sites.get(rel, 0)} recorded")
    for path in _binary_files(dirs, own):
        if path.name.endswith("_test.go") and UNLOGGED.search(path.read_text(errors="replace")):
            problems.append(f"{path.relative_to(root).as_posix()}: a test file that starts processes or makes raw system calls")
    return problems


def _input_digest(rel, root):
    path = root / rel
    if path.is_dir():
        return _tree_digest(path, root)
    return _sha(rel, path.read_bytes() if path.is_file() else "<missing>")


def target_key(target, root=ROOT, dirs_for=package_dirs, inputs=INPUTS):
    """Content key of a fuzz target's inputs, or None when it cannot be computed.

    Covers the Go version and platform, go.mod and go.sum (so every external
    module), the content of every in-module directory the package's test binary is
    built from (sources, test files, embedded files, the fuzz corpus under
    testdata), this script, and the target's registry row.

    A package whose code can read outside those directories (ESCAPES) is keyed on
    the whole tracked tree, unless fuzz_smoke_inputs.tsv lists it and none of its
    files has an escape site the list did not record (narrow_problems). A listed
    package is keyed on those directories plus its declared inputs and the list
    itself; `verify` (run by the lint job's unit tests on every pull request)
    fails when a seed run of its targets reads any repository file outside them or
    runs one of the recorded process starts.
    """
    root = Path(root).resolve()
    try:
        dirs = dirs_for(target.package, root)
        if dirs is None:
            return None
        own = (root / target.package).resolve()
        escapes = any(ESCAPES.search(p.read_text(errors="replace")) for p in _binary_files(dirs, own))
        packages, sites = load_inputs(inputs)
        declared = packages.get(target.package)
        narrow = declared is not None and not narrow_problems(dirs, own, root, sites)
        parts = [KEY_VERSION, _go(["env", "GOVERSION", "GOOS", "GOARCH", "CGO_ENABLED"], root),
                 (root / "go.mod").read_bytes(), (root / "go.sum").read_bytes(),
                 Path(__file__).read_bytes(), target.package, target.name, target.fuzztime, target.timeout]
        if narrow:
            parts.append(Path(inputs).read_bytes())
            parts.extend(_input_digest(rel, root) for rel in declared)
        parts.append(_tracked_digest(root) if escapes and not narrow else "|".join(_tree_digest(d, root) for d in dirs))
        return _sha(*parts)
    except (OSError, subprocess.CalledProcessError, UnicodeError, ValueError):
        return None


def should_skip(key, ledger, allow_skip):
    """Skip only when allowed, the key is known, and a green run recorded it."""
    return bool(allow_skip and key and key in ledger)


# --- verifying the declared inputs ---------------------------------------------------------


def read_log(path, cwd):
    """(op, absolute path) of each open and stat in a -test.testlogfile log."""
    accesses = []
    for line in Path(path).read_text(errors="replace").splitlines():
        op, _, arg = line.partition(" ")
        if op == "chdir":
            cwd = os.path.normpath(os.path.join(cwd, arg))
        elif op in ("open", "stat"):
            accesses.append((op, os.path.normpath(os.path.join(cwd, arg))))
    return accesses


def _under(path, base):
    return path == base or path.startswith(base.rstrip(os.sep) + os.sep)


def check_reads(accesses, root, allowed, declared):
    """Problems with the logged accesses, and the declared inputs never accessed.

    Paths outside the repository (Go's own files, the module cache, temporary
    directories, /proc) are not repository inputs. Inside it a path must lie in an
    allowed directory or file; a stat may also name an ancestor of one, which
    shows only that the directory exists.
    """
    root, problems, used = str(root), [], set()
    for op, path in accesses:
        if not _under(path, root):
            continue
        rel = os.path.relpath(path, root)
        used.update(d for d in declared if _under(path, os.path.join(root, d)))
        if SKIP_DIRS.intersection(Path(rel).parts):
            problems.append(f"{op} {rel}: below a directory the key never hashes")
            continue
        if any(_under(path, a) for a in allowed):
            continue
        if op == "stat" and any(_under(a, path) for a in allowed):
            continue
        problems.append(f"{op} {rel}: outside the package's directories and its declared inputs")
    return sorted(set(problems)), [d for d in declared if d not in used]


def _module_path(root):
    for line in (root / "go.mod").read_text().splitlines():
        if line.startswith("module "):
            return line.split()[1]
    raise ValueError("go.mod has no module line")


def _unlogged_sites(dirs, own, root):
    """(file, line) of every UNLOGGED call in the binary's non-test files."""
    found = []
    for path in _binary_files(dirs, own):
        if path.name.endswith("_test.go"):
            continue
        text = path.read_text(errors="replace")
        rel = path.relative_to(root).as_posix()
        found.extend((rel, text.count("\n", 0, m.start()) + 1) for m in UNLOGGED.finditer(text))
    return found


def check_coverage(profile, module, sites):
    """Problems for unlogged call sites the seed run executed or coverage cannot place."""
    blocks = {}
    for line in Path(profile).read_text().splitlines()[1:]:
        m = re.fullmatch(r"(.+):(\d+)\.\d+,(\d+)\.\d+ \d+ (\d+)", line.strip())
        if m and m.group(1).startswith(module + "/"):
            blocks.setdefault(m.group(1)[len(module) + 1:], []).append((int(m.group(2)), int(m.group(3)), int(m.group(4))))
    problems = []
    for rel, line in sites:
        counts = [c for start, end, c in blocks.get(rel, []) if start <= line <= end]
        if not counts:
            problems.append(f"{rel}:{line}: coverage cannot show whether this process start ran")
        elif any(counts):
            problems.append(f"{rel}:{line}: ran in the seed run; a child process's reads are not logged")
    return problems


def verify_package(package, targets, root=ROOT, inputs=INPUTS, check_sites=True):
    """Problems with the package's row in fuzz_smoke_inputs.tsv; empty when it holds.

    Builds the package's test binary, runs the seed corpus of its smoke targets with
    -test.testlogfile (the read log `go test` uses to decide whether a cached
    result still holds), and requires every repository path it opened or stat'ed
    to lie in a directory the key hashes or in a declared input, and every declared
    input to be read. Process starts in non-test files must not run: the binary is
    built with coverage of their packages and each call's block must show zero.
    """
    root = Path(root).resolve()
    packages, sites = load_inputs(inputs)
    if package not in packages:
        return [f"{package}: not listed in {Path(inputs).name}"]
    declared = packages[package]
    names = [t.name for t in smoke_targets(targets) if t.package == package]
    if not names:
        return [f"{package}: no smoke target"]
    dirs = package_dirs(package, root)
    if dirs is None:
        return [f"{package}: a dependency outside the module and the module cache"]
    own = (root / package).resolve()
    problems = [f"{package}: {p} (if the seed run still reads only what the key covers, "
                f"`python3 scripts/ci/fuzz_smoke.py verify --write-sites` records it)"
                for p in narrow_problems(dirs, own, root, sites)] if check_sites else []
    problems += [f"{package}: declared input {d} does not exist" for d in declared if not (root / d).exists()]
    unlogged = _unlogged_sites(dirs, own, root)
    with tempfile.TemporaryDirectory() as tmp:
        binary, log, profile = Path(tmp, "pkg.test"), Path(tmp, "read.log"), Path(tmp, "cover.out")
        build = ["go", "test", "-c", "-o", str(binary), f"./{package}"]
        run = [str(binary), f"-test.run=^({'|'.join(names)})$", "-test.count=1", f"-test.testlogfile={log}"]
        if unlogged:
            covered = sorted({f"./{Path(rel).parent.as_posix()}" for rel, _ in unlogged})
            build += ["-cover", "-covermode=count", f"-coverpkg={','.join(covered)}"]
            run.append(f"-test.coverprofile={profile}")
        done = subprocess.run(build, cwd=root, capture_output=True, text=True)
        if done.returncode:
            return problems + [f"{package}: the test binary does not build: {done.stderr.strip()[-400:]}"]
        done = subprocess.run(run, cwd=own, capture_output=True, text=True)
        if done.returncode:
            return problems + [f"{package}: the seed run failed: {(done.stdout + done.stderr).strip()[-400:]}"]
        allowed = [str(d) for d in dirs] + [str(root / d) for d in declared] + [str(root / "go.mod"), str(root / "go.sum")]
        bad, unused = check_reads(read_log(log, str(own)), root, allowed, declared)
        problems += [f"{package}: {p}" for p in bad]
        problems += [f"{package}: declared input {d} is not read; remove it" for d in unused]
        if unlogged:
            problems += [f"{package}: {p}" for p in check_coverage(profile, _module_path(root), unlogged)]
    return problems


def verify(targets, root=ROOT, inputs=INPUTS, write_sites=False):
    """Verify every listed package; with write_sites, record the current escape sites once all hold."""
    root = Path(root).resolve()
    packages, _ = load_inputs(inputs)
    problems, counts = [], {}
    for package in sorted(packages):
        problems += verify_package(package, targets, root, inputs, check_sites=not write_sites)
        dirs = package_dirs(package, root)
        if dirs:
            counts.update(site_counts(dirs, (root / package).resolve(), root))
    if write_sites and not problems:
        kept = [line for line in Path(inputs).read_text().splitlines() if not line.startswith("sites\t")]
        rows = [f"sites\t{rel}\t{n}" for rel, n in sorted(counts.items())]
        Path(inputs).write_text("\n".join(kept + rows) + "\n")
    return problems


# --- running ------------------------------------------------------------------------------


def read_ledger(path):
    try:
        return set(Path(path).read_text().split())
    except (OSError, ValueError):
        return set()


def run_shard(targets, shard, shards, allow_skip, ledger_in, ledger_out, root=ROOT, runner=subprocess.call, key_for=target_key):
    ledger = read_ledger(ledger_in) if ledger_in else set()
    mine = shard_targets(targets, shard, shards)
    green, failed, skipped = [], [], 0
    started = time.time()
    for t in mine:
        key = key_for(t, root)
        if should_skip(key, ledger, allow_skip):
            print(f"skip {t.package} {t.name}: inputs unchanged since a green run ({key[:12]})", flush=True)
            skipped += 1
            green.append(key)
            continue
        print(f"::group::Fuzz smoke {t.package} {t.name} ({t.description})", flush=True)
        code = runner(t.command(), cwd=root)
        print("::endgroup::", flush=True)
        if code:
            failed.append(t)
        elif key:
            green.append(key)
    print(f"shard {shard}/{shards}: {len(mine)} targets, {skipped} skipped, {len(failed)} failed, {time.time() - started:.0f}s")
    for t in failed:
        print(f"FAILED {t.package} {t.name}")
    if failed:
        return 1
    if ledger_out:
        Path(ledger_out).parent.mkdir(parents=True, exist_ok=True)
        Path(ledger_out).write_text("\n".join(sorted(set(green))) + "\n")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    run = sub.add_parser("run")
    run.add_argument("--shard", type=int, required=True)
    run.add_argument("--of", type=int, required=True)
    run.add_argument("--allow-skip", action="store_true")
    run.add_argument("--ledger-in")
    run.add_argument("--ledger-out")
    ver = sub.add_parser("verify")
    ver.add_argument("--write-sites", action="store_true", help="record the current escape sites once every listed package holds")
    args = parser.parse_args(argv)
    targets = load_registry()
    if args.cmd == "verify":
        problems = verify(targets, write_sites=args.write_sites)
        for p in problems:
            print(f"fuzz smoke inputs: {p}", file=sys.stderr)
        if not problems:
            print(f"fuzz smoke inputs: {len(load_inputs()[0])} listed packages read only what their keys cover")
        return 1 if problems else 0
    if args.cmd == "check":
        problems = check(targets, discover(), shard_count())
        for p in problems:
            print(f"fuzz smoke: {p}", file=sys.stderr)
        if not problems:
            print(f"fuzz smoke: {len(smoke_targets(targets))} targets in {shard_count()} shards, "
                  f"{len(targets) - len(smoke_targets(targets))} unscheduled, every Fuzz function accounted for")
        return 1 if problems else 0
    if not 1 <= args.shard <= args.of:
        parser.error("--shard must be within 1..--of")
    return run_shard(targets, args.shard, args.of, args.allow_skip, args.ledger_in, args.ledger_out)


if __name__ == "__main__":
    sys.exit(main())
