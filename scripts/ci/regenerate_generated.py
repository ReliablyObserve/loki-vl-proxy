#!/usr/bin/env python3
"""Regenerate the generated files the regenerate bot owns on main.

Pull requests do not commit the files of scripts/ci/generated_files.py OWNED (the census, the ranked parity gaps,
the quality summary and the other counts over the whole registry), so a merge to main never makes another branch
conflict on them. .github/workflows/regenerate-generated.yaml brings main back in step after every push to main and
on a schedule:

  regenerate      (this script) run the generators the conformance gate runs (wire.py, then
                  check_conformance.REPORTS in order) twice; fail when the second run writes other bytes than the
                  first (a generator that is not deterministic would make the bot open a pull request after every
                  merge, its own included); write the owned files that differ from the commit to --changed-out.

The bot's pull request is kept by test/releasebot: publish-generated commits those files to
bot/regenerate-generated and arms auto-merge; pending-generated fails when main's generated files have been stale
for more than a day.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "conformance" / "scripts"))

import generated_files as gf  # noqa: E402

# ---- regenerate --------------------------------------------------------------


def generators():
    """[(script, args)] in the order the conformance gate runs them."""
    import check_conformance  # noqa: E402  (REPORTS, the gate's order)
    steps = [("wire.py", ())]
    for script, target, flag in check_conformance.REPORTS:
        steps.append((script, (flag, target) if flag else ()))
    return steps


def run_generators(root, steps, python=sys.executable):
    for script, args in steps:
        done = subprocess.run([python, str(Path(root) / "conformance" / "scripts" / script), *args], cwd=root,
                              capture_output=True, text=True)
        # wire.py reports registry problems with a non-zero exit only under --check; any other failure is fatal.
        if done.returncode:
            raise RuntimeError(f"{script} {' '.join(args)} failed: {(done.stdout + done.stderr).strip()[-400:]}")


def read_owned(root):
    out = {}
    for path in gf.owned_paths():
        file = Path(root) / path
        out[path] = file.read_bytes() if file.exists() else None
    return out


def committed(root, path):
    shown = subprocess.run(["git", "show", f"HEAD:{path}"], cwd=root, capture_output=True)
    return shown.stdout if shown.returncode == 0 else None


def regenerate(root=".", runs=2, steps=None, run=run_generators):
    """Run the generators `runs` times; returns the owned paths that differ from HEAD. Raises on a non-deterministic
    generator."""
    steps = generators() if steps is None else steps
    first = None
    for n in range(runs):
        run(root, steps)
        now = read_owned(root)
        if first is None:
            first = now
            continue
        moved = sorted(p for p in now if now[p] != first[p])
        if moved:
            raise RuntimeError(f"run {n + 1} of the generators wrote other bytes than run 1: {', '.join(moved)}; "
                               "a generator is not deterministic, so the bot would never be in step")
    return sorted(p for p in first if first[p] != committed(root, p))


# ---- cli ---------------------------------------------------------------------


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("regenerate")
    p.add_argument("--root", default=str(ROOT))
    p.add_argument("--runs", type=int, default=2)
    p.add_argument("--changed-out", metavar="FILE")
    args = parser.parse_args(argv)

    try:
        files = regenerate(args.root, args.runs)
    except RuntimeError as exc:
        print(f"::error::{exc}")
        return 1
    print(f"{len(files)} generated file(s) differ from the commit" + (": " + ", ".join(files) if files else ""))
    if args.changed_out:
        Path(args.changed_out).write_text("".join(f + "\n" for f in files), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
