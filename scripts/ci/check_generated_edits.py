#!/usr/bin/env python3
"""Fail a pull request that commits a generated file the regenerate bot owns.

The files of scripts/ci/generated_files.py OWNED (and the owned sections of README.md and the docs) are written on
main by the regenerate bot after each merge. A pull request that commits them conflicts with every other open pull
request that does, whenever either merges; so a pull request leaves them as main has them, and the conformance gate
regenerates them in its own checkout to check everything that reads them.

The change is --head against --base (the lint job: the pull request's merge commit against its first parent, the
base branch tip, so nothing main changed counts). A same-repository pull request of a bot login
(generated_files.BOT_AUTHORS: the regenerate, release metadata, daily report and parity refresh pull requests) is
exempt. The author and the head repository come from the environment (PR_AUTHOR, PR_HEAD_REPO, GITHUB_REPOSITORY),
never from the command line of the workflow.

Usage: check_generated_edits.py [--base HEAD^1] [--head HEAD]
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import generated_files as gf  # noqa: E402


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)


def changed_paths(base, head, cwd=None):
    done = git("-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", base, head, cwd=cwd)
    if done.returncode:
        raise RuntimeError(f"git diff {base} {head} failed: {done.stderr.strip()}")
    return [line for line in done.stdout.splitlines() if line.strip()]


def pair_reader(base, head, cwd=None):
    def read(path):
        sides = []
        for rev in (base, head):
            shown = git("show", f"{rev}:{path}", cwd=cwd)
            sides.append(shown.stdout if shown.returncode == 0 else None)
        return tuple(sides)
    return read


def exempt(author, head_repo, repo):
    return bool(author) and author.lower() in gf.BOT_AUTHORS and bool(repo) and head_repo == repo


def problems(edits):
    lines = []
    for path, section in edits:
        if section is None:
            lines.append(f"{path}: generated; restore it with `git checkout origin/main -- {path}`")
        else:
            lines.append(f"{path}: the section between `<!-- {section}:start -->` and `<!-- {section}:end -->` is "
                         "generated; put it back as main has it")
    return lines


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="HEAD^1")
    parser.add_argument("--head", default="HEAD")
    args = parser.parse_args(argv)
    author = os.environ.get("PR_AUTHOR", "")
    if exempt(author, os.environ.get("PR_HEAD_REPO", ""), os.environ.get("GITHUB_REPOSITORY", "")):
        print(f"generated files: {author} is a bot; its pull request may commit them")
        return 0
    edits = gf.owned_edits(changed_paths(args.base, args.head), pair_reader(args.base, args.head))
    if not edits:
        print("generated files: the pull request commits none of the files the regenerate bot owns")
        return 0
    print("generated files: the pull request commits files the regenerate bot writes on main after each merge "
          "(scripts/ci/generated_files.py). Leave them as main has them; the conformance gate regenerates them in "
          "its own checkout, and committing them makes every other open pull request conflict:")
    for line in problems(edits):
        print("  " + line)
    return 1


if __name__ == "__main__":
    sys.exit(main())
