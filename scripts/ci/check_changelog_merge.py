#!/usr/bin/env python3
"""Fail a pull request whose merge with the current main would file a CHANGELOG
entry under a released version, or whose branch was cut before a release that
main has filed since.

A release section of CHANGELOG.md holds what its tag shipped. When a release is
cut while a pull request is open, git moves the pull request's `[Unreleased]`
entries into the new version section, without a conflict, as soon as the branch
is merged with main: in the squash merge, in an "Update branch" merge or in a
rebase. Checks computed before the release stay green, so the entry lands under a
version whose tag does not contain it (#1901's entry under [2.397.0], moved back
by #1904; #1865, #1867, #1872, #1874 and #1883 repaired others).

The check reads the CHANGELOG the merge would produce: `git merge-tree` of the
pull request head with the current main, the merge GitHub squashes. A pull
request that changes CHANGELOG.md (between its fork point and its head) fails
when:

- the merge files an entry under a version whose tag does not contain it
  (check_release_metadata_merge.misfiled, the rule of the release metadata gate);
- CHANGELOG.md conflicts in the merge;
- main has filed a release section since the branch was cut: the branch is
  stale across a release, and only an update shows where git puts its entries.

A pull request that does not change CHANGELOG.md passes. With --metadata the
pull request is a release metadata pull request, judged by the release metadata
gate (check_release_metadata_merge.check), so one status covers both.

Only git objects are read (merge-base, diff, merge-tree, show); nothing from the
pull request is checked out or executed.

Usage:
    check_changelog_merge.py --repo . --base <main sha> --head <pr head sha>
        [--metadata] [--summary-file FILE]

Exit 0 when the merge is fine, 1 otherwise. The repository needs the full
history and every release tag.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections import Counter

try:
    from scripts.ci import changelog_release as cr
    from scripts.ci import check_release_metadata_merge as metadata_gate
except ImportError:  # run as a script from scripts/ci
    import changelog_release as cr  # type: ignore[no-redef]
    import check_release_metadata_merge as metadata_gate  # type: ignore[no-redef]

CHANGELOG = "CHANGELOG.md"

FIX = ("Update the branch with the current main (rebase onto it, or merge it in) and check that every entry of this "
       "pull request is under [Unreleased]: git moves them into the version cut while the branch was open, without "
       "a conflict. If it was merged already, move the entries back to [Unreleased] with a docs(changelog) pull "
       "request.")


def fork_point(repo: str, base: str, head: str) -> str:
    return cr.git(repo, "merge-base", base, head).strip()


def changes_changelog(repo: str, fork: str, head: str) -> bool:
    """True when CHANGELOG.md differs between the fork point and the head."""
    result = subprocess.run(["git", "diff", "--quiet", "--no-ext-diff", "--no-textconv", fork, head, "--", CHANGELOG],
                            cwd=repo, capture_output=True, text=True, check=False)
    if result.returncode not in (0, 1):
        raise RuntimeError(f"git diff {fork} {head}: {result.stderr.strip()}")
    return result.returncode == 1


def merged_changelog(repo: str, base: str, head: str) -> tuple[str | None, list[str]]:
    """(CHANGELOG text of the merge, conflicted paths); the text is None only when
    CHANGELOG.md itself conflicts. Other conflicts leave its merged text readable."""
    tree, conflicts = metadata_gate.merge_tree(repo, base, head)
    if CHANGELOG in conflicts:
        return None, conflicts
    return cr.git(repo, "show", f"{tree}:{CHANGELOG}"), conflicts


def dropped(repo: str, base_text: str, merged_text: str) -> list[tuple[str, cr.Entry]]:
    """[(version, entry)] for every entry a released section of base loses in the
    merge although that version's tag contains it.

    A lost entry is fine when the section gains its rewording, or when the tag
    does not contain it (a misfiled entry moved back to [Unreleased]). Shipped
    entries the merged section still lists are spent first, so a moved-back
    entry that merely reads like a shipped one is not taken for it.
    """
    tags = cr.release_tags(repo)
    merged_sections = metadata_gate.entries_by_section(merged_text)
    out = []
    for name, before in metadata_gate.entries_by_section(base_text).items():
        if cr.version_tuple(name) is None:
            continue
        after = merged_sections.get(name, [])
        after_keys = Counter(e.key for e in after)
        lost = []
        for entry in before:
            if after_keys[entry.key] > 0:
                after_keys[entry.key] -= 1
            else:
                lost.append(entry)
        if not lost:
            continue
        before_keys = Counter(e.key for e in before)
        gained = []
        for entry in after:
            if before_keys[entry.key] > 0:
                before_keys[entry.key] -= 1
            else:
                gained.append(entry)
        lost = metadata_gate.unshipped(lost, gained)  # reworded in place
        tag = f"v{name}"
        if not lost or tag not in tags:
            continue
        shipped = metadata_gate.unspent(cr.release_entries(repo, tag, cr.previous_tag(tags, name)), after)
        kept = metadata_gate.unshipped(lost, shipped)  # the lost entries the tag does not contain
        for entry in lost:
            if entry in kept:
                kept.remove(entry)
            else:
                out.append((name, entry))
    return out


def released_since(base_text: str, fork_text: str) -> list[str]:
    """Release sections main has that the fork point's CHANGELOG lacks, oldest first."""
    def releases(text: str) -> set[str]:
        return {n for n, _, _ in cr.split_sections(text.split("\n")) if cr.version_tuple(n) is not None}

    return sorted(releases(base_text) - releases(fork_text), key=cr.version_tuple)


def check(repo: str, base: str, head: str) -> tuple[bool, list[str], str]:
    """(ok, messages, one-line summary) for a pull request that is not a release metadata one."""
    short = cr.git(repo, "rev-parse", "--short=9", base).strip()
    fork = fork_point(repo, base, head)
    if not changes_changelog(repo, fork, head):
        return True, [f"this pull request does not change {CHANGELOG}"], f"does not change {CHANGELOG}"
    base_text = cr.changelog_at(repo, base)
    msgs: list[str] = []
    summaries: list[str] = []

    text, conflicts = merged_changelog(repo, base, head)
    if text is None:
        msgs.append(f"merging this pull request into main {short} conflicts in {CHANGELOG}.")
        summaries.append(f"{CHANGELOG} conflicts with main; update the branch")
    else:
        bad = metadata_gate.misfiled(repo, base_text, text)
        if bad:
            n = len(bad)
            msgs.append(f"merged into main {short}, {CHANGELOG} files {n} entr{'y' if n == 1 else 'ies'} under a "
                        f"version whose tag does not contain {'it' if n == 1 else 'them'}:")
            msgs += [f"[{v}] ({why}): {metadata_gate.first_line(e)}" for v, why, e in bad]
            versions = sorted({v for v, _, _ in bad}, key=cr.version_tuple)
            summaries.append(f"files {n} untagged entr{'y' if n == 1 else 'ies'} under [{'], ['.join(versions)}]")
        lost = dropped(repo, base_text, text)
        if lost:
            n = len(lost)
            msgs.append(f"merged into main {short}, {CHANGELOG} drops {n} entr{'y' if n == 1 else 'ies'} from a "
                        f"version whose tag contains {'it' if n == 1 else 'them'}:")
            msgs += [f"[{v}] (tag v{v} contains it): {metadata_gate.first_line(e)}" for v, e in lost]
            versions = sorted({v for v, _ in lost}, key=cr.version_tuple)
            summaries.append(f"drops {n} tagged entr{'y' if n == 1 else 'ies'} from [{'], ['.join(versions)}]")

    stale = released_since(base_text, cr.changelog_at(repo, fork))
    if stale:
        msgs.append(f"main {short} has released [{'], ['.join(stale)}] since this branch was cut at {fork[:9]}: "
                    f"the branch is stale across a release.")
        summaries.append(f"branch predates [{stale[-1]}]; update it and keep entries under [Unreleased]")

    if not msgs:
        return True, [f"merged into main {short}, {CHANGELOG} files no entry under a version whose tag lacks it"], \
            "entries stay under [Unreleased]"
    msgs.append(FIX)
    return False, msgs, summaries[0]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repo", default=".")
    parser.add_argument("--base", required=True, help="the current main")
    parser.add_argument("--head", required=True, help="the pull request head")
    parser.add_argument("--metadata", action="store_true",
                        help="a release metadata pull request: judge it by the release metadata gate")
    parser.add_argument("--summary-file", default="", help="write a one-line summary here (the status description)")
    args = parser.parse_args(argv)
    judge = metadata_gate.check if args.metadata else check
    ok, msgs, summary = judge(args.repo, args.base, args.head)
    for i, msg in enumerate(msgs):
        print(msg if ok or i == 0 else f"  {msg}")
    if not ok:
        print(f"::error::{' '.join(msgs)}")
    if args.summary_file:
        with open(args.summary_file, "w", encoding="utf-8") as fh:
            fh.write(summary[:140] + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
