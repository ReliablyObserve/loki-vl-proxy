#!/usr/bin/env python3
"""Fail a release metadata pull request whose merge would file an entry under a
version whose tag does not contain it.

A metadata branch is generated against the main it was made from. When another
pull request adds a `[Unreleased]` entry to main before the metadata pull
request merges, the squash merge of the stale branch moves that newer entry
under the release section the branch adds, although the tag does not contain
it (#1884, fixed by #1886).

The check reads the CHANGELOG the merge would produce: `git merge-tree` of the
pull request head with the current main, the same merge GitHub squashes. Every
entry a release section gains over main's must be one its tag shipped
(changelog_release.release_entries: the `[Unreleased]` entries added between the
previous tag and this one), matched the way the CHANGELOG move matches them, so
a tagged entry reworded on main since still counts. A merge with conflicts
fails too.

Usage:
    check_release_metadata_merge.py --repo . --base <main sha> --head <pr head sha>
        [--summary-file FILE]

Exit 0 when the merge files only tagged entries, 1 otherwise. The repository
needs the full history and every release tag.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections import Counter

try:
    from scripts.ci import changelog_release as cr
except ImportError:  # run as a script from scripts/ci
    import changelog_release as cr  # type: ignore[no-redef]

CHANGELOG = "CHANGELOG.md"


def merge_tree(repo: str, base: str, head: str) -> tuple[str, list[str]]:
    """(tree of the merge of head into base, conflicted paths).

    Conflicted paths hold conflict markers in the tree; every other path holds
    its merged content.
    """
    # Exit 0 is a clean merge, 1 a merge with conflicts; anything else is an error.
    result = subprocess.run(["git", "-c", "core.quotepath=false", "merge-tree", "--write-tree", "--name-only",
                             "--no-messages", base, head], cwd=repo, capture_output=True, text=True, check=False)
    lines = [l for l in result.stdout.split("\n") if l]
    if result.returncode not in (0, 1) or not lines:
        raise RuntimeError(f"git merge-tree {base} {head}: {result.stderr.strip()}")
    return lines[0], lines[1:]


def merged_changelog(repo: str, base: str, head: str) -> tuple[str | None, list[str]]:
    """(CHANGELOG text of the merge of head into base, conflicted paths)."""
    tree, conflicts = merge_tree(repo, base, head)
    if conflicts:
        return None, conflicts
    return cr.git(repo, "show", f"{tree}:{CHANGELOG}"), []


def unshipped(gained: list[cr.Entry], shipped: list[cr.Entry]) -> list[cr.Entry]:
    """The gained entries no shipped entry accounts for.

    Each shipped entry accounts for one gained entry: its own text first, then
    its text as reworded on main since (the match the CHANGELOG move uses). So a
    newer entry that merely reads like a shipped one is still reported when the
    shipped one is filed too.
    """
    left = list(shipped)
    rest = []
    for entry in gained:
        same = next((s for s in left if s.key == entry.key), None)
        if same is None:
            rest.append(entry)
        else:
            left.remove(same)
    out = []
    for entry in rest:
        like = next((s for s in left if cr._same_entry(s, entry)), None)
        if like is None:
            out.append(entry)
        else:
            left.remove(like)
    return out


def entries_by_section(text: str) -> dict[str, list[cr.Entry]]:
    """{section name: its entries} for every section of text, parsed once (the
    first section of a name, as cr.section_entries reads it)."""
    lines = text.split("\n")
    out: dict[str, list[cr.Entry]] = {}
    for name, header, end in cr.split_sections(lines):
        if name not in out:
            out[name] = cr.parse_entries(lines, header + 1, end)
    return out


def misfiled(repo: str, base_text: str, merged_text: str) -> list[tuple[str, str, cr.Entry]]:
    """[(version, reason, entry)] for every entry a release section gains over
    base that the tag of that section does not contain.

    A shipped entry the base's section already lists, and the merge keeps, is
    spent: it cannot also account for a gained entry that merely reads like it
    (a pull request's new entry merged under a section main has filed since).
    """
    tags = cr.release_tags(repo)
    base_sections = entries_by_section(base_text)
    out = []
    for name, now in entries_by_section(merged_text).items():
        if cr.version_tuple(name) is None:
            continue
        held = base_sections.get(name, [])
        before = {e.key for e in held}
        gained = [e for e in now if e.key not in before]
        if not gained:
            continue
        tag = f"v{name}"
        if tag not in tags:
            out += [(name, f"there is no tag {tag}", e) for e in gained]
            continue
        shipped = cr.release_entries(repo, tag, cr.previous_tag(tags, name))
        # Only the base entries the merge keeps spend a shipped one: an entry
        # reworded in place still finds its shipped text.
        still = Counter(e.key for e in now)
        kept = []
        for entry in held:
            if still[entry.key] > 0:
                still[entry.key] -= 1
                kept.append(entry)
        shipped = unspent(shipped, kept)
        out += [(name, f"tag {tag} does not contain it", e) for e in unshipped(gained, shipped)]
    return out


def unspent(shipped: list[cr.Entry], held: list[cr.Entry]) -> list[cr.Entry]:
    """The shipped entries none of `held` (the base's entries of the section)
    accounts for, matched the way unshipped() matches: the same text first, then
    the shipped text as reworded since."""
    left = list(shipped)
    rest = []
    for entry in held:
        same = next((s for s in left if s.key == entry.key), None)
        if same is None:
            rest.append(entry)
        else:
            left.remove(same)
    for entry in rest:
        like = next((s for s in left if cr._same_entry(s, entry)), None)
        if like is not None:
            left.remove(like)
    return left


def first_line(entry: cr.Entry, width: int = 160) -> str:
    text = entry.lines[0].strip()
    return text if len(text) <= width else text[: width - 3] + "..."


FIX = ("main moved after the metadata branch was built. Do not merge it as it is: the refresh-metadata-pr job of "
       "Auto Release regenerates the branch from the current main, and this check runs again on the new head. "
       "If it was merged already, move the entries back to [Unreleased] with a CHANGELOG-only pull request (#1886).")


def check(repo: str, base: str, head: str) -> tuple[bool, list[str], str]:
    """(ok, messages, one-line summary)."""
    text, conflicts = merged_changelog(repo, base, head)
    short = base[:9]
    if text is None:
        return False, [f"merging this pull request into main {short} conflicts in: {', '.join(conflicts)}. {FIX}"], \
            "merge into main conflicts; wait for the refresh job"
    bad = misfiled(repo, cr.changelog_at(repo, base), text)
    if not bad:
        return True, [f"merged into main {short}, every entry filed under a release is one its tag contains"], \
            "every filed entry is in its tag"
    msgs = [f"merged into main {short}, CHANGELOG.md files {len(bad)} entr{'y' if len(bad) == 1 else 'ies'} "
            f"under a version whose tag does not contain {'it' if len(bad) == 1 else 'them'}:"]
    msgs += [f"[{v}] ({why}): {first_line(e)}" for v, why, e in bad]
    msgs.append(FIX)
    versions = sorted({v for v, _, _ in bad}, key=cr.version_tuple)
    return False, msgs, f"files {len(bad)} untagged entr{'y' if len(bad) == 1 else 'ies'} under [{'], ['.join(versions)}]"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repo", default=".")
    parser.add_argument("--base", required=True, help="the current main")
    parser.add_argument("--head", required=True, help="the pull request head")
    parser.add_argument("--summary-file", default="", help="write a one-line summary here (the status description)")
    args = parser.parse_args(argv)
    ok, msgs, summary = check(args.repo, args.base, args.head)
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
