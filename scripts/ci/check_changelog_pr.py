#!/usr/bin/env python3

from __future__ import annotations

import argparse
import fnmatch
import pathlib
import posixpath
import re
import subprocess
import sys
from typing import Iterable

# The classifier lives next to this script. Inserting the directory keeps the
# import working when this file runs as a script and when the tests import it
# as scripts.ci.check_changelog_pr.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import change_scope  # noqa: E402
import check_changelog_merge  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parents[2]
CHANGELOG = ROOT / "CHANGELOG.md"
# The repository the git commands read; --repo changes it (the tests use a scratch repository).
REPO = ROOT

RELEASE_PREFIXES = (
    "feat",
    "fix",
    "perf",
    "revert",
)

DEPENDENCY_UPDATE_PREFIXES = (
    "build(deps):",
    "build(deps-dev):",
)

# Subjects git writes when a branch is brought up to date with its base. They
# carry no intent of their own, so they must not decide how a pull request is
# classified: updating a dependency branch is not what makes it releasable.
MERGE_COMMIT_PREFIXES = (
    "merge branch ",
    "merge remote-tracking branch ",
    "merge pull request ",
)

# Manifests a dependency bump rewrites, matched by file name in any directory.
# Some of them (bench/visual/requirements.txt) are product for CI but a bump of
# them is still not a release.
DEPENDENCY_MANIFEST_PATTERNS = (
    "go.mod",
    "go.sum",
    "Dockerfile",
    "requirements*.txt",
    "requirements*.in",
    "package.json",
    "package-lock.json",
    "docker-compose*.yml",
)

RELEASE_METADATA_FILES = {
    "CHANGELOG.md",
    "README.md",
    "docs/observability.md",
    "charts/loki-vl-proxy/Chart.yaml",
}


def run_git(*args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def extract_unreleased_section(text: str) -> str:
    match = re.search(
        r"^## \[Unreleased\]\s*\n(?P<body>.*?)(?=^## \[|\Z)",
        text,
        re.MULTILINE | re.DOTALL,
    )
    if not match:
        return ""
    return match.group("body").strip()


def extract_bullet_points(text: str) -> set[str]:
    """Return every bullet-point line from a changelog block (normalised)."""
    return {line.strip() for line in text.splitlines() if line.strip().startswith("- ")}


def extract_version_sections(text: str) -> set[str]:
    """Return the set of versioned section headers present in the changelog."""
    return set(re.findall(r"^## \[\d+\.\d+\.\d+\].*$", text, re.MULTILINE))


def has_new_version_sections(head_text: str, base_text: str) -> bool:
    """True if head CHANGELOG contains version sections absent from base.

    Handles backport release metadata syncs where a patch version (e.g. [1.32.4])
    is added to the changelog while main has already moved to a newer minor (1.33.x).
    In that case [Unreleased] doesn't change, but a new version section is added.
    """
    return bool(extract_version_sections(head_text) - extract_version_sections(base_text))


def has_genuinely_new_unreleased_entries(head_unreleased: str, base_full_changelog: str) -> bool:
    """True only if [Unreleased] on HEAD has bullets absent from every section of BASE.

    Guards against stale feature branches whose [Unreleased] section still
    carries entries that were already released on main (e.g. moved to [1.15.0]).
    Comparing file-states at base vs head would pass in that case because the
    files differ, even though no new entry was added in this PR.
    """
    base_all_bullets = extract_bullet_points(base_full_changelog)
    head_new_bullets = extract_bullet_points(head_unreleased) - base_all_bullets
    return bool(head_new_bullets)


def has_meaningful_changelog_content(section: str) -> bool:
    if not section.strip():
        return False
    for line in section.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("### "):
            continue
        if stripped.startswith("- "):
            return True
        return True
    return False


def is_release_commit(subject: str) -> bool:
    lowered = subject.strip().lower()
    if "breaking change" in lowered:
        return True
    return any(
        lowered.startswith(prefix + ":") or lowered.startswith(prefix + "(")
        for prefix in RELEASE_PREFIXES
    )


def is_non_release_path(path: str) -> bool:
    """True when the path is not part of anything users receive."""
    return not change_scope.ships(path)


def is_dependency_manifest(path: str) -> bool:
    name = posixpath.basename(path)
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in DEPENDENCY_MANIFEST_PATTERNS)


def should_require_changelog(commits: Iterable[str], files: Iterable[str]) -> bool:
    """An entry is required only when something that ships changes.

    The files decide, whatever the subjects say: a "fix:" that only edits unit
    tests, the bench harness, the conformance registry or CI changes nothing
    users receive and needs no entry. Without any file to judge, a release
    commit subject is the only evidence left.
    """
    file_list = [f for f in files if f.strip()]
    if file_list:
        return any(change_scope.ships(f) for f in file_list)
    return any(is_release_commit(c) for c in commits if c.strip())


def is_merge_commit(subject: str) -> bool:
    lowered = subject.strip().lower()
    return any(lowered.startswith(prefix) for prefix in MERGE_COMMIT_PREFIXES)


def is_dependency_only_pr(commits: Iterable[str], files: Iterable[str]) -> bool:
    """True when every commit is a dependency bump and no app code changed."""
    commit_list = [c for c in commits if c.strip()]
    file_list = [f for f in files if f.strip()]
    if not commit_list or not file_list:
        return False
    subjects = [c for c in commit_list if not is_merge_commit(c)]
    if not subjects:
        return False
    all_dep_commits = all(
        any(c.strip().lower().startswith(p) for p in DEPENDENCY_UPDATE_PREFIXES)
        for c in subjects
    )
    if not all_dep_commits:
        return False
    return all(is_non_release_path(f) or is_dependency_manifest(f) for f in file_list)


def extract_released_sections(text: str) -> str:
    """Everything from the first released version heading down.

    A rebase across a release routinely drops a feature branch's entries into
    the version section that was cut while the branch was open, and git does it
    without a conflict when the section headings match, so nothing warns. The
    released history is immutable once published: comparing this slice against
    the base catches that silently.
    """
    match = re.search(r"^## \[\d[^\]]*\]", text, re.MULTILINE)
    if not match:
        return ""
    return text[match.start():]


def released_history_changed(head_text: str, fork_text: str) -> bool:
    """True when a version section that already existed was edited.

    Version sections the pull request adds are allowed: that is how the
    release bot materializes [Unreleased]. Every section that existed where
    the branch was cut must come through byte-identical.
    """
    def split(text: str) -> dict[str, str]:
        released = extract_released_sections(text)
        parts = re.split(r"(?m)^(?=## \[\d)", released)
        return {p.splitlines()[0]: p for p in parts if p.strip()}

    before, after = split(fork_text), split(head_text)
    return any(after.get(heading) != body for heading, body in before.items())


def is_changelog_history_fix(commits: Iterable[str]) -> bool:
    """True when the pull request deliberately edits released history."""
    subjects = [c for c in commits if c.strip() and not is_merge_commit(c)]
    if not subjects:
        return False
    return all(c.strip().lower().startswith("docs(changelog)") for c in subjects)


def is_release_metadata_sync(files: Iterable[str]) -> bool:
    file_list = [f for f in files if f.strip()]
    if not file_list or "CHANGELOG.md" not in file_list:
        return False
    return all(path in RELEASE_METADATA_FILES for path in file_list)


def merge_result_problem(repo: str, base: str, head: str, may_edit_history: bool) -> str | None:
    """Why the CHANGELOG of merging head into base is wrong, or None.

    The head alone is not what lands: the squash merge applies the pull
    request's changes to the current base, and when a release was cut since the
    branch was made, git moves the branch's [Unreleased] entries into that
    release's section without a conflict. So the merge result is judged too:
    it must not conflict in CHANGELOG.md, must leave every released section as
    the base has it (unless the pull request edits history on purpose), and must
    never file an entry under a version whose tag does not contain it, nor drop
    one the tag contains.
    """
    # Both texts unstripped, as git stores them: the last section keeps its newline.
    base_text = check_changelog_merge.cr.changelog_at(repo, base)
    text, _ = check_changelog_merge.merged_changelog(repo, base, head)
    if text is None:
        return ("changelog gate: CHANGELOG.md conflicts with the base. Update the branch and keep this pull "
                "request's entries under [Unreleased].")
    if not may_edit_history and released_history_changed(text, base_text):
        return ("changelog gate: merging this pull request into the base changes a released version section — "
                "a release was cut while the branch was open and the merge moves the entries into it. Update the "
                "branch and re-insert the entries under [Unreleased].")
    bad = check_changelog_merge.metadata_gate.misfiled(repo, base_text, text)
    if bad:
        listed = "; ".join(f"[{v}] ({why}): {check_changelog_merge.metadata_gate.first_line(e, 100)}"
                           for v, why, e in bad)
        return ("changelog gate: merging this pull request into the base files entries under a version whose tag "
                f"does not contain them: {listed}. Keep them under [Unreleased].")
    lost = check_changelog_merge.dropped(repo, base_text, text)
    if lost:
        listed = "; ".join(f"[{v}]: {check_changelog_merge.metadata_gate.first_line(e, 100)}" for v, e in lost)
        return ("changelog gate: merging this pull request into the base drops entries from a version whose tag "
                f"contains them: {listed}. A released section keeps every entry its tag shipped.")
    return None


def main() -> int:
    global REPO
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--repo", default=str(ROOT), help="the repository to read (default: this checkout)")
    args = parser.parse_args()
    REPO = pathlib.Path(args.repo)

    # Judge the pull request by its own changes. A two-dot diff against the
    # current base also lists every file the base changed after the branch was
    # cut, so a branch that is merely behind appears to change them.
    fork_point = run_git("merge-base", args.base, args.head).strip()
    files = run_git("diff", "--name-only", f"{fork_point}..{args.head}").splitlines()
    commits = run_git("log", "--pretty=format:%s", f"{args.base}..{args.head}").splitlines()

    base_text = run_git("show", f"{args.base}:CHANGELOG.md")
    # In PR workflows, checkout can point at the synthetic merge ref instead of
    # the PR head commit. Read changelog directly from --head to avoid false
    # negatives when base moved after the PR was opened.
    head_text = run_git("show", f"{args.head}:CHANGELOG.md")
    fork_text = run_git("show", f"{fork_point}:CHANGELOG.md")
    base_unreleased = extract_unreleased_section(base_text)
    head_unreleased = extract_unreleased_section(head_text)

    if is_dependency_only_pr(commits, files):
        print("changelog gate: skipped (dependency-only update)")
        return 0

    history_fix = is_changelog_history_fix(commits)
    metadata_sync = is_release_metadata_sync(files) and not history_fix

    if "CHANGELOG.md" in files:
        problem = merge_result_problem(str(REPO), args.base, args.head, history_fix or metadata_sync)
        if problem:
            print(problem, file=sys.stderr)
            return 1

    # A docs(changelog) history fix that touches only CHANGELOG.md is not a
    # release metadata sync: it may leave [Unreleased] as it is (#1935). The
    # merge result check above still holds it to the tags: it may move an
    # entry a tag lacks, never file one or drop one a tag contains.
    if metadata_sync:
        if head_unreleased.strip() == base_unreleased.strip():
            # Backport release: new version section added but [Unreleased] unchanged
            # (e.g. adding [1.32.4] while main is already at [1.33.x])
            if has_new_version_sections(head_text, base_text):
                print("changelog gate: ok (release metadata sync — backport version section added)")
                return 0
            print(
                "changelog gate: release metadata sync must materialize Unreleased into a version section or add a new version section",
                file=sys.stderr,
            )
            return 1
        print("changelog gate: ok (release metadata sync)")
        return 0

    if (
        "CHANGELOG.md" in files
        and not history_fix
        and released_history_changed(head_text, fork_text)
    ):
        print(
            "changelog gate: this pull request changes a released version section — "
            "entries belong under [Unreleased]. A rebase across a release moves them "
            "into the version that was cut while the branch was open, without a "
            "conflict. Rebuild CHANGELOG.md from the base and re-insert your entries "
            "under [Unreleased] (a deliberate history fix uses a docs(changelog) commit).",
            file=sys.stderr,
        )
        return 1

    if not should_require_changelog(commits, files):
        print("changelog gate: skipped (no releasable changes detected)")
        return 0

    if "CHANGELOG.md" not in files:
        print(
            "changelog gate: CHANGELOG.md must be updated for feature/fix/perf or release-impacting PRs",
            file=sys.stderr,
        )
        return 1

    if not has_meaningful_changelog_content(head_unreleased):
        print(
            "changelog gate: Unreleased section must contain at least one changelog entry",
            file=sys.stderr,
        )
        return 1

    if not has_genuinely_new_unreleased_entries(head_unreleased, base_text):
        print(
            "changelog gate: Unreleased section must contain entries not already present in a released version "
            "(stale feature branch entries carried over from before a release do not count)",
            file=sys.stderr,
        )
        return 1

    print("changelog gate: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
