#!/usr/bin/env python3
"""The generated files the regenerate bot owns, and how a change to them is read.

Most generated files hold counts over the whole registry, the evidence and the
reports (the census, the ranked parity gaps, the quality summary of README.md):
almost every pull request moves them, so two open pull requests that both
commit them conflict whenever either merges. Pull requests do not commit them.
The regenerate bot (.github/workflows/regenerate-generated.yaml: scripts/ci/regenerate_generated.py writes
them, test/releasebot keeps the pull request) brings main back in step after
each merge, through one rolling pull request (bot/regenerate-generated).

OWNED lists them: a whole file (section None), or the part of a hand-written
file between `<!-- <section>:start -->` and `<!-- <section>:end -->`. Every
entry is written by a generator of the conformance gate (check_conformance.py
REPORTS) or by conformance/scripts/wire.py. The generated files the tests and
gates of a pull request read (the proxy's error sites, the VictoriaLogs
surface, the AST links) are not owned: a pull
request that changes their sources still commits them, and the gate keeps
failing when they are stale.

  owned_view(path, text)     the owned part of a file's text, or None
  owned_edits(paths, read)   the owned parts a change edits
"""

from __future__ import annotations

# (path, section). Section None is the whole file.
OWNED = (
    ("conformance/registry/generated/census.json", None),
    ("conformance/registry/generated/matrix-link.json", None),
    ("conformance/registry/generated/wiring.json", None),
    ("conformance/reports/census.md", None),
    ("conformance/reports/compatibility-matrix.md", None),
    ("conformance/reports/coverage-map.md", None),
    ("conformance/reports/gaps.md", None),
    ("conformance/reports/parity-gaps.md", None),
    ("conformance/reports/performance.md", None),
    ("conformance/reports/roadmap.md", None),
    ("conformance/reports/translation-map.md", None),
    ("docs/compatibility-coverage.md", None),
    ("website/src/data/quality-vs-loki.json", None),
    ("README.md", "quality-summary"),
    ("README.md", "translation-overhead"),
    ("README.md", "resource-comparison"),
    ("docs/real-window-compatibility-gaps.md", "quality-summary"),
    ("docs/benchmarks.md", "resource-comparison"),
    ("docs/api-reference.md", "api-status"),
    ("docs/compatibility-loki.md", "api-status"),
    ("docs/KNOWN_ISSUES.md", "api-status"),
    ("docs/roadmap.md", "api-status"),
)

# The generated files a pull request still commits: its own tests and gates read them.
STRICT = (
    "conformance/registry/generated/vl/logsql-surface.json",
    "conformance/registry/generated/ast-links.json",
    "conformance/registry/generated/proxy/errors.json",
)

# The (generator, flag) of check_conformance.REPORTS that writes a section.
SECTION_WRITERS = {
    ("perf_evidence.py", "--quality-summary"): "quality-summary",
    ("translation_overhead.py", "--readme"): "translation-overhead",
    ("resource_comparison.py", "--readme"): "resource-comparison",
    ("resource_comparison.py", "--docs"): "resource-comparison",
    ("coverage_map.py", "--api-status"): "api-status",
}

BOT_BRANCH = "bot/regenerate-generated"
# Logins whose same-repository pull requests may commit owned files: the bot token's account
# (the regenerate, release metadata, daily report and parity refresh pull requests) and the
# workflow token's, used when the bot token is not configured.
BOT_AUTHORS = frozenset({"reliablyobserve-bot", "github-actions[bot]", "app/github-actions"})


def owned_paths():
    return sorted({path for path, _ in OWNED})


def sections(path):
    """The owned sections of a path: [None] for a whole file, [] when it is not owned."""
    return [section for owned, section in OWNED if owned == path]


def is_owned(path):
    return bool(sections(path))


def whole_files():
    return sorted(path for path, section in OWNED if section is None)


def section_text(text, name):
    """The text between the start and end markers of `name`, or None without exactly one pair."""
    start, end = f"<!-- {name}:start -->", f"<!-- {name}:end -->"
    if text.count(start) != 1 or text.count(end) != 1:
        return None
    head, _, rest = text.partition(start)
    inner, _, _ = rest.partition(end)
    return inner


def owned_view(path, text):
    """The owned part of `text` (the file at `path`): the whole text, or its owned sections joined.

    None when the path is not owned or the text is missing. A mixed file whose markers are missing or
    repeated is read whole, so an edit of the markers themselves counts too.
    """
    names = sections(path)
    if not names or text is None:
        return None
    if names == [None]:
        return text
    parts = []
    for name in names:
        inner = section_text(text, name)
        if inner is None:
            return text
        parts.append(f"{name}\n{inner}")
    return "\n".join(parts)


def owned_edits(paths, read_pair):
    """[(path, section)] of the owned parts a change edits.

    read_pair(path) -> (base text, head text), either None when the file is missing on that side.
    """
    edits = []
    for path in sorted(set(paths)):
        names = sections(path)
        if not names:
            continue
        base, head = read_pair(path)
        if base is None or head is None:
            edits.append((path, names[0]))
            continue
        if names == [None]:
            if base != head:
                edits.append((path, None))
            continue
        for name in names:
            before, after = section_text(base, name), section_text(head, name)
            if before is None or after is None:
                if base != head:
                    edits.append((path, name))
            elif before != after:
                edits.append((path, name))
    return edits


def committed_copy_problems(path, section, committed, regenerated):
    """Problems of a committed generated file or section against what its generator writes now.

    For the tests that hold a committed copy to its generator. A file or section the regenerate bot owns is not
    committed by pull requests, so it may lag: only the generator's output is checked (the markers stay one pair,
    and nothing outside the section moves). Anything else must equal the generator's output.
    """
    owned = section in sections(path) if section is not None else sections(path) == [None]
    if not owned:
        return [] if regenerated == committed else [f"{path} is stale"]
    if section is None:
        return []
    problems = []
    start, end = f"<!-- {section}:start -->", f"<!-- {section}:end -->"
    for text, name in ((committed, "committed"), (regenerated, "regenerated")):
        if text.count(start) != 1 or text.count(end) != 1:
            problems.append(f"{path}: the {name} text does not hold one pair of {section} markers")
    if problems:
        return problems
    before = committed[:committed.index(start)], committed[committed.index(end):]
    after = regenerated[:regenerated.index(start)], regenerated[regenerated.index(end):]
    if before != after:
        problems.append(f"{path}: regenerating the {section} section changed text outside its markers")
    return problems


def report_owned(script, target, flag):
    """True when a check_conformance.REPORTS entry writes an owned file or section."""
    names = sections(target)
    if not names:
        return False
    if names == [None]:
        return True
    return SECTION_WRITERS.get((script, flag)) in names
