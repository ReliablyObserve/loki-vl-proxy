#!/usr/bin/env python3
"""Fail a pull request whose description has no filled-in "Local proof" section.

The gate reads the description from PR_BODY, the author from PR_AUTHOR and the
draft state from PR_DRAFT. It checks that something was written, not what: the
reviewer judges the evidence. Drafts and the pull requests that automation opens
pass.

The description also carries one optional line, "Plan coverage growth: <registry case id>" (or "none ..."), that lets a
pull request grow the plan's delegated metric counts for an open or documented case. This script is its one strict
reader: `--print-growth-case` prints the case id (empty for none) for the conformance job, and the default mode fails a
malformed line, so a description edit is checked without a CI rerun. The conformance job itself does not run again on
an edit: after changing the line, re-run that job.
"""

from __future__ import annotations

import os
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / ".github" / "pull_request_template.md"

HEADING = "local proof"

# Logins that open generated pull requests: releases, scheduled reports, dependency updates.
AUTOMATION_AUTHORS = frozenset({"reliablyobserve-bot", "github-actions[bot]", "dependabot[bot]"})

# A line that says nothing on its own.
FILLER = re.compile(r"(?i)^(?:todo|tbd|n/?a|none|not applicable|pending|\.\.\.|@@\w+@@)?[.:]?$")
MARKER = re.compile(r"^(?:(?:[-*+>]|\d+\.)(?:\s+|$))?(?:\[[ xX]\](?:\s+|$))?")


def section(body: str) -> str | None:
    """The text under the "## Local proof" heading, or None without that heading.

    HTML comments do not count. A "## " line inside a code fence is not a heading.
    """
    body = re.sub(r"<!--.*?(?:-->|\Z)", "", body.replace("\r\n", "\n"), flags=re.DOTALL)
    found: list[str] | None = None
    inside = fenced = False
    for line in body.split("\n"):
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
        elif not fenced and re.match(r"#{1,2}\s", line):
            title = line.lstrip("#").strip().lower()
            inside = line.startswith("## ") and (title == HEADING or title.startswith(HEADING + " ("))
            if inside and found is None:
                found = []
            continue
        if inside:
            found.append(line)
    return None if found is None else "\n".join(found)


def content_lines(text: str) -> list[str]:
    lines = []
    for raw in text.split("\n"):
        line = MARKER.sub("", raw.strip()).strip()
        if line.startswith(("```", "~~~", "###")) or FILLER.match(line):
            continue
        lines.append(line)
    return lines


GROWTH_LINE = re.compile(r"^Plan coverage growth:(.*)$")
GROWTH_NONE = re.compile(r"(?i)^none(?:$|[\s(:.,;-])")
GROWTH_CASE = re.compile(r"[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_-]*)+")


class GrowthError(ValueError):
    """The "Plan coverage growth:" line is not one of the accepted forms."""


def growth_case(body: str) -> str:
    """The registry case id named by the "Plan coverage growth:" line, or "" for no growth.

    No line, or a value starting with "none", means no override. Otherwise the value must be exactly one case id
    (lower-case segments joined by "/"). A second line, or any other value, raises GrowthError: the id reaches a
    command line, so nothing else may pass. HTML comments and code fences do not count, as in section().
    """
    body = re.sub(r"<!--.*?(?:-->|\Z)", "", body.replace("\r\n", "\n"), flags=re.DOTALL)
    values: list[str] = []
    fenced = False
    for line in body.split("\n"):
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
            continue
        if fenced:
            continue
        found = GROWTH_LINE.match(MARKER.sub("", line.strip()).strip())
        if found:
            values.append(found.group(1).strip())
    if not values:
        return ""
    if len(values) > 1:
        raise GrowthError('more than one "Plan coverage growth:" line')
    value = values[0]
    if GROWTH_NONE.match(value):
        return ""
    if not GROWTH_CASE.fullmatch(value):
        raise GrowthError(
            f'"Plan coverage growth:" must be "none" or one registry case id such as semantics/some-open-case, got {value[:80]!r}'
        )
    return value


def problem(body: str, template: str) -> str | None:
    """Why the description fails the gate, or None when it passes."""
    text = section(body)
    if text is None:
        return 'the description has no "## Local proof" section'
    placeholders = set(content_lines(section(template) or ""))
    if all(line in placeholders for line in content_lines(text)):
        return 'the "## Local proof" section is empty or still holds only the template text'
    return None


def main() -> int:
    if "--print-growth-case" in sys.argv[1:]:
        try:
            print(growth_case(os.environ.get("PR_BODY", "")))
        except GrowthError as err:
            print(f"plan coverage growth: {err}", file=sys.stderr)
            return 2
        return 0
    if os.environ.get("PR_DRAFT", "").lower() == "true":
        print("local proof gate: skipped (draft; it runs when the pull request is ready for review)")
        return 0
    author = os.environ.get("PR_AUTHOR", "")
    if author in AUTOMATION_AUTHORS:
        print(f"local proof gate: skipped (opened by {author})")
        return 0
    try:
        growth_case(os.environ.get("PR_BODY", ""))
    except GrowthError as err:
        print(f"local proof gate: {err}. Fix the line, then save the description.", file=sys.stderr)
        return 1
    why = problem(os.environ.get("PR_BODY", ""), TEMPLATE.read_text(encoding="utf-8"))
    if why:
        print(
            f"local proof gate: {why}. Add the evidence from your own build and test of the branch "
            '(see "Local proof in the pull request before CI" in AGENTS.md), then save the description.',
            file=sys.stderr,
        )
        return 1
    print("local proof gate: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
