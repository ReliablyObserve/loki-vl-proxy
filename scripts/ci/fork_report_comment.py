#!/usr/bin/env python3
"""Publish the Perf A/B and Visual smoke report of a pull request from a fork.

A pull request from a fork runs with a read-only token, so its own workflow run cannot
comment. This script runs from the `workflow_run` workflow `fork-pr-report-comments.yaml`, in the
context of the base repository with the default branch's code, and posts or updates ONE sticky
comment per kind from the report artifact the fork's run already built.

  fork_report_comment.py                       publish (reads the workflow_run event payload)
  fork_report_comment.py --dry-run --kind perf --artifact-zip F --repo O/N --pr 1 --run-id 2 \\
      --head-sha SHA --out FILE                render the comment of a downloaded artifact; no network

The artifact is untrusted data written by code the fork's author controls:
  - nothing from it is executed, imported or extracted by path: one fixed member name is read
    into memory with a size cap (perf: comment.md; visual: five JSON files, parsed as JSON
    and handed to bench/visual/visual_comment.py of this checkout, which escapes every string);
  - the perf markdown is neutralised (neutralise): no mentions, no cross references, no
    images or links outside this repository, only <details>, <summary>, <sub>, <i> and <b> as HTML, no hidden
    comments, no control or bidirectional characters, capped length;
  - the pull request number comes from the event payload or an API lookup restricted to this
    repository (exactly one open pull request whose head is the run's head commit in the run's
    head repository), and the comment is only written while that head is still the run's;
  - nothing from the artifact, the branch name or the title reaches a shell, GITHUB_ENV or an
    output; the comment carries only the neutralised report plus text built here from integers.
The marker, the bot author and the one comment per kind are the same as in the same-repository
steps, which never run for a fork (and this script refuses a same-repository run): no duplicates.
"""
import argparse
import io
import os
import re
import subprocess
import sys
import tempfile
import unicodedata
import urllib.parse
import zipfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pr_evidence import GitHub, strict_json  # noqa: E402  (trusted code of the default branch)

MAX_ZIP = 32 * 1024 * 1024
MAX_MARKDOWN = 256 * 1024
MAX_VISUAL_JSON = 8 * 1024 * 1024
MAX_COMMENT = 60000
BOT = "github-actions[bot]"
ZWSP = "​"

KINDS = {
    "perf": {
        "workflow": "Perf A/B", "path": ".github/workflows/perf-ab.yaml", "artifact": "perf-ab-smoke",
        "marker": "<!-- perf-ab-smoke -->", "title": "Performance A/B",
    },
    "visual": {
        "workflow": "Visual smoke", "path": ".github/workflows/visual-smoke.yaml", "artifact": "visual-montage",
        "marker": "<!-- visual-smoke -->", "title": "Visual smoke",
    },
}
# The visual renderer's inputs: a name and the JSON type it must have.
VISUAL_FILES = {"plan.json": dict, "meta.json": dict, "compare.json": list, "pixeldiff.json": dict, "error.json": dict}
VISUAL_LABEL = "visual-change-expected"
ALLOWED_TAG = re.compile(r"<(?!(?:/?(?:summary|sub|i|b)|/details|details(?: open)?)>)")
SHA = re.compile(r"[0-9a-f]{40}")


class Refused(Exception):
    """The report is not published, with a reason that is safe to print."""


SAFE_DEST = re.compile(r"[A-Za-z0-9._~:/?#&=%+,;-]*")
SAFE_PATH = re.compile(r"actions/runs/\d+(?:/(?:attempts/\d+|artifacts/\d+|job/\d+))?(?:#artifacts)?|tree/pr-visuals(?:/pr-\d+)?/?")


def drop_comments(text):
    """Remove every <!-- ... --> in one linear pass; an unclosed one stays and is made inert later."""
    out, i = [], 0
    while True:
        start = text.find("<!--", i)
        if start < 0:
            out.append(text[i:])
            return "".join(out)
        end = text.find("-->", start + 4)
        if end < 0:
            out.append(text[i:])
            return "".join(out)
        out.append(text[i:start])
        i = end + 3


def allowed_url(url, base):
    """The only addresses of this repository the trusted generators write (a run and its artifacts, the pr-visuals folder),
    spelled plainly: no issue, pull request or commit page (they create cross-reference events), no path climbing,
    no encoded dots or slashes."""
    low = url.lower()
    if not low.startswith(base) or SAFE_DEST.fullmatch(url) is None or ".." in low or "%2e" in low or "%2f" in low:
        return False
    return SAFE_PATH.fullmatch(low[len(base):]) is not None


def neutralise(text, repo):
    """Make attacker-written markdown safe to post: see the module text for what stays."""
    base = "https://github.com/" + repo.lower() + "/"
    text = text.replace("\r\n", "\n").replace("\r", "\n").lstrip("\ufeff")
    # Control, format (bidirectional, zero width), private-use and line/paragraph separator characters.
    text = "".join(c for c in text if c in "\n\t" or unicodedata.category(c) not in {"Cc", "Cf", "Co", "Cs", "Zl", "Zp"})
    text = drop_comments(text)  # hidden text, including any marker of the author's
    # An entity can spell "@", "#", ":" or "[": only the ones the trusted renderers emit stay.
    text = re.sub(r"&(?!(?:lt|gt|amp|quot|#x27);)", "&amp;", text)
    kept = []

    def keep(url):
        kept.append(url)
        return len(kept) - 1

    def link(match):
        bang, label, dest = match.group(1), match.group(2), match.group(3)
        if not bang and allowed_url(dest, base):
            return f"\ue001{keep(dest)}\ue002{label}\ue003{len(kept) - 1}\ue004"
        return label
    text = re.sub(r"(!?)\[([^\]\n]{0,500})\]\([ \t]*<?([^)\s>]*)>?[^)\n]*\)", link, text)

    def bare(match):
        return f"\ue005{keep(match.group(0))}\ue006" if allowed_url(match.group(0), base) else "(link removed)"
    # No word boundary: the autolinker reads the letters before "://" or "www." whatever precedes them ("_", digits, accents).
    text = re.sub(r"(?i)(?:[a-z][a-z0-9+.-]{1,20}://|www\.)[^\s<>\]\)\ue001-\ue006]*", bare, text)
    # Whatever is left must not autolink either: the kept addresses are placeholders until the very end.
    text = text.replace("://", ":" + ZWSP + "//")
    text = re.sub(r"(?i)www\.", lambda m: m.group(0)[:3] + ZWSP + ".", text)
    text = ALLOWED_TAG.sub("\uff1c", text)  # a full-width "<": inert, and still readable in a code span
    text = re.sub(r"@(?=[A-Za-z0-9_-])", "@" + ZWSP, text)  # no notification, no mailto
    text = re.sub(r"#(?=\d)", "#" + ZWSP, text)  # no cross reference event on another issue
    text = re.sub(r"(?i)\bGH-(?=\d)", "GH-" + ZWSP, text)
    # No reference link can form without a bracket: every one left is an entity.
    # A backslash before one would turn its entity into literal text ("&#93;" then reads as a "#93" reference).
    text = re.sub(r"\\+(?=[\[\]&])", "", text)
    text = text.replace("[", "&#91;").replace("]", "&#93;")
    # Restore with independent linear substitutions: placeholders only ever come from this function.
    text = re.sub("\ue001(\\d+)\ue002", "[", text)
    text = re.sub("\ue003(\\d+)\ue004", lambda m: f"]({kept[int(m.group(1))]})", text)
    text = re.sub("\ue005(\\d+)\ue006", lambda m: kept[int(m.group(1))], text)
    return text


CODE_SPAN = re.compile(r"`[^`\n]*`")
CUT_NOTE = "\n\n_The report was cut to fit the comment limit; the run has all of it._\n"


def unclosed(text):
    """<details> left open, counting only real tags: a tag inside a code span is text."""
    plain = CODE_SPAN.sub("", text)
    return max(0, len(re.findall(r"<details[ >]", plain)) - plain.count("</details>"))


def cap(text, limit):
    """At most `limit` characters, cut at a line boundary, with every <details> the cut left open closed."""
    closer = "</details>\n"
    budget = limit
    if unclosed(text) > 20:  # absurd nesting: no closer list could be bounded, so make the tags inert
        text = text.replace("<details", "\uff1cdetails").replace("</details>", "\uff1c/details>")
    for _ in range(8):
        cut = text
        if len(text) > budget:
            cut = text[:max(0, budget - len(CUT_NOTE))].rsplit("\n", 1)[0] + CUT_NOTE
        n = unclosed(cut)
        if len(cut) + n * len(closer) <= limit:
            return cut + closer * n
        budget -= n * len(closer)
    # Pathological nesting: make every tag inert instead of closing thousands of them.
    return cut.replace("<details", "\uff1cdetails").replace("</details>", "\uff1c/details>")[:limit]


def read_member(raw, name, limit):
    """One root-level member by its exact name, bounded, or None. Nothing is extracted to disk."""
    if len(raw) > MAX_ZIP:
        raise Refused("artifact exceeds the size limit")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            infos = archive.infolist()
            if len(infos) > 5000:
                raise Refused("too many archive entries")
            found = [i for i in infos if i.filename == name]
            if len(found) > 1:
                raise Refused(f"duplicate {name}")
            if not found:
                return None
            if found[0].file_size > limit:
                raise Refused(f"{name} exceeds the size limit")
            with archive.open(found[0]) as stream:
                data = stream.read(limit + 1)
    except Refused:
        raise
    except Exception as exc:  # noqa: BLE001 - bad zip, encrypted member, unsupported method, corrupt stream
        raise Refused(f"artifact cannot be read ({type(exc).__name__})") from exc
    if len(data) > limit:
        raise Refused(f"{name} exceeds the size limit")
    return data


def perf_body(raw, kind):
    data = read_member(raw, "comment.md", MAX_MARKDOWN)
    if data is None:
        raise Refused("comment.md missing")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Refused("comment.md is not UTF-8") from exc
    head = text.lstrip("﻿ \n\t")
    if not head.startswith(kind["marker"]) or not re.match(r"\s*### \S", head[len(kind["marker"]):]):
        raise Refused("comment.md is not a performance report")
    return head[len(kind["marker"]):]


def visual_body(raw, repo, pr, run_url, artifact_url, expected, renderer_root):
    """Render with the trusted bench/visual/visual_comment.py of this checkout from validated JSON only."""
    plan = None
    with tempfile.TemporaryDirectory() as scratch:
        data_dir = Path(scratch, "data")
        data_dir.mkdir(mode=0o700)
        for name, kind in VISUAL_FILES.items():
            blob = read_member(raw, name, MAX_VISUAL_JSON)
            if blob is None:
                continue
            try:
                value = strict_json(blob.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError) as exc:
                raise Refused(f"{name} is not JSON") from exc
            if not isinstance(value, kind):
                raise Refused(f"{name} has an unexpected shape")
            if name == "plan.json":
                plan = value
            (data_dir / name).write_bytes(blob)
        if plan is None:
            raise Refused("plan.json missing")
        renderer = Path(renderer_root, "bench/visual/visual_comment.py")
        if not renderer.is_file():
            raise Refused("no renderer on the default branch")
        md = Path(scratch, "comment.md")
        args = [sys.executable, str(renderer), "--out", str(data_dir), "--mode", "artifact", "--repo", repo, "--pr", str(pr),
                "--run-url", run_url, "--artifact-url", artifact_url, "--md", str(md), "--verdict", str(Path(scratch, "verdict.json"))]
        if expected:
            args.append("--expected-change")
        # The renderer never sees the token.
        env = {k: v for k, v in os.environ.items() if k in {"PATH", "HOME", "LANG", "LC_ALL", "SYSTEMROOT"}}
        done = subprocess.run(args, cwd=renderer_root, env=env, capture_output=True, timeout=120, check=False)
        if done.returncode != 0 or not md.is_file():
            raise Refused("the renderer failed")
        text = md.read_text(encoding="utf-8")
    return text, plan.get("run") is not False


def compose(kind, body, repo, run_id, head_sha):
    url = f"https://github.com/{repo}/actions/runs/{run_id}"
    banner = (f"> This pull request comes from a fork. The report below was built by the fork's own run of `{kind['workflow']}` "
              f"for `{head_sha[:10]}` and published here by a separate workflow that runs no code from the pull request. "
              f"The check status of the run decides the gate.\n")
    footer = f"\n\n[The run and its artifacts]({url}#artifacts)\n"
    inner = cap(body.strip("\n"), MAX_COMMENT - len(kind["marker"]) - len(banner) - len(footer) - 200)
    return f"{kind['marker']}\n{banner}\n{inner}{footer}"


def fixed(kind, run_id, head_sha, repo):
    url = f"https://github.com/{repo}/actions/runs/{run_id}"
    return (f"{kind['marker']}\n### ⚠️ {kind['title']}: no report to show\n\nThe run for `{head_sha[:10]}` ({url}) "
            f"did not leave a report this workflow could read, so nothing from it is shown here. Its job summary and "
            f"artifacts have what was measured.\n")


def same_repo(a, b):
    return (a or "").lower() == (b or "").lower()


def resolve_pr(api, run, repo):
    """The one open fork pull request of this run, or Refused."""
    head_repo = (run.get("head_repository") or {}).get("full_name")
    if not head_repo or same_repo(head_repo, repo):
        raise Refused("not a fork run")
    head_sha = run.get("head_sha", "")
    if not SHA.fullmatch(head_sha):
        raise Refused("invalid head commit")
    # Whatever the payload names is verified against this repository's own pull request below.
    numbers = [p["number"] for p in run.get("pull_requests") or [] if isinstance(p.get("number"), int)]
    if not numbers:
        owner = head_repo.split("/", 1)[0]
        query = urllib.parse.quote(f"{owner}:{run.get('head_branch', '')}", safe="")
        candidates = api.pages(f"pulls?state=open&head={query}")
        numbers = [p["number"] for p in candidates
                   if p["head"]["sha"] == head_sha and same_repo((p["head"].get("repo") or {}).get("full_name"), head_repo)
                   and same_repo(p["base"]["repo"]["full_name"], repo)]
    numbers = sorted(set(numbers))
    if not numbers:
        raise Refused("no open pull request has this run's head commit")
    if len(numbers) > 1:
        raise Refused("more than one pull request matches this run")
    pr = api.request(f"pulls/{numbers[0]}")
    if (pr["state"] != "open" or pr["head"]["sha"] != head_sha or not same_repo(pr["base"]["repo"]["full_name"], repo)
            or not same_repo((pr["head"].get("repo") or {}).get("full_name"), head_repo)):
        raise Refused("the pull request no longer matches this run")
    return pr


def find_artifact(api, run, name):
    run_id = int(run["id"])
    started = run.get("run_started_at") or ""
    found = [a for a in api.pages(f"actions/runs/{run_id}/artifacts", "artifacts")
             if a["name"] == name and not a.get("expired") and a.get("created_at", "") >= started]
    return max(found, key=lambda a: a["id"], default=None)


def upsert(api, pr, run, kind, body, create):
    # Recheck right before writing: a newer commit has its own run and its own comment.
    current = api.request(f"pulls/{pr['number']}")
    if current["state"] != "open" or current["head"]["sha"] != run["head_sha"]:
        print("::notice::the pull request moved on; nothing written")
        return False
    comments = api.pages(f"issues/{pr['number']}/comments")
    existing = next((c for c in comments if c.get("user", {}).get("login") == BOT and (c.get("body") or "").startswith(kind["marker"])), None)
    if existing:
        api.request(f"issues/comments/{int(existing['id'])}", {"body": body}, "PATCH")
    elif create:
        api.request(f"issues/{pr['number']}/comments", {"body": body}, "POST")
    else:
        print("::notice::no report and no earlier comment; nothing written")
        return False
    return True


def run_kind(run):
    path = run.get("path") or ""
    return next((k for k in KINDS.values() if k["workflow"] == run.get("name") and (path == k["path"] or path.startswith(k["path"] + "@"))), None)


def publish(api, run, repo, renderer_root):
    kind = run_kind(run)
    if kind is None or run.get("event") != "pull_request":
        raise Refused("not a pull request run of a report workflow")
    if run.get("conclusion") not in {"success", "failure"}:
        raise Refused(f"run {run.get('conclusion')}: nothing to report")
    if not same_repo((run.get("repository") or {}).get("full_name"), repo):
        raise Refused("run of another repository")
    pr = resolve_pr(api, run, repo)
    run_id, head_sha = int(run["id"]), run["head_sha"]
    artifact = find_artifact(api, run, kind["artifact"])
    create = True
    try:
        if artifact is None:
            raise Refused("no report artifact")
        if artifact.get("size_in_bytes", 0) > MAX_ZIP:
            raise Refused("artifact exceeds the download limit")
        raw = api.request(f"actions/artifacts/{int(artifact['id'])}/zip", binary=True)
        if kind is KINDS["perf"]:
            body = compose(kind, neutralise(perf_body(raw, kind), repo), repo, run_id, head_sha)
        else:
            url = f"https://github.com/{repo}/actions/runs/{run_id}"
            labels = {label.get("name") for label in pr.get("labels") or []}
            text, create = visual_body(raw, repo, pr["number"], url, f"{url}/artifacts/{int(artifact['id'])}",
                                       VISUAL_LABEL in labels, renderer_root)
            body = compose(kind, neutralise(text, repo), repo, run_id, head_sha)
    except Exception as exc:  # noqa: BLE001 - whatever goes wrong with untrusted data or the download is one outcome
        print(f"::warning::the {kind['title']} report was not used: {exc if isinstance(exc, Refused) else type(exc).__name__}")
        if run.get("conclusion") == "success":
            # A successful run with nothing to show is a change the gate skipped: no comment, and no edit of an earlier one.
            print("::notice::successful run without a usable report; nothing written")
            return
        body = fixed(kind, run_id, head_sha, repo)
    upsert(api, pr, run, kind, body, create)


def dry_run(args):
    kind = KINDS[args.kind]
    raw = Path(args.artifact_zip).read_bytes()
    repo = args.repo
    if args.kind == "perf":
        text = perf_body(raw, kind)
        body = compose(kind, neutralise(text, repo), repo, args.run_id, args.head_sha)
    else:
        url = f"https://github.com/{repo}/actions/runs/{args.run_id}"
        text, _ = visual_body(raw, repo, args.pr, url, url + "/artifacts/0", False, args.renderer_root)
        body = compose(kind, neutralise(text, repo), repo, args.run_id, args.head_sha)
    Path(args.out).write_text(body, encoding="utf-8")
    print(f"wrote {len(body)} characters to {args.out}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--kind", choices=sorted(KINDS))
    parser.add_argument("--artifact-zip")
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--pr", type=int, default=0)
    parser.add_argument("--run-id", type=int, default=0)
    parser.add_argument("--head-sha", default="0" * 40)
    parser.add_argument("--out")
    parser.add_argument("--renderer-root", default=str(Path(__file__).resolve().parents[2]))
    args = parser.parse_args()
    if args.dry_run:
        dry_run(args)
        return 0
    repo = os.environ["GITHUB_REPOSITORY"]
    event = strict_json(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    api = GitHub(repo, os.environ["GITHUB_TOKEN"])
    try:
        publish(api, event["workflow_run"], repo, args.renderer_root)
    except Refused as exc:
        # Ambiguity is a failure to look at; everything else is a quiet no-op.
        level = "error" if "more than one" in str(exc) else "notice"
        print(f"::{level}::{exc}")
        return 1 if level == "error" else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
