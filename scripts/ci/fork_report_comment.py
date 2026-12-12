#!/usr/bin/env python3
"""Publish the Perf A/B and Visual smoke result of a pull request from a fork.

A pull request from a fork runs with a read-only token, so its own workflow run cannot
comment. This script runs from the `workflow_run` workflow `fork-pr-report-comments.yaml`, in the
context of the base repository with the default branch's code, and posts or updates ONE sticky
comment per kind on the fork's pull request.

  fork_report_comment.py                       publish (reads the workflow_run event payload)
  fork_report_comment.py --dry-run --kind perf --artifact-zip F --repo O/N --run-id 2 \\
      --head-sha SHA --out FILE                compose the comment of a downloaded artifact; no network

No text of the fork's artifact ever reaches the comment. The artifact is untrusted data written by
code the fork's author controls; fixed JSON members (perf: verdict.json and meta.json of
`perf-ab-smoke`; visual: verdict.json of `visual-quality-evidence`) are read into memory with a size
cap and parsed as JSON, and the comment is composed here, from VALIDATED VALUES only:
  - integers inside a bound (counts), booleans, and members of a fixed list of words (a mode, a
    profile name, a time range spelled like 6h); a free-text field is never read, only counted;
  - the pass or fail word is the conclusion of the run in the event payload. The run is the pull
    request's own copy of the workflow and its scripts, so that conclusion and every value are what
    the fork's run reported: checked for type and range, NOT verified. A maintainer confirms a result
    from a run of trusted code;
  - the only link is the run of this repository, built from the run id (an integer) of the event.
A field that is present but does not validate is left out and the comment says so; when nothing
validates the comment is a fixed text, and a run that left no report replaces an earlier comment of
this kind with that fixed text (no comment is created for a successful run), so an old table never stands. The pull request is the one open pull request whose head is the run's head
commit in the run's head repository (an API lookup restricted to this repository when the payload
names none), re-read right before the write. The same-repository steps never run for a fork and this
script refuses a same-repository run: no duplicates.
"""
import argparse
import io
import os
import re
import sys
import urllib.parse
import zipfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pr_evidence import GitHub, strict_json  # noqa: E402  (trusted code of the default branch)

MAX_ZIP = 32 * 1024 * 1024
MAX_JSON = 2 * 1024 * 1024
BOT = "github-actions[bot]"

KINDS = {
    "perf": {
        "workflow": "Perf A/B", "path": ".github/workflows/perf-ab.yaml", "artifact": "perf-ab-smoke",
        "marker": "<!-- perf-ab-smoke -->", "title": "Performance A/B",
    },
    "visual": {
        "workflow": "Visual smoke", "path": ".github/workflows/visual-smoke.yaml", "artifact": "visual-quality-evidence",
        "marker": "<!-- visual-smoke -->", "title": "Visual smoke",
    },
}
SHA = re.compile(r"[0-9a-f]{40}")
RANGE = re.compile(r"[1-9][0-9]{0,2}[mhd]")
MAX_COUNT = 10_000_000
# The words a verdict may carry, with the text this script shows for each.
CLASSES = {"same": "same as the base", "faster": "faster", "slower": "slower", "broken": "broken", "fixed": "fixed", "n/a": "not comparable"}
PROFILES = ("aligned", "loki-defaults")
MODES = ("warn", "fail")


class Refused(Exception):
    """The report is not published, with a reason that is safe to print."""


ABSENT = object()


def nat(value, high=MAX_COUNT):
    """An integer in [0, high], or None. A bool, a float or a string is not one; ABSENT stays ABSENT."""
    if value is ABSENT:
        return ABSENT
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= high else None


def flag(value):
    return value if isinstance(value, bool) else None


def section(value, key):
    """A JSON object member that is itself an object, or an empty one."""
    inner = value.get(key) if isinstance(value, dict) else None
    return inner if isinstance(inner, dict) else {}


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


def read_json(raw, name):
    """One JSON object member of the archive, or None when it is missing."""
    blob = read_member(raw, name, MAX_JSON)
    if blob is None:
        return None
    try:
        value = strict_json(blob.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise Refused(f"{name} is not JSON") from exc
    if not isinstance(value, dict):
        raise Refused(f"{name} is not a JSON object")
    return value


def length(value):
    """The number of items of a list (its text is never read), ABSENT when the key is missing, None for anything else."""
    return ABSENT if value is ABSENT else nat(len(value)) if isinstance(value, list) else None


class Values:
    """The lines of the comment and whether any value had to be left out."""

    def __init__(self):
        self.lines, self.left_out = [], False

    def fields(self, label, items):
        """'label: name value, ...' for the (name, value) pairs that validated; a None counts as left out."""
        items = [(name, value) for name, value in items if value is not ABSENT]  # a key the run did not write is not an error
        shown = [f"{name} {value}".strip() for name, value in items if value is not None]
        self.left_out |= len(shown) < len(items)
        if shown:
            self.lines.append(f"- {label}: " + ", ".join(shown))

    def text(self, label, words, present=True):
        if not present:  # a key the run did not write is not an error
            return
        self.left_out |= not words
        if words:
            self.lines.append(f"- {label}: " + ", ".join(words))


def perf_values(raw):
    verdict = read_json(raw, "verdict.json")
    if verdict is None:
        raise Refused("verdict.json missing")
    meta = read_json(raw, "meta.json") or {}
    counts, over, proof, profiles = (section(verdict, k) for k in ("counts", "over_2x", "runtime_proof", "profiles"))
    out = Values()
    out.fields("Rows compared (shape and range)", [("", nat(verdict.get("rows", ABSENT)))])
    out.fields("Against the base", [(CLASSES[k], nat(counts.get(k, ABSENT))) for k in CLASSES])
    out.fields("Differences from Loki", [("new", nat(verdict.get("new_differences", ABSENT))), ("already on the base", nat(verdict.get("preexisting_differences", ABSENT)))])
    mode = over.get("mode") if over.get("mode") in MODES else None
    out.fields("Above 2x Loki" + (f" ({mode} mode)" if mode else ""),
               [(n, nat(over.get(k, ABSENT))) for n, k in (("new", "new"), ("worsened", "worsened"), ("known", "known"), ("cleared", "cleared"),
                                                   ("locked", "locked"), ("lost below Loki", "lost_below"))])
    if flag(proof.get("required")) is True:
        done, problems = flag(proof.get("complete")), nat(proof.get("problems", ABSENT))
        out.text("Required runtime proof", ([] if done is None else ["complete" if done else "incomplete"])
                 + ([f"{problems} problems"] if isinstance(problems, int) else []), "complete" in proof or "problems" in proof)
    out.text("Loki profiles run", [p for p in PROFILES if flag(section(profiles, p).get("ran")) is True], "profiles" in verdict)
    ranges = meta.get("ranges")
    out.text("Ranges", ranges if isinstance(ranges, list) and 0 < len(ranges) <= 12 and all(isinstance(r, str) and RANGE.fullmatch(r) for r in ranges) else [],
             "ranges" in meta)
    out.fields("Runs per measurement", [("", nat(meta.get("runs", ABSENT), 1000))])
    return out


def visual_values(raw):
    verdict = read_json(raw, "verdict.json")
    if verdict is None:
        raise Refused("verdict.json missing")
    proof = section(verdict, "runtime_proof")
    failures, missing = verdict.get("failures", ABSENT), verdict.get("missing", ABSENT)
    out = Values()
    out.fields("Captures", [(n, nat(verdict.get(k, ABSENT))) for n, k in (("compared", "captures"), ("improved", "improved"), ("warnings", "warnings"), ("expected", "expected"))])
    out.fields("Gate findings", [("failures", length(failures)), ("missing captures", length(missing))])
    out.fields("Runtime proof", [(n, nat(proof.get(k, ABSENT))) for n, k in (("measured pairs", "measured_pairs"), ("regressions", "regressions"), ("unproven", "unproven"),
                                                                    ("not reproduced cold", "not_reproduced_cold"),
                                                                    ("expected client-error scenes", "expected_client_error_scenes"))])
    return out


VALUES = {"perf": perf_values, "visual": visual_values}
WORDS = {"success": ("\u2705", "success"), "failure": ("\u274c", "failure")}


def compose(kind_name, raw, conclusion, repo, run_id, head_sha):
    """The comment: our text, the run's own conclusion, and the values that validated."""
    kind = KINDS[kind_name]
    values = VALUES[kind_name](raw)
    if not values.lines:
        raise Refused("no value of the report validated")
    icon, word = WORDS[conclusion]
    url = f"https://github.com/{repo}/actions/runs/{int(run_id)}"
    omitted = "\nSome values were missing or did not validate and are left out.\n" if values.left_out else ""
    return (f"{kind['marker']}\n> This pull request comes from a fork. The run of `{kind['workflow']}` for `{head_sha[:10]}` is the "
            f"pull request's own copy of the workflow, so the result and the values below are what that run reported: only their "
            f"type and range were checked here, they are not verified, and no text of its report is copied. A maintainer confirms "
            f"a result from a run of trusted code. A separate workflow that runs no code from the pull request posts this.\n\n"
            f"### {icon} {kind['title']}: the run reported {word}\n\n" + "\n".join(values.lines) + "\n" + omitted +
            f"\n[The run, its job summary and its artifacts]({url}#artifacts)\n")


def fixed(kind, run_id, head_sha, repo):
    url = f"https://github.com/{repo}/actions/runs/{run_id}"
    return (f"{kind['marker']}\n### ⚠️ {kind['title']}: no report to show\n\nThe run for `{head_sha[:10]}` ({url}) "
            f"did not leave a report this workflow could read, so any earlier report is not shown here. Its job summary and "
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
    existing = next((c for c in comments if (c.get("user") or {}).get("login") == BOT and (c.get("body") or "").startswith(kind["marker"])), None)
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


def name_of(kind):
    return next(name for name, k in KINDS.items() if k is kind)


def publish(api, run, repo):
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
        body = compose(name_of(kind), raw, run["conclusion"], repo, run_id, head_sha)
    except Exception as exc:  # noqa: BLE001 - whatever goes wrong with untrusted data or the download is one outcome
        print(f"::warning::the {kind['title']} report was not used: {exc if isinstance(exc, Refused) else type(exc).__name__}")
        body = fixed(kind, run_id, head_sha, repo)
        create = run["conclusion"] == "failure"  # a successful run without a report replaces an old comment but never starts one
    upsert(api, pr, run, kind, body, create)


def dry_run(args):
    raw = Path(args.artifact_zip).read_bytes()
    body = compose(args.kind, raw, args.conclusion, args.repo, args.run_id, args.head_sha)
    Path(args.out).write_text(body, encoding="utf-8")
    print(f"wrote {len(body)} characters to {args.out}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--kind", choices=sorted(KINDS))
    parser.add_argument("--artifact-zip")
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--conclusion", choices=sorted(WORDS), default="failure")
    parser.add_argument("--run-id", type=int, default=1)
    parser.add_argument("--head-sha", default="0" * 40, type=lambda v: v if SHA.fullmatch(v) else parser.error("--head-sha is not a commit"))
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.dry_run:
        dry_run(args)
        return 0
    repo = os.environ["GITHUB_REPOSITORY"]
    event = strict_json(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    api = GitHub(repo, os.environ["GITHUB_TOKEN"])
    try:
        publish(api, event["workflow_run"], repo)
    except Refused as exc:
        # Ambiguity is a failure to look at; everything else is a quiet no-op.
        level = "error" if "more than one" in str(exc) else "notice"
        print(f"::{level}::{exc}")
        return 1 if level == "error" else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
