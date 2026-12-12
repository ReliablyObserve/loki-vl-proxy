#!/usr/bin/env python3
"""Regenerate the generated files the bot owns on main, and keep one pull request for them.

Pull requests do not commit the files of scripts/ci/generated_files.py OWNED (the census, the ranked parity gaps,
the quality summary and the other counts over the whole registry), so a merge to main never makes another branch
conflict on them. This script brings main back in step, run by .github/workflows/regenerate-generated.yaml after
every push to main and on a schedule:

  regenerate      run the generators the conformance gate runs (wire.py, then check_conformance.REPORTS in
                  order) twice; fail when the second run writes other bytes than the first (a generator that is not
                  deterministic would make the bot open a pull request after every merge, its own included); write
                  the owned files that differ from the commit to --changed-out.
  publish         with changed files: an API commit of them (signed) on top of --base, put on bot/regenerate-generated
                  the way the release metadata branch is (release_metadata.publish_branch: a temporary branch, then
                  one move), the pull request opened or its body updated, and auto-merge armed. It merges after the
                  maintainer's approval and the required checks, like the release metadata and daily report pull
                  requests. Without changes: the open bot pull request is closed and its branch deleted (main is in
                  step, and the 24-hour clock below starts again).
  pending         fail when the open bot pull request is older than --max-age-hours (24): main has then held stale
                  generated files for a day. A red run is the notification. With --pending-files (main's CI: the
                  owned files its conformance gate found stale, check_conformance.py --pending-out), the state is
                  "regeneration pending" while a bot pull request younger than a day is open, and the run fails
                  when files are stale and no bot pull request is open.

publish and pending need GITHUB_REPOSITORY and GH_TOKEN (publish: the bot token, RELEASE_PR_TOKEN; a pull request
the workflow token opens starts no workflows). --dry-run prints what publish would do and calls nothing.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "conformance" / "scripts"))

import generated_files as gf  # noqa: E402

try:
    from scripts.ci import release_metadata as rm
except ImportError:  # run as a script from scripts/ci
    import release_metadata as rm  # type: ignore[no-redef]

TITLE = "docs: regenerate the generated reports on main"
TMP_BRANCH = gf.BOT_BRANCH + "-next"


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


# ---- publish -----------------------------------------------------------------


def open_bot_prs(slug, token):
    """The open pull requests of the bot branch, from this repository, by a bot login: [{number, createdAt}]."""
    prs = json.loads(rm.gh(token, "pr", "list", "--repo", slug, "--base", "main", "--head", gf.BOT_BRANCH, "--state",
                           "open", "--json", "number,headRefName,author,isCrossRepository,createdAt") or "[]")
    found = []
    for pr in prs:
        login = ((pr.get("author") or {}).get("login") or "").lower()
        if pr.get("headRefName") == gf.BOT_BRANCH and not pr.get("isCrossRepository") and login in rm.ALLOWED_AUTHORS | gf.BOT_AUTHORS:
            found.append(pr)
    return sorted(found, key=lambda p: p["number"])


def body(files, base, run_url):
    listed = "\n".join(f"- `{f}`" for f in files)
    return (f"The generated files below differ on main {base[:10]} from what their generators write now. Pull "
            "requests do not commit them (scripts/ci/generated_files.py); this pull request brings main back in "
            "step, and is regenerated after every push to main until it merges.\n\n"
            f"{listed}\n\nGenerated twice by `scripts/ci/regenerate_generated.py regenerate` (both runs wrote the same "
            f"bytes). Run: {run_url}\n\nInfra only: no product, release or proof checks apply.\n")


def publish(repo, slug, token, base, files, run_url="", dry_run=False, say=print):
    """Returns the pull request number, or None when nothing was published."""
    if dry_run:
        if files:
            say(f"dry run: commit {len(files)} file(s) on {base[:10]} to {gf.BOT_BRANCH} through {TMP_BRANCH}, "
                "open or update the pull request, arm auto-merge")
            for f in files:
                say(f"  {f}")
        else:
            say(f"dry run: nothing to commit; close an open pull request of {gf.BOT_BRANCH}")
        return None
    prs = open_bot_prs(slug, token)
    if not files:
        for pr in prs:
            say(f"main is in step: closing #{pr['number']}")
            rm.close_pr(slug, token, pr["number"], "Main is in step with its generators; nothing left to regenerate.")
        if not prs:
            rm.delete_branch(slug, token, gf.BOT_BRANCH)
        return None
    sha, recreated = rm.publish_branch(repo, slug, token, gf.BOT_BRANCH, base, "", files, message=TITLE,
                                       tmp=TMP_BRANCH)
    say(f"regenerated files committed as {sha} on {gf.BOT_BRANCH} (main {base[:10]})")
    text = body(files, base, run_url)
    body_file = Path(repo) / ".regenerate-body.md"
    body_file.write_text(text, encoding="utf-8")
    try:
        number = prs[0]["number"] if prs and not recreated else None
        if number is not None and rm.pr_state(slug, token, number) != "OPEN":
            number = None
        if number is None:
            rm.gh(token, "pr", "create", "--repo", slug, "--base", "main", "--head", gf.BOT_BRANCH, "--title", TITLE,
                  "--body-file", str(body_file))
            fresh = open_bot_prs(slug, token)
            if not fresh:
                raise RuntimeError(f"no open pull request for {gf.BOT_BRANCH} after it was created")
            number = fresh[-1]["number"]
        else:
            rm.gh(token, "pr", "edit", str(number), "--repo", slug, "--title", TITLE, "--body-file", str(body_file))
    finally:
        body_file.unlink(missing_ok=True)
    # Auto-merge merges it after the maintainer's approval and the required checks; nothing merges before that.
    if not rm.gh_ok(token, "pr", "merge", str(number), "--repo", slug, "--auto", "--squash"):
        say(f"::warning::could not arm auto-merge on #{number}; enable it by hand")
    return number


# ---- pending -----------------------------------------------------------------


def parse_time(text):
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00"))


def pending_state(stale, prs, now, max_age_hours):
    """(ok, message) for main's generated files: in step, regeneration pending, or stale and failing."""
    if not stale:
        return True, "the generated files the regenerate bot owns are in step with their generators"
    late = overdue(prs, now, max_age_hours)
    if late:
        pr = late[0]
        return False, (f"#{pr['number']} has held the regenerated files since {pr['createdAt']}, more than "
                       f"{max_age_hours:g} hours: approve and merge it (main's generated files are stale until then)")
    if not prs:
        return False, (f"{len(stale)} generated file(s) are stale on main and no {gf.BOT_BRANCH} pull request is open: "
                       "see the last run of .github/workflows/regenerate-generated.yaml (" + ", ".join(stale) + ")")
    return True, (f"regeneration pending: #{prs[0]['number']} holds {len(stale)} generated file(s) "
                  "(" + ", ".join(stale) + ")")


def overdue(prs, now, max_age_hours):
    """The open bot pull requests older than max_age_hours at `now`."""
    limit = dt.timedelta(hours=max_age_hours)
    return [pr for pr in prs if pr.get("createdAt") and now - parse_time(pr["createdAt"]) > limit]


# ---- cli ---------------------------------------------------------------------


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("regenerate")
    p.add_argument("--root", default=str(ROOT))
    p.add_argument("--runs", type=int, default=2)
    p.add_argument("--changed-out", metavar="FILE")
    p = sub.add_parser("publish")
    p.add_argument("--root", default=str(ROOT))
    p.add_argument("--base", required=True, help="the commit of main the files were generated on")
    p.add_argument("--changed-from", required=True, metavar="FILE")
    p.add_argument("--run-url", default="")
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("pending")
    p.add_argument("--max-age-hours", type=float, default=24.0)
    p.add_argument("--now", default="", help="ISO time (tests); default: now")
    p.add_argument("--pending-files", metavar="FILE",
                   help="the owned files main's conformance gate found stale (check_conformance.py --pending-out)")
    args = parser.parse_args(argv)

    if args.command == "regenerate":
        try:
            files = regenerate(args.root, args.runs)
        except RuntimeError as exc:
            print(f"::error::{exc}")
            return 1
        print(f"{len(files)} generated file(s) differ from the commit" + (": " + ", ".join(files) if files else ""))
        if args.changed_out:
            Path(args.changed_out).write_text("".join(f + "\n" for f in files), encoding="utf-8")
        return 0

    slug = os.environ.get("GITHUB_REPOSITORY", "")
    token = os.environ.get("GH_TOKEN", "")
    if args.command == "publish":
        files = [line.strip() for line in Path(args.changed_from).read_text(encoding="utf-8").splitlines() if line.strip()]
        unknown = [f for f in files if not gf.is_owned(f)]
        if unknown:
            print(f"::error::not generated files the bot owns: {', '.join(unknown)}")
            return 1
        if not args.dry_run and not token:
            if not files:
                print("nothing to regenerate; RELEASE_PR_TOKEN is not configured, so no bot pull request can be open")
                return 0
            print("::error::RELEASE_PR_TOKEN is not configured: the regenerated files cannot be published "
                  f"({len(files)} changed)")
            return 1
        publish(args.root, slug, token, args.base, files, args.run_url, args.dry_run)
        return 0

    now = parse_time(args.now) if args.now else dt.datetime.now(dt.timezone.utc)
    if args.pending_files:
        stale = [line.strip() for line in Path(args.pending_files).read_text(encoding="utf-8").splitlines()
                 if line.strip()]
        ok, message = pending_state(stale, open_bot_prs(slug, token) if stale else [], now, args.max_age_hours)
        print(message if ok else f"::error::{message}")
        return 0 if ok else 1
    late = overdue(open_bot_prs(slug, token), now, args.max_age_hours)
    for pr in late:
        print(f"::error::#{pr['number']} has held the regenerated files since {pr['createdAt']}, more than "
              f"{args.max_age_hours:g} hours: approve and merge it (main's generated files are stale until then)")
    if not late:
        print(f"no regenerate pull request older than {args.max_age_hours:g} hours")
    return 1 if late else 0


if __name__ == "__main__":
    sys.exit(main())
