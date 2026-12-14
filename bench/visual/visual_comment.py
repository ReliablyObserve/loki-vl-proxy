#!/usr/bin/env python3
"""Render the sticky visual-smoke PR comment and decide the gate.

  visual_comment.py --out OUT --mode branch --repo OWNER/NAME --pr 123 --md comment.md [--expected-change]

Reads OUT/plan.json, compare.json, pixeldiff.json, meta.json (and error.json
when the run died); writes the markdown and OUT/verdict.json, whose "exit" is:

  0  pass
  1  a capture failed the gate (below)
  3  the run did not complete, or a planned capture is missing

A capture whose base-vs-PR data differs is classified against Loki, where Loki
holds data for the range:

  PR matches Loki, base did not        improved (closer to Loki): passes
  PR has fewer differences, none new   improved (closer to Loki): passes
  base matched Loki, PR diverges       regressed vs Loki: fails
  neither matches, or no Loki data     unexpected change: fails, unless the pull
                                       request carries the label
                                       `visual-change-expected` (--expected-change):
                                       then it passes as an expected change

Also failing: a panel with data on the base that is empty on the PR, an error
banner, panel error or new "No data" panel only on the PR, any error answer on the
PR side (outside spec.json `allowed_errors`), a PR side that never settled, and a
capture whose value difference flipped between the first pass and the recapture
(non-deterministic). A first pass missing only a delayed request warns when the
patient recapture matches. Pixel differences, a missing Loki capture and captures
with no data on either side only warn.

Fix proof: when plan.json carries `fix_cases` (a pull request that adds a registry case or
turns one to fixed; see plan.py), a "Fix proof" section comes first, before the regression
table: per case the captures that reproduce it, with the base | PR | Loki montage, and a
verdict: fixed (the PR matches Loki where the base did not), improved (closer to Loki, still
differs), still differs, regressed, not reproduced on base (the base already matched Loki, so
the capture proves nothing), undecided (no Loki data), base failed (beyond the Loki data
window: the base answered with an error or a panel error where Loki and the PR both answered
with data; the PR's values there are not compared). A case with entries FAILS the gate unless
at least one capture is fixed, improved or base failed; the label `visual-change-expected` does not excuse
it, only a reviewed `visual: none` on the case does. A plan without `fix_cases` renders as
before.

Every string that comes from the pull request (page names, queries, banner text,
differences) is escaped before it reaches the markdown, so the comment cannot be
made to carry markup or links.

mode "branch": montages are on the pr-visuals branch; fix proof, rows that are
not clean, and one collapsed block with the core montages embed up to 80 images. mode
"artifact" (fork PRs, or a publish that did not happen): text only, with the
artifact link.
"""
import argparse
import html
import math
import os
import re
import sys

from publish import MAX_FILES
from vio import dump_json, error_text, load_json, write_text

MARKER = "<!-- visual-smoke -->"
LABEL = "visual-change-expected"
PIXEL_WARN = 0.03  # share of changed pixels main vs PR; header and time picker noise stays below it
ORDER = {rng: index for index, rng in enumerate(("5m", "15m", "1h", "6h", "12h", "18h", "24h", "48h", "7d", "live"))}
SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
MD_SPECIAL = re.compile(r"([\\`*_{}\[\]()#+!|<>~&$:@])")


def esc(text, limit=0):
    """Text for a markdown table cell or list item: no markup, links, mentions or line breaks survive.
    The limit applies before escaping, so an escape sequence is never cut in half."""
    text = str(text).replace("\r", " ").replace("\n", " ")
    return MD_SPECIAL.sub(r"\\\1", text[:limit] if limit else text)


def esc_html(text, limit=0):
    """Text for a <summary>: raw HTML context, where backslash escapes do not apply."""
    text = str(text).replace("\r", " ").replace("\n", " ")
    return html.escape(text[:limit] if limit else text, quote=True)


def new_empty_panel(main, pr, loki=None):
    """The PR side shows more "No data" panels than the base and Loki."""
    return pr.get("noData", 0) > max(main.get("noData", 0), (loki or {}).get("noData", 0))


def ui_problems(main, pr, loki=None):
    """What the PR side shows that the base does not. An empty panel or a query error Loki shows too is Loki's
    answer, not a regression."""
    out = []
    if new_empty_panel(main, pr, loki):
        out.append(f"new empty panel (\"No data\" {main.get('noData', 0)} on base, {pr.get('noData', 0)} on PR)")
    loki_banners = [error_text(b) for b in (loki or {}).get("banners", [])]
    new = [b for b in pr.get("banners", []) if b not in main.get("banners", []) and error_text(b) not in loki_banners]
    if new:
        # The error behind the banner (capture.spec.ts records the error boundary's "Details").
        why = next((ln.strip() for ln in str(pr.get("details", "")).splitlines() if "Error" in ln), "")
        out.append(f"error banner only on the PR: {new[0][:100]}" + (f" ({why[:160]})" if why else ""))
    if pr.get("panelErrors", 0) > max(main.get("panelErrors", 0), (loki or {}).get("panelErrors", 0)):
        out.append(f"panel error ({main.get('panelErrors', 0)} on base, {pr.get('panelErrors', 0)} on PR)")
    return out


def base_failed(row):
    """Beyond the Loki data window: the base errored where Loki and the PR both answered with data."""
    ui_main, ui_pr, ui_loki = (row.get(k) or {} for k in ("ui_main", "ui_pr", "ui_loki"))
    return bool((row.get("errors_main") or ui_main.get("panelErrors", 0) > 0)
                and not row.get("errors_pr") and ui_pr.get("panelErrors", 0) == 0 and not ui_pr.get("noData")
                and row.get("points_pr", 0) > 0
                and not row.get("loki_missing") and row.get("points_loki", 0) > 0 and ui_loki.get("panelErrors", 0) == 0)


def loki_ui_for_gate(row):
    """What Loki showed, for judging the PR side's UI. Beyond the history Loki holds only its errors count (a panel
    error or banner Loki shows too is Loki's answer); its "No data" there may only mean missing history."""
    ui = row.get("ui_loki")
    if not ui:
        return None
    if row.get("loki_compared"):
        return ui
    return {"noData": 0, "banners": ui.get("banners", []), "panelErrors": ui.get("panelErrors", 0)}


def loki_rejects(row):
    """Loki answered the capture with an error (a query it rejects) and the PR answers the same error."""
    return bool(row.get("loki_compared") and row.get("errors_loki") and not row.get("loki_diffs") and not row.get("errors_pr"))


def classify(row):
    """Base vs PR difference against Loki: 'improved', 'regressed', 'unsettled' (neither matches) or 'no-loki'."""
    if not (row.get("loki_compared") and (row.get("points_loki", 0) > 0 or row.get("errors_loki") or row.get("corrected_base_rejections"))):
        return "no-loki"
    base_matches = row.get("loki_main_n", 1) == 0
    pr_matches = not row.get("loki_diffs")
    if pr_matches and not base_matches:
        return "improved"
    # The PR adds no difference from Loki and removes at least one the base has: what is left was already on the
    # base (e.g. an open gap on another request of the page), so the change moves the page closer to Loki.
    if (row.get("loki_diffs") and not row.get("loki_new")
            and row.get("loki_main_n", 0) > len(row["loki_diffs"])):
        return "improved"
    if base_matches and not pr_matches:
        return "regressed"
    return "unsettled"


SERIES_SET = re.compile(r"series sets differ: (\d+) only left .*?, (\d+) only right")


def diff_ids(row, diffs="main_pr_diffs", ids="main_pr_qids"):
    """The query (expression and type) each difference of a row is about, None for a resource request. Rows from
    compare.py carry them; for an older compare.json the id is the leading part of the difference text."""
    have = row.get(ids)
    if isinstance(have, list) and len(have) == len(row.get(diffs) or []):
        return [q if isinstance(q, str) else None for q in have]
    return [re.split(r", (?:'range'|'instant'|None)(?:,|$)", d.split(": ", 1)[0], maxsplit=1)[0] if d.startswith("query (") else None
            for d in row.get(diffs) or []]


def lost_shape(diff):
    """Which sides a series-set difference has series on only: a build that lost series differs from one that gained them."""
    m = SERIES_SET.search(diff)
    return (int(m[1]) > 0, int(m[2]) > 0) if m else None


def proven_queries(rows):
    """page -> {query id: shapes of its base-vs-PR differences}, for the queries the page proved against Loki.

    A query is proven when, at a range Loki holds, the PR changed its answer (base vs PR differs) and the PR answers
    it like Loki (no PR-vs-Loki difference on it): the change moved it to Loki's answer. A query the PR diverges from
    Loki on at any range Loki holds is not proven, whatever it showed elsewhere."""
    fixed, diverged = {}, {}
    for r in rows:
        if r["range"] == "live" or not r.get("loki_compared") or r.get("points_loki", 0) <= 0 or r.get("points_pr", 0) <= 0:
            continue
        page = r["page"]
        diverged.setdefault(page, set()).update(q for q in diff_ids(r, "loki_diffs", "loki_qids") if q)
        for q, d in zip(diff_ids(r), r["main_pr_diffs"]):
            if q:
                fixed.setdefault(page, {}).setdefault(q, set()).add(lost_shape(d))
    return {page: {q: shapes for q, shapes in qs.items() if q not in diverged.get(page, ())} for page, qs in fixed.items()}


TIME_PARAMS = frozenset({"start", "end", "from", "to", "time", "since", "until", "step", "interval", "ts"})


def resource_id(diff):
    """A resource difference's identity: its path and query without the time parameters, which vary by range. None for
    anything else. The text carries the URL cut at 90 characters, so a trailing partial parameter (no `=`) is dropped."""
    if not diff.startswith("resource "):
        return None
    path, _, query = diff[len("resource "):].split(": ", 1)[0].partition("?")
    params = sorted(p for p in query.split("&") if "=" in p and p.split("=", 1)[0] not in TIME_PARAMS)
    return path + "?" + "&".join(params)


def resource_ids(diffs):
    return {r for r in map(resource_id, diffs or ()) if r}


def proven_resources(rows):
    """page -> [(range order, resources seen, resources new against Loki)] of the ranges Loki holds.

    A resource is seen at a range when the base and the PR differ on it or either differs from Loki on it; it is new
    when the PR differs from Loki on it in a way the base did not (compare.py's loki_new). A row without loki_new
    cannot tell, so every difference from Loki counts as new."""
    out = {}
    for r in rows:
        if r["range"] == "live" or not r.get("loki_compared") or r.get("points_loki", 0) <= 0 or r.get("points_pr", 0) <= 0:
            continue
        new = r["loki_new"] if "loki_new" in r else r.get("loki_diffs")
        out.setdefault(r["page"], []).append((ORDER[r["range"]], resource_ids(r.get("main_pr_diffs")) | resource_ids(r.get("loki_diffs")),
                                              resource_ids(new)))
    return out


def resource_carried(rid, rng, seen):
    """A resource the PR changed beyond the Loki window adds nothing new against Loki at every shorter range Loki holds
    and shows up at each of them (one that never shows up there proves nothing)."""
    shorter = [(s, n) for order, s, n in seen if order < ORDER[rng]]
    return bool(shorter) and all(rid in s and rid not in n for s, n in shorter)


def carried(row, proven, resources=None):
    """Every base-vs-PR difference of a row beyond the Loki window is about a query proven at a shorter range of the page,
    or about a resource that adds nothing new against Loki at every shorter range (and the page proved a query)."""
    def one(q, d):
        if q is not None:
            return q in proven and (lost_shape(d) is None or lost_shape(d) in proven[q])
        rid = resource_id(d)
        return bool(proven and rid and row["range"] != "live" and resource_carried(rid, row["range"], resources or ()))
    return all(one(q, d) for q, d in zip(diff_ids(row), row["main_pr_diffs"]))


def assess(row, pixel, expected=False, flipped=(), proven=None, resources=None, late_requests=()):
    """(failures, warnings, status) of one capture; status is '', 'improved' or 'expected'."""
    fails, warns, status = [], [], ""
    # Required runtime proof is independent of intended/improved data changes.
    fails.extend(row.get("runtime_problems") or [])
    repeat = row.get("runtime_repeat") or {}
    if row.get("runtime_unconfirmed"):
        # ci_run.judge_runtime_repeat: the median of the first pass and the cold repeats is within the thresholds.
        warns.append(f"first-pass runtime finding not reproduced cold ({repeat.get('rule', 'cold repeats')}): "
                     + "; ".join(row["runtime_unconfirmed"]))
    elif repeat.get("verdict") == "stands" and repeat.get("why"):
        warns.append(f"first-pass runtime finding not measured again cold: {repeat['why']}")
    if row.get("base_unusable"):
        # The base could not answer this page, which the PR fixes: the PR side is proven complete, the comparison with the base is not.
        warns.append("the base could not serve as the runtime baseline for this fix (" + "; ".join(row["base_unusable"]) + ")")
    diffs = row["main_pr_diffs"]
    if diffs:
        kind = classify(row)
        detail = f"({len(diffs)}): {diffs[0][:160]}"
        if kind == "improved":
            status = "improved"
        elif kind == "no-loki" and carried(row, proven or {}, resources):
            # Loki holds no data for this range, but the same page proved every query that differs here to answer
            # like Loki at a shorter range, where the PR changed it, and every resource that differs showed nothing new
            # against Loki there.
            status = "improved"
            res = "; resource differences add nothing new against Loki at the shorter ranges" if resource_ids(diffs) else ""
            warns.append(f"no Loki data at this range; the same differences match Loki at a shorter range{res} {detail}")
        elif kind == "no-loki" and base_failed(row):
            # Beyond Loki's data window the base failed where Loki and the PR both answered with data.
            status = "improved"
            warns.append(f"base failed where Loki and the PR answered; values beyond the Loki window not compared {detail}")
        elif kind == "regressed":
            fails.append(f"regressed vs Loki: the base matched Loki, the PR diverges {detail}")
        elif expected:
            status = "expected"
            warns.append(f"expected change (label {LABEL}) {detail}")
        else:
            why = "no Loki data for this range" if kind == "no-loki" else "neither build matches Loki"
            fails.append(f"data differs base vs PR and {why}; label the pull request `{LABEL}` if intended {detail}")
    if row.get("main_pr_config"):
        warns.append(f"deployment configuration difference, not gated ({len(row['main_pr_config'])}): {row['main_pr_config'][0][:160]}")
    if row.get("main_pr_nondet"):
        warns.append(f"history-dependent difference, not gated ({len(row['main_pr_nondet'])}): {row['main_pr_nondet'][0][:160]}")
    if f"{row['page']} {row['range']}" in flipped:
        fails.append("non-deterministic: the difference between base and PR was gone on the recapture")
    if f"{row['page']} {row['range']}" in late_requests:
        warns.append("first capture missed a delayed request; base and PR matched on the patient recapture")
    fails += ui_problems(row.get("ui_main") or {}, row.get("ui_pr") or {}, loki_ui_for_gate(row))
    if row.get("points_main", 0) > 0 and row.get("points_pr", 0) == 0 and not loki_rejects(row):
        fails.append("empty on the PR, data on the base")
    if row.get("errors_pr"):
        fails.append(f"{len(row['errors_pr'])} error answer(s) on the PR side: {row['errors_pr'][0][:120]}")
    if not row.get("settled_pr", True):
        if row.get("settled_main") is False and row.get("points_main", 0) == row.get("points_pr", 0) and not row.get("main_pr_diffs"):
            # The same capture limit on both builds, with the same data: not the PR's doing.
            warns.append("neither side settled, with the same data on both: not blamed on the PR")
        else:
            fails.append("the PR side never settled")
    if row.get("unreadable_both"):
        why = f" ({esc(row['unreadable_why'][0], 80)})" if row.get("unreadable_why") else ""
        warns.append(f"{row['unreadable_both']} response body(ies) unavailable to the capture on both sides{why}: not compared")
    if row.get("loki_missing"):
        warns.append("Loki was not captured for this range (no comparison with Loki)")
    if row.get("points_main", 0) == 0 and row.get("points_pr", 0) == 0 and row["range"] != "live":
        warns.append("no data on either side (nothing was compared)")
    if not row.get("settled", True) and row.get("settled_pr", True):
        warns.append("a side did not settle")
    if pixel is not None and pixel > PIXEL_WARN and row["range"] != "live":  # a live stream differs by nature
        warns.append(f"pixel diff {pixel:.1%}")
    return fails, warns, status


def vs_loki(row):
    if row["range"] == "live":
        return esc(row["pr_vs_loki"], 160)
    if row.get("loki_missing"):
        return "⚠️ not captured"
    if not row.get("loki_compared"):
        return "n/a (beyond the Loki window)"
    n = len(row["loki_diffs"])
    # By-design differences (documented deviations, Loki's own accounting) and history-dependent patterns are
    # listed by compare.py and never counted as differences.
    notes = ", ".join(f"{len(row[k])} {label}" for k, label in (("loki_explained", "explained"), ("loki_nondet", "history-dependent"))
                      if row.get(k))
    if not n:
        return "identical" + (f" ({notes})" if notes else "")
    new = len(row["loki_new"])
    return f"{n} difference(s), {n - new} on base too" + (f", **{new} new**" if new else "") + (f"; {notes}" if notes else "")


def key(row):
    return f"{row['page']}-{row['range']}"


def captures(plan):
    """[(page, range)] the plan asked for."""
    return [(pid, r) for pid, e in plan["entries"].items() for r in e["ranges"]]


def evaluate(rows, pixeldiff, plan, expected=False, flipped=(), late_requests=()):
    """Per-capture assessments and the verdict."""
    by = {(r["page"], r["range"]): r for r in rows}
    proven, resources = proven_queries(rows), proven_resources(rows)
    items, failed, missing = [], [], []
    for pid, rng in captures(plan):
        row = by.get((pid, rng))
        if row is None:
            missing.append(f"{pid} {rng}")
            continue
        fails, warns, status = assess(row, pixeldiff.get(key(row)), expected, flipped,
                                      proven.get(pid), resources.get(pid), late_requests)
        items.append(dict(row=row, fails=fails, warns=warns, status=status, pixel=pixeldiff.get(key(row)),
                          core=plan["entries"][pid]["core"] and rng == plan.get("core_range", "1h"), why=plan["entries"][pid]["why"]))
        if fails:
            failed.append(f"{pid} {rng}: {fails[0]}")
    failed += fix_failures(fix_proofs(items, plan))
    code = 3 if missing or not items else (1 if failed else 0)
    return items, dict(exit=code, failures=failed, missing=missing, captures=len(items),
                       warnings=sum(1 for i in items if i["warns"] and not i["fails"]),
                       improved=sum(1 for i in items if i["status"] == "improved"),
                       expected=sum(1 for i in items if i["status"] == "expected"))


def fix_verdict(row):
    """Verdict of one fix-proof capture, from the same Loki comparison as classify()."""
    if loki_rejects(row):
        # Loki rejects the query and the PR answers its error: fixed when the base answered otherwise.
        return "not reproduced on base" if row.get("loki_main_n", 1) == 0 else "fixed"
    if not (row.get("loki_compared") and (row.get("points_loki", 0) > 0 or row.get("corrected_base_rejections"))):
        return "base failed" if base_failed(row) else "undecided"
    base_ok = row.get("loki_main_n", 1) == 0
    if not row.get("loki_diffs"):
        return "not reproduced on base" if base_ok else "fixed"
    if base_ok:
        return "regressed"
    return "improved" if classify(row) == "improved" else "still differs"


FIX_RANK = ["regressed", "still differs", "fixed", "improved", "base failed"]  # worst problem, else best proof
FIX_PROVEN = ("fixed", "improved", "base failed")
FIX_ICON = {"fixed": "✅", "not reproduced on base": "⚠️", "improved": "🟡", "still differs": "❌", "regressed": "❌",
            "undecided": "⚪", "unproven": "⚠️", "base failed": "✅"}
CASE_ID = re.compile(r"^[a-z0-9][a-z0-9._/-]*$")


def fix_proofs(items, plan):
    """[(case, entries, [(item, verdict)], verdict, exempt)] for the plan's fix cases; [] for an older or malformed plan."""
    out = []
    by_page = {}
    for i in items:
        by_page.setdefault(i["row"]["page"], []).append(i)
    cases = plan.get("fix_cases")
    for cid, c in (cases.items() if isinstance(cases, dict) else ()):
        if not (isinstance(c, dict) and CASE_ID.match(str(cid)) and isinstance(c.get("entries", []), list)):
            continue
        entries = [e for e in c.get("entries", []) if isinstance(e, str)]
        caps = [(i, fix_verdict(i["row"])) for pid in entries for i in by_page.get(pid, [])]
        caps.sort(key=lambda x: (x[0]["row"]["page"], ORDER[x[0]["row"]["range"]]))
        verdicts = {v for _, v in caps}
        # Captures with no Loki data decide nothing; what is left, base never reproducing the bug, proves nothing.
        verdict = next((v for v in FIX_RANK if v in verdicts),
                       "unproven" if "not reproduced on base" in verdicts else ("undecided" if caps else ""))
        out.append((cid, entries, caps, verdict, str(c.get("exempt") or "")))
    return out


def fix_failures(proofs):
    """Require positive proof without an unfinished or regressed required capture."""
    failures = []
    for cid, entries, caps, verdict, _ in proofs:
        if not entries:
            continue
        if verdict in ("regressed", "still differs"):
            failures.append(f"fix proof {cid}: required capture {verdict}")
        elif not any(v in FIX_PROVEN for _, v in caps):
            failures.append(f"fix proof {cid}: no capture shows the PR closer to Loki ({verdict or 'not captured'})")
    return failures


def fix_section(a, meta, proofs, trimmed=(), core_range="1h"):
    lines = ["", "#### Fix proof", "",
             ("Captures of the exact cases this pull request adds or fixes (registry case, base | PR | Loki). "
              + "The verdict compares the PR with Loki where the base did not match. The gate fails a case unless one "
              + "capture is fixed or improved, or, beyond the Loki data window, the base failed where Loki and the PR "
              + "both answered with data. A required capture that still differs or regresses fails the case even when "
              + "another capture is fixed (the label does not excuse it; only `visual: none` on the case does)."), ""]
    if trimmed:
        lines += [f"Trimmed to the core range for the fix-capture budget (not dropped): {esc(', '.join(map(str, trimmed)))}.", ""]
    for cid, entries, caps, verdict, exempt in proofs:
        if not entries:
            lines.append(f"- `{esc(cid)}`: " + (f"no visual proof, exempt: {esc(exempt, 200)}" if exempt else
                                                "⚠️ no `fixes` entry in bench/visual/spec.json reproduces this case"))
            continue
        lines += [f"**`{esc(cid)}`**: {FIX_ICON.get(verdict, '')} {verdict or 'not captured'}", ""]
        lines += ["| page | range | base = PR (data) | vs Loki (PR) | verdict |", "|---|---|---|---|---|"]
        for i, v in caps:
            r = i["row"]
            same = "identical" if not r["main_pr_diffs"] else f"differs ({len(r['main_pr_diffs'])})"
            lines.append(f"| {esc(r['page'])} | {esc(r['range'])} | {same} | {vs_loki(r)} | {FIX_ICON.get(v, '')} {v} |")
        if a.mode == "branch":
            primary = next(((i, v) for i, v in caps if i["row"]["range"] == core_range), caps[0] if caps else None)
            if primary:
                name = key(primary[0]["row"])
                lines += ["", f"**{esc(name)} — base | PR | Loki**", "", image(a, name, meta), ""]
            for i, v in caps:
                if (i, v) == primary:
                    continue
                name = key(i["row"])
                lines += ["", f"<details{' open' if v in ('still differs', 'regressed') else ''}><summary>{esc_html(name)}: {esc_html(v)}</summary>", "",
                          image(a, name, meta), "", "</details>"]
        lines.append("")
    return lines


def rawbase(a):
    return f"https://raw.githubusercontent.com/{a.repo}/pr-visuals/pr-{a.pr}"


def image(a, name, meta):
    if not SAFE_NAME.match(name):
        return ""
    if not hasattr(a, "image_names"):
        a.image_names = []
    filename = name + ".png"
    if filename not in a.image_names:
        if len(a.image_names) >= MAX_FILES:
            return f"[montage in run artifact]({a.artifact_url})" if a.artifact_url else "montage in run artifact"
        a.image_names.append(filename)
    return f"![{name}]({rawbase(a)}/{name}.png?v={re.sub(r'[^0-9a-f]', '', str(meta.get('head', '')))[:8]})"


def header(icon, text, a, meta, plan=None):
    sha = lambda k: re.sub(r"[^0-9a-f]", "", str(meta.get(k, "")))[:10]  # noqa: E731
    lines = [MARKER, f"### {icon} Visual smoke: {text}", ""]
    stack = "the existing stack with retained data" if meta.get("stack_reused") else "one fresh stack"
    lines.append(f"Base `{sha('base')}` vs PR `{sha('head')}`, Grafana through the proxy builds and Loki on {stack}"
                 + (f"; [run]({a.run_url})" if a.run_url else "") + ".")
    if meta.get("recaptured"):
        lines.append("Loaded again, once and more patiently, after a first-pass difference or an unsettled page: "
                     + esc(", ".join(meta["recaptured"])) + ".")
    if plan and plan.get("entries"):
        core = [p for p, e in plan["entries"].items() if e["core"]]
        det = [p for p, e in plan["entries"].items() if e["why"] != ["core set"]]
        ranges = sorted({r for entry in plan["entries"].values() for r in entry["ranges"]}, key=lambda r: ORDER[r])
        lines.append(f"Core set: {len(core)} capture(s) at {plan.get('core_range', '1h')}. Detailed set: {len(det)} entr{'y' if len(det) == 1 else 'ies'}"
                     + (f" ({', '.join(f'`{esc(d)}`' for d in det[:8])}{', ...' if len(det) > 8 else ''})" if det else " (nothing visual touched)")
                     + f". {int(plan['captures'])} capture(s) at {esc(', '.join(ranges))}.")
        if plan.get("trimmed"):
            lines.append(f"Trimmed to the 1h range for the capture budget: {esc(', '.join(plan['trimmed']))}.")
        if plan.get("dropped"):
            lines.append(f"**Not run (capture budget): {esc(', '.join(plan['dropped']))}.**")
    return lines


def skipped(a, meta):
    lines = header("⚪", "skipped", a, meta)[:3]
    lines += ["", "No visual-relevant file changed (docs, CI, tests, chart and registry text do not change what Grafana shows)."]
    return "\n".join(lines) + "\n", dict(exit=0, failures=[], missing=[], warnings=0, captures=0)


def errored(a, meta, message):
    lines = header("⚠️", "did not complete", a, meta)[:3]
    lines += ["", f"The run stopped before it could compare: {esc(message[:300])}. See the run log and the uploaded artifact."]
    return "\n".join(lines) + "\n", dict(exit=3, failures=[], missing=[], warnings=0, captures=0, error=message[:300])


def result_cell(i):
    if i["fails"]:
        return "❌ " + esc(i["fails"][0], 110)
    if i["status"] == "improved":
        return "✅ improved (closer to Loki)"
    if i["warns"]:
        return ("⚠️ expected change" if i["status"] == "expected" else "⚠️ " + esc(i["warns"][0], 80))
    return "✅"


def runtime_section(rows, targeted=(), failed=()):
    """Render only measurements from the existing captures, with missing values explicit."""
    measured = [r for r in rows if r.get("runtime_main") or r.get("runtime_pr") or r.get("runtime_problems")]
    if not measured:
        return [], {"measured_pairs": 0, "regressions": 0, "unproven": 0}
    summary = {"measured_pairs": sum(bool(r.get("runtime_main") and r.get("runtime_pr")) for r in measured),
               "regressions": sum(any(p.startswith("runtime regression:") for p in r.get("runtime_problems", ())) for r in measured),
               "unproven": sum(any(not p.startswith("runtime regression:") for p in r.get("runtime_problems", ())) for r in measured),
               "not_reproduced_cold": sum(bool(r.get("runtime_unconfirmed")) for r in measured)}
    expected = [(r, e) for r in measured for e in r.get("expected_client_errors", [])
                if isinstance(e, dict) and e.get("state") == "upstream_matches_loki"
                and isinstance(e.get("registry_case"), str) and CASE_ID.match(e["registry_case"])]
    if expected:
        summary["expected_client_error_scenes"] = len(expected)

    def number(value, scale=1):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            return "unavailable"
        return f"{value / scale:.3f}"

    lines = ["", f"Runtime evidence: {summary['measured_pairs']} base/PR pairs measured, "
             f"{summary['regressions']} with material regressions, {summary['unproven']} with incomplete proof"
             + (f", {summary['not_reproduced_cold']} first-pass finding(s) not reproduced cold" if summary["not_reproduced_cold"] else "")
             + ".", "",
             "<details><summary>Runtime API and Grafana measurements</summary>", "",
             "One observation per capture; resource findings retain the first pass alongside the recapture. A capture whose only finding is a "
             + "first-pass runtime regression is loaded again cold (both proxies' caches flushed) in two more base/PR pairs, PR first and then "
             + "base first, and judged on the per-build median of the three; every observation is listed. These are not p50/p95 estimates. "
             + "CPU is browser main-thread CPU; sampled JS heap is not total browser/Grafana RSS. Wire bytes include the "
             + "encoded API responses seen by Chromium. First API data is not chart paint. Missing measurements are unavailable.", "",
             "| page / range | build | settle (s) | first API data (s) | browser thread CPU (s) | sampled JS heap (MiB) | API wire (KiB) | API requests | heap samples |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    display = sorted(measured, key=lambda r: (not r.get("runtime_problems") and key(r) not in failed and not r.get("runtime_repeat"),
                                              r["page"] not in targeted))[:12]
    for row in display:
        observations = [("capture", row)]
        if row.get("runtime_first_pass"):
            observations = [("first pass", row["runtime_first_pass"]), ("recapture", row)]
        elif row.get("runtime_recapture"):
            observations = [("first pass", row), ("recapture", row["runtime_recapture"])]
        repeat = row.get("runtime_repeat") or {}
        if repeat:
            observations = [("first pass", repeat.get("first_pass") or {})]
            for n, pair in enumerate(repeat.get("pairs") or (), 1):
                first = (pair.get("order") or ["?"])[0]
                observations.append((f"cold repeat {n}, {first} first" + (", not counted" if pair.get("why") else ""), pair))
            if repeat.get("median"):
                observations.append((f"median, {repeat.get('verdict', '')}", repeat["median"]))
        for state, observation in observations:
            # The cold repeats load the two builds only: their observations have no Loki side to list.
            for side in ("main", "pr", "loki") if "runtime_loki" in observation else ("main", "pr"):
                runtime = observation.get("runtime_" + side) or {}
                label = "main (query rejected)" if side == "main" and row.get("corrected_base_rejections") else side
                lines.append(f"| {esc(row['page'], 100)} / {esc(row['range'], 16)} | {label} ({state}) | "
                             f"{number((observation.get('settle_s') or {}).get(side))} | "
                             f"{number(runtime.get('first_api_data_ms'), 1000)} | "
                             f"{number(runtime.get('browser_thread_seconds'))} | "
                             f"{number(runtime.get('js_heap_max_sampled_bytes'), 1024 ** 2)} | "
                             f"{number(runtime.get('api_encoded_bytes'), 1024)} | "
                             f"{number(runtime.get('api_requests'))} | {number(runtime.get('metric_samples'))} |")
    lines += ["", *[f"{esc(row['page'], 100)} / {esc(row['range'], 16)}: {esc(row['base_comparison_note'], 160)}"
                    for row in display if row.get("base_comparison_note")],
              f"Showing {len(display)} of {len(measured)} pairs. Every observation is in the comparison artifact.", "",
              "Material regressions require both >25% and an absolute increase: 0.25 s browser CPU, "
              + "32 MiB sampled JS heap, 64 KiB API wire, or 0.5 s settlement. A warmer exact-window recapture cannot clear a first-pass resource finding; "
              + "the cold repeats clear one only when the per-build median is within those same thresholds, and a repeat that is not a clean cold "
              + "sample (retried, unsettled, another request count, a refused flush, over the budget) leaves it standing; "
              + "intended visual-change labels do not waive this gate.", "", "</details>"]
    if expected:
        lines += ["", f"Expected client errors matching Loki: {len(expected)} scene/range comparisons. The upstream gaps remain open.",
                  "", "<details><summary>Registry-backed client error evidence (not a client fix)</summary>", "",
                  "Each listed comparison has, on main, PR and Loki, either matching complete primary points and the same malformed supporting request, "
                  + "or the primary and its supporting query rejected by Loki itself, with the same 400 DTOs and matching actual uncaught exception identities. Raw errors and complete input captures are retained in "
                  + "`expected-client-error-captures.json`. Other data, resource and visual gates still apply.", "",
                  "| page / range | upstream registry case | primary points main / PR / Loki |",
                  "|---|---|---|"]
        for row, evidence in expected[:12]:
            counts = evidence.get("primary_points") or {}
            rejected = evidence.get("contract") == "loki-query-rejection-v1"
            lines.append(f"| {esc(row['page'], 100)} / {esc(row['range'], 16)} | {esc(evidence['registry_case'], 120)} | "
                         + (" / ".join(["rejected (400)"] * 3) if rejected else
                            " / ".join(esc(str(counts.get(side, "unavailable")), 24) for side in ("main", "pr", "loki"))) + " |")
        lines += ["", "Every receipt is in the comparison artifact; matching an upstream error does not mark its gap fixed.", "", "</details>"]
    return lines, summary


def render(rows, pixeldiff, plan, meta, a):
    expected = bool(getattr(a, "expected_change", False))
    items, verdict = evaluate(rows, pixeldiff, plan, expected, tuple(meta.get("flipped") or ()),
                              tuple(meta.get("late_requests") or ()))
    if verdict["missing"] or not items:
        text, v = errored(a, meta, "no capture for: " + (", ".join(verdict["missing"][:6]) or "any planned page"))
        return text, dict(v, missing=verdict["missing"])
    proofs = fix_proofs(items, plan)
    required = {key(i["row"]) for _, _, caps, _, _ in proofs for i, _ in caps}
    required.update(key(i["row"]) for i in items if i["core"])
    if len(required) > MAX_FILES:
        return errored(a, meta, f"required fix and core montages ({len(required)}) exceed the {MAX_FILES}-image publish limit")
    if verdict["exit"] == 1:
        icon, text = "❌", "failed"
    else:
        icon = "✅"
        text = "passed" + (" with warnings" if verdict["warnings"] or verdict["expected"] else "")
    lines = header(icon, text, a, meta, plan)
    runtime_lines, runtime_summary = runtime_section(rows, {p for p, e in plan["entries"].items() if e.get("runtime_required")},
                                                     {key(i["row"]) for i in items if i["fails"]})
    lines += runtime_lines
    verdict["runtime_proof"] = runtime_summary
    if proofs:
        lines += fix_section(a, meta, proofs, plan.get("fix_trimmed") if isinstance(plan.get("fix_trimmed"), list) else (),
                             plan.get("core_range", "1h"))
        verdict["fix_proof"] = {cid: v for cid, _, _, v, _ in proofs}
    if a.mode == "branch":
        # Reserve the fixed regression set before warning details consume the bounded publish list.
        for i in items:
            if i["core"]:
                image(a, key(i["row"]), meta)
    items.sort(key=lambda i: (not i["core"], i["row"]["page"], ORDER[i["row"]["range"]]))
    if proofs:
        lines += ["", "#### Regression check"]
    lines += ["", "| page | range | set | base = PR (data) | vs Loki (PR) | pixel diff | result |", "|---|---|---|---|---|---|---|"]
    for i in items:
        r = i["row"]
        same = "✅ identical" if not r["main_pr_diffs"] else f"differs ({len(r['main_pr_diffs'])}): {esc(r['main_pr_diffs'][0], 60)}"
        px = "" if i["pixel"] is None else f"{i['pixel']:.2%}"
        lines.append(f"| {esc(r['page'])} | {esc(r['range'])} | {'core' if i['core'] else 'detailed'} | {same} | {vs_loki(r)} | {px} | {result_cell(i)} |")
    lines += ["", "Gate: a base-vs-PR data difference passes when the PR is closer to Loki, and fails when the PR diverges from Loki "
              + f"or Loki cannot decide it (at a range Loki does not hold, a difference passes when the same page proved that query to answer like Loki at a shorter range; otherwise label the pull request `{LABEL}` to accept an intended change). Also failing: a panel empty on the PR "
              + "but not on the base, an error banner, panel error, error answer or new \"No data\" panel on the PR, a PR side that never "
              + "settled, a value difference that did not reproduce on the recapture. A delayed first-pass request and pixel differences only warn."]
    if a.mode == "branch":
        unclean = [i for i in items if i["fails"] or i["warns"]]
        for i in unclean:
            name = key(i["row"])
            first = (i["fails"] or i["warns"])[0]
            lines += ["", f"<details open><summary><b>{esc_html(name)}</b>: {esc_html(first, 120)}</summary>", ""]
            lines += [f"- {esc(x)}" for x in i["fails"] + i["warns"]]
            lines += [f"- vs Loki: {esc(x)}" for x in i["row"]["loki_diffs"][:4]]
            lines += [f"- vs Loki, explained: {esc(x)}" for x in (i["row"].get("loki_explained") or [])[:4]]
            lines += ["", image(a, name, meta), "", "</details>"]
        core = [i for i in items if i["core"] and not (i["fails"] or i["warns"])]
        if core:
            lines += ["", f"<details open><summary>Core set montages ({len(core)}): base | PR | Loki</summary>", ""]
            for i in core:
                lines += [f"**{esc(key(i['row']))}**", "", image(a, key(i["row"]), meta), ""]
            lines += ["</details>"]
        lines += ["", f"Published inline montages: [`pr-visuals/pr-{int(a.pr)}`](https://github.com/{a.repo}/tree/pr-visuals/pr-{int(a.pr)})."
                  + (f" Full montage set: [artifact]({a.artifact_url})." if a.artifact_url else "")]
    else:
        lines += ["", "Montages (base | PR | Loki): " + (f"[artifact]({a.artifact_url})" if a.artifact_url else "in the run's artifacts")
                  + ". They are not on the repository for this run."]
    text = "\n".join(lines) + "\n"
    if len(text) > 60000:
        link = getattr(a, "artifact_url", "") or getattr(a, "run_url", "")
        pointer = f"[Complete comparison and montages]({link})" if link else "Complete comparison and montages are in the run artifacts."
        text = text[:59000].rsplit("\n", 1)[0]
        text += "\n</details>" * (text.count("<details") - text.count("</details>"))
        text += "\n\n" + pointer + "\n"
    return text, verdict


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--mode", choices=["branch", "artifact"], default="branch")
    ap.add_argument("--repo", default="")
    ap.add_argument("--pr", default="0")
    ap.add_argument("--run-url", default="")
    ap.add_argument("--artifact-url", default="")
    ap.add_argument("--expected-change", action="store_true", help=f"the pull request carries the label {LABEL}")
    ap.add_argument("--md", default="")
    ap.add_argument("--verdict", default="")
    ap.add_argument("--images", default="", help="write the bounded list of montage filenames embedded in branch mode")
    a = ap.parse_args()
    a.expected_change = a.expected_change or os.environ.get("VISUAL_CHANGE_EXPECTED") == "true"
    a.pr = re.sub(r"[^0-9]", "", str(a.pr)) or "0"
    meta = load_json(os.path.join(a.out, "meta.json")) if os.path.exists(os.path.join(a.out, "meta.json")) else {}
    plan = load_json(os.path.join(a.out, "plan.json")) if os.path.exists(os.path.join(a.out, "plan.json")) else {"run": False, "entries": {}}
    err = os.path.join(a.out, "error.json")
    if not plan["run"]:
        text, verdict = skipped(a, meta)
    elif os.path.exists(err):
        text, verdict = errored(a, meta, load_json(err).get("error", "unknown"))
    else:
        rows = load_json(os.path.join(a.out, "compare.json")) if os.path.exists(os.path.join(a.out, "compare.json")) else []
        px = load_json(os.path.join(a.out, "pixeldiff.json")) if os.path.exists(os.path.join(a.out, "pixeldiff.json")) else {}
        text, verdict = render(rows, px, plan, meta, a)
    write_text(a.md or os.path.join(a.out, "comment.md"), text)
    dump_json(a.verdict or os.path.join(a.out, "verdict.json"), verdict)
    if a.images:
        dump_json(a.images, getattr(a, "image_names", []))
    print(text)
    return 0  # the verdict ("exit" in verdict.json), not this status, decides


if __name__ == "__main__":
    sys.exit(main())
