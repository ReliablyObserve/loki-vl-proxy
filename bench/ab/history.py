#!/usr/bin/env python3
"""Append-only A/B history and the trend report built from it.

The weekly run from main (daily.py) appends one line per shape set per run to
bench/ab/history/<set>.jsonl and regenerates bench/ab/history/trend.md. Docs
and plots read the JSONL; nothing edits past lines.

A run is one daily.py invocation: one fresh stack, one commit, every set it measured. Each full
measurement is its own line, so a manual run on a day the scheduled one already ran is kept, judged and
shown; nothing is skipped for sharing a date. A line names its run: "measured_at" (UTC, the start of the
invocation, the same on every line the run wrote; older lines have none and stand for their date) and
"run" (the CI run id and attempt, when there is one). The order of the history is the order of
measured_at (a line without one sorts by its date, before the stamps of that day), however the lines were
merged: read() returns it. "date" stays for display and for the calendar windows (trend's day and week
columns). Only an exact repeat of a line (same measured_at or date, commit, run and label) is not added
again, so appending a summary twice is harmless.

"Consecutive" means consecutive runs in that order. Two runs of the same commit minutes apart count as two:
each runs on a fresh stack, an independent sample, and the rule (two runs above or within 2× to add or
remove a row, a slowdown that held for two runs) exists so one noisy sample decides nothing. Counting only
runs of different commits would leave a pending row unconfirmed for as long as main stays quiet, because
the scheduled job does not run when nothing measured changed.

  history.py append SUMMARY.json [--commit SHA] [--dir bench/ab/history]
  history.py trend [--dir bench/ab/history] [--out bench/ab/history/trend.md]
  history.py last-commit [--dir bench/ab/history]
  history.py alerts [--dir bench/ab/history] [--sets a,b] [--json OUT] [--markdown OUT]
  history.py acceptance [--dir bench/ab/history]     (regenerates history/acceptance.json; daily.py does too)

A line holds the run's metadata and one row per shape x range in the column
order named by "cols" (so a line stays small and self-describing):

  {"date": "2026-09-24", "measured_at": "2026-09-24T03:20:11Z", "run": "123456.1", "commit": "...", "baseline": "v1.93.0", "candidate": "main",
   "runs": 7, "valid": true, "cols": ["shape", "range", ...], "rows": [[...], ...]}

Columns: shape, range, status (candidate HTTP status), p50 and cold (candidate
warm p50 and first-run seconds), loki_p50, loki_cold, loki_status, parity
(candidate result vs Loki), base_p50 and verdict (vs the baseline build) and
loki_cold_computed (true: Loki computed its cold run; false: its results cache
answered it; null: not known, as on every line written before the column) and
like_for_like (false: the candidate build did not run the setting of the line's
Loki profile, so the row is kept but compared with nothing; absent on older lines
means true). A line with "loki_restarted" ran against a Loki recreated on the seeded
data (the profile that ran second): its cold runs read the store, so it enters and
leaves no ratchet.

A line belongs to one Loki profile (stack.PROFILES, bench/ab/README.md "Like for
like"): "profile" in the line, and the file: <set>.jsonl holds the "aligned"
profile (the stack's Loki; every line written before the profiles existed is one,
with a proxy side that was unaligned) and <set>.loki-defaults.jsonl the
"loki-defaults" profile. Alerts compare a line only with lines of its own file.

alerts compares each set's newest full line with the earlier full ones (a
cut-down manual run is neither compared nor a baseline) and reports
transitions, never the state many rows are already in: a regression (result
same -> differs while Loki answers 200, 200 -> error, or a slowdown that held
for two runs or that the same run's verdict against the release also shows),
an improvement, and the ratchet. A warm p50 is compared with an earlier line's
at the newer run's runner speed (runner_speed: the median move of Loki's
computed cold times between the two runs, Loki and the seeded data being the
same from run to run), so a runner slower or faster as a whole is no
slowdown or improvement of the proxy. history/ratchet.json lists the rows that were
as good as Loki (same result, 200, cold no slower than Loki's computed cold);
the generator only adds to it, an owner removes a row by hand, and a row that
stops being as good is a ratchet loss. Cold, never warm p50: Loki's warm is its results cache.
alerts also keeps history/over-2x-loki.json, the rows above 2× Loki (over2x.py has
the definition), symmetrically: a row is added once two consecutive full lines measure
it comparable and above 2×, and removed once two consecutive full lines measure
it comparable and within 2×; its ratio is tightened when a line measures it
lower. A row added takes the previous line's date as its `since`; a row above 2× on this line only is a
warning (pending add), as a listed row within 2× on this line only is pending removal. Only a profile that ran is
judged: when a set's newest full line of a profile is older than another profile's (the aligned profile
needs a build with -align-queries-with-step and does not run without one) or has no like-for-like row,
that profile is stale for the set, its listed rows are reported as not judged (over_2x_stale,
over_2x_unjudged) and nothing in its frozen lines is re-judged day after day.

  history.py over-2x-reseed [--dir bench/ab/history] [--write]
      The one-time move of the rows listed before the profiles existed (profile aligned, proxy_side
      unaligned) to the profile the weekly run measures with that proxy side, loki-defaults: the daily
      history is replayed day by day through alerts: the list is what the daily rule (add after two
      consecutive full runs above 2×, remove after two within 2×) makes of it. Prints the before and
      after counts; --write rewrites over-2x-loki.json.

alerts also applies the acceptance tiers (over2x.py: the registry's perf: blocks). A locked row above its
bound is a regression: warm after one run (a p50 of seven), cold when the previous full line was above it
too (one cold run is one sample; the first time it is listed as pending). A row that was below Loki on the
previous full line and is above Loki now is flagged as lost below-Loki; rows between 1× and 2× are listed
with and without an effort exception (the latter flagged for review); unlocked items whose rows were within
their bound on this line and the previous one are listed as ready to lock (people lock them: the daily
pull request never edits the registry). The distribution of the rows compared (below Loki, close, 1–2×,
above 2×; cold and warm) is ratcheted against the previous full lines and the lines a week earlier, on the
rows comparable on both: the share below Loki may not fall and the count above 2× may not rise beyond
over2x.SHARE_NOISE_* and OVER_NOISE_*, or it is a regression; a row moves to a worse band there (and is
flagged as lost below-Loki) only when the proxy's own time got slower beyond noise, so Loki's cache
timings and rows crossing a band edge by a few milliseconds do not count. history/acceptance.json records the
distribution of every day of the history (regenerated from the JSONL lines each run).
"""
import argparse
import datetime
import glob
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
HISTORY = os.path.join(HERE, "history")
COLS = ["shape", "range", "status", "p50", "cold", "loki_p50", "loki_cold", "loki_status", "parity", "base_p50",
        "verdict", "loki_cold_computed", "like_for_like"]
LOKI_REFERENCE = "stored-once"  # Loki on a new process, each line held once (stack.fresh_loki); older lines have no mark
SPARK = "▁▂▃▄▅▆▇█"
SHAPES = os.path.join(HERE, "shapes.json")
# What one full daily measurement is: this many runs per shape x range and
# every range of the set up to this one (daily.py defaults to both).
FULL_RUNS, FULL_MAX_RANGE = 7, "24h"
# A day-over-day or week-over-week move is reported only beyond both.
NOISE, MIN_DELTA = 0.25, 0.05
# The runner's speed between two runs is read from Loki's computed cold times (runner_speed): only colds of at least
# SPEED_MIN_S count, and a pair of runs with fewer than SPEED_MIN_ROWS such rows in common keeps the factor 1.
SPEED_MIN_ROWS, SPEED_MIN_S = 20, 0.05
RATCHET = "ratchet.json"
ACCEPTANCE = "acceptance.json"
sys.path.insert(0, HERE)
import selection  # noqa: E402
import over2x  # noqa: E402


def cold_computed(row, ref):
    """Whether Loki computed the reference's cold run: False when its results cache answered it
    (its own counters, or identical answers for moved windows), None without counters."""
    if ref in row.get("cold_cache_served", []) or ref in row.get("stale", []):
        return False
    return True if (row.get("cache", {}).get(ref) or {}).get("cold") else None


def profile_of(entry_or_summary):
    return over2x.profile_of(entry_or_summary)


def history_name(set_name, profile):
    """<set>.jsonl for the aligned profile (and for every line that predates profiles), <set>.<profile>.jsonl else."""
    return f"{set_name}.jsonl" if profile == over2x.LEGACY_PROFILE else f"{set_name}.{profile}.jsonl"


def stamp(e):
    """Where a line stands in the history: the start of its run, or its date for a line written before runs were
    stamped (a date sorts before the stamps of the same day)."""
    return e.get("measured_at") or e["date"]


def run_of(e):
    """The run a line belongs to: every set and profile of one daily.py invocation shares it."""
    return (stamp(e), e.get("commit") or "", e.get("run") or "")


def entry(summary, commit=""):
    c, r, b = summary["candidate"], summary["reference"], summary["baseline"]
    lfl = over2x.like_for_like(summary, c)
    rows = []
    for row in summary["rows"]:
        rows.append([row["shape"], row["range"], row["status"].get(c), row["p50"].get(c), row["cold"].get(c),
                     row["p50"].get(r), row["cold"].get(r), row["status"].get(r),
                     row.get("parity_vs_reference", "n/a"), row["p50"].get(b), row["verdict"], cold_computed(row, r), lfl])
    return {"date": summary["date"], **({"measured_at": summary["measured_at"]} if summary.get("measured_at") else {}),
            **({"run": summary["run"]} if summary.get("run") else {}), "commit": commit, "set": summary["set"], "profile": profile_of(summary),
            **({"loki_restarted": True} if summary.get("loki_restarted") else {}),
            "label": summary.get("label", ""),
            "baseline": b, "candidate": c, "reference": r, "runs": summary.get("runs"),
            "valid": summary.get("valid", True), "restarts": [summary.get("restart_before"), summary.get("restart_after")],
            "loki_reference": LOKI_REFERENCE, "cols": COLS, "rows": rows}


def load_spec():
    with open(SHAPES) as f:
        return selection.load_shapes(f.read())


def full_ranges(spec, name):
    """The ranges one full measurement of a set covers (None for a set shapes.json does not define)."""
    shape_set = spec["sets"].get(name)
    if shape_set is None:
        return None
    defs = spec["ranges"]
    return {r for r in shape_set["ranges"] if defs[r][0] <= defs[FULL_MAX_RANGE][0]}


def is_full(e, want):
    """A full measurement: FULL_RUNS runs and every range of the set up to FULL_MAX_RANGE."""
    return bool(want) and e.get("runs") == FULL_RUNS and want <= {r[e["cols"].index("range")] for r in e["rows"]}


def append(summary, directory=HISTORY, commit="", spec=None):
    """Add the run's line for the set and profile; False when this very line is already there (a repeat of the
    same append). Any other line is added, whatever its date: a second run of a day is a second entry."""
    os.makedirs(directory, exist_ok=True)
    line = entry(summary, commit)
    path = os.path.join(directory, history_name(summary["set"], line["profile"]))
    if any(run_of(e) == run_of(line) and e.get("label") == line["label"] for e in read(path)):
        return path, False
    with open(path, "a") as f:
        f.write(json.dumps(line, separators=(",", ":"), ensure_ascii=False) + "\n")
    return path, True


def read(path):
    """The lines of a file in the order they were measured (stable: lines of one stamp keep their file order)."""
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return sorted((json.loads(line) for line in f if line.strip()), key=stamp)


def last_commit(directory=HISTORY, spec=None):
    """The commit every current set's newest full measurement was taken at, or "" when they disagree.

    Only sets in shapes.json count (a renamed or removed set's file is stale),
    and only full measurements: FULL_RUNS runs and every range of the set up
    to FULL_MAX_RANGE, so a cut-down manual run does not stand for the day.
    A set's newest full measurement is the newest of its profiles' files (a
    profile that does not run, for want of a build that supports its setting,
    leaves its file behind). A current set without one, or lines without a
    recorded commit, give "".
    """
    spec = spec or load_spec()
    commits = set()
    for name in spec["sets"]:
        want = full_ranges(spec, name)
        if not want:
            continue  # the weekly run skips a set with no range that short
        full = [e for profile in over2x.PROFILES
                for e in read(os.path.join(directory, history_name(name, profile))) if is_full(e, want)]
        if not full:
            return ""
        newest = max(reversed(full), key=stamp)  # the last line of the newest stamp
        commits.add(newest.get("commit") or "")
    return commits.pop() if len(commits) == 1 else ""


def rows_of(e):
    cols = e["cols"]
    return {(r[cols.index("shape")], r[cols.index("range")]): dict(zip(cols, r)) for r in e["rows"]}


def spark(values):
    vals = [v for v in values if v is not None]
    if len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    span = hi - lo or 1
    return "".join(" " if v is None else SPARK[min(len(SPARK) - 1, int((v - lo) / span * (len(SPARK) - 1)))]
                   for v in values)


def moved(old, new):
    if old is None or new is None:
        return ""
    pct = (new - old) / old * 100 if old else 0
    if new > old * (1 + NOISE) and new - old > MIN_DELTA:
        icon = "🔴"
    elif new < old / (1 + NOISE) and old - new > MIN_DELTA:
        icon = "🟢"
    else:
        icon = "⚪"
    return f"{icon} {pct:+.0f}%"


def secs(v, status=None):
    # A non-200 answer still has a time: the time is shown, with the status code in parentheses.
    text = "—" if v is None else (f"{v * 1000:.0f} ms" if v < 1 else f"{v:.2f} s")
    if status not in (None, "200"):
        return f"{text} (**{status}**)"
    return text


def previous(entries, days):
    """The newest valid entry at least `days` before the latest one."""
    latest = datetime.date.fromisoformat(entries[-1]["date"])
    for e in reversed(entries[:-1]):
        if e.get("valid", True) and (latest - datetime.date.fromisoformat(e["date"])).days >= days:
            return e
    return None


def trend(directory=HISTORY, window=14):
    lines = ["# Performance trend", "",
             "Generated by `bench/ab/history.py trend` from the weekly A/B run on `main` " +
             "(`bench/ab/daily.py`); do not edit. Each row is one query shape over one range on the same "
             "fresh stack and seeded data every day: the proxy built from `main` against Loki direct, warm p50 "
             f"(the first run is cold). Day and week columns compare with the previous run and the run seven "
             f"or more days earlier; a move counts only beyond {NOISE * 100:.0f}% and {MIN_DELTA * 1000:.0f} ms. "
             f"The sparkline is the last {window} runs of the proxy's warm p50. Each set has a section per Loki "
             "profile (aligned: the stack's Loki, align_queries_with_step on and freshness 0s; loki-defaults: Loki "
             "with its own defaults). ‡ marks a build that did not run the setting of the profile (it is shown, never "
             "compared); † after a Loki cold time means its results cache answered that run, so it is no reference.",
             ""]
    files = sorted(glob.glob(os.path.join(directory, "*.jsonl")))
    if not files:
        lines.append("No history yet.")
    for path in files:
        entries = [e for e in read(path)]
        if not entries:
            continue
        last = entries[-1]
        day, week = previous(entries, 1), previous(entries, 7)
        cur = rows_of(last)
        d_rows = rows_of(day) if day else {}
        w_rows = rows_of(week) if week else {}
        recent = entries[-window:]
        profile = profile_of(last)
        lines += [f"## {last['set']}" + ("" if profile == over2x.LEGACY_PROFILE else f" ({profile})"), "",
                  f"Latest {last.get('measured_at') or last['date']} (`{(last.get('commit') or '?')[:10]}`, {last.get('runs')} runs"
                  f"{'' if last.get('valid', True) else ', **invalid: VictoriaLogs restarted**'}); "
                  f"previous {day['date'] if day else '—'}; week {week['date'] if week else '—'}.", "",
                  "| shape | range | proxy p50 | Δ day | Δ week | Loki p50 | proxy ÷ Loki | cold proxy / Loki | result vs Loki | trend |",
                  "|---|---|--:|--:|--:|--:|--:|--:|---|---|"]
        for key, row in cur.items():
            ratio = "—"
            if row.get("like_for_like") is False:
                ratio = "‡"  # the build did not run the setting of the line's Loki profile: not compared
            elif row["status"] == "200" and row["loki_status"] == "200" and row["p50"] and row["loki_p50"]:
                ratio = f"{row['p50'] / row['loki_p50']:.2f}×"
            d = d_rows.get(key, {}).get("p50") if d_rows.get(key, {}).get("status") == "200" else None
            w = w_rows.get(key, {}).get("p50") if w_rows.get(key, {}).get("status") == "200" else None
            series = [rows_of(e).get(key, {}).get("p50") for e in recent]
            parity = row["parity"] if row["parity"] != "n/a" else "—"
            lines.append(
                f"| {row['shape'].replace('|', chr(92) + '|')} | {row['range']} | {secs(row['p50'], row['status'])} | "
                f"{moved(d, row['p50']) if row['status'] == '200' else ''} | "
                f"{moved(w, row['p50']) if row['status'] == '200' else ''} | "
                f"{secs(row['loki_p50'], row['loki_status'])} | {ratio} | "
                f"{secs(row['cold'], row['status'])} / {secs(row['loki_cold'], row['loki_status'])}"
                f"{' †' if row.get('loki_cold_computed') is False else ''} | {parity} | "
                f"{spark(series)} |")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def slower(old, new):
    return old is not None and new is not None and new > old * (1 + NOISE) and new - old > MIN_DELTA


def faster(old, new):
    return old is not None and new is not None and new < old / (1 + NOISE) and old - new > MIN_DELTA


def loki_colds(directory=HISTORY, spec=None):
    """{(profile, run_of(line)): {(set, shape, range): Loki's cold seconds}} over every full valid line, for
    runner_speed: only colds Loki computed (its results cache did not answer) of at least SPEED_MIN_S."""
    spec = spec or load_spec()
    out = {}
    for path in sorted(glob.glob(os.path.join(directory, "*.jsonl"))):
        for e in read(path):
            want = full_ranges(spec, e.get("set", ""))
            if not e.get("valid", True) or not is_full(e, want):
                continue
            colds = out.setdefault((profile_of(e), run_of(e)), {})
            for key, r in rows_of(e).items():
                v = r.get("loki_cold")
                if (r.get("loki_status") == "200" and r.get("loki_cold_computed") is not False
                        and isinstance(v, (int, float)) and v >= SPEED_MIN_S):
                    colds[(e["set"], *key)] = v
    return out


def runner_speed(colds, profile, old, new):
    """How much slower the runner of line new is than the runner of line old (both lines of one profile): the median
    of new / old over the Loki cold times both runs computed. Loki's version and the seeded data are the same from
    run to run, so a move of all of Loki's times together is the machine, which moves the proxy's times as much.
    1.0 with fewer than SPEED_MIN_ROWS rows in common (a cut-down run, the first run of a profile)."""
    a, b = colds.get((profile, run_of(old)), {}), colds.get((profile, run_of(new)), {})
    ratios = sorted(b[k] / a[k] for k in a.keys() & b.keys())
    if len(ratios) < SPEED_MIN_ROWS:
        return 1.0
    mid = len(ratios) // 2
    return ratios[mid] if len(ratios) % 2 else (ratios[mid - 1] + ratios[mid]) / 2


def at_speed(v, factor):
    """An earlier line's seconds at the runner speed of a later line (runner_speed)."""
    return v * factor if v is not None else None


def speed_note(factor):
    """The runner speed in an alert's text when it moved beyond 5%."""
    return f"; the runner {factor:.2f}× by Loki's cold times" if abs(factor - 1) > 0.05 else ""


def short(sha):
    return (sha or "?")[:10]


def same(parity):
    # "same" and the tolerance pass "same series, sum ±0.24%"; "differs" and "n/a" are not.
    return isinstance(parity, str) and parity.startswith("same")


def fails_like_loki(row):
    """An error Loki gives too, with the same result: a fix towards Loki, not a new error."""
    return row.get("status") == row.get("loki_status") and same(row.get("parity"))


def read_ratchet(directory=HISTORY):
    """(entries, problem): a file that cannot be read gives no entries and a problem; an entry without
    its set, shape and range is skipped with a warning."""
    path = os.path.join(directory, RATCHET)
    if not os.path.exists(path):
        return [], ""
    try:
        with open(path) as f:
            rows = json.load(f)
        if not isinstance(rows, list):
            raise ValueError("not a list")
    except ValueError as e:  # includes json.JSONDecodeError
        return [], f"{RATCHET} cannot be read ({e}); the ratchet is left alone this run"
    good = [r for r in rows if isinstance(r, dict) and all(isinstance(r.get(k), str) for k in ("set", "shape", "range"))]
    if len(good) != len(rows):
        print(f"warning: {len(rows) - len(good)} entries of {RATCHET} lack set, shape or range; skipped "
              "(and dropped when the file is next written)", file=sys.stderr)
    return good, ""


def write_ratchet(rows, directory=HISTORY):
    rows = sorted(rows, key=lambda r: (r["set"], r["shape"], r["range"]))
    with open(os.path.join(directory, RATCHET), "w") as f:
        f.write(json.dumps(rows, indent=1, sort_keys=True, ensure_ascii=False) + "\n")


def cold_slower(row):
    """The proxy's cold run is slower than a Loki cold run Loki computed, beyond the noise rule."""
    return (row["status"] == "200" and row.get("loki_status") == "200" and row.get("loki_cold_computed") is True
            and slower(row["loki_cold"], row["cold"]))


def instant_loss(row):
    """Why a ratcheted row is no longer as good as Loki on this line alone, or "". The results are compared
    only when Loki answered 200: a Loki failure says nothing about the proxy."""
    if row["parity"] == "differs" and row.get("loki_status") == "200":
        return "result differs from Loki"
    if row["status"] != "200" and not fails_like_loki(row):
        return f"status {row['status'] or 'none'}"
    return ""


def ratchet_loss(row, old):
    """Why a ratcheted row is lost, or "". A different result or an error counts at once; a cold run slower
    than Loki's only when the previous line was too (one cold run is one sample)."""
    if instant_loss(row):
        return instant_loss(row)
    if cold_slower(row) and old and cold_slower(old):
        return (f"cold {secs(old['cold'])} → {secs(row['cold'])} against Loki's computed "
                f"{secs(old['loki_cold'])} → {secs(row['loki_cold'])}, held for two runs")
    return ""


def ratchets(row):
    """A row enters the ratchet when its result matches Loki's, it answers 200 and its cold run is
    no slower than the cold run Loki computed (never the warm p50: that is Loki's results cache)."""
    return (same(row["parity"]) and row["status"] == "200" and row.get("loki_status") == "200"
            and row.get("loki_cold_computed") is True and row["cold"] is not None and row["loki_cold"] is not None
            and row["cold"] <= row["loki_cold"])


def line_bands(name, e, times=False):
    """(profile, set, shape, range, mode) -> over2x.band of every pair of a line both sides answered comparably
    (with times: (band, the proxy's seconds)). The profile is the line's: the same row in two profiles is two
    pairs, each against its own Loki; a build that was not like-for-like has no pair."""
    out, profile = {}, profile_of(e)
    for key, row in rows_of(e).items():
        for mode, pair in over2x.history_pairs(row).items():
            if over2x.judge(*pair) in ("above", "within"):
                b = over2x.band(*pair[:2])
                out[(profile, name, *key, mode)] = (b, pair[0]) if times else b
    return out


def distributions(bands):
    """profile -> mode -> over2x.distribution, from {(profile, set, shape, range, mode): band}."""
    out = {}
    for profile in over2x.PROFILES:
        mine = [(k[4], v) for k, v in bands.items() if k[0] == profile]
        if mine:
            out[profile] = over2x.distribution(mine)
    return out


def settled(old, new):
    """The band of each row of new for the ratchet: a move to a worse band counts only when the proxy's own time
    got slower beyond noise (25% and 50 ms) between the two lines. A row whose proxy time held while Loki's moved
    (Loki's warm is its results cache), or that crossed a band edge by a few milliseconds, keeps its old band."""
    out = {}
    for k, (b, proxy) in new.items():
        was, before = old[k]
        worse = over2x.BANDS.index(b) > over2x.BANDS.index(was)
        out[k] = b if not worse or slower(before, proxy) else was
    return out


def week_before(new, older):
    """The newest earlier full line at least seven days older than new (older is newest first), or None."""
    day = datetime.date.fromisoformat(new["date"])
    return next((e for e, _ in older if (day - datetime.date.fromisoformat(e["date"])).days >= 7), None)


def profile_state(directory, spec, sets=None):
    """(set, profile) -> {"last": date of the newest full valid line, "current": the newest such date over the
    profiles of the set, "like_for_like": that line has a row of a build that ran the profile's setting,
    "stale": the line is older than another profile's, or has no like-for-like row}. A profile that ran
    this run is current; one whose file stopped growing (the aligned profile without a build that supports
    -align-queries-with-step) is stale, and over_2x judges nothing in it."""
    found = {}
    for path in sorted(glob.glob(os.path.join(directory, "*.jsonl"))):
        entries = read(path)
        if not entries:
            continue
        name, profile = entries[-1]["set"], profile_of(entries[-1])
        want = full_ranges(spec, name)
        if want is None or (sets is not None and name not in sets):
            continue
        full = [e for e in entries if e.get("valid", True) and is_full(e, want)]
        if full:
            newest = full[-1]
            lfl = any(r[newest["cols"].index("like_for_like")] is not False for r in newest["rows"]) \
                if "like_for_like" in newest["cols"] else True
            found[(name, profile)] = {"last": newest["date"], "stamp": stamp(newest), "like_for_like": lfl}
    newest = {}
    for (name, _), v in found.items():
        if name not in newest or v["stamp"] > newest[name]["stamp"]:
            newest[name] = v
    for (name, _), v in found.items():
        # Compared by run, not by date: a manual run of one day that did not run a profile leaves the profile's
        # line of the day's earlier run behind it. The profiles of one run share a stamp.
        v["current"] = newest[name]["last"]
        v["stale"] = v["stamp"] < newest[name]["stamp"] or not v["like_for_like"]
    for v in found.values():
        del v["stamp"]
    return found


def alerts(directory=HISTORY, sets=None, spec=None, bounds=None):
    """Transitions between each set's newest line and the earlier full measurements, plus the ratchet.

    Only full measurements count (is_full), on either side: a cut-down manual run is neither compared nor a
    baseline, and each row is compared with the newest earlier full line that has it. Only sets in shapes.json
    are looked at; sets limits it to the sets a run just wrote. Pure: ratchet.json is read, never written.
    bounds: the registry's perf: blocks (over2x.read_bounds, the default).
    """
    spec = spec or load_spec()
    out = {"regressions": [], "improvements": [], "ratchet_lost": [], "ratchet_added": [], "loki_failed": [],
           "ratchet_unmeasured": 0, "ratchet_problem": "", "range": {},
           "over_2x_new": [], "over_2x_added": [], "over_2x_removed": [], "over_2x_pending": [], "over_2x_stale": [],
           "over_2x_unjudged": [],
           "locked_pending": [], "lost_below": [], "between": [], "lockable": [], "distribution": {},
           "distribution_ratchet": [], "acceptance_problem": ""}
    if bounds is None:
        try:
            bounds = over2x.read_bounds(spec=spec)
        except (OSError, ValueError, KeyError) as e:
            bounds, out["acceptance_problem"] = None, f"the registry's perf: blocks cannot be read ({e!r}); no row is locked this run"
    # Active once the registry carries perf: blocks for the shapes measured (as the above-2× list once seeded).
    out["acceptance_active"] = bool(bounds and any(i in bounds["blocks"] for ids in bounds["covers"].values()
                                                   for i in ids))
    cur_bands, prev_bands, week_bands, items, commit = {}, {}, {}, {}, ""
    entries_held, out["ratchet_problem"] = read_ratchet(directory)
    held = {(r["set"], r["shape"], r["range"]): r for r in entries_held}
    # Without the list (it is seeded by over2x.py seed) there is nothing to keep and nothing to compare with.
    baseline_path = os.path.join(directory, over2x.BASELINE_NAME)
    out["over_2x_active"] = os.path.exists(baseline_path)
    listed, out["over_2x_problem"] = over2x.read_baseline(baseline_path)
    listed = {k: dict(v) for k, v in listed.items()}
    added, measured, looked = [], set(), set()
    colds = loki_colds(directory, spec)
    states = profile_state(directory, spec, sets)
    for (name, profile), v in sorted(states.items()):
        if v["stale"]:
            out["over_2x_stale"].append({"set": name, "profile": profile, "last": v["last"], "current": v["current"],
                                         "why": "no like-for-like row" if not v["like_for_like"] else "did not run"})
    stale = {(r["set"], r["profile"]) for r in out["over_2x_stale"]}
    out["over_2x_unjudged"] = [r for k, r in sorted(listed.items()) if (k[1], k[0]) in stale]
    for path in sorted(glob.glob(os.path.join(directory, "*.jsonl"))):
        entries = read(path)
        name = entries[-1]["set"] if entries else ""
        profile = profile_of(entries[-1]) if entries else ""
        want = full_ranges(spec, name)
        if want is None or (sets is not None and name not in sets):
            continue
        new = entries[-1]
        if not new.get("valid", True) or not is_full(new, want):
            continue
        looked.add(name)
        # Earlier full lines, newest first, each with its rows.
        older = [(e, rows_of(e)) for e in reversed(entries[:-1]) if e.get("valid", True) and is_full(e, want)
                 and e.get("loki_reference") == new.get("loki_reference")]
        cur = rows_of(new)
        commit = commit or short(new.get("commit"))
        if older:
            out["range"][name] = f"{short(older[0][0].get('commit'))}..{short(new.get('commit'))}"
        cur_bands.update(line_bands(name, new, True))
        if older:
            prev_bands.update(line_bands(name, older[0][0], True))
        week = week_before(new, older)
        if week:
            week_bands.update(line_bands(name, week, True))

        def alert(kind, key, detail, first):
            return {"set": name, "shape": key[0], "range": key[1], "kind": kind, "detail": detail,
                    "commits": f"{short(first.get('commit'))}..{short(new.get('commit'))}"}

        for key, row in cur.items():
            measured.add((name, *key))
            # A row of a build that did not run the profile's setting is kept but takes part in no comparison
            # with Loki: no result transition, no ratchet, no above-2× row (its timing against its own earlier
            # lines is still a trend).
            lfl = row.get("like_for_like") is not False
            hist = [(e, rs[key]) for e, rs in older if key in rs]
            (prev, old), (prev2, old2) = (hist[0] if hist else ({}, None)), (hist[1] if len(hist) > 1 else ({}, {}))
            if row.get("loki_status") not in (None, "200") and not fails_like_loki(row):
                out["loki_failed"].append({"set": name, "shape": key[0], "range": key[1], "kind": "loki",
                                           "detail": f"Loki status {row['loki_status']}, proxy status "
                                                     f"{row['status'] or 'none'}; the result is not compared"})
            if old:
                # A result is compared only when Loki answered 200 on both lines.
                if lfl and old.get("like_for_like") is not False and old.get("loki_status") == "200" \
                        and row.get("loki_status") == "200":
                    if same(old["parity"]) and row["parity"] == "differs":
                        out["regressions"].append(alert("result", key, "result vs Loki: same → differs", prev))
                    elif old["parity"] == "differs" and same(row["parity"]):
                        out["improvements"].append(alert("result", key, "result vs Loki: differs → same", prev))
                if old["status"] == "200" and row["status"] != "200" and not fails_like_loki(row):
                    out["regressions"].append(alert("status", key, f"status 200 → {row['status'] or 'none'}", prev))
                elif (old["status"] not in (None, "200") and row["status"] == "200"
                      and row.get("loki_status") != old["status"]):
                    # Not while Loki still gives that error: the proxy now answers where Loki does not.
                    out["improvements"].append(alert("status", key, f"status {old['status']} → 200", prev))
                if old["status"] == "200" and row["status"] == "200":
                    # An earlier p50 is compared at the newer run's runner speed (runner_speed): a runner that is
                    # slower or faster as a whole moves every target's times together, Loki's and the release's too.
                    speed = runner_speed(colds, profile, prev, new)
                    span = f"warm p50 {secs(old['p50'])} → {secs(row['p50'])}"
                    if faster(at_speed(old["p50"], speed), row["p50"]):
                        out["improvements"].append(alert("faster", key, span + speed_note(speed), prev))
                    elif (slower(at_speed(old["p50"], speed), row["p50"]) and row["verdict"] == "slower"
                          and old["verdict"] != "slower"):
                        out["regressions"].append(alert(
                            "slower", key, f"{span}, and slower than the release in the same run{speed_note(speed)}",
                            prev))
                    # Worse than the run before both of them, in both: one run of noise is not a regression.
                    # The change happened after prev2, so that is where the range starts (and it was
                    # already reported when the first slow run itself was slower than the release).
                    elif (old2.get("status") == "200"
                          and slower(at_speed(old2["p50"], runner_speed(colds, profile, prev2, prev)), old["p50"])
                          and slower(at_speed(old2["p50"], runner_speed(colds, profile, prev2, new)), row["p50"])
                          and old["verdict"] != "slower"):
                        out["regressions"].append(alert(
                            "slower", key, f"warm p50 {secs(old2['p50'])} → {secs(old['p50'])} → {secs(row['p50'])}, "
                            f"held for two runs{speed_note(runner_speed(colds, profile, prev2, new))}", prev2))
            if out["over_2x_active"] and not out["over_2x_problem"] and (name, profile) not in stale:
                over_2x(out, listed, profile, name, key, row, old, new, prev)
            acceptance(out, bounds, items, profile, name, key, row, old, (prev, prev2), alert)
            where = (name, *key)
            if not lfl or new.get("loki_restarted"):
                pass  # a Loki recreated on the seeded data reads the store: its colds are no ratchet reference
            elif where in held and not out["ratchet_problem"]:
                reason = ratchet_loss(row, old)
                if reason:
                    # The range starts at the newest line the row was still as good as Loki on (or when the
                    # ratchet took it in), however many runs it has been lost.
                    start = next((e for e, r in hist if not instant_loss(r) and not cold_slower(r)),
                                 {"commit": held[where].get("commit")})
                    out["ratchet_lost"].append(alert("ratchet", key, reason, start))
            elif where not in held and ratchets(row) and not out["ratchet_problem"]:
                added.append({"set": name, "shape": key[0], "range": key[1], "added": new["date"],
                              "commit": new.get("commit") or ""})
    for k in ("regressions", "improvements", "ratchet_lost", "loki_failed"):
        out[k].sort(key=lambda a: (a["set"], a["shape"], a["range"], a["kind"]))
    for k in ("over_2x_new", "over_2x_added", "over_2x_removed", "over_2x_pending"):
        out[k].sort(key=lambda a: (over2x.PROFILES.index(a.get("profile") or over2x.LEGACY_PROFILE), a["set"],
                                   a["shape"], a["range"], over2x.MODES.index(a["mode"])))
    # Ratchet rows whose set was measured (or no longer exists) but whose shape/range this run did not.
    if out["acceptance_active"]:
        ready(out, bounds, items, looked)
    out["distribution"] = distributions({k: v[0] for k, v in cur_bands.items()})
    for against, other in ((("the previous full run", prev_bands), ("the full run a week earlier", week_bands))
                           if out["acceptance_active"] else ()):
        for profile in over2x.PROFILES:  # each profile is ratcheted against its own earlier lines
            common = {k for k in cur_bands.keys() & other.keys() if k[0] == profile}
            if not common:
                continue
            old = over2x.distribution((k[4], other[k][0]) for k in common)
            moved = settled(other, {k: cur_bands[k] for k in common})
            now = over2x.distribution((k[4], moved[k]) for k in common)
            out["distribution_ratchet"].append({"profile": profile, "against": against, "old": old, "new": now})
            for mode, kind, detail in over2x.ratchet_moves(old, now):
                what = "share below Loki" if kind == "share_below" else "rows above 2× Loki"
                out["regressions"].append({"set": "all sets", "shape": f"{profile} {mode}: {what}", "range": "—",
                                           "kind": "distribution", "detail": f"{detail}, against {against}",
                                           "commits": commit})
    out["regressions"].sort(key=lambda a: (a["set"], a["shape"], a["range"], a["kind"]))
    for k in ("locked_pending", "lost_below", "between"):
        out[k].sort(key=lambda a: (a["set"], a["shape"], a["range"], over2x.MODES.index(a["mode"])))
    out["ratchet_unmeasured"] = sum(1 for k in held if k not in measured and (
        k[0] in looked or (sets is None and full_ranges(spec, k[0]) is None)))
    out["ratchet_added"] = added
    out["ratchet"] = sorted(list(held.values()) + added, key=lambda r: (r["set"], r["shape"], r["range"]))
    gone = {over2x.key(r) for r in out["over_2x_removed"]}
    out["over_2x"] = [r for k, r in sorted(listed.items()) if k not in gone]
    return out


def over_2x(out, listed, profile, name, key, row, old, new, prev):
    """One history row against the above-2× Loki list, cold and warm, symmetric: a listed row within 2× on this
    line and on the previous full line is removed, an unlisted row above 2× on this line and on the previous
    full line is added (since the previous line's date), a lower ratio tightens a listed row. A row above 2× on
    this line only is reported as pending add, a listed row within 2× on this line only as pending removal.
    A listed cold row that is a first ask (over2x.first_ask_bound) is removed: it is held to its absolute bound
    instead (smoke.py), never to Loki's time."""
    k = (profile, name, key[0], key[1], "cold")
    if k in listed and over2x.first_ask_bound(key[0], key[1]) is not None:
        out["over_2x_removed"].append({**listed[k], "detail": "a first ask on a proxy without the selector's state: "
                                       "held to its absolute bound (shapes.json first_ask_max_s), not to Loki's time"})
    for mode, pair in over2x.history_pairs(row).items():
        k, state = (profile, name, key[0], key[1], mode), over2x.judge(*pair)
        measured = over2x.ratio(*pair[:2])
        detail = f"{secs(pair[0])} against Loki's {secs(pair[1])}, {over2x.times(measured)}" + (
            f" (inside the {over2x.MIN_GAP * 1000:.0f} ms floor)" if state == "within" and (measured or 0) > over2x.RATIO
            else "")
        if k not in listed:
            if state == "above":
                twice = bool(old) and over2x.judge(*over2x.history_pairs(old)[mode]) == "above"
                item = {"profile": profile, "set": name, "shape": key[0], "range": key[1], "mode": mode, "kind": "over_2x",
                        "detail": detail + (", and above 2× on the previous run too" if twice else "; added if the next run agrees"),
                        "commits": short(new.get("commit"))}
                if twice:
                    listed[k] = {**over2x.entry(profile, name, key[0], key[1], mode, pair[0], pair[1]),
                                 "since": prev["date"], "commit": prev.get("commit") or ""}
                    out["over_2x_added"].append(item)
                else:
                    out["over_2x_new"].append(item)
            continue
        if state == "above" and measured is not None and measured < listed[k]["ratio"]:
            listed[k].update(ratio=measured, proxy_s=pair[0], loki_s=pair[1])
        if state != "within":
            continue
        before = over2x.judge(*over2x.history_pairs(old)[mode]) if old else ""
        item = {**listed[k], "detail": detail + (", and within 2× on the previous run too" if before == "within"
                                                  else "; removed if the next run agrees")}
        out["over_2x_removed" if before == "within" else "over_2x_pending"].append(item)


def acceptance(out, bounds, items, profile, name, key, row, old, prevs, alert):
    """One history row against the registry's perf: blocks, cold and warm: a locked row above its bound (a
    regression, or pending for a first cold run), a row that lost its place below Loki, a row between 1× and
    2×, and the per-item counts ready() reads."""
    prev, prev2 = prevs
    for mode, pair in over2x.history_pairs(row).items():
        b = over2x.bound_for(bounds, name, key[0], mode)
        limit = b["max_ratio"] if b["locked"] else over2x.RATIO
        for item in (bounds or {}).get("covers", {}).get((name, key[0]), []):
            block = bounds["blocks"].get(item)
            if block and block["locked"] is not True and mode in block["modes"]:
                st = over2x.judge(*pair, bound=block["max_ratio"])
                before = over2x.judge(*over2x.history_pairs(old)[mode], bound=block["max_ratio"]) if old else ""
                c = items.setdefault(item, {"within": 0, "above": 0})
                c["within"] += st == "within" and before == "within"
                c["above"] += "above" in (st, before)
        state = over2x.judge(*pair, bound=limit)
        if state not in ("above", "within"):
            continue
        measured = over2x.ratio(*pair[:2])
        where = {"profile": profile, "set": name, "shape": key[0], "range": key[1], "mode": mode, "ratio": measured,
                 "detail": f"{mode} {secs(pair[0])} against Loki's {secs(pair[1])}, {over2x.times(measured)}"}
        if b["locked"] and state == "above":
            since = ", ".join(f"{i} since {bounds['blocks'][i]['locked_since']}" for i in b["locked_by"])
            before = over2x.judge(*over2x.history_pairs(old)[mode], bound=limit) if old else ""
            text = f"{where['detail']}, above its {over2x.times(limit)} bound in the {profile} profile (locked: {since})"
            if mode == "warm" or before == "above":
                out["regressions"].append(alert("locked", key, text + ("" if mode == "warm" else ", held for two runs"),
                                                prev2 if mode == "cold" and prev2 else prev or {}))
            else:
                out["locked_pending"].append({**where, "detail": text + "; a regression if the next run agrees"})
        band = over2x.band(*pair[:2])
        if band == "between":
            out["between"].append({**where, "exception": b["exception"], "locked": b["locked"]})
        if old and band in ("between", "above"):
            before = over2x.history_pairs(old)[mode]
            if (over2x.judge(*before) in ("above", "within") and over2x.band(*before[:2]) == "below"
                    and slower(before[0], pair[0])):
                out["lost_below"].append({**where, "detail": f"{where['detail']}; below Loki on the previous run "
                                          f"({secs(before[0])} against {secs(before[1])})"})


def ready(out, bounds, items, looked):
    """Unlocked items every set of whose shapes this run measured, with at least one row within their bound on
    this line and the previous one and none above it on either: ready to lock (by people, `over2x.py locks
    lock`)."""
    sets_of = {}
    for (set_name, _), ids in bounds["covers"].items():
        for i in ids:
            sets_of.setdefault(i, set()).add(set_name)
    for item, c in sorted(items.items()):
        if c["within"] and not c["above"] and sets_of.get(item, set()) <= looked:
            out["lockable"].append(item)


def acceptance_history(directory=HISTORY, spec=None):
    """The distribution of every run of the history, per Loki profile: per run, the full valid lines of the
    current sets of each profile (the aligned file holds every line written before the profiles existed). A day
    with two runs has two entries; a line written before runs were stamped stands for its date and commit."""
    spec = spec or load_spec()
    runs = {}
    for name in spec["sets"]:
        want = full_ranges(spec, name)
        if not want:
            continue
        for profile in over2x.PROFILES:
            for e in read(os.path.join(directory, history_name(name, profile))):
                if e.get("valid", True) and is_full(e, want):
                    d = runs.setdefault(run_of(e), {"date": e["date"], "ref": e.get("loki_reference"), "profiles": {}})
                    d["date"] = min(d["date"], e["date"])
                    p = d["profiles"].setdefault(profile, {"sets": 0, "bands": {}})
                    p["sets"] += 1
                    p["bands"].update(line_bands(name, e))
    out = []
    for key, d in sorted(runs.items()):
        profiles = {}
        for profile, p in d["profiles"].items():
            dist = over2x.distribution((k[4], v) for k, v in p["bands"].items())
            profiles[profile] = {"sets": p["sets"],
                                 **{m: {k: dist[m][k] for k in ("rows", "share_below", "below", "close", "between", "above",
                                                                 "share_green")}
                                    for m in dist}}
        out.append({"date": d["date"], **({"measured_at": key[0]} if "T" in key[0] else {}),
                    "commits": [short(key[1])], **({"loki_reference": d["ref"]} if d["ref"] else {}), "profiles": profiles})
    return {"about": "The distribution of proxy ÷ Loki over the rows each weekly run compared, one entry per run (both answered 200; "
                     "on cold, Loki's results cache did not answer), per Loki profile (aligned: the stack's Loki; "
                     "loki-defaults: Loki with its own defaults; days before the profiles existed are aligned, "
                     "measured with an unaligned proxy side): below Loki, close to Loki (within "
                     f"{over2x.DIST_NOISE * 100:.0f}% or {over2x.MIN_GAP * 1000:.0f} ms), between 1× and 2× and above "
                     "2×. Generated by bench/ab/history.py from the JSONL lines; see bench/ab/README.md.",
            "targets": {"share_below": "most queries below Loki (above 50%)", "above": "worst case at most 2× (0)",
                        "share_green": f"{over2x.GREEN_SHARE:g}% of rows green (below Loki or within the noise of it)"},
            "days": out}


LOKI_DEFAULTS = "loki-defaults"
NO_BOUNDS = {"blocks": {}, "covers": {}}


def full_lines(directory, spec, name, profile):
    """The full valid lines of one set and profile, oldest first."""
    want = full_ranges(spec, name)
    if not want:
        return []
    return [e for e in read(os.path.join(directory, history_name(name, profile))) if e.get("valid", True) and is_full(e, want)]


def replay_over_2x(directory, spec, rows, profile=LOKI_DEFAULTS):
    """(rows, left, added, pending): the above-2× list rows after the daily history of `profile` is replayed
    run by run through alerts() (the lines of each file up to that run, and the list as the run before left it),
    the rows that left and the rows that were added, each with the date of the run that did it, and the rows
    above 2× on the newest run only (pending add). Nothing in `directory` is touched."""
    dates = {stamp(e): e["date"] for name in spec["sets"] for e in full_lines(directory, spec, name, profile)}
    left, added, pending = [], [], []
    with tempfile.TemporaryDirectory() as tmp:
        for at in sorted(dates):
            day = dates[at]
            for path in glob.glob(os.path.join(directory, "*.jsonl")):
                lines = [e for e in read(path) if stamp(e) <= at]
                with open(os.path.join(tmp, os.path.basename(path)), "w") as f:
                    f.writelines(json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n" for e in lines)
            over2x.write_baseline(rows, os.path.join(tmp, over2x.BASELINE_NAME))
            a = alerts(tmp, None, spec, bounds=NO_BOUNDS)
            left += [{**r, "left": day} for r in a["over_2x_removed"]]
            added += [{**r, "added": day} for r in a["over_2x_added"]]
            pending = a["over_2x_new"]
            rows = a["over_2x"]
    return rows, left, added, pending


def reseed_over_2x(directory=HISTORY, spec=None):
    """Move the rows listed before the profiles existed to the profile the weekly run measures them in.

    Those rows were measured with a proxy side that did not align queries with the step against the stack's
    Loki (profile aligned, proxy_side unaligned). Builds still have no -align-queries-with-step, so that
    profile has not run since 2026-10-28 and nothing judged them. loki-defaults is the profile with the same
    proxy side, and the only one measured daily. The rows become loki-defaults rows (their `since` kept) and
    the daily history of that profile is replayed through alerts(): the list is what the daily rule (a row is
    added after two consecutive full runs above 2×, removed after two within) makes of it, run by run.
    Returns {"rows", "before", "after", "left", "reseeded", "seeded", "warnings"}; nothing is written."""
    spec = spec or load_spec()
    listed, problem = over2x.read_baseline(os.path.join(directory, over2x.BASELINE_NAME))
    if problem:
        raise ValueError(problem)
    legacy = {k: r for k, r in listed.items() if r.get("proxy_side") == "unaligned"}
    if not legacy:
        raise ValueError("no listed row is left from before the profiles existed (proxy_side unaligned): nothing to move")
    moved = {}
    for k, r in legacy.items():
        moved[(LOKI_DEFAULTS, *k[1:])] = {x: v for x, v in {**r, "profile": LOKI_DEFAULTS}.items() if x != "proxy_side"}
    start = {**{k: r for k, r in listed.items() if k not in legacy}, **{k: r for k, r in moved.items() if k not in listed}}
    rows, left, added, pending = replay_over_2x(directory, spec, list(start.values()))
    keyed = {over2x.key(r): r for r in rows}
    left_keys = {over2x.key(r) for r in left}
    # a row that left and was added again later is "reseeded"; one added that never was listed is "seeded"
    again = [r for r in added if over2x.key(r) in left_keys and over2x.key(r) in keyed]
    new = [r for r in added if over2x.key(r) not in left_keys and over2x.key(r) not in moved and over2x.key(r) in keyed]
    return {"rows": rows, "before": list(listed.values()), "after": rows, "left": left,
            "reseeded": [keyed[over2x.key(r)] for r in again], "seeded": [keyed[over2x.key(r)] for r in new],
            "warnings": pending}


def count_table(rows):
    """'profile mode: n' per profile and mode, for the before and after of a reseed."""
    out = {}
    for r in rows:
        k = (r.get("profile") or over2x.LEGACY_PROFILE, r["mode"])
        out[k] = out.get(k, 0) + 1
    return out


def render_reseed(result):
    """The before and after of a reseed: per profile and mode, per set and mode, and who left and when."""
    before, after = count_table(result["before"]), count_table(result["after"])
    keys = sorted(set(before) | set(after), key=lambda k: (over2x.PROFILES.index(k[0]), over2x.MODES.index(k[1])))
    lines = ["| profile | mode | before | after |", "|---|---|--:|--:|"]
    lines += [f"| {p} | {m} | {before.get((p, m), 0)} | {after.get((p, m), 0)} |" for p, m in keys]
    lines.append(f"| total | | {len(result['before'])} | {len(result['after'])} |")
    per_set = {}
    for side in ("before", "after"):
        for r in result[side]:
            per_set.setdefault(r["set"], {}).setdefault(f"{side}_{r['mode']}", 0)
            per_set[r["set"]][f"{side}_{r['mode']}"] += 1
    lines += ["", "| set | cold before | cold after | warm before | warm after |", "|---|--:|--:|--:|--:|"]
    for name in sorted(per_set):
        c = per_set[name]
        lines.append(f"| {name} | {c.get('before_cold', 0)} | {c.get('after_cold', 0)} | {c.get('before_warm', 0)} | "
                     f"{c.get('after_warm', 0)} |")
    by_day = {}
    for r in result["left"]:
        by_day[r["left"]] = by_day.get(r["left"], 0) + 1
    again = {over2x.key(r) for r in result["reseeded"]}
    lines += ["", f"Left the list: {len(result['left'])} rows (" + ", ".join(f"{d}: {n}" for d, n in sorted(by_day.items())) +
              f"); {len(result['reseeded'])} of them were above 2× on two consecutive runs again and are listed again; "
              f"{len(result['seeded'])} loki-defaults rows that were not listed before were added by the rule "
              f"(above 2× on two consecutive runs); {len(result['warnings'])} more rows are above 2× on the newest "
              f"run only and stay pending add.",
              "", f"<details><summary>The {len(result['left'])} rows that left</summary>", "",
              "| set | shape | range | mode | ratio listed | left on | listed again |", "|---|---|---|---|--:|---|---|"]
    for r in sorted(result["left"], key=lambda r: (r["left"], r["set"], r["shape"], r["range"], over2x.MODES.index(r["mode"]))):
        lines.append(f"| {r['set']} | {r['shape'].replace('|', chr(92) + '|')} | {r['range']} | {r['mode']} | {r['ratio']:.2f}× | "
                     f"{r['left']} | {'yes' if over2x.key(r) in again else 'no'} |")
    return "\n".join([*lines, "", "</details>"])


PR_LIMIT = 50


def render_alerts(a, limit=None):
    """The alerts as markdown. limit caps the entries listed in all sections together (regressions first,
    then ratchet losses, improvements, Loki failures); the rest is counted."""
    shown, left = {}, limit
    for k in ("regressions", "ratchet_lost", "improvements", "loki_failed"):
        shown[k] = len(a[k]) if left is None else min(len(a[k]), left)
        left = left if left is None else left - shown[k]

    def items(key):
        rows = a[key][:shown[key]]
        text = [f"- `{r['set']}` {r['shape']} · {r['range']}: {r['detail']}" + (f" (`{r['commits']}`)" if r.get("commits") else "")
                for r in rows]
        if limit is not None:
            text = [t if len(t) <= 300 else t[:299] + "…" for t in text]
        if len(a[key]) > len(rows):
            text.append(f"… and {len(a[key]) - len(rows)} more, see the job summary")
        return text or ["none"]

    def over(key, cap):
        rows = a.get(key, [])
        text = [f"- `{r['set']}` ({r.get('profile') or over2x.LEGACY_PROFILE}) {r['shape']} · {r['range']} · "
                f"{r['mode']}: {r['detail']}" for r in rows[:cap]]
        if len(rows) > len(text):
            text.append(f"… and {len(rows) - len(text)} more, see the job summary")
        return text or ["none"]

    cap = None if limit is None else 20
    over_2x = ["## ⚠️ Above 2× Loki", "",
               f"**{over2x.count_line(a.get('over_2x', []))}.** Any shape × range slower than 2× Loki (cold, warm or "
               f"refresh) is a defect; the list is `bench/ab/history/{over2x.BASELINE_NAME}`, kept by the weekly run: a row is "
               "added after two consecutive full runs above 2× and removed after two within 2×.", "",
               f"Added: above 2× on two consecutive runs ({len(a.get('over_2x_added', []))}):", "",
               *over("over_2x_added", cap), "",
               f"Above 2× once, not listed: added if the next run agrees (pending add; a warning) "
               f"({len(a.get('over_2x_new', []))}):", "",
               *over("over_2x_new", cap), "",
               f"Removed: within 2× on two consecutive runs ({len(a.get('over_2x_removed', []))}):", "",
               *over("over_2x_removed", cap), "",
               f"Within 2× once, removed if the next run agrees ({len(a.get('over_2x_pending', []))}):", "",
               *over("over_2x_pending", cap), "",
               *stale_lines(a),
               *([f"**{a['over_2x_problem']}**", ""] if a.get("over_2x_problem") else [])] if a.get("over_2x_active") else []
    accept = render_acceptance(a, cap)
    held = f"Held: {len(a['ratchet'])} rows ({len(a['ratchet_added'])} added by this run)"
    if a.get("ratchet_unmeasured"):
        held += f"; {a['ratchet_unmeasured']} not measured by this run (renamed or removed shapes or sets?)"
    return "\n".join(
        [*over_2x, "## Regressions", "", *items("regressions"), "",
         "## Improvements", "", *items("improvements"), "",
         "## Ratchet", "", f"Lost ({len(a['ratchet_lost'])}):", "", *items("ratchet_lost"), "",
         f"{held}; the list is `bench/ab/history/{RATCHET}`.",
         *(["", f"**{a['ratchet_problem']}**"] if a.get("ratchet_problem") else []), "",
         *accept, "## Loki failed (informational)", "",
         "Rows where Loki did not answer 200: their results are not compared and they do not fail the run.", "",
         *items("loki_failed"), ""])


def stale_lines(a):
    """The listed rows nothing judged because their profile did not run (nothing when none is listed: a profile
    without listed rows that did not run is in the JSON as over_2x_stale and needs no line every day)."""
    counts = {}
    for r in a.get("over_2x_unjudged", []):
        p = r.get("profile") or over2x.LEGACY_PROFILE
        counts[p] = counts.get(p, 0) + 1
    out = []
    for p, n in sorted(counts.items()):
        mine = [r for r in a.get("over_2x_stale", []) if r["profile"] == p]
        out += [f"**Not judged: {n} listed {p} rows. The {p} profile did not run for {len(mine)} sets "
                f"(newest line {max(r['last'] for r in mine)}, the sets' newest {max(r['current'] for r in mine)}). A "
                f"listed row of a profile that did not run is neither removed nor tightened; the profile is judged "
                f"again from its next line.**", ""]
    return out


def render_acceptance(a, cap):
    """The acceptance section of the alerts: the distribution with the owner's targets, its ratchet and the
    flagged lists."""
    if not a.get("acceptance_active"):
        return []

    def listing(key, rows=None):
        rows = a.get(key, []) if rows is None else rows
        text = [f"- `{r['set']}` ({r.get('profile') or over2x.LEGACY_PROFILE}) {r['shape']} · {r['range']} · "
                f"{r['mode']}: {r['detail']}"
                + (f" (exception: {', '.join(r['exception'])})" if r.get("exception") else "")
                + (" · locked" if r.get("locked") else "") for r in rows[:cap]]
        if cap is not None and len(rows) > cap:
            text.append(f"… and {len(rows) - cap} more, see the job summary")
        return text or ["none"]

    out = ["## Acceptance versus Loki", "",
           "The owner's rule (2026-10-28): at most 2× Loki in the worst case; close to Loki in general; below Loki "
           "for most queries. Rows both sides answered comparably this run, by "
           f"`bench/ab/over2x.py` (below or above Loki beyond {over2x.DIST_NOISE * 100:.0f}% and "
           f"{over2x.MIN_GAP * 1000:.0f} ms). A row is green below Loki or within the noise of it; the target is "
           f"{over2x.GREEN_SHARE:g}% of rows green:", "",
           "| profile | mode | rows | below Loki | close | 1–2× | above 2× | green (below + close) | "
           f"{over2x.GREEN_SHARE:g}% green | worst case ≤ 2× |",
           "|---|---|--:|--:|--:|--:|--:|--:|---|---|"]
    for profile, dist in a["distribution"].items():
        for mode, d in dist.items():
            green = d.get("share_green", 0.0)
            out.append(f"| {profile} | {mode} | {d['rows']} | {d['below']} ({d['share_below']:.1f}%) | {d['close']} | "
                       f"{d['between']} | {d['above']} | {d.get('green', 0)} ({green:.1f}%) | "
                       f"{'✅' if green >= over2x.GREEN_SHARE else '❌'} | {'✅' if not d['above'] else '❌'} |")
    out += ["", "Ratchet (the rows comparable on both runs; a fall of the share below Loki beyond "
            f"{over2x.SHARE_NOISE_PP:g} points and {over2x.SHARE_NOISE_ROWS} rows, or a rise of the rows above 2× beyond "
            f"{over2x.OVER_NOISE_PP:g} points and {over2x.OVER_NOISE_ROWS} rows, is a regression above):", ""]
    for r in a.get("distribution_ratchet", []):
        out.append(f"- {r.get('profile', over2x.LEGACY_PROFILE)} against {r['against']}: " + "; ".join(
            f"{m} {r['old'][m]['share_below']:.1f}% → {r['new'][m]['share_below']:.1f}% below, "
            f"{r['old'][m]['above']} → {r['new'][m]['above']} above 2× ({r['new'][m]['rows']} rows)"
            for m in r["new"] if m in r["old"]))
    if not a.get("distribution_ratchet"):
        out.append("- no earlier full run to compare with")
    without = [r for r in a.get("between", []) if not r.get("exception")]
    out += ["", f"Locked rows above their bound once (cold: a regression if the next run agrees) "
            f"({len(a.get('locked_pending', []))}):", "", *listing("locked_pending"), "",
            f"Lost below-Loki: below Loki on the previous run, above it now (flagged, not failing) "
            f"({len(a.get('lost_below', []))}):", "", *listing("lost_below"), "",
            f"1–2× Loki without an effort exception (flagged for review: below Loki is the target) ({len(without)}):", "",
            *listing("between", without), "",
            f"1–2× Loki with an effort exception (accepted up to the bound) "
            f"({len(a.get('between', [])) - len(without)}):", "",
            *listing("between", [r for r in a.get("between", []) if r.get("exception")]), "",
            f"Ready to lock: every row within the bound on this run and the previous one "
            f"({len(a.get('lockable', []))}; lock with `python3 bench/ab/over2x.py locks lock <id>` in a pull request):",
            "", *([f"- `{i}`" for i in a.get("lockable", [])[:cap]] or ["none"]), ""]
    if a.get("acceptance_problem"):
        out += [f"**{a['acceptance_problem']}**", ""]
    return out


def write_alerts(directory=HISTORY, sets=None, json_out="", markdown_out="", body_out="", spec=None):
    """alerts(), with ratchet.json updated (additions only) and the outputs written; body_out gets the
    markdown capped to PR_LIMIT entries for a pull request body."""
    a = alerts(directory, sets, spec)
    os.makedirs(directory, exist_ok=True)
    if not a["ratchet_problem"]:
        write_ratchet(a["ratchet"], directory)
    # alerts adds a row after two consecutive runs above 2×, removes one after two within 2× and tightens a ratio.
    if a["over_2x_active"] and not a["over_2x_problem"]:
        over2x.write_baseline(a["over_2x"], os.path.join(directory, over2x.BASELINE_NAME))
    if json_out:
        with open(json_out, "w") as f:
            json.dump(a, f, indent=1, sort_keys=True, ensure_ascii=False)
            f.write("\n")
    for path, limit in ((markdown_out, None), (body_out, PR_LIMIT)):
        if path:
            with open(path, "w") as f:
                f.write(render_alerts(a, limit))
    return a


def write_acceptance(directory=HISTORY, spec=None):
    with open(os.path.join(directory, ACCEPTANCE), "w") as f:
        f.write(json.dumps(acceptance_history(directory, spec), indent=1, sort_keys=True, ensure_ascii=False) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("append")
    a.add_argument("summaries", nargs="+")
    a.add_argument("--commit", default="")
    a.add_argument("--dir", default=HISTORY)
    t = sub.add_parser("trend")
    t.add_argument("--dir", default=HISTORY)
    t.add_argument("--out", default=os.path.join(HISTORY, "trend.md"))
    lc = sub.add_parser("last-commit")
    lc.add_argument("--dir", default=HISTORY)
    al = sub.add_parser("alerts")
    al.add_argument("--dir", default=HISTORY)
    al.add_argument("--sets", default="", help="comma-separated sets (default: all)")
    al.add_argument("--json", default="")
    al.add_argument("--markdown", default="")
    al.add_argument("--body", default="", help="markdown capped for a pull request body")
    ac = sub.add_parser("acceptance")
    ac.add_argument("--dir", default=HISTORY)
    rs = sub.add_parser("over-2x-reseed")
    rs.add_argument("--dir", default=HISTORY)
    rs.add_argument("--write", action="store_true", help="rewrite over-2x-loki.json (default: print the result only)")
    args = ap.parse_args()
    if args.cmd == "append":
        for path in args.summaries:
            with open(path) as f:
                target, added = append(json.load(f), args.dir, args.commit)
            print(f"{'appended to' if added else 'already recorded in'} {target}")
    elif args.cmd == "last-commit":
        print(last_commit(args.dir))
    elif args.cmd == "over-2x-reseed":
        result = reseed_over_2x(args.dir)
        print(render_reseed(result))
        if args.write:
            over2x.write_baseline(result["rows"], os.path.join(args.dir, over2x.BASELINE_NAME))
            print(f"wrote {os.path.join(args.dir, over2x.BASELINE_NAME)}")
    elif args.cmd == "acceptance":
        write_acceptance(args.dir)
        print(f"wrote {os.path.join(args.dir, ACCEPTANCE)}")
    elif args.cmd == "alerts":
        a = write_alerts(args.dir, [x for x in args.sets.split(",") if x] or None, args.json, args.markdown,
                         args.body)
        if not args.markdown:
            print(render_alerts(a), end="")
    else:
        text = trend(args.dir)
        with open(args.out, "w") as f:
            f.write(text)
        print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
