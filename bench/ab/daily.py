#!/usr/bin/env python3
"""Weekly full A/B run from main: the last release vs main vs Loki, every set, every range.

The scheduled workflow (.github/workflows/perf-daily.yaml) runs this on a
fresh runner and opens a bot pull request with what it writes:

  bench/ab/results/daily-<set>.json   the latest full run's summary per set
                                      (report.py format; overwritten by each
                                      full run of every set, the git history
                                      keeps every run) against the stack's
                                      Loki ("aligned" profile);
  bench/ab/results/daily-<set>.loki-defaults.json
                                      the same against Loki with its own
                                      defaults (the "loki-defaults" profile)
  bench/ab/history/<set>.jsonl        one appended line per set per run (a second
                                      run of a day is a second line)
  bench/ab/history/<set>.loki-defaults.jsonl   the same, per profile
  bench/ab/history/trend.md           day-over-day and week-over-week report
  bench/ab/history/ratchet.json       rows as good as Loki (only ever added to)
  bench/ab/history/over-2x-loki.json  rows above 2x Loki (a row is added after two
                                      consecutive runs above 2x and removed after two
                                      within 2x; one run is a warning, see over2x.py)
  bench/ab/history/acceptance.json    per run, the rows below Loki, close, 1-2x
                                      and above 2x (history.py acceptance)
  <out>/alerts.md, alerts.json        regressions, improvements and ratchet
  alerts-body.md                      losses of this run's lines (not committed:
                                      they describe one run; the workflow puts
                                      them in the pull request, capped, and fails
                                      on them)
  conformance/registry/generated/perf-evidence.json, conformance/reports/
  performance.md and gaps.md          regenerated from the new results
  README.md, docs/real-window-         the "Quality and performance vs Loki" section
  compatibility-gaps.md               between the quality-summary markers
  website/src/data/quality-vs-loki.json the same figures for the website
  bench/ab/history/translation-overhead.json and the README's translation overhead table

  python3 bench/ab/daily.py --out /tmp/ab-daily                 # everything
  python3 bench/ab/daily.py --out /tmp/ab-daily --sets control --max-range 3h --runs 3 --no-write
  python3 bench/ab/daily.py --out /tmp/ab-smoke --smoke         # the daily report's perf smoke (smoke.py)

--smoke measures the main shapes of every set at 1h and 6h (bench/ab/smoke.py), three runs each, and writes only
its own history (bench/ab/history/daily-smoke/) and <out>/smoke.json and smoke.md: results/, the weekly history,
its trend, ratchet and above-2x list, and every report and README section are left alone.

Both Loki profiles run on the one seeded stack (stack.PROFILES; pr_smoke.py has the
rules): Loki is recreated between them on the same data and every build restarts with the
profile's flags. aligned runs when a build supports -align-queries-with-step, for the
range-metric shapes only (the only queries the flag changes); loki-defaults runs every shape.

The baseline is the newest release tag reachable from HEAD (--baseline-ref
to override), so each day also shows what main has gained since the release.
Ranges are each set's own, up to --max-range (the seeded window is sized from
it); 7d is not seeded.
"""
import argparse
import datetime
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import selection  # noqa: E402
import history  # noqa: E402
import over2x  # noqa: E402
import perfhistory
import pr_smoke  # noqa: E402
import smoke  # noqa: E402
import stack  # noqa: E402

ROOT = stack.ROOT
RESULTS = os.path.join(HERE, "results")
PY = sys.executable
# The files holding the generated "Quality and performance vs Loki" section (conformance/scripts/perf_evidence.py).
QUALITY_SUMMARY_FILES = ("README.md", "docs/real-window-compatibility-gaps.md")
SITE_DATA_FILE = "website/src/data/quality-vs-loki.json"
# Daily data profile: a batch per 30 s at a third of the PR smoke's line rate
# (about 25 lines/s), so the ~24.4 h seed (24h + the runs' shifts + margin)
# stays near 2.2 M lines and 120 k streams on a hosted runner. Fixed: every
# day of history measures the same data.
DAILY_BATCH, DAILY_INTERVAL = 60, 30


def write_history(summaries, out, commit):
    """The weekly history after a run: the summaries' lines, the trend, the acceptance, the alerts and the files they
    keep (ratchet.json, over-2x-loki.json), all written by test/perf/cmd/perfhistory (perfhistory.py)."""
    written = perfhistory.append(summaries, history.HISTORY, commit)
    perfhistory.run("trend", "-dir", history.HISTORY, "-out", os.path.join(history.HISTORY, "trend.md"))
    # The distribution per day, from the history lines (apart from the alerts: their failure must not leave it stale).
    perfhistory.run("acceptance", "-dir", history.HISTORY)
    # Only the sets this run wrote: a manual run of one set must not report the others' old lines again.
    # Alerts are a report: a failure here is logged and the day is still delivered.
    try:
        alerts = os.path.join(out, "alerts.json")
        perfhistory.run("alerts", "-dir", history.HISTORY, "-sets", ",".join(written), "-json", alerts,
                        "-markdown", os.path.join(out, "alerts.md"), "-body", os.path.join(out, "alerts-body.md"))
        with open(alerts) as f:
            found = json.load(f)
        stack.log(f"alerts: {len(found['regressions'])} regressions, {len(found['improvements'])} improvements, "
                  f"{len(found['ratchet_lost'])} ratchet losses, {len(found['loki_failed'])} Loki failures, "
                  f"ratchet {len(found['ratchet'])} rows (+{len(found['ratchet_added'])}, "
                  f"{found['ratchet_unmeasured']} not measured), above 2x Loki {len(found['over_2x'])} rows "
                  f"(+{len(found['over_2x_added'])}, -{len(found['over_2x_removed'])}, "
                  f"{len(found['over_2x_new'])} pending add)")
    except (subprocess.CalledProcessError, OSError, ValueError, KeyError, TypeError) as e:
        stack.log(f"alerts failed, the day is delivered without them: {e!r}")
    return written


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="scratch directory for raw rows, logs and binaries")
    ap.add_argument("--baseline-ref", default="", help="default: newest v* tag reachable from HEAD")
    ap.add_argument("--sets", default="", help="comma-separated sets (default: all)")
    ap.add_argument("--max-range", default=None, help=f"default {history.FULL_MAX_RANGE} ({smoke.MAX_RANGE} with --smoke)")
    ap.add_argument("--runs", type=int, default=None, help=f"default {history.FULL_RUNS} ({smoke.RUNS} with --smoke)")
    ap.add_argument("--smoke", action="store_true", help="the daily perf smoke (smoke.py): main shapes, 1h and 6h")
    ap.add_argument("--long-runs", type=int, default=3, help="runs of ranges >= 24h for the baseline build")
    ap.add_argument("--noise", type=float, default=0.25)
    ap.add_argument("--min-delta", type=float, default=0.05)
    ap.add_argument("--timeout", type=int, default=180)
    ap.add_argument("--service", default="loki-vl-proxy-underscore")
    ap.add_argument("--proxy-port", type=int, default=23190)
    ap.add_argument("--seed-timeout", type=int, default=3600)
    ap.add_argument("--profiles", choices=pr_smoke.PROFILE_MODES, default="auto",
                    help="Loki profiles to run (pr_smoke.py): auto = loki-defaults, plus aligned for the range-metric "
                         "shapes when a build supports -align-queries-with-step")
    ap.add_argument("--no-write", action="store_true", help="do not touch results/, history/ or conformance reports")
    ap.add_argument("--keep-stack", action="store_true")
    stack.stack_args(ap, profile=False)
    args = ap.parse_args()
    if args.max_range is None:
        args.max_range = smoke.MAX_RANGE if args.smoke else history.FULL_MAX_RANGE
    if args.runs is None:
        args.runs = smoke.RUNS if args.smoke else history.FULL_RUNS
    out = os.path.abspath(args.out)
    os.makedirs(out, exist_ok=True)
    t0 = time.time()
    # One stamp for the whole invocation, shared by every summary it writes: it names the run in the history
    # (history.py: stamp, run_of) and gives all of its lines one date, even when the run crosses midnight.
    measured_at = datetime.datetime.fromtimestamp(t0, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    run_id = ".".join(x for x in (os.environ.get("GITHUB_RUN_ID"), os.environ.get("GITHUB_RUN_ATTEMPT")) if x)

    with open(os.path.join(HERE, "shapes.json")) as f:
        spec = selection.load_shapes(f.read())
    range_defs = spec["ranges"]
    max_secs = range_defs[args.max_range][0]
    sets = [s for s in args.sets.split(",") if s] or list(spec["sets"])
    # The smoke's shapes and ranges per set; a set with neither of its ranges is the weekly run's alone.
    smoke_plan = smoke.plan(spec) if args.smoke else {}
    if args.smoke:
        sets = [s for s in sets if s in smoke_plan]
    baseline = args.baseline_ref or pr_smoke.git("describe", "--tags", "--abbrev=0", "--match", "v*", "HEAD")
    head = pr_smoke.git("rev-parse", "HEAD")
    stack.log(f"daily: {baseline} vs main {head[:10]} vs Loki; sets {sets}; ranges up to {args.max_range}")

    st = stack.stack_from(args)
    proxies, trees, summaries = [], {}, []
    phases, profile_meta = {}, {}
    clock = time.time()

    def lap(name):
        nonlocal clock
        phases[name] = round(time.time() - clock)
        clock = time.time()

    try:
        # Planned from source (the seed does not depend on it, the order of the profiles does); the built
        # binaries' probe decides what runs.
        planned = (pr_smoke.source_supports_align(None) or pr_smoke.source_supports_align(baseline))
        every = {name: (smoke_plan[name][0] if args.smoke else [sh["name"] for sh in spec["sets"][name]["shapes"]])
                 for name in sets}
        runs, skipped = pr_smoke.plan_profiles(args.profiles, {"sets": every}, spec, planned)
        profiles = pr_smoke.execution_order(runs)
        if profiles:
            st.profile = profiles[0]
        st.up()
        seed_s = max_secs + 60 * args.runs + 900
        end = int(time.time()) // 60 * 60
        bins = {name: os.path.join(out, f"proxy-{name}") for name in ("release", "main")}
        try:
            trees.update(stack.build_and_seed(st, [("main", None, bins["main"]), ("release", baseline, bins["release"])],
                                              (seed_s, end, args.seed_timeout, DAILY_BATCH, DAILY_INTERVAL)))
            st.fresh_loki(seed_s, end, args.seed_timeout)
        except BaseException as e:
            trees.update(getattr(e, "trees", {}))
            raise
        lap("seed_and_build")
        specs = [("release", bins["release"], trees["release"], args.proxy_port),
                 ("main", bins["main"], trees["main"], args.proxy_port + 2)]
        supported = {name: stack.probe_align_support(binary) for name, binary, _, _ in specs}
        # The builds that know it report each request's own VictoriaLogs calls (reuse.py); the baseline release may not.
        calls_header = {name: stack.probe_calls_header_support(binary) for name, binary, _, _ in specs}
        for profile in profiles:
            if profile == "aligned" and args.profiles == "auto" and not any(supported.values()):
                skipped[profile] = "the built binaries do not know -align-queries-with-step"
                continue
            restarted = profile != profiles[0]
            settings = st.set_profile(profile, (end - seed_s, end), args.seed_timeout)
            st.loki_reads("check", st.loki, stack.count_query(600), end - seed_s, end)
            first = len(proxies)
            stack.start_proxies(specs, out, st, args.service, proxies, profile=profile, supported=supported,
                                calls_header=calls_header)
            here = proxies[first:]
            unlike = [p.name for p in here if not stack.like_for_like(profile, p.align)]
            profile_meta[profile] = {"loki": settings, "proxy_align": {p.name: p.align for p in here},
                                     "not_like_for_like": unlike}
            targets = [("release", here[0].url), ("main", here[1].url), ("loki", st.loki)]
            for _, set_name, names in (r for r in runs if r[0] == profile):
                ranges = [r for r in (smoke_plan[set_name][1] if args.smoke else spec["sets"][set_name]["ranges"])
                          if range_defs[r][0] <= max_secs]
                if not ranges:
                    stack.log(f"skipping set {set_name}: no range up to {args.max_range}")
                    continue
                summary = pr_smoke.run_matrix(set_name, names, targets, args, end, st, out, args.runs, ranges=ranges,
                                              label="daily-smoke" if args.smoke else "daily",
                                              extra=["--long-runs", f"release={args.long_runs}", "--proxy-metrics",
                                                     # The smoke measures an exact repeat apart from the repeat that moves
                                                     # the window (perf_matrix.py --exact-repeat, judged in smoke.py).
                                                     *(["--exact-repeat"] if args.smoke else [])],
                                              profile=profile, unlike=unlike)
                summary["baseline_ref"], summary["commit"] = baseline, head
                summary["measured_at"], summary["date"] = measured_at, measured_at[:10]
                if run_id:
                    summary["run"] = run_id
                summary["proxy_align"] = profile_meta[profile]["proxy_align"]
                summary["loki_restarted"] = restarted
                summaries.append(summary)
                if not all(p.alive() for p in here):
                    raise RuntimeError("a proxy died during the run; see the proxy logs in " + out)
            lap(profile)
            for p in here:
                p.stop()
    finally:
        stack.teardown(proxies, trees.values(), st, args.keep_stack)

    meta = {"baseline": baseline, "commit": head, "runs": args.runs, "max_range": args.max_range,
            "elapsed_s": round(time.time() - t0), "sets": sets, "phases_s": phases,
            "profiles": {p: {"ran": p in profile_meta, **profile_meta.get(p, {}),
                             **({"why_not": skipped[p]} if p in skipped else {})} for p in stack.PROFILES},
            "valid": all(s.get("valid", True) for s in summaries)}
    with open(os.path.join(out, "meta.json"), "w") as f:
        json.dump(meta, f, indent=1)
    if args.no_write:
        stack.log(f"--no-write: summaries left in {out}")
        return 0 if meta["valid"] else 2
    if not meta["valid"]:
        # An invalid run (VictoriaLogs restarted) is not evidence: keep it out
        # of results and history, fail the job so the next day retries.
        stack.log("run invalid (VictoriaLogs restarted); nothing written")
        return 2
    if args.smoke:
        verdict = smoke.write(summaries, out, measured_at[:10], head)
        stack.log(f"smoke: {verdict['rows']} rows, {len(verdict['over_2x'])} above 2x Loki, "
                  f"{len(verdict['ratchet_lost'])} ratchet rows lost; history in {smoke.DIRECTORY}")
        return 0
    # results/ is what the README and the reports show, and they state one run: only a full run of every set
    # replaces it. A run of some sets, or a cut-down one, still enters the history (judged if it is a full
    # measurement of its sets) but leaves the figures of the last complete run alone.
    complete = (args.runs == history.FULL_RUNS and range_defs[args.max_range][0] >= range_defs[history.FULL_MAX_RANGE][0]
                and all(n in sets for n in spec["sets"] if history.full_ranges(spec, n)))
    if not complete:
        stack.log("not a full run of every set: results/ is left as the last complete run wrote it")
    for summary in summaries:
        profile = summary["profile"]
        suffix = "" if profile == over2x.LEGACY_PROFILE else f".{profile}"
        if complete:
            with open(os.path.join(RESULTS, f"daily-{summary['set']}{suffix}.json"), "w") as f:
                json.dump(summary, f, indent=1)
    write_history(summaries, out, head)
    for script in ("perf_evidence.py", "gaps.py"):
        subprocess.run([PY, os.path.join(ROOT, "conformance/scripts", script)], cwd=ROOT, check=True)
    # The README and docs section states this day's figures (perf_evidence.py --quality-summary).
    for target in QUALITY_SUMMARY_FILES:
        subprocess.run([PY, os.path.join(ROOT, "conformance/scripts/perf_evidence.py"), "--quality-summary", target],
                       cwd=ROOT, check=True)
    # The README's translation overhead table is measured on the same machine and rendered from its results.
    subprocess.run([PY, os.path.join(ROOT, "conformance/scripts/translation_overhead.py"), "--measure", "--readme",
                    "README.md"], cwd=ROOT, check=True)
    # The website shows the same figures (perf_evidence.py --site-data).
    subprocess.run([PY, os.path.join(ROOT, "conformance/scripts/perf_evidence.py"), "--site-data", SITE_DATA_FILE],
                   cwd=ROOT, check=True)
    stack.log(f"weekly run written in {(time.time() - t0) / 60:.1f} min")
    return 0


if __name__ == "__main__":
    sys.exit(main())
