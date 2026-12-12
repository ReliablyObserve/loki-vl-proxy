"""Unit tests for the generated "Quality and performance vs Loki" section (conformance/scripts/perf_evidence.py,
--quality-summary): the marker replacement, the figures it renders from given inputs, the Loki profile choice, the Loki
version read from the compose pin, and the staleness check on the committed README.md and docs page."""
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, os.path.join(REPO, "conformance", "scripts"))
import perf_evidence as pe  # noqa: E402
sys.path.insert(0, os.path.join(REPO, "scripts", "ci"))
import generated_files  # noqa: E402

START, END = pe.SUMMARY_START, pe.SUMMARY_END
TARGETS = ("README.md", "docs/real-window-compatibility-gaps.md")


def workload(pairs, comparable, faster, par, slower, cold=(0.1, 0.2), warm=(0.03, 0.04)):
    return {"pairs": pairs, "comparable": comparable, "cold": {"faster": faster, "par": par, "slower": slower},
            "cand_cold": [cold[0]], "ref_cold": [cold[1]], "cand_warm": [warm[0]], "ref_warm": [warm[1]]}


def inputs(**changes):
    q = {
        "loki": "3.7.9", "date": "2026-10-28", "profile": "aligned", "commits": ["507915a5d2aaaa"], "sets": 25,
        "ranges": ["1h", "24h"],
        "summary": {"pairs": 100, "comparable": 80, "results": {"same": 70, "differs": 25, "not compared": 5},
                    "cold": {"faster": 40, "par": 30, "slower": 10},
                    "workloads": {pe.WORKLOADS[0]: workload(10, 2, 0, 1, 1),
                                  pe.WORKLOADS[1]: workload(20, 20, 10, 6, 4),
                                  pe.WORKLOADS[2]: workload(20, 10, 1, 5, 4),
                                  pe.WORKLOADS[3]: workload(50, 48, 29, 19, 0)},
                    "metadata": {"Labels (label browser)": {"pairs": 4, "served": 4, "cand_warm": [0.01],
                                                            "ref_warm": [0.03]}}},
        "distribution": {"cold": {"rows": 80, "below": 40, "close": 20, "between": 10, "above": 10, "share_below": 50.0},
                         "warm": {"rows": 90, "below": 9, "close": 71, "between": 5, "above": 5, "share_below": 10.0}},
        "targets": {"share_below": "most queries below Loki (above 50%)"},
        "over": {"rows": [
            {"set": "s", "mode": "cold", "shape": "slow one", "range": "24h", "proxy_s": 9.0, "loki_s": 1.0},
            {"set": "s", "mode": "cold", "shape": "slow two", "range": "6h", "proxy_s": 3.0, "loki_s": 1.0},
            {"set": "s", "mode": "warm", "shape": "repeat one", "range": "1h", "proxy_s": 2.0, "loki_s": 0.5}]},
        # The run shown measures the listed rows as the list does, unless a test says otherwise.
        "over_latest": {("s", "slow one", "24h", "cold"): ("above", 9.0, 1.0),
                        ("s", "slow two", "6h", "cold"): ("above", 3.0, 1.0),
                        ("s", "repeat one", "1h", "warm"): ("above", 2.0, 0.5)},
        "blocks": {"a": {"locked": True}, "b": {"locked": False}},
        "stats": {"endpoints": 33, "implemented": 23, "with_differential_tests": 18, "proven": 11,
                  "execution": {"native_vl": 6}},
        "states": {"proven": 6, "partial": 12, "gap": 3},
        "differences": [
            {"id": "x/open-one", "title": "`| keep` drops a label (open)", "status": "open", "impact": "explore-visible"},
            {"id": "x/open-two", "title": "An ungrouped sum is empty (open)", "status": "open", "impact": "explore-visible"},
            {"id": "x/doc", "title": "kept", "status": "documented", "impact": "api-only"},
            {"id": "x/fixed", "title": "fixed one (fixed)", "status": "fixed", "impact": "explore-visible"}],
        "claims": ["a zero divisor is NaN"], "ranked_signature": True,
    }
    q.update(changes)
    return q


class MarkerTest(unittest.TestCase):
    def test_text_outside_the_markers_is_untouched_and_the_replacement_is_idempotent(self):
        text = f"head\n\n## Section\n\n{START}\n\nold body\n\n{END}\n\ntail\n"
        once = pe.replace_section(text, "new body")
        self.assertEqual(once, f"head\n\n## Section\n\n{START}\n\nnew body\n\n{END}\n\ntail\n")
        self.assertEqual(pe.replace_section(once, "new body"), once)

    def test_missing_duplicate_or_reversed_markers_are_refused(self):
        for text in ("no markers", f"{START}\nonly start", f"only end\n{END}", f"{START}\n{END}\n{START}\n{END}",
                     f"{END}\n{START}"):
            with self.assertRaises(ValueError, msg=text):
                pe.replace_section(text, "body")

    def test_writing_a_file_without_markers_fails_and_leaves_it_alone(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "page.md")
            with open(path, "w") as f:
                f.write("# no markers\n")
            self.assertEqual(pe.write_quality_summary(path), 1)
            with open(path) as f:
                self.assertEqual(f.read(), "# no markers\n")


class VersionTest(unittest.TestCase):
    def test_the_loki_version_is_the_default_of_loki_image(self):
        self.assertEqual(pe.pinned_loki("image: ${LOKI_IMAGE:-grafana/loki:3.7.9}\n"), "3.7.9")

    def test_a_compose_file_without_the_pin_is_an_error(self):
        with self.assertRaises(ValueError):
            pe.pinned_loki("image: grafana/loki:3.7.9\n")


class RenderTest(unittest.TestCase):
    def test_states_the_position_with_dates_version_and_counts(self):
        text = pe.render_quality_summary(inputs())
        for want in ("Loki v3.7.9", "measured on 2026-10-28 at commit `507915a5d2`", "25 query-shape sets over 1h to 24h",
                     "**40 of 80** comparable pairs are faster (50%)", "**30 of 80** pairs are within noise (38%)",
                     "**10 of 80** pairs are slower (12%)", "**70 of 100** pairs return the same result as Loki (70%)",
                     "**25 of 100** pairs return a different result", "**50.0%** (40 of 80 rows)",
                     "**3 shape, range and mode rows are on the above-2× list for the `aligned` profile**",
                     "1 of 2 covered registry items are locked", "| Behaviour and feature items | 6 proven, 12 partial, 3 gaps |",
                     "**3**: 2 open, 1 documented, 0 owner-kept, 0 upstream",
                     "A zero divisor is NaN.", pe.SCOPE_SENTENCE):
            self.assertIn(want, text)

    def test_says_which_profile_is_shown_and_that_the_stack_differs_from_loki_defaults(self):
        text = pe.render_quality_summary(inputs())
        self.assertIn("Loki profile shown: `aligned`", text)
        self.assertIn("differ from Loki's own defaults (align_queries_with_step off", text)
        shown = pe.render_quality_summary(inputs(profile="loki-defaults"))
        self.assertIn("Loki profile shown: `loki-defaults`", shown)
        self.assertIn("The `aligned` profile", shown)

    def test_the_list_sentence_counts_only_the_profile_shown(self):
        mixed = [{**r, "profile": "aligned"} for r in inputs()["over"]["rows"]] + [
            {"set": "s", "mode": "cold", "shape": "defaults only", "range": "1h", "proxy_s": 5.0, "loki_s": 1.0,
             "profile": "loki-defaults"}]
        latest = {**inputs()["over_latest"], ("s", "defaults only", "1h", "cold"): ("above", 5.0, 1.0)}
        defaults = pe.render_quality_summary(inputs(profile="loki-defaults", over={"rows": mixed}, over_latest=latest))
        self.assertIn("**1 shape, range and mode rows are on the above-2× list for the `loki-defaults` profile**", defaults)
        self.assertIn("`defaults only` over 1h", defaults)
        self.assertNotIn("slow one", defaults)
        aligned = pe.render_quality_summary(inputs(over={"rows": mixed}))
        self.assertIn("**3 shape, range and mode rows are on the above-2× list for the `aligned` profile**", aligned)
        self.assertNotIn("defaults only", aligned)
        none = pe.render_quality_summary(inputs(profile="loki-defaults", over={"rows": mixed[:3]}))
        self.assertIn("No row is on the above-2× list for the `loki-defaults` profile.", none)

    def test_a_profile_that_did_not_run_that_day_is_said_not_to_be_measured(self):
        last = {"aligned": "2026-10-28", "loki-defaults": "2026-11-02"}
        stale = pe.render_quality_summary(inputs(profile="loki-defaults", date="2026-11-02", profile_last=last))
        self.assertIn("The `aligned` profile (", stale)
        self.assertIn("did not run on 2026-11-02 (its newest weekly run is 2026-10-28), so it is not shown, and no row is "
                      "judged in it.", stale)
        self.assertNotIn("is measured too", stale)
        ran = pe.render_quality_summary(inputs(profile="loki-defaults", date="2026-11-02",
                                               profile_last={"aligned": "2026-11-02", "loki-defaults": "2026-11-02"}))
        self.assertIn("is measured too: the distribution table below shows both profiles", ran)
        never = pe.render_quality_summary(inputs(profile="loki-defaults", profile_last={"aligned": "", "loki-defaults": "x"}))
        self.assertIn("The `aligned` profile has no valid weekly run yet.", never)

    def test_the_top_open_differences_are_ranked_and_exclude_fixed_rows(self):
        text = pe.render_quality_summary(inputs())
        self.assertIn("The 2 open differences with the most impact (all explore-visible): "
                      "`x/open-one` (`| keep` drops a label), `x/open-two` (an ungrouped sum is empty)", text)
        self.assertNotIn("x/fixed", text)
        self.assertNotIn("x/doc`", text.split("most impact")[1])

    def test_largest_gaps_come_from_the_above_2x_list_by_seconds_behind(self):
        text = pe.render_quality_summary(inputs())
        self.assertIn("Largest gaps on that list in the run shown, first request: `slow one` over 24h, **9.00 s** "
                      "against **1.00 s**; `slow two` over 6h", text)
        self.assertIn("Largest gaps on that list in the run shown, repeat: `repeat one` over 1h", text)
        self.assertNotIn("In the run shown, **", text)  # every listed row is still above 2×: nothing to add

    def test_largest_gaps_quote_the_run_shown_and_leave_out_rows_it_measured_within_2x(self):
        # The list still holds "slow one" (it leaves after two runs within 2×), but the run shown measured it at
        # 1.2× and "slow two" at a new figure; "repeat one" was not measured.
        latest = {("s", "slow one", "24h", "cold"): ("within", 1.2, 1.0),
                  ("s", "slow two", "6h", "cold"): ("above", 2.5, 1.0)}
        text = pe.render_quality_summary(inputs(over_latest=latest))
        self.assertIn("**3 shape, range and mode rows are on the above-2× list", text)
        self.assertIn("In the run shown, **1** of those rows measured above 2× Loki and **1** within 2×; 1 could not "
                      "be judged", text)
        self.assertIn("first request: `slow two` over 6h, **2.50 s** against **1.00 s**.", text)
        self.assertNotIn("`slow one` over 24h", text)
        self.assertNotIn("9.00 s", text)
        self.assertNotIn("Largest gaps on that list in the run shown, repeat", text)

    def test_the_distribution_table_shows_both_profiles_with_the_rows_not_judged(self):
        bands = {"aligned": {"cold": {"rows": 10, "below": 7, "close": 2, "between": 1, "above": 0,
                                      "loki_failed": 1, "proxy_failed": 0, "cache_served": 4}},
                 "loki-defaults": {"cold": {"rows": 20, "below": 10, "close": 6, "between": 2, "above": 2,
                                            "loki_failed": 3, "proxy_failed": 1, "cache_served": 5},
                                   "warm": {"rows": 25, "below": 5, "close": 20, "between": 0, "above": 0,
                                            "loki_failed": 3, "proxy_failed": 1, "cache_served": 0}}}
        text = pe.render_quality_summary(inputs(profile_bands=bands))
        rows = [line for line in text.splitlines() if line.startswith("| `")]
        self.assertEqual(rows, [
            "| `loki-defaults` | first | 20 | 10 (50.0%) | 6 (30.0%) | 2 (10.0%) | **2 (10.0%)** | 3 / 1 / 5 |",
            "| `loki-defaults` | repeat | 25 | 5 (20.0%) | 20 (80.0%) | 0 (0.0%) | **0 (0.0%)** | 3 / 1 / — |",
            "| `aligned` | first | 10 | 7 (70.0%) | 2 (20.0%) | 1 (10.0%) | **0 (0.0%)** | 1 / 0 / 4 |"])
        self.assertIn("**Distribution versus Loki in the run shown, both Loki profiles**", text)
        self.assertNotIn("Distribution versus Loki in the run shown", pe.render_quality_summary(inputs()))

    def test_the_workload_tables_give_medians_with_the_verdict_icon(self):
        text = pe.render_quality_summary(inputs())
        self.assertIn("**By workload in the run shown**", text)
        rows = [line for line in text.splitlines() if line.startswith("| ") and " / " in line and "**" in line]
        # First requests as p50 · p90 · slowest; the repeat p50 of 0.03 against 0.04 s is noise (on par).
        self.assertIn("| Drilldown and Explore pages | 20 | 10 / 6 / 4 | **0.10 · 0.10 · 0.10 s** | 0.20 · 0.20 · 0.20 s | "
                      "🟡 **0.03 s** | 0.04 s |", rows)
        self.assertEqual(len([r for r in rows if r.startswith("| Metadata and label browser")]), 1)
        # A metadata call with no first-request times still renders, with dashes.
        self.assertIn("| Labels (label browser) | 4 | 4 | ⚪ **—** | — | 🟡 **0.01 s** | 0.03 s |", text)
        self.assertIn("**🟢 Where the proxy is better than Loki**", text)
        self.assertIn("**🔴 Where it is worse**", text)
        self.assertIn("🔴 Above 2× Loki", pe.render_quality_summary(inputs(profile_bands={"aligned": {"cold": {
            "rows": 1, "below": 1, "close": 0, "between": 0, "above": 0, "loki_failed": 0, "proxy_failed": 0,
            "cache_served": 0}}})))

    def test_open_differences_are_split_by_where_grafana_shows_them(self):
        found = [{"id": f"c{i}", "title": "A difference", "status": "open", "impact": imp}
                 for i, imp in enumerate(["explore-visible"] * 3 + ["drilldown-visible", "api-only", "edge"])]
        found.append({"id": "d", "title": "A difference", "status": "documented", "impact": "explore-visible"})
        text = pe.render_quality_summary(inputs(differences=found))
        self.assertIn("| Open differences visible in Grafana (registry impact) | **4 of 6**: 3 Explore, 1 Logs Drilldown, "
                      "0 Grafana datasource; 1 API only, 1 edge cases |", text)

    def test_spread_heaviest_and_losses_show_the_slow_tail(self):
        rows = [{"workload": pe.WORKLOADS[3], "shape": f"s{i}", "range": "24h", "verdict": "faster",
                 "proxy": 0.1 * i, "loki": 1.0 * i, "proxy_repeat": None, "loki_repeat": None} for i in range(1, 13)]
        rows.append({"workload": pe.WORKLOADS[3], "shape": "slow", "range": "1h", "verdict": "slower",
                     "proxy": 0.9, "loki": 0.3, "proxy_repeat": None, "loki_repeat": None})
        rows.append({"workload": pe.WORKLOADS[3], "shape": "hit", "range": "24h", "verdict": "faster",
                     "proxy": 0.01, "loki": 50.0, "proxy_repeat": None, "loki_repeat": None})
        q = inputs()
        q["summary"]["rows"] = rows
        text = pe.render_quality_summary(q)
        self.assertIn("**By time range, first request**", text)
        heavy = text.split("**The heaviest queries for Loki in the run shown**")[1].split("**Where")[0]
        self.assertEqual(heavy.count("| `"), 10)
        self.assertIn("| `hit` | 24h | Metric queries | **0.01 s** ‡ | 50.00 s | 🟢 5000.0× faster |", heavy)
        self.assertIn("‡ The proxy answered a first request over 6h or more", heavy)
        self.assertIn("| `slow` | 1h | Metric queries | **0.90 s** | 0.30 s | 🔴 3.0× slower |", text)
        self.assertEqual(pe.percentile([3, 1, 2, 4], 0.5), 2)
        self.assertEqual(pe.percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 0.9), 9)
        self.assertEqual(pe.spread([0.1, 0.2, 5.0]), "0.20 · 5.00 · 5.00 s")
        self.assertFalse(pe.maybe_cached({"range": "1h", "proxy": 0.01}))
        self.assertTrue(pe.maybe_cached({"range": "24h-20s", "proxy": 0.01}))

    def test_readiness_by_client_counts_the_endpoints_each_client_calls(self):
        endpoints = [
            {"id": "q", "consumers": ["explore", "api"], "execution": "hybrid", "tests_vs_loki": 2, "state": "proven"},
            {"id": "l", "consumers": ["explore", "drilldown", "api"], "execution": "native_vl", "tests_vs_loki": 0,
             "state": "partial"},
            {"id": "s", "consumers": ["api"], "execution": "not_implemented", "tests_vs_loki": 0, "state": "gap"},
        ]
        found = [{"id": "d1", "title": "A difference", "status": "open", "impact": "explore-visible"},
                 {"id": "d2", "title": "A difference", "status": "documented", "impact": "explore-visible"}]
        text = pe.render_quality_summary(inputs(endpoints=endpoints, differences=found))
        self.assertIn("| Grafana Explore | 2 | 2 (100%) | 1 (50%) | 1 (50%) | 1 |", text)
        self.assertIn("| Logs Drilldown | 1 | 1 (100%) | 0 (0%) | 0 (0%) | 0 |", text)
        self.assertIn("| Loki API clients | 3 | 2 (67%) | 1 (33%) | 1 (33%) | 0 |", text)
        self.assertNotIn("Grafana Loki datasource |", text)

    def test_no_history_wording(self):
        text = pe.render_quality_summary(inputs()).lower()
        for word in ("fixed since", "changelog", "pull request", "#8"):
            self.assertNotIn(word, text)

    def test_links_are_relative_to_where_the_section_is_published(self):
        readme, docs = pe.render_quality_summary(inputs()), pe.render_quality_summary(inputs(), True)
        self.assertIn("(docs/performance.md#current-position-versus-loki)", readme)
        self.assertIn("(conformance/reports/parity-gaps.md)", readme)
        self.assertIn("(performance.md#current-position-versus-loki)", docs)
        self.assertIn("(https://github.com/ReliablyObserve/loki-vl-proxy/blob/main/conformance/reports/parity-gaps.md)", docs)
        self.assertIn("(compatibility-coverage.md)", docs)

    def test_the_ranked_answer_note_needs_its_test(self):
        self.assertIn("ranked points", pe.render_quality_summary(inputs()))
        self.assertNotIn("ranked points", pe.render_quality_summary(inputs(ranked_signature=False)))


class DailyRunsTest(unittest.TestCase):
    def setUp(self):
        self._results = pe.RESULTS
        self._tmp = tempfile.TemporaryDirectory()
        pe.RESULTS = self._tmp.name

    def tearDown(self):
        pe.RESULTS = self._results
        self._tmp.cleanup()

    def save(self, name, date, profile=None, valid=True, set_name="s"):
        summary = {"set": set_name, "date": date, "valid": valid, "label": name, "candidate": "main",
                   "reference": "loki", "baseline": "release",
                   "rows": [{"shape": "a", "range": "1h", "status": {}, "cold": {}, "p50": {}, "verdict": "same"}]}
        if profile:
            summary["profile"] = profile
        with open(os.path.join(self._tmp.name, name), "w") as f:
            json.dump(summary, f)

    def run_daily(self):
        return pe.daily_runs({"s": {"shapes": [{"name": "a"}]}}, [])

    def test_the_newest_valid_date_and_the_aligned_profile_are_chosen(self):
        self.save("daily-s.json", "2026-10-27")
        self.save("daily-t.json", "2026-10-28", valid=False, set_name="s")
        latest, date, profile = self.run_daily()
        self.assertEqual((date, profile, len(latest)), ("2026-10-27", "aligned", 1))

    def test_loki_defaults_is_shown_when_that_profile_ran_that_day(self):
        self.save("daily-s.json", "2026-10-28")
        self.save("daily-s.loki-defaults.json", "2026-10-28", profile="loki-defaults")
        latest, date, profile = self.run_daily()
        self.assertEqual((date, profile), ("2026-10-28", "loki-defaults"))
        self.assertEqual({s["profile"] for _, s, _ in latest.values()}, {"loki-defaults"})

    def summary(self, name, date, commit, rows, profile="loki-defaults", set_name="s"):
        summary = {"set": set_name, "date": date, "valid": True, "label": name, "candidate": "main",
                   "reference": "loki", "baseline": "release", "profile": profile, "commit": commit, "rows": rows}
        with open(os.path.join(self._tmp.name, name), "w") as f:
            json.dump(summary, f)

    @staticmethod
    def row(shape, main, loki, status=("200", "200"), served=False):
        row = {"shape": shape, "range": "1h", "verdict": "same", "status": {"main": status[0], "loki": status[1]},
               "cold": {"main": main, "loki": loki}, "p50": {"main": main / 10, "loki": loki / 10}}
        if served:
            row["cold_cache_served"] = ["loki"]
        return row

    def test_the_distribution_and_commit_are_read_from_the_results_shown(self):
        # The history file of the same date may hold an earlier run; the section reads the results it shows.
        shapes = {"s": {"shapes": [{"name": n} for n in "abcdef"]}}
        self.summary("daily-s.loki-defaults.json", "2026-11-03", "7eaf79cebe6920de", [
            self.row("a", 0.1, 1.0),                    # below Loki
            self.row("b", 1.0, 1.05),                   # close to Loki
            self.row("c", 1.5, 1.0),                    # 1–2× Loki
            self.row("d", 3.0, 1.0),                    # above 2×
            self.row("e", 1.0, 1.0, ("400", "400")),     # Loki did not answer 200
            self.row("f", 2.0, 0.01, served=True)])     # Loki's cache answered the first request
        self.summary("daily-s.json", "2026-11-03", "7eaf79cebe6920de", [self.row("a", 0.1, 1.0)], profile="aligned")
        self.summary("daily-old.loki-defaults.json", "2026-11-02", "45d1ea4703aaaa", [self.row("a", 9.0, 1.0)])
        latest, date, profile = pe.daily_runs(shapes, [])
        self.assertEqual((date, profile), ("2026-11-03", "loki-defaults"))
        self.assertEqual(pe.run_commits(latest), ["7eaf79cebe"])
        cold = pe.run_bands(latest)["cold"]
        self.assertEqual({k: cold[k] for k in ("rows", "below", "close", "between", "above", "loki_failed",
                                               "proxy_failed", "cache_served")},
                         {"rows": 4, "below": 1, "close": 1, "between": 1, "above": 1, "loki_failed": 1,
                          "proxy_failed": 0, "cache_served": 1})
        self.assertEqual(cold["share_below"], 25.0)
        warm = pe.run_bands(latest)["warm"]
        self.assertEqual((warm["rows"], warm["cache_served"]), (5, 0))  # warm is never cache-filtered
        runs = pe.profile_runs(shapes, [], date)
        self.assertEqual(sorted(runs), ["aligned", "loki-defaults"])
        self.assertEqual(pe.run_bands(runs["aligned"])["cold"]["rows"], 1)
        states = pe.run_states(latest)
        self.assertEqual(states[("s", "d", "1h", "cold")], ("above", 3.0, 1.0))
        self.assertEqual(states[("s", "c", "1h", "cold")][0], "within")
        self.assertEqual(states[("s", "f", "1h", "cold")][0], "not_comparable")

    def test_a_proxy_error_where_loki_answers_is_counted_apart(self):
        self.summary("daily-s.loki-defaults.json", "2026-11-03", "7eaf79ce", [
            self.row("a", 2.4, 42.0, ("500", "200"))])
        latest, _, _ = pe.daily_runs({"s": {"shapes": [{"name": "a"}]}}, [])
        cold = pe.run_bands(latest)["cold"]
        self.assertEqual((cold["rows"], cold["proxy_failed"], cold["loki_failed"], cold["share_below"]), (0, 1, 0, 0.0))

    def test_no_valid_daily_summary_is_an_error(self):
        self.save("daily-s.json", "2026-10-28", valid=False)
        with self.assertRaises(ValueError):
            self.run_daily()


class CommittedSectionTest(unittest.TestCase):
    """The staleness check the conformance gate runs: the committed text is what the generator renders now."""

    def setUp(self):
        self._cwd = os.getcwd()
        os.chdir(REPO)

    def tearDown(self):
        os.chdir(self._cwd)

    def test_the_committed_sections_regenerate_cleanly(self):
        # The section is written on main by the regenerate bot (scripts/ci/generated_files.py): a pull request
        # leaves main's copy, which lags the registry until the bot pull request merges. What the generator writes
        # now is checked instead: the same bytes twice, one pair of markers, nothing outside the section moved.
        q = pe.quality_inputs()
        for target in TARGETS:
            with open(target, encoding="utf-8") as f:
                committed = f.read()
            body = pe.render_quality_summary(q, target.startswith("docs/"))
            self.assertEqual(body, pe.render_quality_summary(pe.quality_inputs(), target.startswith("docs/")), target)
            regenerated = pe.replace_section(committed, body)
            self.assertEqual(generated_files.committed_copy_problems(target, "quality-summary", committed, regenerated),
                             [], target)

    def test_a_changed_figure_is_detected_as_stale(self):
        q = pe.quality_inputs()
        with open("README.md", encoding="utf-8") as f:
            committed = f.read()
        q["summary"]["results"]["same"] += 1
        self.assertNotEqual(pe.replace_section(committed, pe.render_quality_summary(q)), committed)

    def test_the_pinned_loki_is_the_compose_default(self):
        with open(pe.COMPOSE) as f:
            self.assertEqual(pe.pinned_loki(f.read()), pe.quality_inputs()["loki"])

    def test_the_section_is_generated_in_both_files_with_one_pair_of_markers(self):
        for target in TARGETS:
            with open(target, encoding="utf-8") as f:
                text = f.read()
            self.assertEqual((text.count(START), text.count(END)), (1, 1), target)
            self.assertIn("## Quality and performance vs Loki (current)", text)


if __name__ == "__main__":
    unittest.main()
