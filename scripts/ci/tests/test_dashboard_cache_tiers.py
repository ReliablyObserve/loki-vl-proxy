"""Keep shipped cache and query panels aligned with the metric labels the proxy emits."""

import json
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
DASHBOARDS = (
    ROOT / "dashboard/loki-vl-proxy.json",
    ROOT / "charts/loki-vl-proxy/dashboards/loki-vl-proxy.json",
)
METRICS_SOURCE = ROOT / "internal/metrics/metrics.go"


class DashboardCacheTierTests(unittest.TestCase):
    def test_cache_panels_use_exported_tier_labels(self):
        source = METRICS_SOURCE.read_text()
        emitted = {}
        for kind in ("hits", "misses"):
            emitted[kind] = set(
                re.findall(
                    rf'fmt\.Fprintf\(sb, "loki_vl_proxy_cache_tier_{kind}_total'
                    rf'\{{tier=%q\}} %d\\n", "([^"]+)"',
                    source,
                )
            )
            self.assertEqual(emitted[kind], {"l0", "l1_memory", "l2_disk", "l3_peer"})

        evictions = set(
            re.findall(
                r'fmt\.Fprintf\(sb, "loki_vl_proxy_cache_tier_evictions_total'
                r'\{tier=%q\} %d\\n", "([^"]+)"',
                source,
            )
        )
        self.assertEqual(evictions, {"l1_memory", "l2_disk"})

        stored = {}
        for kind in ("objects", "bytes"):
            stored[kind] = set(
                re.findall(
                    rf'fmt\.Fprintf\(sb, "loki_vl_proxy_cache_{kind}'
                    rf'\{{tier=%q\}} %d\\n", "([^"]+)"',
                    source,
                )
            )
            self.assertEqual(stored[kind], {"l0", "l1_memory", "l2_disk"} if kind == "objects" else {"l1_memory", "l2_disk"})

        for path in DASHBOARDS:
            with self.subTest(path=path):
                dashboard = json.loads(path.read_text())
                panels = {panel["id"]: panel for panel in dashboard["panels"]}
                for panel_id, kind in ((45, "hits"), (46, "misses")):
                    panel = panels[panel_id]
                    expressions = [target["expr"] for target in panel["targets"]]
                    selected = {
                        match.group(1)
                        for expression in expressions
                        if (match := re.search(
                            rf'loki_vl_proxy_cache_tier_{kind}_total\{{tier="([^"]+)"\}}',
                            expression,
                        ))
                    }
                    self.assertEqual(selected, emitted[kind])
                    if panel_id == 45:
                        self.assertEqual(len(expressions), len(emitted[kind]))
                        self.assertEqual({target["refId"] for target in panel["targets"]}, {"A", "B", "C", "D"})
                    else:
                        eviction_exprs = [target["expr"] for target in panel["targets"] if "cache_tier_evictions_total" in target["expr"]]
                        selected_evictions = {
                            match.group(1)
                            for expression in eviction_exprs
                            if (match := re.search(r'loki_vl_proxy_cache_tier_evictions_total\{tier="([^"]+)"\}', expression))
                        }
                        self.assertEqual(selected_evictions, evictions)
                        self.assertEqual(len(expressions), len(emitted[kind]) + len(evictions))
                        self.assertEqual({target["refId"] for target in panel["targets"]}, {"A", "B", "C", "D", "E", "F"})
                    self.assertIn("hot-key", panel["description"])

                size_panel = panels[47]
                for metric, tiers in stored.items():
                    expressions = [
                        target["expr"]
                        for target in size_panel["targets"]
                        if f"loki_vl_proxy_cache_{metric}" in target["expr"]
                    ]
                    selected = {
                        match.group(1)
                        for expression in expressions
                        if (match := re.search(
                            rf'loki_vl_proxy_cache_{metric}\{{tier="([^"]+)"\}}',
                            expression,
                        ))
                    }
                    self.assertEqual(selected, tiers)
                    self.assertEqual(len(expressions), len(tiers))

                coalescing_panel = panels[79]
                self.assertIn("loki_vl_proxy_coalesced_wait_nanoseconds_total", coalescing_panel["targets"][0]["expr"])
                self.assertIn("loki_vl_proxy_coalesced_wait_count_total", coalescing_panel["targets"][0]["expr"])

        self.assertEqual(DASHBOARDS[0].read_bytes(), DASHBOARDS[1].read_bytes())


class DashboardQueryVisibilityTests(unittest.TestCase):
    def test_backend_age_hides_zero_only_legend_entries(self):
        # The exporter initializes both backends and every age band. With only
        # primary traffic, fourteen idle cold bands otherwise precede the first
        # active series. Keep the zero baseline and earlier bursts visible.
        for path in DASHBOARDS:
            panels = {p["id"]: p for p in json.loads(path.read_text())["panels"]}
            for panel_id in (113, 114, 115, 116):
                with self.subTest(path=path, panel=panel_id):
                    panel = panels[panel_id]
                    (override,) = panel["fieldConfig"]["overrides"]
                    self.assertEqual(override["matcher"], {
                        "id": "byValue", "options": {"reducer": "max", "op": "eq", "value": 0},
                    })
                    self.assertEqual(override["properties"], [{
                        "id": "custom.hideFrom", "value": {"legend": True, "tooltip": True, "viz": False},
                    }])

    def test_client_requests_grouped_by_observed_read_path(self):
        dashboard = json.loads(DASHBOARDS[0].read_text())
        panel = next(p for p in dashboard["panels"] if p["id"] == 117)
        self.assertEqual(panel["fieldConfig"]["defaults"]["unit"], "reqps")
        self.assertIn("-server.enable-query-analytics", panel["description"])
        (target,) = panel["targets"]
        self.assertEqual(target["datasource"]["uid"], "${datasource}")
        self.assertEqual(target["legendFormat"], "{{read_path}}")
        # Show all paths, including requests without observed backend or cache work.
        self.assertEqual(
            target["expr"],
            'sum by (read_path) (rate(loki_vl_proxy_query_read_path_total{job=~"$job",instance=~"$instance"}[5m]))',
        )

    def test_family_table_uses_request_weighted_rates_over_selected_range(self):
        dashboard = json.loads(DASHBOARDS[0].read_text())
        panel = next(p for p in dashboard["panels"] if p["id"] == 118)
        self.assertEqual(panel["type"], "table")
        self.assertEqual([t["id"] for t in panel["transformations"]], ["merge", "organize"])
        names = panel["transformations"][1]["options"]["renameByName"]
        units = {o["matcher"]["options"]: o["properties"][0]["value"] for o in panel["fieldConfig"]["overrides"]}
        scope = 'job=~"$job",instance=~"$instance"'
        denominator = f'(sum by (family) (rate(loki_vl_proxy_query_read_path_total{{{scope}}}[$__range])) > 0)'
        columns = {
            "A": ("read_path", "cache_only", "percentunit"),
            "B": ("read_path", "cache_and_backend", "percentunit"),
            "C": ("backend_attempts", "", "short"),
            "D": ("elapsed_milliseconds", "", "ms"),
        }
        source = (ROOT / "internal/metrics/query_read_path.go").read_text()
        self.assertIn('writeAnalyticsCounters(sb, queryReadMeasures[:], "read_path", "family", m.visitQueryReads)', source)
        self.assertIn('p.analyticsCounters(now, queryReadMeasures[:], "read_path", "family", p.metrics.visitQueryReads)', source)
        self.assertEqual([t["refId"] for t in panel["targets"]], list(columns))
        for target in panel["targets"]:
            ref = target["refId"]
            measure, path, unit = columns[ref]
            self.assertIn(f'"loki_vl_proxy_query_{measure}_total"', source)
            if path:
                self.assertIn(f'"{path}"', source)
            self.assertTrue(target["instant"])
            self.assertEqual(target["format"], "table")
            self.assertEqual(units[names[f"Value #{ref}"]], unit)
            selector = scope + (f',read_path="{path}"' if path else "")
            numerator = f'sum by (family) (rate(loki_vl_proxy_query_{measure}_total{{{selector}}}[$__range]))'
            ratio = f"{numerator} / {denominator}"
            if path:
                ratio += f" or on (family) (0 * {denominator})"
            self.assertEqual(target["expr"], ratio)

    def test_backend_read_age_and_transfer(self):
        source = (ROOT / "internal/metrics/query_visibility.go").read_text()
        names = re.search(r"var readAgeNames = .*?\{([^}]+)\}", source).group(1)
        bands = re.findall(r'"([^"]+)"', names)
        self.assertIn("unknown", bands)
        self.assertIn("future", bands)
        dashboard = json.loads(DASHBOARDS[0].read_text())
        panels = {panel["id"]: panel for panel in dashboard["panels"]}
        self.assertEqual(len(panels), len(dashboard["panels"]))
        scope = 'job=~"$job",instance=~"$instance"'
        for panel_id, measure, unit in ((113, "reads", "reqps"), (114, "response_bytes", "Bps")):
            metric = f"loki_vl_proxy_backend_age_{measure}_total"
            self.assertIn(f'"{metric}"', source)
            distribution = panels[panel_id]
            thresholds = panels[panel_id + 2]
            for panel in (distribution, thresholds):
                self.assertEqual(panel["fieldConfig"]["defaults"]["unit"], unit)
                self.assertIn("-server.enable-query-analytics", panel["description"])
                for target in panel["targets"]:
                    self.assertEqual(target["datasource"]["uid"], "${datasource}")
            # No age selector here. Unknown and future starts must remain visible.
            (target,) = distribution["targets"]
            self.assertEqual(target["expr"], f"sum by (backend, start_age) (rate({metric}{{{scope}}}[5m]))")
            self.assertEqual(target["legendFormat"], "{{backend}} · {{start_age}}")
            self.assertEqual(len(thresholds["targets"]), 4)
            for days, target in zip((7, 14, 30, 90), thresholds["targets"]):
                with self.subTest(metric=metric, days=days):
                    self.assertEqual(target["legendFormat"], f"{{{{backend}}}} >{days}d")
                    matcher = re.search(r'start_age=~"([^"]+)"', target["expr"]).group(1)
                    selector = f'{scope},start_age=~"{matcher}"'
                    self.assertEqual(target["expr"], f"sum by (backend) (rate({metric}{{{selector}}}[5m]))")
                    # Age bands have inclusive upper bounds. The band ending at
                    # the cutoff and unknown/future starts must not contribute.
                    cutoff = next(i for i, band in enumerate(bands) if band.endswith(f"_{days}d"))
                    expected = set(bands[cutoff + 1:]) - {"unknown", "future"}
                    self.assertEqual({band for band in bands if re.fullmatch(matcher, band)}, expected)


if __name__ == "__main__":
    unittest.main()
