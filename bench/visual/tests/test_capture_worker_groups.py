"""Pages that share a service run in one Playwright worker, queries first and the Drilldown pages after."""

import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

VISUAL = pathlib.Path(__file__).resolve().parents[1]


@unittest.skipUnless(shutil.which("npx") and (VISUAL / "node_modules" / "@playwright").is_dir(), "Playwright is not installed")
class CaptureWorkerGroupTests(unittest.TestCase):
    def listing(self, entries):
        with tempfile.TemporaryDirectory() as tmp:
            plan = pathlib.Path(tmp) / "plan.json"
            plan.write_text(json.dumps({"entries": entries}), encoding="utf-8")
            env = dict(os.environ, VP_PLAN=str(plan), WORKERS="2")
            out = subprocess.run(["npx", "playwright", "test", "--list"], cwd=VISUAL, env=env, check=True,
                                 capture_output=True, text=True).stdout
        return [line.split(" › ")[-1] for line in out.splitlines() if " › capture.spec.ts" in line]

    def test_payment_service_pages_are_grouped_queries_first(self):
        # spec.json order puts the Drilldown pill page before the Explore query page: the group reverses that.
        spec = json.loads((VISUAL / "spec.json").read_text(encoding="utf-8"))
        ids = [p["id"] for p in spec["pages"]]
        self.assertLess(ids.index("lvl-dd-logs-pill-logfmt"), ids.index("lvl-explore-logs-logfmt-level-regexp"))
        names = self.listing({
            "lvl-dd-logs-pill-logfmt": {"ranges": ["1h"]},
            "explore-logs-plain": {"ranges": ["1h"]},
            "lvl-explore-logs-logfmt-level-regexp": {"ranges": ["1h"]},
        })
        self.assertEqual(names[-2:], ["lvl-explore-logs-logfmt-level-regexp 1h", "lvl-dd-logs-pill-logfmt 1h"])
        self.assertEqual(names[0], "explore-logs-plain 1h")


if __name__ == "__main__":
    unittest.main()
