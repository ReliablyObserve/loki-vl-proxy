"""Loki's detected_labels answer for a flushed stream depends on the window, not on the stream (recorded, Loki 3.7.10).

Evidence of drilldown/detected-labels-empty-for-visible-stream: on the bench stack a stream whose chunks were flushed
is listed by /labels and /series at every window, but detected_labels answers an empty object for a window shorter
than about 2h45m ending now and lists the labels for a longer one, for three rounds a minute apart. A stream still held
by the ingester is listed at every window. The proxy lists the labels at every window (it reads VictoriaLogs), so a
shape that reads detected_labels of a flushed stream over a short window differs from Loki; that difference is open.
"""
import json
import os
import unittest

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "loki-detected-labels-window.json")


class LokiDetectedLabelsWindowTest(unittest.TestCase):
    def setUp(self):
        with open(FIXTURE) as source:
            self.fixture = json.load(source)

    def test_recorded_bodies(self):
        self.assertEqual(json.loads(self.fixture["empty_body"]), {})
        listed = json.loads(self.fixture["listed_body"])["detectedLabels"]
        self.assertEqual(len(listed), 8)
        self.assertIn("a__b", {row["label"] for row in listed})

    def test_flushed_stream_is_listed_only_above_a_window_length(self):
        for rnd in {r["round"] for r in self.fixture["flushed_stream_windows_ending_now_5000_to_14000"]}:
            rows = sorted((r["secs"], r["labels"]) for r in self.fixture["flushed_stream_windows_ending_now_5000_to_14000"]
                          if r["round"] == rnd)
            counts = [n for _, n in rows]
            first = counts.index(8)
            self.assertEqual(counts[:first], [0] * first, rows)
            self.assertEqual(counts[first:], [8] * (len(counts) - first), rows)
            self.assertTrue(9500 <= rows[first][0] <= 10000 and rows[first - 1][0] == rows[first][0] - 500, rows)

    def test_windows_of_the_first_probe_follow_the_same_rule(self):
        for r in self.fixture["flushed_stream_windows_ending_at_seed_end_and_now"]:
            if r["window_end"] == "now":
                self.assertEqual(r["labels"], 8 if r["secs"] >= 10000 else 0, r)
            else:
                # a window ending at the end of the seed started later, so only its start age (not its length) is comparable
                self.assertIn(r["labels"], (0, 8), r)
                if r["secs"] >= 21600:
                    self.assertEqual(r["labels"], 8, r)

    def test_a_stream_held_by_the_ingester_is_listed_at_every_window(self):
        rows = self.fixture["stream_still_in_the_ingester_visual_stack"]
        self.assertTrue(rows)
        self.assertEqual({r["labels"] for r in rows}, {8})


if __name__ == "__main__":
    unittest.main()
