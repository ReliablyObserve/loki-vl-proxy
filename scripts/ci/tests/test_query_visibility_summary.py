import itertools
import unittest

from scripts.ci import query_visibility_summary as costs


# conformance: observability-slow-query-log
class VisibilitySummaryTest(unittest.TestCase):
    def setUp(self):
        self.rows = []
        for shape, mode, phase in itertools.product(costs.SHAPES, costs.MODES, costs.PHASES):
            code = 400 if phase == "limit" else 200
            self.rows.append(dict(shape=shape, lowering=mode, phase=phase, status=code, loki_status=code,
                                  loki_match=True, query="private selector", visibility=dict(
                                      primary=dict(calls=3, response_bytes=100, operations=[
                                          dict(operation="listing_inventory", calls=3, response_bytes=100)]),
                                      cold=dict(calls=1, response_bytes=25, operations=[
                                          dict(operation="stats", calls=1, response_bytes=25)]),
                                      cache_hits=1, read_path="cache_and_backend", duration_us=1276)))

    def test_summary_exposes_costs_without_caller_data(self):
        text, passed = costs.summary(reversed(self.rows))
        self.assertTrue(passed)
        self.assertEqual(text.count("| 3 / 1 | 100 / 25 | 1.276 |"), 24)
        self.assertNotIn("private selector", text)
        self.assertEqual(text.count("listing_inventory 3× 100 B / stats 1× 25 B"), 24)

    def test_operation_bounds_and_reconciliation(self):
        backend = self.rows[0]["visibility"]["primary"]
        op = backend["operations"][0]
        for rows in ([], [dict(op, operation="private")], [dict(op, calls=True)],
                     [dict(op, response_bytes=99)], [op, op]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                costs.summary([dict(self.rows[0], visibility=dict(
                    self.rows[0]["visibility"], primary=dict(backend, operations=rows)))])

    def test_missing_and_duplicate(self):
        text, passed = costs.summary(self.rows[1:])
        self.assertFalse(passed)
        self.assertIn("labels | on | cold | — | missing", text)
        with self.assertRaises(ValueError):
            costs.summary(self.rows + self.rows[:1])

    def test_status_and_body_mismatch(self):
        for change in (dict(status=500), dict(loki_status=500), dict(loki_match=False)):
            with self.subTest(change):
                text, passed = costs.summary([dict(self.rows[0], **change)] + self.rows[1:])
                self.assertFalse(passed)
                self.assertIn("| NO |", text)

    def test_unknown_dimensions_and_invalid_costs_are_rejected(self):
        for change in (dict(read_path="unexpected"), dict(duration_us=-1), dict(cache_hits="private")):
            with self.subTest(change), self.assertRaises(ValueError):
                costs.summary([dict(self.rows[0], visibility=dict(self.rows[0]["visibility"], **change))])
