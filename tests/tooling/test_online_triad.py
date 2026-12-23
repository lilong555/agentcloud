"""Checks independent of any credential, device, live cluster or raw corpus."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from bench.online.triad import plan, prompt, run


class TriadTests(unittest.TestCase):
    def test_counts_and_separation(self):
        data = plan.load()
        sessions = set()
        for label, n, m, g, o in [
            ("pilot", 16, 78, 32, 36514),
            ("validation", 24, 128, 48, 41132),
            ("core", 24, 601, 105, 344264),
        ]:
            cases = data[label]
            calls = [c for x in cases for c in x["calls"]]
            self.assertEqual(
                (
                    len(cases),
                    len(calls),
                    sum(c[2] is not None for c in calls),
                    sum(c[1] for c in calls),
                ),
                (n, m, g, o),
            )
            for s in cases:
                self.assertNotIn(s["sid"], sessions)
                sessions.add(s["sid"])
                self.assertEqual(s["calls"][0][2], 0)
                left, right = s["source_range"]
                self.assertEqual(right - left, len(s["calls"]))
                for p, d, gap, tools in s["calls"]:
                    self.assertTrue(
                        2048 <= p <= 131072 - prompt.LIMIT and 1 <= d <= prompt.LIMIT
                    )
                    self.assertTrue(gap is None or gap >= 0)
                    self.assertTrue(all(a <= b and a <= 0 for a, b, _ in tools))
        self.assertFalse(
            {s["user"] for s in data["validation"]}
            & {s["user"] for s in data["pilot"] + data["core"]}
        )
        self.assertEqual(
            max(c[2] or 0 for s in data["core"] for c in s["calls"]), 2552494
        )

    def test_isolated_workspace_and_identical_append(self):
        a, _ = prompt.render("left", "a", 1, 10000)
        b, _ = prompt.render("right", "a", 1, 10000)
        c, _ = prompt.render("left", "a", 2, 30000)
        self.assertNotEqual(a[:2048], b[:2048])
        self.assertEqual(a[38:], b[38:])
        self.assertEqual(a[:8192], c[:8192])
        self.assertNotEqual(a[:2048], prompt.render("left", "b", 1, 10000)[0][:2048])
        self.assertEqual(len(a), 10000)
        self.assertEqual(len(prompt.IDS), len(prompt.WORDS))

    def test_tokenization_and_no_future_output_in_policy(self):
        with tempfile.TemporaryDirectory() as d, patch.object(prompt, "ROOT", Path(d)):
            data = plan.prepare(plan.spec("pilot", 1), "test")
            inv = prompt.Inventory()
            for row in data["sessions"][0][:-1]:
                key = row["key"]
                ids = inv[key]
                with self.assertRaises(ValueError):
                    inv.resolve(ids, row["m"])
                with self.assertRaises(KeyError):
                    inv.resolve(ids[:-1], prompt.LIMIT)
                self.assertEqual(inv.resolve(ids, prompt.LIMIT)[2], row["m"])
                self.assertEqual(row["limit"], 6400)

    def test_critical_path_no_overlap_duplication(self):
        self.assertEqual(run.slices([]), [])
        self.assertEqual(run.slices([[-50, -2, 0]]), [0])
        self.assertEqual(run.slices([[-7, 10, 0], [0, 45, 1]]), [45])
        self.assertEqual(run.slices([[-3, 40393, 0]]), [20000, 20000, 393])

    def test_arrivals(self):
        self.assertAlmostEqual(max(plan.offsets(24, 7301)), 23)
        self.assertEqual(plan.offsets(24, 7301)[1], 0)
        self.assertAlmostEqual(plan.offsets(24, 7301)[2], 0.903384043)
        self.assertEqual(len(set(plan.offsets(24, 7302))), 24)
