"""Guard the public layer independently of access to the model and private archives."""

import unittest
from unittest.mock import patch

from bench.online.triad import compare, evidence, plan, reproduce


class Publication(unittest.TestCase):
    def test_renewal_uses_own_session_and_open_right_endpoint(self):
        events = [
            [i, f"1970-01-01T00:00:{i:02d}Z", sid, 1, "signal." + action]
            for i, sid, action in (
                (1, "a", "pending"),
                (2, "b", "pending"),
                (3, "a", "pending"),
                (4, "a", "pending"),
                (6, "a", "pending"),
                (7, "a", "applied"),
            )
        ]
        result = evidence.renewal(events, "a", 2, 4, 6, 8)
        self.assertEqual(result["pending_idle"], 1)
        self.assertEqual(result["pending_reentry"], 1)
        self.assertEqual(result["first_pending_since_end_s"], 1)
        self.assertEqual(result["last_pending_from_arrival_s"], 0)
        self.assertEqual(result["first_applied_from_arrival_s"], 3)
        self.assertIsNone(
            evidence.renewal(events, "a", 2, 4, 6, 7)["first_applied_from_arrival_s"]
        )

    def test_ordered_bootstrap_weights_equal_each_rate(self):
        # Three rates can differ in level while having no within-rate variation.
        self.assertEqual(
            reproduce.exact_interval([[0.5] * 3, [1] * 3, [2] * 3]), [1, 1]
        )
        with self.assertRaises(RuntimeError):
            reproduce.exact_interval([[1, 1], [1] * 3, [1] * 3])
        for v in ("NaN", "Inf", "-inf"):
            with self.assertRaises(RuntimeError):
                reproduce.number(v)
        self.assertIsNone(reproduce.number(""))
        self.assertEqual(reproduce.number("0"), 0)

    def test_matched_delays_use_union_with_no_gate_for_request_routing(self):
        def rows(a):
            waits = {"B0": [None] * 3, "B1": [0, 100, 50], "J": [20, 40, 1000]}[a]
            return [
                dict(
                    session=1,
                    call=k,
                    turn=0,
                    trigger="first" if not k else "auto",
                    ttft=1,
                    gate_ms=m,
                    prompt=2048,
                    turn_s=20 if k == 0 else None,
                    turn_to_dispatch_s=5 * k,
                    to_dispatch=0,
                    actor="RUNNING",
                    post_inference_waiting=1,
                    other_open=4,
                )
                for k, m in enumerate(waits)
            ]

        result = list(evidence.delayed_trios({"case": {a: rows(a) for a in plan.ARMS}}))
        self.assertEqual([x["call"] for x in result], [1, 2])
        self.assertEqual([x["B1_gate_ms"] for x in result], [100, 50])
        for x in result:
            self.assertIsNone(x["B0_gate_ms"])
            self.assertEqual(x["J_full_turn_s"], 20)

    def test_short_timeout_and_default_require_same_runner_and_order(self):
        blocks = {}
        for label in ("burst", "reverse", "fast"):
            for i in (1, 2, 3):
                key = f"{label}-{i}"
                blocks[key] = {
                    x["arm"]: dict(summary=dict(x, run=i), rows=[])
                    for x in plan.schedule(key)
                }
        with patch.object(compare, "paired_summary", side_effect=len):
            self.assertEqual(compare.pressure_checks(blocks), dict(reverse=3, fast=3))
            r = blocks["fast-1"]["B0"]["summary"]
            r["run"] = 4
            with self.assertRaisesRegex(RuntimeError, "Runners"):
                compare.pressure_checks(blocks)
            r["run"] = 1
            r["slot"] += 1
            with self.assertRaisesRegex(RuntimeError, "unmatched"):
                compare.pressure_checks(blocks)

    def test_offline_measurements_include_every_annotated_turn(self):
        with self.assertRaises(RuntimeError):
            reproduce.check_rows("demo", {}, [])
        with self.assertRaisesRegex(RuntimeError, "duplicate"):
            reproduce.check_rows(
                "demo", {a: {} for a in plan.ARMS}, [dict(session=0, turn=0)] * 2
            )
