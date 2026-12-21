import unittest
from unittest.mock import patch

from bench.online.budget import Budget, Program
from bench.online.corpus import PANEL, coding, timeline, request_id, TOOLS
from bench.online.paired import COUNTS, ORDERS, execute_stage


class Online(unittest.TestCase):
    def test_complete_composite_plan(self):
        keys = set()
        names = {t["function"]["name"] for t in TOOLS}
        self.assertEqual(len(names), 6)
        for source, _, _, gap in PANEL:
            self.assertGreater(gap, 30 * 10**9)
            records = list(timeline(source))
            self.assertTrue(
                all(
                    tool["name"] in names
                    for _, _, _, tools in records
                    for tool in tools
                )
            )
            self.assertEqual(len(records), len(coding(source)) + 4)
            self.assertEqual(
                [turn for turn, _, _, tools in records if not tools], [0, 1]
            )
            keys.update(request_id(messages) for _, _, messages, _ in records)
        self.assertEqual(keys, set(COUNTS))
        self.assertEqual(ORDERS[0], ORDERS[1][::-1])
        self.assertEqual(set(ORDERS[0]), set("ABCD"))

    def test_recorded_mixed_stage_is_ordered(self):
        batch = coding("406e455fc4dd")[0]
        self.assertEqual([x["name"] for x in batch], ["shell"] + ["read_file"] * 4)
        with patch(
            "bench.online.paired.ThreadPoolExecutor",
            side_effect=AssertionError("mixed stage must serialize"),
        ):
            executed = []
            execute_stage(batch, executed.append)
            self.assertEqual(executed, list(enumerate(batch)))
        for run, *_ in PANEL:
            for _, _, _, tools in timeline(run):
                seen = []
                execute_stage(tools, seen.append)
                self.assertEqual(sorted(seen), list(enumerate(tools)))

    def test_acting_cap_and_reasoning_full(self):
        plain = Budget(False)
        enhanced = Budget(True)
        for b in plain, enhanced:
            b.programs = {"a": Program(1000, True, acting=0), "b": Program(8000, True)}
        self.assertEqual(plain.charge(1), 8500)
        self.assertEqual(enhanced.charge(0), 8000 + 560 + 200)
        self.assertEqual(enhanced.charge(5), 8000 + 500 + 200)

    def test_credit_loan_and_direct_claim(self):
        b = Budget(True, 10000)
        b.programs = {
            "a": Program(5300, False),
            "b": Program(4500, True, acting=0),
            "c": Program(3900, False, paused=True),
        }
        self.assertEqual(b.available(60), 2000)
        b.programs["d"] = Program(3800, False, paused=True)
        self.assertEqual(b.available(60), 3900)
        b.programs["c"].direct = True
        self.assertEqual(b.available(60), 4500)

    def test_five_second_recheck(self):
        b = Budget(True, 10000, lambda: 0.0)
        b.programs = {"a": Program(5000, True), "b": Program(1000, False, acting=0)}
        with patch.object(
            b.lock, "wait", side_effect=lambda *_: setattr(b, "clock", lambda: 5.0)
        ):
            self.assertEqual(b.acquire("b", 3000, False), (5.0, "user_reserve"))
        b.finish("b", 3050, terminal=True)
        self.assertNotIn("b", b.programs)

    def test_request_budget_uses_present_only(self):
        b = Budget(False, 10000, lambda: 0.0)
        self.assertEqual(b.acquire("first", 5000, True), (0.0, "active"))
        with self.assertRaises(ValueError):
            b.acquire("first", 30, False)
        b.finish("first", 5400)
        self.assertEqual(b.acquire("first", 5800, False), (0.0, "active"))
        with self.assertRaises(ValueError):
            b.acquire("other", 10001, True)
