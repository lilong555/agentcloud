import csv
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from bench.online.audit import (
    admission_timeline,
    check_decisions,
    check_path,
    queue_core,
)
from bench.online.budget import Budget, Program
from bench.online.corpus import PANEL, coding, timeline, request_id, TOOLS
from bench.online.paired import (
    BASELINE_ARM,
    COUNTS,
    ORDERS,
    COORDINATION_ORDERS,
    execute_stage,
)
from bench.online.live import idle
from bench.online.service import counters
from bench.online import workloads
from bench.online.actor_check import function_tree
from bench.online.varied_report import figure


class Online(unittest.TestCase):
    def test_varied_evidence_conservation_and_pass_rates(self):
        root = Path("docs/evidence/online-turn/varied-50848033268")
        report = json.loads((root / "summary.json").read_text())
        self.assertEqual(report["plan"]["profiles"], workloads.CASES)
        with (root / "trials.csv").open() as f:
            trials = list(csv.DictReader(f))
        with (root / "answers.csv").open() as f:
            answers = list(csv.DictReader(f))
        with (root / "sessions.csv").open() as f:
            sessions = list(csv.DictReader(f))
        expected = [
            (name, str(b), a)
            for name, case in workloads.CASES.items()
            for b, order in enumerate(case["orders"])
            for a in order
        ]

        def identity(row):
            return (row["profile"], row["block"], row["arm"])

        self.assertEqual([identity(t) for t in trials], expected)
        self.assertEqual(
            sum(int(t["models"]) for t in trials), report["totals"]["models"]
        )
        for trial in trials:
            subset = [s for s in sessions if identity(s) == identity(trial)]
            self.assertEqual(len(subset), int(trial["users"]))
            self.assertAlmostEqual(
                max(float(s["first_turn_s"]) for s in subset),
                float(trial["initial_turn95"]),
            )
            records = [r for r in answers if identity(r) == identity(trial)]
            if workloads.CASES[trial["profile"]]["kind"] == "humaneval":
                self.assertEqual(len(records), 2 * len(subset))
                self.assertEqual(
                    sum(r["outcome"] == "passed" for r in records),
                    int(trial["checks_passed"]),
                )
                passed = sum(
                    all(
                        r["outcome"] == "passed"
                        for r in records
                        if r["index"] == s["index"]
                    )
                    for s in subset
                )
                self.assertAlmostEqual(
                    passed * 3600 / float(trial["elapsed"]),
                    float(trial["both_passed_per_hour"]),
                )
            else:
                self.assertEqual(records, [])
        self.assertEqual(
            figure(report["groups"]), (root / "comparison.svg").read_text()
        )

    def test_varied_experiment_panel(self):
        cases = workloads.CASES
        self.assertEqual({len(p["panel"]) for p in cases.values()}, {2, 4, 6})
        self.assertEqual(cases["short"]["panel"], cases["memory"]["panel"])
        self.assertEqual(cases["long"]["panel"], cases["spread"]["panel"])
        self.assertEqual(set(COUNTS.items()) - set(workloads.COUNTS.items()), set())
        for p in cases.values():
            for order in p["orders"]:
                self.assertEqual(sorted(order), list("CIJ"))
        self.assertLess(max(workloads.COUNTS.values()) + 384, 32768)

    def test_actor_checker_accepts_functions_only(self):
        answer = "from typing import List\ndef f(x: List[int]):\n    return sum(x)"
        self.assertEqual(len(function_tree(answer).body), 1)
        for invalid in (
            "print(1)",
            "import os",
            "def f():\n    import os",
            "def f(x):\n    return x.read()",
        ):
            with self.assertRaises(ValueError):
                function_tree(invalid)

    def test_queued_inference_never_grants_early_file_access(self):
        demand = dict(
            kind="initial_admission",
            attempt_count=2,
            capacity_wait_ms=2000,
            requested_at="1970-01-01T00:00:01Z",
            ready_at="1970-01-01T00:00:05Z",
        )
        tool = dict(
            epoch=1,
            receipt_seq=1,
            status="COMPLETED",
            started_at="1970-01-01T00:00:06Z",
            finished_at="1970-01-01T00:00:07Z",
        )
        task = dict(
            start=1,
            before_first_operation=5.5,
            completed=10,
            turns=[dict(end=9)],
            requests=[
                dict(
                    actor="WAITING_CAPACITY",
                    sent=2,
                    done=4,
                    kind="content",
                    ttft=2,
                    tool_start=7.5,
                    stage_end=8,
                )
            ],
        )
        state = dict(epoch=1, watermark=1, admissions=[demand], tool_clock=[tool])
        row = admission_timeline(task, state, "J")
        self.assertEqual(row["inference_before_ready_s"], 2)
        with self.assertRaisesRegex(RuntimeError, "rejection"):
            admission_timeline(task, state, "C")
        with self.assertRaisesRegex(RuntimeError, "tool fence"):
            admission_timeline(dict(task, before_first_operation=4), state, "J")
        with self.assertRaisesRegex(RuntimeError, "sequence gap"):
            admission_timeline(task, dict(state, tool_clock=[tool, tool]), "J")

    def test_same_epoch_consecutive_turns(self):
        c = Mock()
        c.path.return_value = "/v1/sessions/s"
        for turn_id in ("m3", "m8"):
            for phase in ("START", "START", "END"):
                idle(c, "s", 1, phase, turn_id)
        ids = [call.args[2]["operation_id"] for call in c.call.call_args_list]
        self.assertEqual(ids, ["think-m3"] * 3 + ["think-m8"] * 3)

    def test_coordination_balanced_order(self):
        for seq in (*COORDINATION_ORDERS, *zip(*COORDINATION_ORDERS, strict=True)):
            self.assertEqual(sorted(seq), list("CIJ"))

    def test_expired_demand_does_not_block_new_program(self):
        b = Budget(False, 10000, lambda: 0.0)
        b.programs["busy"] = Program(9000, True)
        with patch.object(
            b.lock, "wait", side_effect=lambda *_: setattr(b, "clock", lambda: 90.0)
        ):
            with self.assertRaises(TimeoutError):
                b.acquire("expired", 5000, True)
        self.assertNotIn("expired", b.programs)
        self.assertEqual(b.acquire("new", 500, True), (0.0, "active"))

    def test_online_baseline_uses_same_block_inference_first(self):
        self.assertEqual(BASELINE_ARM, "C")
        report = json.loads(Path("docs/evidence/online-turn/results.json").read_text())
        self.assertEqual(report["baseline_arm"], BASELINE_ARM)
        for block, order in enumerate(ORDERS):
            trials = {t["arm"]: t for t in report["trials"] if t["block"] == block}
            base = trials[BASELINE_ARM]
            self.assertGreater(base["detached_calls"], 0)
            self.assertEqual(base["detached_calls"], base["resumes"])
            for arm in order:
                if arm == BASELINE_ARM:
                    continue
                changes = report["changes_pct_per_block"][arm + "_vs_C"]
                for key in ("return50", "tasks_per_hour", "actor_gb_s_per_session"):
                    self.assertAlmostEqual(
                        changes[key][block], 100 * (trials[arm][key] / base[key] - 1)
                    )

    def test_queue_core_excludes_dispatch_uncertainty(self):
        # A six-second wait within a ten-second span covers only [4, 6] for sure.
        r = dict(arrived=0, sent=10, queue_s=6)
        self.assertEqual(queue_core(r), (4, 6))
        self.assertEqual(queue_core(dict(r, queue_s=4)), (6, 6))

    def test_user_return_must_match_actual_actor_and_epoch(self):
        task = dict(
            return_state="SUSPENDED",
            ram_match=True,
            resume_s=0.2,
            requests=[
                dict(actor="SUSPENDED", turn=1, direct=True),
                dict(actor="RUNNING", turn=1, direct=False),
            ],
        )
        session = dict(
            epoch=2,
            admissions=[dict(kind="initial_admission"), dict(kind="resume_admission")],
            lifecycle=[
                dict(action="suspend", id="turn-ttl-42"),
                dict(action="resume"),
                dict(action="suspend", id="terminal"),
            ],
        )
        self.assertEqual(check_path(task, session, "C"), "ttl")
        with self.assertRaisesRegex(RuntimeError, "actor state"):
            check_path(task, session, "A")
        with self.assertRaisesRegex(RuntimeError, "lifecycle"):
            check_path(task, dict(session, epoch=3), "C")
        with self.assertRaisesRegex(RuntimeError, "continuity"):
            check_path(dict(task, ram_match=False), session, "C")

    def test_budget_log_must_match_model_and_arm(self):
        tasks = [
            dict(
                session="a",
                requests=[dict(decision="user_reserve", prompt=300, direct=False)],
            )
        ]
        event = dict(
            session="a", event="user_reserve", request_tokens=300, direct=False
        )
        check_decisions([event, dict(event="restore", session="a")], tasks, "D")
        with self.assertRaisesRegex(RuntimeError, "rule"):
            check_decisions([event], tasks, "C")
        with self.assertRaisesRegex(RuntimeError, "disagrees"):
            check_decisions([dict(event, request_tokens=301)], tasks, "B")

    def test_service_alignment_requires_clean_counters(self):
        trial = dict(models=1, length_stops=1, prompt=16, output=8)
        baseline = dict(
            request_success_total_length=3,
            request_success_total_abort=0,
            prompt_tokens_total=16,
            generation_tokens_total=8,
            prefix_cache_queries_total=16,
            prefix_cache_hits_total=4,
        )
        after = dict(
            baseline,
            request_success_total_length=4,
            prompt_tokens_total=32,
            generation_tokens_total=16,
            prefix_cache_queries_total=32,
            prefix_cache_hits_total=12,
        )
        samples = [
            dict(baseline, at=0),
            dict(baseline, at=1),
            dict(after, at=2),
            dict(after, at=3),
        ]

        def aligned(rows):
            return counters(rows, 0.5, 2.5, trial)

        self.assertEqual(aligned(samples)["prefix_ratio"], 0.5)
        self.assertEqual(aligned(samples[1:])["status"], "unobserved")
        for index, key, value in [
            (1, "prompt_tokens_total", 0),
            (3, "request_success_total_abort", 1),
            (3, "generation_tokens_total", 24),
        ]:
            changed = [dict(s) for s in samples]
            changed[index][key] = value
            result = aligned(changed)
            self.assertEqual(result["status"], "global_only")
            self.assertIsNone(result["prefix_ratio"])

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
