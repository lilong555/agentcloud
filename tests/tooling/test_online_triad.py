"""Checks independent of any credential, device, live cluster or raw corpus."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from bench.online.triad import (
    audit,
    compare,
    design,
    events,
    history,
    plan,
    population,
    prompt,
    run,
)


class TriadTests(unittest.TestCase):
    def test_sensitivity_controls_keep_the_original_causal_work(self):
        for i in (1, 2, 3):
            original = plan.schedule(f"burst-{i}")
            for name, slots, memory, short in (
                ("reverse", 4, 512, False),
                ("fast", 4, 512, True),
                ("two", 2, 896, True),
            ):
                repeat = plan.schedule(f"{name}-{i}")
                for x, y in zip(reversed(original), repeat, strict=True):
                    for key in (
                        "cohort",
                        "arm",
                        "seed",
                        "capacity",
                        "offsets",
                        "mean_step",
                        "count",
                    ):
                        self.assertEqual(x[key], y[key])
                    self.assertEqual(
                        (slots, memory, short),
                        (y["slots"], y["actor_mib"], y["short_timeout"]),
                    )
        for label in (
            "two-1+fast-1",
            "reverse-1+two-1",
            "aa+burst-1",
            "ref-1+ref-2+ref-3",
        ):
            with self.assertRaises(RuntimeError):
                plan.schedule(label)
        swe = [plan.schedule(k) for k in ("swe-ref", "swe-ref2", "swe-ref3")]
        self.assertEqual(len(plan.schedule("two-1+two-2+two-3")), 9)
        quick = plan.schedule("swe-fast-1+swe-fast-2+swe-fast-3")
        normal = [r for i in (1, 2, 3) for r in plan.schedule(f"swe-{i}")]
        for x, y in zip(quick, normal, strict=True):
            self.assertTrue(x["short_timeout"] and not y["short_timeout"])
            self.assertTrue(
                all(
                    x[k] == y[k]
                    for k in x
                    if k not in {"case", "folder", "short_timeout"}
                )
            )
        for column in zip(*swe, strict=True):
            self.assertCountEqual([x["arm"] for x in column], plan.ARMS)
            self.assertEqual({x["mean_step"] for x in column}, {21.0})
            self.assertEqual({x["seed"] for x in column}, {8414, 8415, 8416})

    def test_pending_is_attributed_to_own_final_only(self):
        tasks = [
            dict(session="a", completed=100, requests=[dict(sent=101, done=104)]),
            dict(session="b", completed=110, requests=[dict(sent=111, done=114)]),
        ]
        events = [
            [i, "1970-01-01T00:01:42Z", sid, 1, "signal.pending", "RUNNING", None]
            for i, sid in enumerate(("a", "b"))
        ]
        self.assertEqual(
            audit.pending_phases(events, tasks), dict(during_final=1, business=1)
        )

    def test_distinguish_critical_path_from_wall_union(self):
        self.assertEqual(population.union([[-25, 10, 0], [-10, 31, 1]]), 56)
        data = plan.load()
        profiles = {k: population.profile(v) for k, v in data.items()}
        self.assertEqual(profiles["validation"]["residual_alert"], [])
        self.assertEqual(profiles["core"]["residual_alert"], [13])
        self.assertEqual(profiles["core"]["source_rpc_union_ms"], 2803747)
        self.assertEqual(profiles["core"]["observed_residual_ms"], 2778781)
        self.assertEqual(profiles["validation"]["calls_per_turn"]["p90"], 5)

    def test_secondary_corpus(self):
        self.assertEqual(
            len({history.workspace(str(a), i) for a in range(12) for i in range(20)}),
            240,
        )
        self.assertEqual(history.operations([dict(name="Bash"), dict(name="Edit")]), 3)
        with self.assertRaises(RuntimeError):
            history.describe([])
        self.assertTrue(
            all(len(x["offsets"]) == 20 for x in plan.schedule("swe-1+swe-2"))
        )

    @unittest.skipUnless(
        history.HISTORY.is_dir(), "requires pinned public history inputs on CI"
    )
    def test_historical_encoder_match(self):
        import json

        files = sorted(history.HISTORY.glob("*.json"))
        self.assertGreaterEqual(len(files), 3)
        blocks = set()
        for f in files:
            raw = json.loads(f.read_bytes())
            cohort, inputs, rows, _ = history.prepare({}, raw["namespace"], raw)
            self.assertEqual(len(cohort), 20)
            self.assertEqual(len(rows), 146)
            self.assertEqual(sum(len(x["calls"]) for x in cohort), 125)
            self.assertEqual(sum(len(r[3]) for x in cohort for r in x["calls"]), 92)
            self.assertEqual(
                sum(r[2] is not None for x in cohort for r in x["calls"]), 35
            )
            self.assertTrue(blocks.isdisjoint(inputs["first_blocks"]))
            blocks.update(inputs["first_blocks"])
            with (
                tempfile.TemporaryDirectory() as temp,
                patch.object(prompt, "ROOT", Path(temp)),
            ):
                (Path(temp) / "index.json").write_text(json.dumps(rows))
                inventory = prompt.Inventory()
                for ref in inputs["sessions"][0]:
                    k = ref["key"]
                    key, _, fixed = inventory.resolve(inventory[k], ref["limit"])
                    self.assertEqual(k, key)
                    self.assertEqual(fixed, ref["m"])

    def test_no_payload_in_events(self):
        row = dict(
            sequence=1, at="t", session_id="a", kind="tool.started", detail="private"
        )
        self.assertNotIn("private", events.project(row))
        row.update(kind="signal.applied")
        with self.assertRaises(RuntimeError):
            events.project(row)
        row.update(detail="PARKED")
        self.assertEqual(events.project(row)[-1], "PARKED")

    def test_run_grouping(self):
        if plan.FREEZE.exists():
            aa = plan.schedule("aa")
            self.assertEqual(
                [x["seed"] for x in aa], [7303] * 3 + [7309] * 3 + [7306] * 3
            )
            self.assertEqual({x["arm"] for x in aa}, {"B1"})
            self.assertEqual(len({x["folder"] for x in aa}), 9)
        with patch.dict(plan.EXPERIMENTS, design.build(24)):
            batches = plan.schedule("ref-1+medium-1")
            self.assertEqual(len(batches), 6)
            self.assertEqual(len({b["folder"] for b in batches}), 6)
            for invalid in ("pilot+ref-1", "ref-1+ref-1", "long-b1+long-b0"):
                with self.assertRaises(RuntimeError):
                    plan.schedule(invalid)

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

    def test_user_resampling_keeps_whole_users_and_nearest_rank(self):
        left = [(1.0, "a", 1)] * 20 + [(9.0, "b", 2)]
        right = [(2.0, "a", 1)] * 20 + [(3.0, "b", 2)]
        arms = {"a": [left], "b": [right]}
        self.assertAlmostEqual(compare.user_effect(arms, "a", "b"), 0.5)
        self.assertAlmostEqual(compare.user_effect(arms, "a", "b", {"b": 2}), 3.0)
        self.assertAlmostEqual(compare.user_effect(arms, "a", "b", drop=2), 0.5)
        self.assertAlmostEqual(
            compare.user_effect(arms, "a", "b", {"a": 1, "b": 2}), 3.0
        )
        self.assertEqual(audit.quantile(list(range(1, 49)), 0.95), 46)
        self.assertEqual(compare.heaviest("core"), 13)
        self.assertEqual(compare.heaviest("validation"), 13)

    def test_only_complete_matched_batches_eligible(self):
        with self.assertRaises(RuntimeError):
            compare.match({"B0": {}, "B1": {}})
        sample = plan.spec("pilot", 0)
        groups = {
            a: dict(summary=dict(sample, arm=a, run=1), rows=[], first_blocks=[a])
            for a in plan.ARMS
        }
        compare.match(groups)
        groups["B1"]["first_blocks"] = ["B0"]
        with self.assertRaises(RuntimeError):
            compare.match(groups)
        groups["B1"]["first_blocks"] = ["B1"]
        groups["J"]["summary"]["capacity"] = 1
        with self.assertRaises(RuntimeError):
            compare.match(groups)

    def test_discount_requires_a_fresh_acting_observation(self):
        row = dict(
            phase="Acting",
            fresh=True,
            sequence=3,
            program_present=True,
            state="PARKED",
            baseline_tokens=10001,
            logical_budget_tokens=1000,
            execution_multiplier=0.1,
        )
        audit.validate_snapshot(row, "J")
        for arm, mutations in [
            ("B0", {}),
            ("B1", {}),
            ("J", dict(fresh=False)),
            ("J", dict(phase="Reasoning")),
            ("J", dict(execution_multiplier=0.2)),
            ("J", dict(logical_budget_tokens=1001)),
        ]:
            with self.assertRaises(RuntimeError):
                audit.validate_snapshot(dict(row, **mutations), arm)

    def test_user_trigger_excludes_autonomous_calls(self):
        def request(trigger, t, gate):
            return dict(trigger=trigger, ttft=t, gate_ms=gate, turn_s=4)

        rows = [
            request("first", 1, 50),
            request("auto", 20, 2000),
            request("return", 4, 100),
        ]
        summary = audit.summarize(rows, 60)
        self.assertEqual(summary["direct_ge100"], 1)
        self.assertEqual(summary["admitted_ge100"], 2)
        self.assertEqual(summary["users"]["p95"], 4)
        self.assertEqual(summary["user_goodput_min"]["2"], 1)
        self.assertIsNone(
            audit.summarize([request("first", 0.1, None)], 4)["direct_ge100"]
        )

    def test_shared_service_contamination_is_detected(self):
        def sample(t, n):
            return dict(
                at=t,
                request_success_total_length=n,
                request_success_total_stop=0,
                request_queue_time_seconds_count=n,
                prompt_tokens_total=100 * n,
                generation_tokens_total=5 * n,
                num_requests_running=0,
                num_requests_waiting=0,
            )

        batch = dict(first=1, last=2, models=1, length_stops=1, prompt=100, output=5)
        stream = [sample(0.75, 0), sample(1.5, 0), sample(2.25, 1)]
        audit.measure_service(stream, batch)
        with self.assertRaises(RuntimeError):
            audit.measure_service(stream[:-1] + [sample(2.25, 2)], batch)

    def test_preserve_censored_execution_and_long_tail_flags(self):
        core = plan.load()["core"]
        self.assertEqual(sum(x["process_end_unknown"] for x in core), 22)
        self.assertEqual(
            sum(a < 0 for s in core for row in s["calls"] for a, b, e in row[3]), 62
        )
        self.assertEqual(sum((r[2] or 0) > 600000 for x in core for r in x["calls"]), 7)

    def test_static_orders_and_calibration_isolation(self):
        cases = design.build(30)
        seeds = set()
        for name, dt in (("half", 60), ("ref", 30), ("medium", 37.5), ("burst", 3)):
            orders = []
            for i in range(1, 4):
                rows = cases[f"{name}-{i}"]
                self.assertEqual({x[2] for x in rows}, {dt})
                self.assertEqual(len({(x[0], x[1], x[4]) for x in rows}), 1)
                seeds.add(rows[0][1])
                orders.append([x[3] for x in rows])
            for seq in orders + list(zip(*orders, strict=True)):
                self.assertCountEqual(seq, plan.ARMS)
        self.assertEqual(len(seeds), 12)
        if plan.FREEZE.exists():
            import json

            data = json.loads(plan.FREEZE.read_bytes())
            self.assertEqual(data["reference_step"], round(data["elapsed"] / 16))
            self.assertEqual(data["cases"], design.build(data["reference_step"]))
