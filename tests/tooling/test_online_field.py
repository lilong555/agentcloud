import csv
import json
from pathlib import Path
import unittest
from collections import Counter

from bench.online.field import PLAN, profile, reconcile
from bench.online.field_report import COUNTS, effects, summarize
from bench.online.field_figure import measured, simulated
from bench.online.long_sessions import encode, project
from bench.online.native_worker import FULL_CAPACITY, QUOTA, fragment, prompts


class OnlineFieldTests(unittest.TestCase):
    def test_measured_field_receipts(self):
        root = Path("docs/evidence/online-turn/field-50978408812")
        doc = json.loads((root / "summary.json").read_text())
        self.assertEqual(measured(doc), (root / "summary.svg").read_text())
        attempts = set()
        with (root / "pairs.csv").open() as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            for key in ("direct", "terminal", "D_waiting", "E_waiting"):
                self.assertIn(r[key], ("True", "False"))
                r[key] = r[key] == "True"
            r["turn"] = int(r["turn"])
            for arm in "DE":
                attempts.add(r[arm + "_attempt"])
                for k in (
                    "admission",
                    "ttft",
                    "pre_dispatch",
                    "after_admission",
                    "turn_time",
                    "first_tool",
                ):
                    key = arm + "_" + k
                    if r[key]:
                        r[key] = float(r[key])
                self.assertAlmostEqual(
                    r[arm + "_ttft"],
                    sum(
                        r[arm + "_" + k]
                        for k in ("pre_dispatch", "admission", "after_admission")
                    ),
                )
                if r["direct"]:
                    self.assertEqual(r[arm + "_kind"], "tool_arguments")
            self.assertEqual(COUNTS[r["digest"]], int(r["prompt"]))
        self.assertEqual(len(attempts), doc["matched_attempts"])
        self.assertEqual(2 * len(rows), 940)
        self.assertEqual(len(doc["trials"]), 2 * len(PLAN))
        for trial in doc["trials"]:
            self.assertEqual(trial["active_bindings"], 0)
            self.assertEqual(trial["service"]["status"], "counts_matched")
            self.assertEqual(trial["cleaned"], 2 * trial["users"] + trial["resumes"])
            batch = [r for r in rows if int(r["pair"]) == trial["pair"]]
            self.assertEqual(len(batch), trial["models"])
            self.assertEqual(sum(int(r["prompt"]) for r in batch), trial["prompt"])
            self.assertEqual(
                sum(int(r[trial["arm"] + "_output"]) for r in batch), trial["output"]
            )
        for key in ("full", "spread", "burst", "quota"):
            group = [
                r
                for r in rows
                if (int(r["capacity"]) == QUOTA) == (key == "quota")
                and (key in ("full", "quota") or key == r["profile"])
            ]
            self.assertEqual(summarize(group), doc["groups"][key])

    def test_long_trajectory_receipts(self):
        root = Path("docs/evidence/online-turn/field-50978408812")
        doc = json.loads((root / "long.json").read_text())
        raw = json.loads((root / "sensitivity.json").read_text())
        self.assertEqual(doc["plan"], raw["plan"])
        self.assertEqual(doc["binary_sha256"], raw["binary_sha256"])
        self.assertEqual((doc["repeat_identical"], doc["repeat_total"]), (30, 30))
        self.assertTrue(doc["repeat_summary_equal"])
        self.assertEqual((root / "long.svg").read_text(), simulated(doc))
        for row in doc["aggregate"]:
            cases = [t for t in raw["rows"] if t["width"] == row["width"]]
            self.assertEqual(len(cases), 3)
            for k in ("n", "joint_improved", "joint_regressed"):
                self.assertEqual(row[k], sum(r[k] for r in cases))
                self.assertEqual(row[k], row["initial"][k] + row["return"][k])
            for arm in "DE":
                self.assertEqual(
                    row[arm + "_preemptions"],
                    sum(r["arms"][arm]["preemptions"] for r in cases),
                )
                self.assertAlmostEqual(
                    row["ttft"][arm.lower() + "_mean"],
                    row[arm + "_mean_engine"] + row["admission"][arm.lower() + "_mean"],
                )

    def test_frozen_plan_and_multiplicities(self):
        self.assertEqual(set(prompts(True)), set(COUNTS))
        self.assertEqual(max(COUNTS.values()), 6191)
        self.assertEqual(FULL_CAPACITY, 660672)
        counts = Counter()
        for budget, case, order in PLAN:
            self.assertEqual(set(order), set("DE"))
            panel = profile(case, int(order == "ED"))["panel"]
            self.assertEqual(len(panel), len(set(x[1] for x in panel)))
            counts[budget] += len(panel) * 2
        self.assertEqual(counts, {FULL_CAPACITY: 48, QUOTA: 32})

    def test_reconcile_preserves_duplicate_streams(self):
        def row(x, source=False):
            common = dict(text_sha256=x, prompt=10, output=8, finish="stop")
            if source:
                return dict(
                    **common,
                    prompt_sha256="q",
                    raw_finish="tool_calls",
                    first_kind="tool_arguments",
                )
            return dict(**common, digest="q")

        self.assertEqual(
            fragment({"tool_calls": [{"function": {"arguments": "part"}}]}),
            ("tool_arguments", "part"),
        )
        local = [row(x) for x in "aab"]
        original = [row(x, True) for x in "baa"]
        reconcile(local, original)
        self.assertTrue(all(x["kind"] == "tool_arguments" for x in local))
        with self.assertRaises(RuntimeError):
            reconcile(local, original[:-1])

    def test_symmetric_thresholds_and_disjoint_endpoints(self):
        diff = effects([(1, 0), (0, 1), (0.1, 0.1)])
        self.assertEqual([diff[k] for k in ("better", "within", "worse")], [1, 1, 1])

        def call(d, e, d_ttft, e_ttft):
            row = dict(direct=True, terminal=False, turn=0)
            for arm, q, latency in (("D", d, d_ttft), ("E", e, e_ttft)):
                for k, v in dict(
                    admission=q,
                    ttft=latency,
                    after_admission=latency - q,
                    pre_dispatch=0,
                    turn_time=latency,
                    first_tool=latency,
                    waiting=q > 0,
                ).items():
                    row[arm + "_" + k] = v
            return row

        result = summarize([call(4, 0, 5, 6), call(1, 0, 3, 1), call(0, 2, 1, 3)])[
            "direct"
        ]
        self.assertEqual((result["both_better"], result["both_worse"]), (1, 1))
        self.assertEqual(result["admission"]["better"], 2)

    def test_turn_boundary_has_no_next_request_input(self):
        observation = dict(
            provider="claude",
            tools=[],
            model_steps=[
                dict(
                    model="a",
                    source_row=j,
                    usage=dict(
                        input_tokens_total=64, output_tokens=4, prefix_tokens=48
                    ),
                )
                for j in (0, 1, 2)
            ],
            activity=[
                [0, 0, 0, "user_message", None],
                [100, 0, 1, "text", None],
                [500, 1, 0, "user_message", None],
                [600, 1, 1, "text", None],
                [900, 2, 0, "user_message", None],
                [950, 2, 1, "text", None],
            ],
        )
        _, r = project(observation)
        observation["activity"][2][0] = 300
        observation["activity"][2][3] = "tool_result"
        _, s = project(observation)
        self.assertTrue(r[0]["turn_end"])
        self.assertEqual(r[0], s[0])
        observation["tools"] = [dict(emitted_us=99, result_us=None)]
        _, busy = project(observation)
        self.assertFalse(busy[0]["turn_end"])
        p, tags = encode(0, r)
        self.assertEqual(tags, [0, 1, 2])
        self.assertEqual(p["calls"][0]["gap_ns"], 400000)
        self.assertEqual(p["calls"][0]["blocks"][:3], p["calls"][1]["blocks"][:3])
        self.assertNotEqual(p["calls"][0]["blocks"][-1], p["calls"][1]["blocks"][-1])
