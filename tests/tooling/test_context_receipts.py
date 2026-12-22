"""Verify the published matched returns without a runtime, credentials or raw chats."""

import csv
from pathlib import Path
import json
import unittest
import hashlib
from bench.online import context_run as run, context_figure, context_report

ROOT = Path("docs/evidence/online-turn/context-51007968547")


def typed(field, value):
    if field in ("pair", "index", "width", "input_tokens") or field.endswith(
        (
            "_base",
            "_charge",
            "_output",
            "_dispatch_order",
            "_done_before_placement",
            "_parked_before_dispatch",
        )
    ):
        return int(value)
    if field in ("document_sha256", "task") or field.endswith(
        ("_kind", "_feedback", "_finish", "_text_hash", "_attempt")
    ):
        return value
    if value in ("True", "False"):
        return value == "True"
    return float(value)


class PublishedContext(unittest.TestCase):
    def test_evidence(self):
        summary = json.loads((ROOT / "summary.json").read_text())
        for line in (ROOT / "SHA256SUMS").read_text().splitlines():
            digest, file = line.split()
            if not file.endswith((".gz", ".zip")):
                self.assertEqual(
                    hashlib.sha256((ROOT / file).read_bytes()).hexdigest(), digest
                )
        verified = {
            key: int(length)
            for key, length in map(
                str.split, (ROOT / "verified-tools.txt").read_text().splitlines()
            )
        }
        self.assertEqual(len(verified), 48)
        self.assertEqual(
            verified,
            {
                row[phase + "_sha256"]: row[n]
                for row in run.PANEL
                for phase, n in [
                    ("previous", "before"),
                    ("return", "tokens"),
                    ("retire", "retire_tokens"),
                ]
            },
        )
        self.assertEqual(
            summary["serving"], json.loads((ROOT / "service-config.json").read_text())
        )
        self.assertEqual(summary["control_probe"]["block_size"], run.BLOCK)
        self.assertLess(summary["control_probe"]["control_bytes"], 65536)
        self.assertEqual(
            summary["control_probe"]["hashes"], run.PANEL[0]["before"] // run.BLOCK
        )
        self.assertEqual(summary["serving"]["max_model_len"], 131072)
        self.assertEqual(
            summary["service_including_warmups"]["status"], "counts_matched"
        )
        self.assertEqual(summary["worker_including_warmups"]["models"], 384)
        self.assertEqual(summary["attempts"], 288)
        self.assertEqual(summary["warmups"], 96)
        self.assertEqual(len(summary["trials"]), 8)
        for trial in summary["trials"]:
            w = trial["width"]
            self.assertEqual(trial["models"], w * 3)
            self.assertEqual(
                trial["prompt"],
                sum(
                    r["before"] + r["tokens"] + r["retire_tokens"]
                    for r in run.PANEL[:w]
                ),
            )
            self.assertEqual(trial["resumes"], w)
            self.assertEqual(trial["cleaned"], 3 * w)
            self.assertEqual(trial["active_bindings"], 0)
            self.assertEqual(trial["service"]["status"], "counts_matched")
            self.assertEqual(trial["service"]["deltas"]["num_preemptions_total"], 0)
        cleanup = json.loads((ROOT / "runner-cleanup.json").read_text())
        self.assertEqual(cleanup["github_run_id"], summary["run"])
        self.assertEqual(
            (cleanup["status"], cleanup["remaining_containers"]), ("passed", [])
        )

    def test_pairs(self):
        data = json.loads((ROOT / "summary.json").read_text())
        with (ROOT / "pairs.csv").open() as f:
            raw = list(csv.DictReader(f))
        self.assertEqual(
            (ROOT / "comparison.svg").read_text(), context_figure.render(raw)
        )
        rows = [{k: typed(k, v) for k, v in row.items()} for row in raw]
        self.assertEqual(len(rows), 48)
        self.assertEqual(
            {(r["pair"], r["width"], r["index"]) for r in rows},
            {(j, w, i) for j, (w, _) in enumerate(run.PLAN) for i in range(w)},
        )
        attempts = set()
        for r in rows:
            p = run.PANEL[r["index"]]
            self.assertEqual((r["task"], r["input_tokens"]), (p["task"], p["tokens"]))
            self.assertEqual(r["gap_s"], run.GAPS[r["index"]][2] / 1000)
            self.assertEqual(r["E_feedback"], "SUSPENDED")
            self.assertTrue(r["E_fresh"])
            self.assertFalse(r["D_fresh"])
            self.assertEqual(r["E_charge"], 0)
            self.assertEqual(r["D_charge"], r["D_base"])
            for a in "DE":
                attempts.update(
                    r[a + suffix]
                    for suffix in ("_attempt", "_previous_attempt", "_retire_attempt")
                )
                self.assertAlmostEqual(
                    r[a + "_ttft"],
                    sum(
                        r[a + k]
                        for k in ("_admission", "_pre_dispatch", "_after_admission")
                    ),
                )
                self.assertLess(r[a + "_admission"], 0.004)
                self.assertGreaterEqual(
                    r[a + "_return_total"], r[a + "_ttft"] + r[a + "_restore"]
                )
        self.assertEqual(len(attempts), 288)
        self.assertEqual(context_report.collapse(rows, data["trials"]), data["summary"])
        blocked = [r for r in rows if r["D_previous_admission"] >= 0.1]
        self.assertEqual(len(blocked), 2)
        for r in blocked:
            self.assertEqual(r["task"], "cli-task-c01017")
            for a in "DE":
                self.assertEqual(r[a + "_dispatch_order"], 16)
                self.assertGreaterEqual(r[a + "_done_before_placement"], 8)
                self.assertEqual(r[a + "_parked_before_dispatch"], 0)
            self.assertLess(r["E_previous_admission"], 0.001)
