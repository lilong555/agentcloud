import json
from pathlib import Path
import tempfile
import unittest

from bench.online.native import budget_receipt, match_stream, verify_budget
from bench.online.native_audit import check_trial
from bench.online.native_worker import output_ids, text_hash


class OnlineNativeTests(unittest.TestCase):
    def test_native_evidence(self):
        root = Path("docs/evidence/online-turn/native-50973003353")
        summary = json.loads((root / "summary.json").read_text())
        audit = json.loads((root / "audit.json").read_text())
        cleanup = json.loads((root / "runner-cleanup.json").read_text())
        self.assertEqual(cleanup["status"], "passed")
        self.assertEqual(cleanup["remaining_containers"], [])
        self.assertEqual(cleanup["github_run_id"], audit["run"])
        self.assertEqual(summary["commit"], audit["commit"])
        self.assertEqual(audit["matched_attempts"], 20)
        self.assertCountEqual(
            [(t["logical_capacity"], t["group"]) for t in summary["trials"]],
            [(capacity, group) for capacity in (320, 8192) for group in ("D", "E")],
        )
        attempts = set()
        for trial, counts in zip(summary["trials"], audit["trials"], strict=True):
            check_trial(trial)
            calls = trial["calls"]
            attempts.update(x["attempt"] for x in calls)
            for key in ("logical_capacity", "group"):
                self.assertEqual(trial[key], counts[key])
            self.assertEqual(counts["competing_admission_ms"], calls[1]["admission_ms"])
            self.assertEqual(counts["waiting_seen"], calls[1]["waiting_seen"])
            self.assertEqual(counts["cleanup_receipts"], 7)
            self.assertEqual(counts["service"]["status"], "counts_matched")
            deltas = counts["service"]["deltas"]
            self.assertEqual(deltas["prompt_tokens_total"], counts["prompt"])
            self.assertEqual(deltas["generation_tokens_total"], counts["output"])
            for key in ("prompt", "output"):
                self.assertEqual(sum(c[key] for c in calls), counts[key])
        self.assertEqual(len(attempts), audit["matched_attempts"])

    def test_token_identity_and_stream_correspondence(self):
        def choice(token):
            return dict(logprobs=dict(content=[dict(token=token)]))

        self.assertEqual(output_ids(choice("token_id:248069")), [248069])
        for invalid in ("x", "token_id:-1", "token_id:248320"):
            with self.assertRaises(ValueError):
                output_ids(choice(invalid))
        with tempfile.TemporaryDirectory() as folder:
            ledger = Path(folder) / "receipts"
            row = dict(prompt=7, output=3, finish="length")
            ledger.write_text(
                json.dumps(dict(**row, prompt_sha256="p", text_sha256=text_hash("abc")))
                + "\n"
            )
            match_stream(ledger, 0, "p", "abc", row)
            for prompt, text, update in (
                ("x", "abc", {}),
                ("p", "abcd", {}),
                ("p", "abc", {"output": 4}),
            ):
                with self.assertRaises(RuntimeError):
                    match_stream(ledger, 0, prompt, text, dict(row, **update))
            ledger.write_text(ledger.read_text() * 2)
            with self.assertRaises(RuntimeError):
                match_stream(ledger, 0, "p", "abc", row)

    def test_receipt_requires_actual_fresh_charge(self):
        row = dict(
            program_present=True,
            phase="Acting",
            lifecycle="Active",
            baseline_tokens=219,
            state="PARKED",
            execution_multiplier=0.1,
            fresh=True,
            sequence=2,
            logical_budget_tokens=21,
        )
        row = json.loads(json.dumps(budget_receipt(row)))
        self.assertTrue(verify_budget(row, "PARKED", 0.1))
        for key in ("program_present", "session_active_requests"):
            partial = row.copy()
            del partial[key]
            self.assertFalse(verify_budget(partial, "PARKED", 0.1))
        for invalid in (
            dict(phase="Reasoning"),
            dict(lifecycle="Paused"),
            dict(program_present=False),
            dict(session_active_requests=1),
            dict(logical_budget_tokens=219),
            dict(sequence=0),
            dict(fresh=False),
            dict(execution_multiplier=1),
        ):
            self.assertFalse(verify_budget(dict(row, **invalid), "PARKED", 0.1))
        self.assertTrue(
            verify_budget(
                dict(
                    row,
                    state=None,
                    execution_multiplier=1,
                    fresh=False,
                    sequence=0,
                    logical_budget_tokens=219,
                ),
                None,
                1,
            )
        )
