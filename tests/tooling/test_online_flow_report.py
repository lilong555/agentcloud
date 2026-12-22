"""The denominator, first fragment and logical queue are independent measurements."""

from copy import deepcopy
import unittest

from bench.online import flow_report as report


class PairTests(unittest.TestCase):
    def test_disjoint_cohorts(self):
        def row(direct, turn, d_wait_ms):
            r = dict(direct=direct, turn=turn)
            for arm in "DE":
                wait = d_wait_ms / 1000 if arm == "D" else 0
                values = dict(
                    ttft=1.5 + wait,
                    admission=wait,
                    pre_dispatch=0.5,
                    after_admission=1,
                    output=1,
                    response="equal",
                    turn_time=10,
                    kind="content",
                    finish="stop",
                    waiting=False,
                    inflight_peers=0,
                    waiting_for_first_slot=2,
                )
                r.update({arm + "_" + k: v for k, v in values.items()})
            return dict(r, prompt=100)

        summary = report.compare(
            [row(True, 0, 100), row(False, 0, 0), row(True, 1, 90)]
        )
        self.assertEqual(summary["users"]["ttft"]["n"], 2)
        self.assertEqual(summary["ordinary"]["D"]["queue_100ms"], 1)
        self.assertEqual(
            summary["users"]["queued_in_D"]["D_completed_before_actor_range"], [2, 2]
        )
        self.assertEqual(summary["users"]["queued_in_D"]["still_queued_in_E"], 0)
        self.assertEqual(summary["users"]["paired_content"]["n"], 2)
        self.assertEqual(summary["return"]["D"]["queue_100ms"], 0)
        self.assertAlmostEqual(summary["users"]["D"]["total_rust_wait_s"], 0.19)
        self.assertEqual(summary["initial"]["E"]["responses"], {"content": 1})
        self.assertEqual(summary["automatic"]["ttft"]["n"], 1)

    def test_rejects_shifted_and_duplicated_attempts(self):
        sid = report.src.workspace(0, 12)
        trial = dict(first=0, step=4, batch=0, arm="D")
        session = dict(
            session=sid,
            epoch=1,
            lifecycle=[dict(id="terminal", action="suspend", epoch=1)],
            tool_clock=[
                dict(
                    epoch=1,
                    status="COMPLETED",
                    receipt_seq=i,
                    started_at="1970-01-01T00:00:52Z",
                    finished_at="1970-01-01T00:00:53Z",
                )
                for i in (1, 2)
            ],
            admissions=[
                dict(
                    kind="initial_admission",
                    requested_at="1970-01-01T00:00:48Z",
                    ready_at="1970-01-01T00:00:49Z",
                )
            ],
        )

        def receipt(j, t):
            return dict(
                digest=str(j),
                prompt=1,
                turn=0 if j == 0 else -1,
                direct=j == 0,
                terminal=j > 0,
                tools=0,
                epoch=1,
                attempt=str(j),
                output=1,
                actor="RUNNING",
                arrived=t,
                call_at=t + 0.1,
                sent=t + 1,
                first=t + 2,
                done=t + 3,
                ttft=2,
                admission_ms=1,
            )

        task = dict(
            session=sid,
            index=12,
            task=report.src.PANEL["sessions"][12]["task"],
            start=48,
            create_sent=48,
            created=48.05,
            setup_done=53,
            requests=[receipt(0, 48), receipt(1, 54)],
            turns=[dict(turn=0, arrival=48, gap=0, actor="RUNNING", end=53)],
            completed=53,
            closed=58,
        )
        idx = {
            sid: [
                dict(turn=t, key=str(j), n=1, gap_ms=0, tools=[])
                for j, t in enumerate((0, -1))
            ]
        }
        report.check_calls(task, session, idx, trial, set())
        for key, val in (
            ("attempt", "1"),
            ("arrived", 47),
            ("ttft", 1),
            ("admission_ms", 2000),
        ):
            changed = deepcopy(task)
            changed["requests"][0][key] = val
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                report.check_calls(changed, session, idx, trial, set())
