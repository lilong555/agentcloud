import copy
from collections import Counter
import unittest
from unittest.mock import patch

from bench.online import flow_inputs as src, flow_run as run


def exchange():
    def message(role, content, second):
        return dict(
            role=role, content=content, timestamp=f"2026-01-01T00:00:{second:02}.000Z"
        )

    return [
        message("user", "task", 0),
        message("assistant", "answer", 1),
        message("user", "work", 2),
        message("assistant", "checking", 3),
        message(
            "assistant",
            [
                dict(type="tool_use", name="Read", id=k, input=dict(path=k))
                for k in "ab"
            ],
            4,
        ),
        message(
            "user",
            [dict(type="tool_result", tool_use_id=k, content=k) for k in "ab"],
            6,
        ),
        message("assistant", "done", 7),
        message("user", "return", 14),
        message("assistant", "ok", 15),
    ]


class FlowTests(unittest.TestCase):
    def test_boundary(self):
        steps = list(src.windows(exchange(), [2, 7, 9]))
        self.assertEqual(
            [(t, g, len(group)) for t, g, _, group in steps],
            [(0, 0, 2), (0, 0, 0), (1, 7000, 0)],
        )
        self.assertEqual(steps[0][-1], [("Read", "a"), ("Read", "b")])
        self.assertNotIn("tools", src.ctx.body(steps[0][2]))
        self.assertEqual(steps[1][2][-1]["role"], "tool")
        self.assertNotIn("return", str(steps[1][2]))

    def test_invalid_clock_tool_and_turn(self):
        for error in ("backward", "wrong_id", "open", "skip"):
            trace = exchange()
            edges = [2, 7, 9]
            if error == "backward":
                trace[7]["timestamp"] = trace[1]["timestamp"]
            elif error == "wrong_id":
                trace[5]["content"][0]["tool_use_id"] = "b"
            elif error == "skip":
                edges = [2, 9]
            else:
                edges = [2, 6]
            with self.subTest(error=error), self.assertRaises(ValueError):
                list(src.windows(trace, edges))

    def test_probes_and_arms(self):
        samples = src.PANEL["sessions"]
        self.assertEqual(
            len({p["source_sha256"] for p in samples + [src.PANEL["probe"]]}), 21
        )
        self.assertEqual(sum(len(p["edges"]) - 1 for p in samples), 35)
        batches = list(run.batch_rows())
        self.assertEqual(
            [(x["step"], x["arm"]) for x in batches],
            [(4, "D"), (4, "E"), (12, "E"), (12, "D")],
        )
        spaces = {src.workspace(b["batch"], i) for b in batches for i in range(20)}
        self.assertEqual(len(spaces), 80)
        self.assertNotIn(src.PROBE, spaces)
        self.assertFalse(run.plan()["prewarm"])

    def test_inert_shell(self):
        text = "echo never-run"
        body = {"messages": [{"role": "tool", "content": text}]}
        item = {"tools": [dict(name="Bash", sha256=run.text_hash(text))]}
        executed = []

        class Client:
            def tool(self, sid, epoch, op, kind, **args):
                if kind == "shell":
                    executed.append(args["command"])
                return dict(
                    status="COMPLETED",
                    result=dict(exit_code=0, stdout=run.text_hash("Bash\n" + text)),
                )

        with patch.object(src, "body_for", return_value=body):
            run.tool_batch(Client(), "sid", 1, 1, item, {})
            self.assertEqual(len(executed), 1)
            self.assertNotIn(text, executed[0])
            bad = copy.deepcopy(item)
            bad["tools"][0]["sha256"] = "tampered"
            with self.assertRaises(RuntimeError):
                run.tool_batch(Client(), "sid", 1, 1, bad, {})

    @unittest.skipUnless(
        (src.ROOT / "index.json").is_file(), "requires reviewed inputs"
    )
    def test_inventory(self):
        inventory = src.Inventory()
        self.assertEqual(len(inventory.rows), 582)
        self.assertEqual(src.audit_workspaces(inventory.sessions), 435)
        for b in range(4):
            rows = [
                r for i in range(20) for r in inventory.sessions[src.workspace(b, i)]
            ]
            self.assertEqual(
                Counter(r["turn"] for r in rows), Counter({0: 84, 1: 35, 2: 6, -1: 20})
            )
            self.assertEqual(sum(len(r["tools"]) for r in rows), 92)
            self.assertEqual(sum(bool(r["gap_ms"]) for r in rows), 15)
            self.assertEqual(max(r["n"] for r in rows), 109813)
        for r in inventory.sessions[src.PROBE]:
            ids = inventory[r["key"]]
            limit = src.RETIRE if r["turn"] == -1 else src.LIMIT
            key, _ = inventory.resolve(ids, limit)
            self.assertEqual(key, r["key"])
            with self.assertRaises(ValueError):
                inventory.resolve(ids, limit + 1)
            with self.assertRaises(KeyError):
                inventory.resolve(ids[:-1], limit)


class StreamTests(unittest.IsolatedAsyncioTestCase):
    def responses(self, statuses):
        from contextlib import asynccontextmanager
        from types import SimpleNamespace

        @asynccontextmanager
        async def post():
            yield SimpleNamespace(status=statuses.pop(0))

        return post

    async def test_rejected_before_stream(self):
        from bench.online.native_worker import open_stream

        with patch("bench.online.native_worker.asyncio.sleep"):
            async with open_stream(self.responses([503, 429, 200]), flow=True) as (
                stream,
                rejected,
            ):
                self.assertEqual(stream.status, 200)
                self.assertEqual(rejected, [503, 429])
            for statuses, flow in (([503], False), ([401], True), ([503] * 3, True)):
                with self.assertRaises(RuntimeError):
                    async with open_stream(self.responses(statuses), flow=flow):
                        self.fail("unexpected acceptance")

    async def test_no_replay_after_acceptance(self):
        from bench.online.native_worker import open_stream

        statuses = [200, 200]
        with self.assertRaises(EOFError):
            async with open_stream(self.responses(statuses), flow=True):
                raise EOFError()
        self.assertEqual(statuses, [200])
