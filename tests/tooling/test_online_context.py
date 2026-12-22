"""Budget, public input and role-boundary invariants for long-context turns."""

from collections import Counter
import unittest

from bench.online import context_inputs as source
from bench.online import context_run as run


class ContextTests(unittest.TestCase):
    def test_profile(self):
        p = run.PANEL
        self.assertEqual(len({r["source_sha256"] for r in p}), 16)
        self.assertEqual(sum(r["bare_tokens"] for r in p[:8]), 723405)
        self.assertEqual(sum(r["bare_tokens"] for r in p), 1204033)
        self.assertEqual(
            len({r[phase + "_sha256"] for r in p for phase in source.PHASES}), 48
        )
        self.assertTrue(all(r["before"] < r["tokens"] <= 131072 - 1024 for r in p))
        self.assertEqual(sum(r["tokens"] for r in p[:8]), 727009)
        self.assertEqual(sum(r["tokens"] for r in p), 1210759)
        self.assertEqual(run.BLOCK, 2048)
        self.assertEqual(run.CAPACITY, 1148928)
        self.assertEqual(run.CAPACITY % run.BLOCK, 0)
        self.assertLess(run.PANEL[0]["before"] // run.BLOCK * 21 + 8192, 65536)
        for n in (8, 16):
            self.assertLessEqual(
                max(Counter(x["repo"] for x in p[:n]).values()), n // 4
            )
            self.assertEqual(sorted(k for m, k in run.PLAN if n == m), ["DE", "ED"])
            self.assertEqual(sum(x["before"] for x in p[:n]) > run.CAPACITY, n == 16)

    def test_clocks(self):
        self.assertEqual(len({r for r, _, _ in run.GAPS}), 16)
        self.assertTrue(all(45000 <= g <= 150000 for _, _, g in run.GAPS))
        self.assertEqual(run.plan()["step_ms"], 250)

    def test_tools_and_user_reentry(self):
        chat = source.project(
            [
                dict(role="user", content="question"),
                dict(
                    role="assistant",
                    content=[dict(type="tool_use", name="read", input={}, id="a")],
                ),
                dict(
                    role="user",
                    content=[dict(type="tool_result", tool_use_id="a", content="data")],
                ),
                dict(role="assistant", content="answer"),
                dict(role="user", content="next"),
            ]
        )
        self.assertEqual(
            [x["role"] for x in chat],
            ["user", "assistant", "tool", "assistant", "user"],
        )
        self.assertEqual(chat[2]["tool_call_id"], "a")
        self.assertEqual(chat[2]["content"], "data")
        self.assertNotIn("tools", source.body(chat[:1]))
        self.assertEqual(source.schemas(chat[:-2]), source.schemas(chat))
        self.assertEqual(source.body(chat)["tools"][0]["function"]["name"], "read")
        with self.assertRaises(ValueError):
            source.project(
                chat[:1]
                + [
                    dict(
                        role="assistant",
                        tool_uses=[dict(tool="read", input={}, output="reply")],
                    ),
                    chat[-1],
                ]
            )

    @unittest.skipUnless((source.ROOT / "inputs.json").is_file(), "on the replay host")
    def test_rebuild(self):
        raw = source.load()
        for entry in source.PANEL:
            a, b, c = [raw[entry[phase + "_sha256"]] for phase in source.PHASES]
            self.assertEqual(a["messages"], b["messages"][:-2])
            self.assertEqual(c["messages"], b["messages"][:1])
            self.assertTrue(run.record_body(entry, raw))
            self.assertTrue(source.schemas(a["messages"]))
            self.assertEqual(
                source.schemas(a["messages"]), source.schemas(b["messages"])
            )
            self.assertNotIn("tools", source.body(c["messages"]))
            self.assertEqual(
                entry["tokens"] - entry["bare_tokens"],
                entry["before"] - entry["bare_before"],
            )
        a["ids"][0] += 1
        with self.assertRaises(ValueError):
            source.validate(raw)
        a["ids"][0] -= 1
        b["messages"][-1]["content"] += " "
        with self.assertRaises(ValueError):
            source.validate(raw)
