"""Build pinned multi-turn SWE-Together prompts outside the inference path."""

import array
import datetime as dt
import json
import os
from pathlib import Path
import sys

from bench.online import context_inputs as ctx
from bench.online.context_inputs import compact, require, sha

ROOT = ctx.ROOT / "flow"
MANIFEST = Path(__file__).with_name("flow_panel.json")
PANEL = json.loads(MANIFEST.read_text())
PROTOCOL = "swe-together-flow"
LIMIT = 192
RETIRE = 8
# The preflight uses a distinct conversation and workspace.
SCHEDULE = ((4, "DE"), (12, "ED"))
PROBE = "wf902"
INDEX_SHA = "9800215e100b2e11459c24846f3ff9ac19d028dd75c6a9cfa0a52bfa096e44ec"


def workspace(batch, index):
    return f"wf{100 * (batch + 1) + 50 + index}"


def windows(source, edges):
    """Only the next recorded tool batch advances an automatic model step.
    Adjacent assistant text and tool-use blocks share a generation boundary.
    """
    require(
        0 < edges[0] and edges[-1] <= len(source) and edges == sorted(set(edges)),
        "window bounds",
    )
    for turn, (start, end) in enumerate(zip(edges, edges[1:])):
        initial = ctx.project(source[: start + 1])
        history = ctx.project(source[:end], complete=True)
        require(history[: len(initial)] == initial, "prefix mismatch")
        times = [
            dt.datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
            for row in source[start - 1 : end]
        ]
        require(times == sorted(times), "reversed clock")
        gap = (times[1] - times[0]) // dt.timedelta(milliseconds=1) if turn else 0
        require(not turn or 0 < gap < 600000, "unobservable idle boundary")
        index = cursor = len(initial)
        seen = set()
        while cursor < len(history):
            row = history[cursor]
            require(row["role"] == "assistant", "unexpected turn or tool result")
            cursor += 1
            if not (calls := row.get("tool_calls")):
                continue
            results = history[cursor : cursor + len(calls)]
            group = []
            for call, result in zip(calls, results, strict=True):
                require(
                    result["role"] == "tool"
                    and result["tool_call_id"] == call["id"]
                    and call["id"] not in seen,
                    "mismatched or repeated tool",
                )
                seen.add(call["id"])
                group.append((call["function"]["name"], result["content"]))
            yield turn, gap, history[:index], group
            gap = 0
            cursor += len(calls)
            index = cursor
        require(index < cursor, "missing final response")
        yield turn, gap, history[:index], []


def source(spec):
    task = spec["task"]
    suffix = f"/tasks/{task}/original_session.json"
    path = ctx.get(
        task + ".json",
        spec["source_sha256"],
        [
            f"https://raw.githubusercontent.com/Togetherbench/SWE-Together/{ctx.REVISION}"
            + suffix,
            f"https://cdn.jsdelivr.net/gh/Togetherbench/SWE-Together@{ctx.REVISION}"
            + suffix,
        ],
    )
    return json.loads(path.read_bytes())["messages"]


def write_prompt(enc, sid, messages, group, turn, gap):
    payload = ctx.body([dict(role="system", content="Workspace ID: " + sid)] + messages)
    ids = enc.render_tokens(
        payload["messages"],
        tools=payload.get("tools", []),
        reasoning_effort="off",
        add_generation_prompt=True,
    )
    require(0 < len(ids) <= ctx.WINDOW - 1024, "model window exceeded")
    require(len(json.dumps(ids)) + 2048 < 1 << 20, "Go payload limit")
    require(
        len(json.dumps(payload).encode()) + 2048 < 2 << 20, "upstream payload limit"
    )
    require(all(type(i) is int and 0 <= i < 248320 for i in ids), "token range")
    key = ctx.token_hash(ids)
    data = compact(payload).encode()
    (ROOT / (key + ".ids")).write_bytes(array.array("I", ids).tobytes())
    (ROOT / (key + ".body")).write_bytes(data)
    return dict(
        key=key,
        n=len(ids),
        body=sha(data),
        turn=turn,
        gap_ms=gap,
        prefix=sha(compact(messages).encode()),
        tools=[dict(name=k, sha256=sha(v.encode())) for k, v in group],
    )


def prepare():
    os.umask(0o077)
    ctx.SOURCES.mkdir(parents=True, exist_ok=True)
    ROOT.mkdir(exist_ok=True)
    enc = ctx.encoder()
    index = {}
    for i, spec in enumerate(PANEL["sessions"] + [PANEL["probe"]]):
        records = list(windows(source(spec), spec["edges"]))
        # FINAL is a binding-control exchange. Keep code prompts and tools out of it.
        records.append((-1, 0, [dict(role="user", content="Reply only with OK.")], []))
        sids = (
            [PROBE]
            if spec == PANEL["probe"]
            else [workspace(b, i) for b in range(2 * len(SCHEDULE))]
        )
        for sid in sids:
            index[sid] = [
                write_prompt(enc, sid, chat, tools, t, g)
                for t, g, chat, tools in records
            ]
        first = index[sids[0]]
        print(spec["task"], len(first) - 1, first[0]["n"], flush=True)
    print("Isolated workspace pairs", audit_workspaces(index), flush=True)
    data = compact(index).encode()
    (ROOT / "index.json").write_bytes(data)
    print("Index", sha(data), flush=True)
    load()


def ids_for(row):
    data = (ROOT / (row["key"] + ".ids")).read_bytes()
    require(len(data) == 4 * row["n"] and sha(data) == row["key"], "token digest")
    return array.array("I", data).tolist()


def audit_workspaces(index):
    """Check all four orderings against identical history and distinct first blocks."""
    changes = 0
    for i in range(len(PANEL["sessions"])):
        rows = [index[workspace(b, i)] for b in range(len(SCHEDULE) * 2)]
        for first, *others in zip(*rows, strict=True):
            base = ids_for(first)
            signatures = {tuple(base[: ctx.BLOCK])}
            for row in others:
                ids = ids_for(row)
                require(
                    all(
                        first[k] == row[k]
                        for k in ("n", "prefix", "turn", "gap_ms", "tools")
                    )
                    and ids[ctx.BLOCK :] == base[ctx.BLOCK :]
                    and sum(
                        a != b
                        for a, b in zip(
                            base[: ctx.BLOCK], ids[: ctx.BLOCK], strict=True
                        )
                    )
                    == 1,
                    "unexpected paired input difference",
                )
                signatures.add(tuple(ids[: ctx.BLOCK]))
                changes += 1
            require(len(signatures) == len(rows), "shared workspace prefix")
    return changes


def body_for(row):
    data = (ROOT / (row["key"] + ".body")).read_bytes()
    require(sha(data) == row["body"], "body digest")
    return json.loads(data)


def load():
    data = (ROOT / "index.json").read_bytes()
    require(sha(data) == INDEX_SHA, "unexpected prompt inventory")
    return json.loads(data)


class Inventory:
    """Only one copy of the current request is needed in the Rust worker bridge."""

    def __init__(self):
        self.sessions = load()
        rows = [r for steps in self.sessions.values() for r in steps]
        self.rows = {r["key"]: r for r in rows}
        require(len(self.rows) == len(rows), "ambiguous token sequence")

    def __getitem__(self, key):
        return ids_for(self.rows[key])

    def resolve(self, tokens, limit):
        digest = ctx.token_hash(tokens)
        row = self.rows[digest]
        require(
            tokens == self[digest] and limit == (RETIRE if row["turn"] < 0 else LIMIT),
            "unapproved input",
        )
        return digest, body_for(row)


if __name__ == "__main__":
    require(
        sys.byteorder == "little" and array.array("I").itemsize == 4, "requires LE32"
    )
    prepare()
