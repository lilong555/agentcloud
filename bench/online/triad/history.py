"""Disjoint Qwen4 workspaces for a secondary natural-content SWE-Together check."""

from hashlib import sha256
import json
from pathlib import Path
from bench.online import flow_inputs as src, flow_run
from bench.online.live import require, save
from bench.online.triad import prompt

BASIS = "00e1de1df0f3e809e8de3a0de7ef7529c67c91bd7dafbf58cd2144bc4b7d1be8"
COUNT = 20
HISTORY = Path("artifacts/triad-history")


def workspace(namespace, i):
    return "wf%020d" % (
        int(sha256(f"{namespace}/history/{i}".encode()).hexdigest(), 16) % 10**20
    )


def corpus(index):
    return [index[src.workspace(0, i)][:-1] for i in range(COUNT)]


def describe(basis):
    require(src.sha(src.compact(basis).encode()) == BASIS, "history content changed")
    result = []
    for i, seq in enumerate(basis):
        task = src.PANEL["sessions"][i]
        calls = []
        for j, x in enumerate(seq):
            gap = x["gap_ms"] if j == 0 or x["gap_ms"] > 0 else None
            calls.append([x["n"] + 17, None, gap, x["tools"]])
        result.append(dict(sid=task["task"], user=task["repo"], calls=calls))
    return result


def materialize(specs, run_id, attempt):
    # Run only during preparation, with the pinned tiktoken package and no credential.
    src.prepare()
    index = src.load()
    basis = corpus(index)
    describe(basis)
    encoder = src.ctx.encoder()
    for spec in specs:
        namespace = "/".join([run_id, attempt, spec["folder"]])
        result = []
        for i, seq in enumerate(basis):
            sid = workspace(namespace, i)
            current = []
            for j, row in enumerate(seq):
                body = src.body_for(row)
                require(
                    body["messages"][0]
                    == dict(
                        role="system", content="Workspace ID: " + src.workspace(0, i)
                    ),
                    "unrecognized workspace",
                )
                history = body["messages"][1:]
                group = []
                if row["tools"]:
                    following = src.body_for(seq[j + 1])["messages"]
                    contents = following[-len(row["tools"]) :]
                    group = [
                        (tool["name"], reply["content"])
                        for tool, reply in zip(row["tools"], contents, strict=True)
                    ]
                fresh = src.write_prompt(
                    encoder, sid, history, group, row["turn"], row["gap_ms"]
                )
                ref = src.ids_for(row)
                paired = src.ids_for(index[src.workspace(1, i)][j])
                offset = next(
                    k
                    for k, (a, b) in enumerate(zip(ref, paired, strict=True))
                    if a != b
                )
                shifted = src.ids_for(fresh)
                require(
                    offset + 20 <= src.ctx.BLOCK
                    and ref[offset : offset + 3]
                    == prompt.digits(src.workspace(0, i)[2:])
                    and shifted
                    == ref[:offset] + prompt.digits(sid[2:]) + ref[offset + 3 :],
                    "unexpected token change outside workspace",
                )
                current.append(
                    dict(
                        row=fresh,
                        position=offset,
                        first=src.ctx.token_hash(shifted[: src.ctx.BLOCK]),
                    )
                )
            result.append(current)
        save(
            HISTORY / (spec["folder"] + ".json"),
            dict(namespace=namespace, basis=basis, index=result),
        )


def prepare(spec, namespace, raw=None):
    if raw is None:
        raw = json.loads((HISTORY / (spec["folder"] + ".json")).read_bytes())
    require(raw["namespace"] == namespace, "history namespace")
    basis = raw["basis"]
    cases = describe(basis)
    rows = {}
    sessions = []
    first_blocks = []
    for i, (seq, projected) in enumerate(zip(basis, raw["index"], strict=True)):
        refs = []
        for old, meta in zip(seq, projected, strict=True):
            x = meta["row"]
            require(
                all(old[k] == x[k] for k in ("gap_ms", "turn", "prefix", "tools"))
                and x["n"] == old["n"] + 17
                and meta["position"] + 20 <= src.ctx.BLOCK,
                "changed history projection",
            )
            refs.append(dict(key=x["key"], limit=src.LIMIT, n=x["n"], m=None))
            rows[x["key"]] = dict(history=x, output=None, limit=src.LIMIT)
        first_blocks.append(projected[0]["first"])
        sessions.append(refs)
    require(
        len(set(first_blocks)) == COUNT and len(rows) == 125, "duplicate real prompt"
    )
    for i, refs in enumerate(sessions):
        args = [namespace, cases[i]["sid"], len(refs), prompt.BASE]
        key = src.ctx.token_hash(prompt.render(*args)[0])
        refs.append(dict(key=key, limit=prompt.FINAL, n=prompt.BASE, m=prompt.FINAL))
        rows[key] = dict(args=args, limit=prompt.FINAL, output=prompt.FINAL)
    args = [namespace, "warm", 0, 8192]
    key = src.ctx.token_hash(prompt.render(*args)[0])
    warm = dict(key=key, n=8192, m=32, limit=prompt.LIMIT)
    rows[key] = dict(args=args, limit=prompt.LIMIT, output=32)
    first_blocks.append(src.ctx.token_hash(prompt.render(*args)[0][: src.ctx.BLOCK]))
    return (
        cases,
        dict(
            namespace=namespace,
            warm=warm,
            sessions=sessions,
            first_blocks=sorted(first_blocks),
        ),
        rows,
        raw,
    )


def operations(tools):
    return sum(1 if x["name"] in {"Edit", "replace"} else 2 for x in tools)


def inert_batch(c, sid, epoch, j, source, following):
    import time

    steps = []

    class Observed:
        @staticmethod
        def tool(*args, **kwargs):
            start = time.time()
            receipt = c.tool(*args, **kwargs)
            steps.append(
                dict(
                    ms=None,
                    start=start,
                    end=time.time(),
                    sequence=receipt["receipt_seq"],
                )
            )
            return receipt

    flow_run.tool_batch(Observed(), sid, epoch, j, source, following)
    return steps


if __name__ == "__main__":
    import os
    from bench.online.triad import plan

    label = os.environ["TRIAD_TITLE"].split("]", 1)[0].split()[1]
    materialize(
        plan.schedule(label),
        os.environ["GITHUB_RUN_ID"],
        os.environ["GITHUB_RUN_ATTEMPT"],
    )
