"""Closed-loop replay with new arrivals, recorded user returns and real MEMORY."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import shutil
import sys
import time

from bench.online import audit, context_run, field, flow_inputs as src, live, native
from bench.online.live import save, require
from bench.online.native_worker import text_hash
from runtime.client import Client, CloudError

ROOT = live.OUT / "flow"


def plan():
    return dict(
        schedules=[list(s) for s in src.SCHEDULE],
        capacity=context_run.CAPACITY,
        block_size=src.ctx.BLOCK,
        limit=src.LIMIT,
        retire_limit=src.RETIRE,
        memory_mib=16,
        inventory=src.INDEX_SHA,
        manifest=src.sha(src.MANIFEST.read_bytes()),
        prewarm=False,
    )


def batch_rows():
    for p, (step, order) in enumerate(src.SCHEDULE):
        for i, arm in enumerate(order):
            yield dict(
                batch=2 * p + i,
                pair=p,
                arm=arm,
                step=step,
                folder=f"step{step}-{arm.lower()}",
            )


def tool_batch(c, sid, epoch, step, row, following):
    # The checked-in branch is fixed. Only inert data crosses the tool boundary.
    tools = row["tools"]
    replies = src.body_for(following)["messages"][-len(tools) :]
    for n, (tool, reply) in enumerate(zip(tools, replies, strict=True)):
        content = reply["content"]
        require(
            reply["role"] == "tool" and text_hash(content) == tool["sha256"],
            "tool evidence",
        )
        name = tool["name"]
        op = f"op-{step}-{n}"
        # Keep empty historical output distinct from an absent file.
        data = name + "\n" + content
        w = c.tool(
            sid, epoch, op + "-store", "file_write", path="record.txt", content=data
        )
        require(w["status"] == "COMPLETED", "file receipt")
        if name in {"Bash", "Task"}:
            check = c.tool(
                sid,
                epoch,
                op + "-check",
                "shell",
                command="""python3 -c 'import hashlib; print(hashlib.sha256(open("record.txt","rb").read()).hexdigest())'""",
            )
            require(
                check["status"] == "COMPLETED"
                and check["result"]["exit_code"] == 0
                and check["result"]["stdout"].strip() == text_hash(data),
                "digest receipt",
            )
        elif name in {"Read", "Grep", "WebSearch"}:
            read = c.tool(sid, epoch, op + "-read", "file_read", path="record.txt")
            require(
                read["status"] == "COMPLETED" and read["result"]["content"] == data,
                "read receipt",
            )
        else:
            require(name in {"Edit", "replace"}, "unmapped tool")


def snapshot(c, sid, arm):
    try:
        snap = native.budget_receipt(native.native(c, sid)["snapshot"])
    except CloudError as exc:
        if exc.code != "native_observation_unavailable":
            raise
        return {"unavailable": True}
    if arm == "D":
        require(not snap["fresh"] and not snap["sequence"], "execution feedback in D")
    return snap


def play(route, folder, base, token, first, batch, step, i):
    c = Client(base, token, timeout=450)
    sid = src.workspace(batch, i)
    seq = route.inputs.sessions[sid]
    start = first + step * i
    path = folder / (sid + ".json")
    task = dict(
        session=sid,
        index=i,
        task=src.PANEL["sessions"][i]["task"],
        start=start,
        requests=[],
        turns=[],
    )
    time.sleep(max(0, start - time.time()))
    task["create_sent"] = time.time()
    actor = live.create(c, sid, queued_inference=True, group=route.group)
    task["created"] = time.time()
    epoch = actor["epoch"]
    proof = None
    for j, source in enumerate(seq):
        turn = source["turn"]
        terminal = turn < 0
        gap = source["gap_ms"] / 1000
        direct = not terminal and (j == 0 or gap > 0)
        logical = f"{sid}-r{j}"
        arrival = start if j == 0 else time.time()
        if gap:
            prev = task["turns"][-1]
            arrival = prev["end"] + gap
            time.sleep(max(0, arrival - 1 - time.time()))
            prev["snapshot"] = snapshot(c, sid, route.group)
            time.sleep(max(0, arrival - time.time()))
            if prev["window"]:
                live.idle(c, sid, epoch, "END", prev["window"])
            actor = live.wait_state(c, sid, {"SUSPENDED", "RUNNING"})
        if direct:
            task["turns"].append(
                dict(turn=turn, arrival=arrival, gap=gap, actor=actor["state"])
            )
        key = source["key"]
        at = time.time()
        result = route.call(
            c,
            sid,
            epoch,
            logical,
            context_run.locator(key),
            src.RETIRE if terminal else src.LIMIT,
            key,
            terminal,
        )
        require(result["prompt"] == source["n"], "input count")
        r = dict(
            digest=key,
            turn=turn,
            direct=direct,
            arrived=arrival,
            call_at=at,
            ttft=result["first"] - arrival,
            actor=actor["state"],
            epoch=epoch,
            tools=len(source["tools"]),
            **result,
        )
        task["requests"].append(r)
        save(path, task)
        print(
            sid,
            j,
            turn,
            r["prompt"],
            round(r["admission_ms"], 2),
            round(r["ttft"], 3),
            flush=True,
        )
        if terminal:
            break
        current = task["turns"][-1]
        if not j:
            if actor["state"] == "WAITING_CAPACITY":
                actor = live.wait_state(c, sid, {"RUNNING"}, timeout=900)
            require(actor["epoch"] == epoch, "initial epoch")
            proof = live.memory(c, sid, epoch, True)
            task["setup_done"] = time.time()
        if source["tools"]:
            if actor["state"] == "SUSPENDED":
                current["resume_start"] = time.time()
                actor = live.resume(c, sid, actor, timeout=900)
                current["resume_end"] = time.time()
                epoch = actor["epoch"]
                require(live.memory(c, sid, epoch) == proof, "lost RAM continuity")
                current["ram_match"] = True
            r["tool_start"] = time.time()
            tool_batch(c, sid, epoch, j, source, seq[j + 1])
            r["tool_end"] = time.time()
        else:
            current.update(window=None, end=time.time())
            if seq[j + 1]["turn"] >= 0 and actor["state"] == "RUNNING":
                live.idle(c, sid, epoch, "START", logical)
                current["window"] = logical
            task["completed"] = current["end"]
        save(path, task)
    if actor["state"] == "RUNNING":
        c.lifecycle(sid, "suspend", epoch, "terminal")
    task["closed"] = time.time()
    save(path, task)
    return task


def trial(stack, inputs, ledger, spec):
    folder = ROOT / spec["folder"]
    require(shutil.disk_usage(".").free >= 5 * 2**30, "disk guard")
    route = field.Route(spec["arm"], inputs, long_context=True)
    offset = ledger.stat().st_size
    print("Begin", folder.name, flush=True)
    with live.coordinator(
        folder, True, queued_inference=True, native=stack, model_timeout=420
    ) as c:
        size = len(src.PANEL["sessions"])
        with ThreadPoolExecutor(max_workers=size) as pool:
            first = time.time() + 1
            futures = [
                pool.submit(
                    play,
                    route,
                    folder,
                    c.base_url,
                    c.token,
                    first,
                    spec["batch"],
                    spec["step"],
                    i,
                )
                for i in range(size)
            ]
            tasks = [f.result() for f in as_completed(futures)]
        code, caps = stack.control_call("capabilities")
        require(code == 200 and caps["active_bindings"] == 0, "open native bindings")
        records = context_run.ledger_rows(ledger, offset)
        rows = [r for t in tasks for r in t["requests"]]
        field.reconcile(rows, records)
        save(folder / "upstream.json", records)
        for t in tasks:
            save(folder / (t["session"] + ".json"), t)
    cleaned = audit.check_teardown(folder)
    print("Closed", folder.name, len(rows), cleaned, flush=True)
    return dict(
        **spec,
        first=first,
        last=max(t["closed"] for t in tasks),
        completed=max(t["completed"] for t in tasks),
        models=len(rows),
        prompt=sum(r["prompt"] for r in rows),
        output=sum(r["output"] for r in rows),
        length_stops=sum(r["finish"] == "length" for r in rows),
        active_bindings=caps["active_bindings"],
        cleaned=cleaned,
    )


def main():
    private = os.environ.pop("AGENTCLOUD_ONLINE_QWEN4")
    if sys.argv[1:] == ["--preflight"]:
        with native.frontend(
            live.OUT / "flow-check", context_run.CAPACITY, private, src.PROTOCOL
        ) as params:
            probe = params[1].sessions[src.PROBE]
            context_run.bound_probe(
                *params,
                phases=[(probe[0]["key"], src.LIMIT), (probe[-1]["key"], src.RETIRE)],
            )
        return
    save(ROOT / "plan.json", dict(**plan(), commit=os.environ["GITHUB_SHA"]))
    results = []
    with native.frontend(
        ROOT / "engine", context_run.CAPACITY, private, src.PROTOCOL
    ) as params:
        # Ship only authenticated metadata, never token IDs or requests.
        (ROOT / "index.json").write_bytes((src.ROOT / "index.json").read_bytes())
        for spec in batch_rows():
            time.sleep(5)
            results.append(trial(*params, spec))
            save(ROOT / "results.json", results)
        time.sleep(5)


if __name__ == "__main__":
    main()
