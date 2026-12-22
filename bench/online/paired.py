"""Paired, fixed-branch external user turns using the actual DeerFlow Sandbox adapter."""

from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import time

from bench.analysis.resources import integrate
from bench.online import workloads
from bench.online.budget import Budget, CAPACITY
from bench.online.corpus import TOOLS
from bench.online.corpus import PANEL, MODEL_FILES, text, sha
from bench.online.live import (
    OUT,
    coordinator,
    create,
    idle,
    invoke,
    memory,
    require,
    resume,
    save,
    wait_state,
)
from runtime.client import Client

COUNTS = json.loads(Path(__file__).with_name("counts.json").read_text())
LIMIT = 64
ORDERS = ("ABDC", "CDBA")
BASELINE_ARM = "C"  # Exponential ACTING decay, inference before sandbox restore.
COORDINATION_ORDERS = ("ICJ", "CJI", "JIC")


def tool(box, item):
    name, res = item["name"], item["result"]
    if name in (
        "upload_research_file",
        "fetch_research_source",
        "write_research_report",
    ):
        # Replay the archived remote source replies into a fresh workspace.
        # The historical server URL and file digest belong to the old run.
        if name == "upload_research_file":
            path, content = res["upload_path"], res["content"]
        elif name == "fetch_research_source":
            path, content = res["citation_path"], text(res["document"])
        else:
            path, content = res["path"], res["report"]
        box.write_file(path, content)
        require(box.read_file(path) == content, "research workspace mismatch")
        return
    args = item["arguments"]
    if name == "shell":
        actual = box._call("shell", **args)
        require(actual["exit_code"] == res["exit_code"], "recorded test exit changed")
        for marker in (
            "Ran 4 tests",
            "Ran 0 tests",
            "FAILED (failures=3)",
            "command not found",
            "OK",
        ):
            if marker in res.get("stderr", ""):
                require(
                    marker in actual.get("stderr", ""),
                    "missing test assertion " + marker,
                )
    elif name == "read_file":
        require(
            box.read_file(args["path"]) == res.get("content", ""), "source identity"
        )
    elif name == "write_file":
        box.write_file(args["path"], args["content"])
        require(box.read_file(args["path"]) == res["content"], "patch mismatch")
    else:
        raise ValueError("unreviewed tool")


def execute_stage(tools, execute):
    # The recorded Coding harness executes its entire tool list in order.
    # Only the two independent DeerFlow research sources ran concurrently.
    if len(tools) > 1 and all(t["name"] == "fetch_research_source" for t in tools):
        require(
            len({t["result"]["citation_path"] for t in tools}) == len(tools),
            "overlapping source writes",
        )
        with ThreadPoolExecutor(max_workers=2) as group:
            list(group.map(execute, enumerate(tools)))
    else:
        for pair in enumerate(tools):
            execute(pair)


def run_one(
    folder,
    base,
    token,
    budget,
    detached,
    index,
    begin,
    queued_inference=False,
    profile=None,
    native_route=None,
):
    from adapters.deerflow.provider import (
        AgentCloudSandbox,
        TOOL_LOGICAL_ID,
        TOOL_SUBOP,
    )

    run, source, call, gap = (profile["panel"] if profile else PANEL)[index]
    human = run.startswith("he-")
    counts = workloads.COUNTS if profile else COUNTS
    limit = profile["limit"] if profile else LIMIT
    mib = profile["memory_mib"] if profile else 16
    shared = Client(base, token, timeout=100)
    sid = folder.name + "-s" + str(index)
    initial = begin + index * (profile["step_ms"] / 1000 if profile else 0.05)
    time.sleep(max(0, initial - time.time()))
    state = create(
        shared,
        sid,
        queued_inference=queued_inference,
        group=native_route.group if native_route else "",
    )
    epoch = state["epoch"]
    box = AgentCloudSandbox(sid, shared, epoch)
    identity = None
    turns = []
    records = []
    path = folder / (sid + ".json")
    task = dict(
        session=sid,
        source=run,
        timing_row=source,
        trigger_index=call,
        gap_ns=gap,
        start=initial,
        created=time.time(),
        requests=records,
        turns=turns,
    )

    def commit():
        save(path, task)

    commit()
    origin = initial
    waiting = False
    idle_id = None
    for turn, i, msgs, tools in workloads.sequence(run):
        direct = i == 0
        if turn and direct:
            origin = turns[0]["end"] + gap / 1e9
            if native_route:
                # Sample inside the observed gap, without extending the user's think time.
                time.sleep(max(0, origin - 1 - time.time()))
                task["idle_snapshot"] = native_route.idle(shared, sid)
            time.sleep(max(0, origin - time.time()))
            idle(shared, sid, epoch, "END", idle_id)
            state = wait_state(shared, sid, {"SUSPENDED", "RUNNING"})
            waiting = state["state"] == "SUSPENDED"
            task["return_state"] = state["state"]
            if waiting and not detached:
                start = time.monotonic()
                state = resume(shared, sid, state)
                task["resume_s"] = time.monotonic() - start
                epoch = box.epoch = state["epoch"]
        arrived = origin if direct else time.time()
        key = workloads.digest(run, msgs)
        logical = f"{sid}-t{turn}-{i}"
        last = human or not tools
        capture = [] if human else None
        if native_route:
            require(budget is None and not human, "native admission must be exclusive")
            expected = len(native_route.inputs[key])
            response = native_route.call(
                shared, sid, epoch, logical, msgs, limit, key, turn == 1 and last
            )
            q = response["admission_ms"] / 1000
            reason = "waiting" if response["waiting_seen"] else "active"
        else:
            expected = counts[key]
            q, reason = budget.acquire(sid, expected, direct)
            response = invoke(
                shared,
                sid,
                epoch,
                logical,
                msgs,
                limit,
                tools=None if human else TOOLS,
                capture=capture,
            )
            actual = response["prompt"] + response["output"]
            budget.finish(sid, actual, terminal=turn == 1 and last)
        require(
            response["prompt"] == expected,
            "tokenizer mismatch for "
            + key[:10]
            + " expected "
            + str(expected)
            + " observed "
            + str(response["prompt"]),
        )
        records.append(
            dict(
                turn=turn,
                step=i,
                direct=direct,
                arrived=arrived,
                ttft=response["first"] - arrived,
                digest=key,
                queue_s=q,
                decision=reason,
                actor=state["state"],
                **response,
            )
        )
        commit()
        if turn and direct:
            if waiting and detached:
                start = time.monotonic()
                state = resume(shared, sid, state)
                task["resume_s"] = time.monotonic() - start
                epoch = box.epoch = state["epoch"]
            if waiting:
                require(
                    memory(shared, sid, epoch, mib=mib) == identity,
                    "probe discontinuity",
                )
                task["ram_match"] = True
            if human:
                require(
                    sha(box.read_file("answer.py.txt").encode())
                    == records[0]["answer_sha256"],
                    "cross-turn answer mismatch",
                )
            else:
                require(
                    box.read_file("report.txt") == task_report(),
                    "cross-turn report mismatch",
                )
        if not turn and direct:
            if state["state"] == "WAITING_CAPACITY":
                original = state
                state = wait_state(shared, sid, {"RUNNING"})
                require(
                    state["epoch"] == epoch
                    and state["gate"] == "OPEN"
                    and state["actor_uid"]
                    and (
                        not original.get("actor_uid")
                        or state["actor_uid"] == original["actor_uid"]
                    ),
                    "initial handoff identity mismatch",
                )
            task["before_first_operation"] = time.time()
            identity = memory(shared, sid, epoch, True, mib=mib)
            task["memory_mib"] = mib
            if not human:
                for file, content in MODEL_FILES.items():
                    box.write_file(file, content)

        def execute(pair):
            ordinal, item = pair
            op = TOOL_LOGICAL_ID.set(f"{logical}-{ordinal}")
            sub = TOOL_SUBOP.set(0)
            try:
                if human:
                    answer = capture[0]
                    records[-1].update(
                        problem=workloads.question(run, turn)["task_id"],
                        answer_sha256=sha(answer.encode()),
                        outcome=workloads.check_answer(box, run, turn, answer),
                    )
                else:
                    tool(box, item)
            finally:
                TOOL_SUBOP.reset(sub)
                TOOL_LOGICAL_ID.reset(op)

        records[-1]["tool_start"] = time.time()
        execute_stage(tools, execute)
        records[-1].update(tool_count=len(tools), stage_end=time.time())
        if last:
            turns.append(dict(turn=turn, origin=origin, end=time.time()))
            if turn == 0:
                idle_id = logical
                idle(shared, sid, epoch, "START", idle_id)
        commit()
    task["completed"] = time.time()
    shared.lifecycle(sid, "suspend", epoch, "terminal")
    task["closed"] = time.time()
    task["status"] = "passed"
    commit()
    return task


def task_report():
    from bench.online.corpus import research

    return research()[2]


def p95(xs):
    return sorted(xs)[math.ceil(0.95 * len(xs)) - 1]


def summarize(folder, tasks, panel=PANEL):
    states = json.loads((folder / "sessions.json").read_text())
    rows = [r for t in tasks for r in t["requests"]]
    require(len(states) == len(tasks) == len(panel), "session conservation")
    require(
        len({r["attempt"] for r in rows})
        == len(rows)
        == sum(1 for run, *_ in panel for _ in workloads.sequence(run)),
        "attempt conservation",
    )
    require(
        all(s["state"] == "SUSPENDED" and s["watermark"] == s["tools"] for s in states),
        "missing tool receipt",
    )
    start = min(t["start"] for t in tasks)
    end = max(t["completed"] for t in tasks)
    samples = list(map(json.loads, (folder / "workers.jsonl").read_text().splitlines()))
    usage = integrate(samples, {s["uid"] for s in states}, [], [], start, end, 2)
    require(
        usage["resource_coverage_fraction"] > 0.95 and usage["actor_reserved_gb_s"] > 0,
        "insufficient resource evidence",
    )

    def pct(pred):
        return p95([r["ttft"] for r in rows if pred(r)])

    suspensions = [
        r["id"] for s in states for r in s["lifecycle"] if r["action"] == "suspend"
    ]
    resumed = sum(bool(t.get("ram_match")) for t in tasks)
    require(
        resumed == sum(s.startswith("turn-") for s in suspensions), "unverified resume"
    )
    return dict(
        users=len(tasks),
        models=len(rows),
        operations=sum(s["tools"] for s in states),
        user95=pct(lambda r: r["direct"]),
        initial95=pct(lambda r: r["direct"] and not r["turn"]),
        return95=pct(lambda r: r["direct"] and r["turn"]),
        auto95=pct(lambda r: not r["direct"])
        if any(not r["direct"] for r in rows)
        else None,
        queue_s=sum(r["queue_s"] for r in rows),
        queue_events=sum(r["decision"] != "active" for r in rows),
        detached_calls=sum(r["actor"] == "SUSPENDED" for r in rows),
        turn95=p95([t["end"] - t["origin"] for s in tasks for t in s["turns"]]),
        session95=p95([s["completed"] - s["start"] for s in tasks]),
        prompt=sum(r["prompt"] for r in rows),
        output=sum(r["output"] for r in rows),
        length_stops=sum(r["finish"] == "length" for r in rows),
        elapsed=end - start,
        tasks_per_hour=3600 * len(tasks) / (end - start),
        calls_per_second=len(rows) / (end - start),
        ttl=sum(x.startswith("turn-ttl") for x in suspensions),
        pressure=sum(x.startswith("turn-pressure") for x in suspensions),
        resumes=resumed,
        coverage=usage["resource_coverage_fraction"],
        actor_gb_s=usage["actor_reserved_gb_s"],
        actor_gb_s_per_session=usage["actor_reserved_gb_s"] / len(tasks),
    )


def trial(folder, arm, profile=None):
    panel = profile["panel"] if profile else PANEL
    require(shutil.disk_usage(".").free >= 6 * 2**30, "disk guard")
    detached = arm in "CDIJ"
    with coordinator(
        folder, detached, ttl_only=arm == "I", queued_inference=arm == "J"
    ) as c:
        budget = Budget(arm in "BD")
        start = time.time() + 0.25
        try:
            with ThreadPoolExecutor(max_workers=len(panel)) as pool:
                fs = [
                    pool.submit(
                        run_one,
                        folder,
                        c.base_url,
                        c.token,
                        budget,
                        detached,
                        i,
                        start,
                        arm == "J",
                        profile,
                    )
                    for i in range(len(panel))
                ]
                tasks = [f.result() for f in fs]
        finally:
            save(folder / "decisions.json", budget.events)
        require(not budget.programs, "outstanding logical work")
    summary = summarize(folder, tasks, panel)
    if profile and profile["kind"] == "humaneval":
        summary["checks_passed"] = sum(
            r["outcome"] == "passed" for t in tasks for r in t["requests"]
        )
        summary["both_passed"] = sum(
            all(r["outcome"] == "passed" for r in t["requests"]) for t in tasks
        )
    return summary


def main():
    import adapters.deerflow.provider  # noqa: F401

    stage = os.environ.get("STAGE")
    varied = stage == "varied"
    orders = COORDINATION_ORDERS if stage == "coordination" else ORDERS
    plan = dict(
        revision=os.environ["GITHUB_SHA"],
        run=os.environ["GITHUB_RUN_ID"],
        baseline_arm=BASELINE_ARM,
        logical_capacity=CAPACITY,
        ttl_s=30,
        counts=sha(text(workloads.COUNTS if varied else COUNTS).encode()),
    )
    if varied:
        require(
            set(workloads.generate_inputs()) == set(workloads.COUNTS), "input manifest"
        )
        profiles = workloads.CASES
        plan.update(
            study="varied", profiles=profiles, source_sha256=workloads.HUMAN_SHA
        )
    else:
        profiles = {"": None}
        plan.update(orders=orders, panel=PANEL, max_tokens=LIMIT)
        if stage == "coordination":
            plan["study"] = stage
    save(OUT / "plan.json", plan)
    results = []
    failed = []
    for name, profile in profiles.items():
        for block, order in enumerate(profile["orders"] if varied else orders):
            for arm in order:
                folder = OUT / ("b" + str(block) + arm.lower() + secrets.token_hex(3))
                row = dict(arm=arm, block=block, folder=folder.name)
                if varied:
                    row["profile"] = name
                print("starting", name, block, arm, flush=True)
                try:
                    row.update(trial(folder, arm, profile))
                except Exception as exc:
                    if not varied:
                        raise
                    row["failed"] = type(exc).__name__
                    failed.append(folder.name)
                    # Keep partial receipts without releasing arguments or model data.
                    import traceback

                    print(traceback.extract_tb(exc.__traceback__)[-1], flush=True)
                results.append(row)
                save(OUT / "results.json", results)
                print(json.dumps(row), flush=True)
                if row.get("failed"):
                    require(
                        (folder / "cleanup.jsonl").is_file() and len(failed) < 3,
                        "stop after infrastructure failure",
                    )
    require(not failed, "incomplete workload matrix")
    print("paired matrix passed", flush=True)


if __name__ == "__main__":
    main()
