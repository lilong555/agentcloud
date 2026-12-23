"""Replay intact turn chains through the shared HTTP, MEMORY and Qwen4 path."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import re
import shutil
import sys
import time
from bench.online import live, native, field, context_run, audit
from bench.online.live import require, save
from bench.online.native_worker import text_hash
from bench.online.qwen import MODEL
from bench.online.triad import events, history, plan, prompt
from runtime.client import Client, CloudError

ROOT = live.OUT / "triad"


def prewarm(stack, inventory, ledger, warm):
    k = warm["key"]
    status, reply = native.request(
        stack.front,
        "/v1/chat/completions",
        dict(
            model=MODEL,
            messages=context_run.locator(k),
            nvext=dict(token_data=inventory[k]),
            temperature=0,
            max_tokens=warm["limit"],
        ),
        headers={"X-Dynamo-Session-ID": "warm", "X-Dynamo-Session-Final": "true"},
        timeout=180,
    )
    require(status == 200, f"warmup HTTP {status}")
    choice = reply["choices"][0]
    native.match_stream(
        ledger,
        0,
        k,
        choice["message"]["content"],
        dict(prompt=warm["n"], output=warm["m"], finish=choice["finish_reason"]),
    )
    require(reply["usage"]["completion_tokens"] == warm["m"], "wrong warmup decode")


def observe(c, sid, arm):
    if arm == "B0":
        return None
    raw = native.native(c, sid)["snapshot"]
    snap = native.budget_receipt(raw)
    for k in (
        "pause_events",
        "waiting_requests",
        "paused_programs",
        "session_waiting_requests",
    ):
        snap[k] = raw.get(k, 0)
    if arm == "B1":
        require(
            not snap["fresh"] and snap["sequence"] == 0 and snap["state"] is None,
            "feedback in native control",
        )
    if snap["phase"] == "Reasoning":
        require(
            snap["baseline_tokens"] == snap["logical_budget_tokens"],
            "discounted reasoning",
        )
    return snap


def inference(c, sid, epoch, arm, logical, ref, inventory, terminal):
    output = []
    start = time.time()
    try:
        result = live.invoke(
            c,
            sid,
            epoch,
            logical,
            context_run.locator(ref["key"]),
            ref["limit"],
            token_ids=inventory[ref["key"]],
            capture=output,
            terminal=terminal,
            timeout=600,
            poll_interval=0.20,
        )
    except Exception:
        try:
            row = c.get_request(sid, logical)
            error = row.get("error", "")
            print(
                "Inference diagnostic",
                sid,
                logical,
                row["status"],
                re.findall(
                    r"model HTTP \d+|context deadline exceeded|model response exceeds 2 MiB|stream ended before|connection refused|unexpected EOF",
                    error,
                ),
                flush=True,
            )
        except Exception:
            pass
        raise
    require(
        result["prompt"] == ref["n"]
        and (
            0 < result["output"] <= ref["limit"]
            if ref["m"] is None
            else result["output"] == ref["m"]
        ),
        "changed work",
    )
    ms = None
    snap = None
    if arm != "B0":
        raw = native.native(c, sid)["snapshot"]
        history = [
            a
            for a in raw.get("admission_history", [])
            if a["client_request_id"] == result["attempt"]
        ]
        require(len(history) == 1 and history[0]["wait_ms"] >= 0, "missing admission")
        ms = history[0]["wait_ms"]
        snap = native.budget_receipt(raw)
        snap["pause_events"] = raw["pause_events"]
        if arm == "B1":
            require(
                not snap["fresh"] and snap["sequence"] == 0, "control received feedback"
            )
        if terminal:
            require(
                not snap["program_present"] and c.session(sid)["dynamo_finalized"],
                "open program",
            )
    return dict(
        **result,
        terminal=terminal,
        digest=ref["key"],
        text_sha256=text_hash(output[0]),
        call_at=start,
        admission_ms=ms,
        after=snap,
    )


def slices(rpcs):
    # The union strictly after the last recorded output is the critical path.
    # Concurrent pre-output time is already covered by decode. Shell limit is 60 s.
    duration = max([0] + [end for _, end, _ in rpcs])
    if not rpcs:
        return []
    return [min(20000, duration - i) for i in range(0, duration, 20000)] or [0]


def controlled_tool(c, sid, epoch, j, tools):
    steps = []
    for k, ms in enumerate(slices(tools)):
        require(type(ms) is int and 0 <= ms <= 20000, "invalid controlled duration")
        # No historical command, model answer or path is executed. Every slice has
        # the same local deadline. No duration estimate is sent to the scheduler.
        t = time.time()
        receipt = c.tool(
            sid,
            epoch,
            f"fixed-{j}-{k}",
            "shell",
            command=f"sleep {ms / 1000:.3f} && printf done",
            timeout_ms=30000,
        )
        require(
            receipt["status"] == "COMPLETED"
            and receipt["result"]["exit_code"] == 0
            and receipt["result"]["stdout"] == "done",
            "incomplete controlled tool",
        )
        steps.append(
            dict(ms=ms, start=t, end=time.time(), sequence=receipt["receipt_seq"])
        )
    return steps


def play(base, token, folder, spec, first, i, session, refs, inventory):
    c = Client(base, token, timeout=450)
    sid = f"tt{spec['slot']}-{spec['arm'].lower()}-{i:02d}"
    arm = spec["arm"]
    start = first + spec["offsets"][i]
    path = folder / (sid + ".json")
    task = dict(
        session=sid, index=i, source=session["sid"], start=start, turns=[], requests=[]
    )
    save(path, task)
    try:
        time.sleep(max(0, start - time.time()))
        task["create_sent"] = time.time()
        actor = live.create(
            c, sid, queued_inference=True, group=plan.GROUP[arm], require_identity=True
        )
        task["created"] = time.time()
        task["uid"] = actor["actor_uid"]
        epoch = actor["epoch"]
        window = proof = None
        steps = session["calls"]
        for j, ref in enumerate(refs):
            terminal = j == len(steps)
            gap, tools = (None, []) if terminal else steps[j][2:]
            direct = gap is not None
            logical = f"{sid}-r{j}"
            arrival = start if not j else time.time()
            if j and direct:
                prior = task["turns"][-1]
                arrival = prior["end"] + gap / 1000
                if gap >= 1500:
                    time.sleep(max(0, arrival - 1 - time.time()))
                    prior["before_return"] = observe(c, sid, arm)
                time.sleep(max(0, arrival - time.time()))
                if window:
                    live.idle(c, sid, epoch, "END", window)
                    window = None
                actor = live.wait_state(c, sid, {"SUSPENDED", "RUNNING"})
            if direct:
                task["turns"].append(
                    dict(
                        turn=len(task["turns"]),
                        arrival=arrival,
                        gap_ms=gap,
                        actor=actor["state"],
                    )
                )
            task["pending"] = dict(i=j, arrived=arrival, at=time.time(), event="model")
            save(path, task)
            data = inference(c, sid, epoch, arm, logical, ref, inventory, terminal)
            r = dict(
                **data,
                i=j,
                turn=-1 if terminal else len(task["turns"]) - 1,
                direct=direct,
                arrived=arrival,
                actor=actor["state"],
                epoch=epoch,
                ttft=data["first"] - arrival,
                source_tools=len(tools),
                steps=[],
            )
            task["requests"].append(r)
            task.pop("pending")
            save(path, task)
            print(
                sid,
                j,
                "TTFT",
                round(r["ttft"], 3),
                "gate_ms",
                r["admission_ms"],
                flush=True,
            )
            if terminal:
                break
            current = task["turns"][-1]
            if j == 0:
                if actor["state"] == "WAITING_CAPACITY":
                    actor = live.wait_state(c, sid, {"RUNNING"}, timeout=1800)
                require(
                    actor["actor_uid"] == task["uid"] and actor["epoch"] == epoch,
                    "initial identity",
                )
                task["setup_start"] = time.time()
                proof = live.memory(c, sid, epoch, True)
                task["setup_end"] = time.time()
            if tools:
                if actor["state"] == "SUSPENDED":
                    current["resume_start"] = time.time()
                    actor = live.resume(c, sid, actor, timeout=1800)
                    current["resume_end"] = time.time()
                    epoch = actor["epoch"]
                    require(live.memory(c, sid, epoch) == proof, "MEMORY proof changed")
                    current["ram_match"] = True
                    current["proof_at"] = time.time()
                if spec["cohort"] == "swe":
                    r["steps"] = history.inert_batch(
                        c,
                        sid,
                        epoch,
                        j,
                        inventory.rows[ref["key"]]["history"],
                        inventory.rows[refs[j + 1]["key"]]["history"],
                    )
                else:
                    r["steps"] = controlled_tool(c, sid, epoch, j, tools)
            if j + 1 == len(steps) or steps[j + 1][2] is not None:
                current["end"] = time.time()
                current["window"] = None
                task["completed"] = current["end"]
                if j + 1 < len(steps) and actor["state"] == "RUNNING":
                    live.idle(c, sid, epoch, "START", logical)
                    current["window"] = window = logical
            save(path, task)
        if actor["state"] == "RUNNING":
            c.lifecycle(sid, "suspend", epoch, "terminal")
        task["closed"] = time.time()
    except Exception as exc:
        task["failed"] = dict(
            at=time.time(),
            kind=type(exc).__name__,
            code=exc.code if isinstance(exc, CloudError) else None,
        )
        save(path, task)
        raise
    save(path, task)
    return task


def trial(spec, private, namespace):
    folder = ROOT / spec["folder"]
    require(shutil.disk_usage(".").free >= 5 * 2**30, "disk guard")
    if spec["cohort"] == "swe":
        cases, inventory, rows, raw = history.prepare(spec, namespace)
        save(prompt.ROOT / "index.json", rows)
        save(folder / "history.json", raw)
    else:
        inventory = plan.prepare(spec, namespace)
        cases = plan.load()[spec["cohort"]][: spec["count"]]
    save(folder / "inputs.json", inventory)
    save(folder / "spec.json", spec)
    print("Begin", spec, flush=True)
    with native.frontend(
        folder / "engine",
        spec["capacity"],
        private,
        prompt.PROTOCOL,
        arm=spec["arm"],
        short_timeout=spec["short_timeout"],
    ) as (stack, inputs, ledger):
        prewarm(stack, inputs, ledger, inventory["warm"])
        offset = ledger.stat().st_size
        time.sleep(5)
        plain = spec["arm"] == "B0"
        with live.coordinator(
            folder,
            True,
            queued_inference=True,
            model_timeout=420,
            native=None if plain else stack,
            request_only_url=stack.front if plain else None,
            slots=spec["slots"],
            actor_bytes=spec["actor_mib"] * 2**20,
        ) as c:
            first = time.time() + 2
            save(folder / "start.json", dict(first=first))
            with (
                events.capture(folder, c),
                ThreadPoolExecutor(max_workers=len(cases)) as pool,
            ):
                jobs = [
                    pool.submit(
                        play,
                        c.base_url,
                        c.token,
                        folder,
                        spec,
                        first,
                        i,
                        case,
                        refs,
                        inputs,
                    )
                    for i, (case, refs) in enumerate(
                        zip(cases, inventory["sessions"], strict=True)
                    )
                ]
                tasks = []
                errors = []
                for future in as_completed(jobs):
                    try:
                        tasks.append(future.result())
                    except Exception as exc:
                        errors.append(exc)
                        print(
                            "Failed session",
                            type(exc).__name__,
                            getattr(exc, "code", None),
                            flush=True,
                        )
                if errors:
                    raise errors[0]
            if not plain:
                status, caps = stack.control_call("capabilities")
                require(
                    status == 200 and caps["active_bindings"] == 0, "unretired bindings"
                )
                save(
                    folder / "bindings.json",
                    dict(
                        active=caps["active_bindings"],
                        classifiers=caps["classifier_count"],
                    ),
                )
            rows = [r for t in tasks for r in t["requests"]]
            records = context_run.ledger_rows(ledger, offset)
            field.reconcile(rows, records)
            for t in tasks:
                save(folder / (t["session"] + ".json"), t)
        cleaned = audit.check_teardown(folder)
        summary = dict(
            **spec,
            first=first,
            last=max(t["closed"] for t in tasks),
            completed=max(t["completed"] for t in tasks),
            models=len(rows),
            prompt=sum(r["prompt"] for r in rows),
            output=sum(r["output"] for r in rows),
            length_stops=sum(r["finish"] == "length" for r in rows),
            cleaned=cleaned,
        )
        print(
            "Closed",
            spec["folder"],
            "models",
            len(rows),
            "seconds",
            round(summary["last"] - first),
            flush=True,
        )
        save(folder / "result.json", summary)
        time.sleep(5)
        return summary


def main():
    private = os.environ.pop("AGENTCLOUD_ONLINE_QWEN4")
    title = os.environ["TRIAD_TITLE"].splitlines()[0]
    case = re.fullmatch(r"\[triad ([a-z0-9+-]+)\] .*", title)[1]
    specs = plan.schedule(case)
    save(
        ROOT / "manifest.json",
        dict(
            case=case,
            commit=os.environ["GITHUB_SHA"],
            run=os.environ["GITHUB_RUN_ID"],
            attempt=os.environ["GITHUB_RUN_ATTEMPT"],
            sha=plan.DIGEST,
            specs=specs,
            model=MODEL,
            python=sys.version.split()[0],
            wheel=os.environ["LIFECYCLE_KV_WHEEL_RUN_ID"],
        ),
    )
    results = []
    for s in specs:
        ns = "/".join(
            (os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"], s["folder"])
        )
        results.append(trial(s, private, ns))
        save(ROOT / "results.json", results)


if __name__ == "__main__":
    main()
