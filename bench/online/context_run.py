"""Paired native long-context replay in an isolated x86 runner."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
import shutil
import sys
import time

from bench.online import audit, field, live, native
from experiments.dynamo.native_mocker import binding, inference_headers
from bench.online.context_inputs import (
    BLOCK,
    PANEL,
    PROTOCOL,
    MANIFEST,
    LIMIT,
    load,
    sha,
)
from bench.online.live import require, save
from bench.online.native_worker import text_hash
from bench.online.qwen import MODEL
from runtime.client import Client

ROOT = live.OUT / "context"
# vLLM 128K config: use the complete reported budget in whole attention cache blocks.
CAPACITY = 1150349 // BLOCK * BLOCK
PLAN = ((8, "DE"), (16, "ED"), (16, "DE"), (8, "ED"))
STEP_MS = 250
# First eligible gap per distinct TraceLab Claude development session, in source
# order, 45..150 seconds. Source clock units are exact multiples of one ms.
GAPS = (
    (1, 56, 122571),
    (2, 6, 148914),
    (3, 7, 54138),
    (4, 5, 92066),
    (5, 4, 98966),
    (7, 12, 116689),
    (8, 22, 144162),
    (9, 5, 92075),
    (10, 58, 118779),
    (12, 10, 74862),
    (13, 53, 99724),
    (14, 15, 127120),
    (15, 5, 57017),
    (16, 14, 63560),
    (17, 16, 85344),
    (20, 2, 107276),
)


def plan():
    return dict(
        plan=[list(x) for x in PLAN],
        gaps=[list(x) for x in GAPS],
        capacity=CAPACITY,
        block_size=BLOCK,
        step_ms=STEP_MS,
        output_limit=LIMIT,
        manifest=sha(MANIFEST.read_bytes()),
        memory_mib=16,
    )


def verify_gaps(archive):
    from bench.online.timings import development_gaps

    selected = []
    for i, events in development_gaps(archive):
        for j, n in events:
            if 45_000_000_000 <= n <= 150_000_000_000:
                selected.append((i, j, n))
                break
    require(
        selected[: len(GAPS)] == [(i, j, g * 10**6) for i, j, g in GAPS],
        "timing mismatch",
    )


def locator(key):
    # Only the digest and exact nvext token IDs enter the journal. The restricted
    # worker looks up the full chat by the authenticated ID sequence.
    return [dict(role="user", content=key)]


def warm(stack, inputs, ledger, name, indices):
    start = ledger.stat().st_size
    checks = []
    for i in indices:
        k = PANEL[i]["previous_sha256"]
        code, body = native.request(
            stack.front,
            "/v1/chat/completions",
            dict(
                model=MODEL,
                messages=locator(k),
                nvext={"token_data": inputs[k]},
                temperature=0,
                max_tokens=LIMIT,
            ),
            headers={
                "X-Dynamo-Session-ID": f"{name}-{i}",
                "X-Dynamo-Session-Final": "true",
            },
            timeout=420,
        )
        require(code == 200, f"worker preflight HTTP {code}")
        choice = body["choices"][0]
        checks.append(
            dict(
                digest=k,
                prompt=body["usage"]["prompt_tokens"],
                output=body["usage"]["completion_tokens"],
                finish=choice["finish_reason"],
                text_sha256=text_hash(choice["message"]["content"]),
            )
        )
        print("Verified warmup", name, i, checks[-1]["prompt"], flush=True)
    field.reconcile(checks, ledger_rows(ledger, start))


def bound_probe(stack, inputs, ledger, *, phases=None):
    """Measure the long non-FINAL control receipt before provisioning gVisor."""
    actor = binding("context-probe")
    code, receipt = stack.control_call("bindings", actor)
    require(code == 200 and receipt.get("inference_lease"), "native probe binding")
    start = ledger.stat().st_size
    checks = []
    if phases is None:
        phases = [(PANEL[0][p + "_sha256"], LIMIT) for p in ("previous", "retire")]
    for phase, (key, limit) in zip(("previous", "retire"), phases, strict=True):
        code, resp = native.request(
            stack.front,
            "/v1/chat/completions",
            dict(
                model=MODEL,
                messages=locator(key),
                nvext={"token_data": inputs[key]},
                temperature=0,
                max_tokens=limit,
            ),
            headers=inference_headers(receipt, phase == "retire"),
            timeout=420,
        )
        require(code == 200, "native probe inference")
        choice = resp["choices"][0]
        checks.append(
            dict(
                digest=key,
                prompt=resp["usage"]["prompt_tokens"],
                output=resp["usage"]["completion_tokens"],
                text_sha256=text_hash(choice["message"]["content"]),
                finish=choice["finish_reason"],
            )
        )
        if phase == "previous":
            code, obs = stack.control_call("session", actor)
            require(
                code == 200 and obs["snapshot"]["program_present"],
                "missing bound program",
            )
            cache = obs["snapshot"]["cache_candidates"]
            size = len(json.dumps(obs, separators=(",", ":")).encode())
            proof = dict(
                prompt=len(inputs[key]),
                control_bytes=size,
                block_size=cache["block_size_tokens"],
                hashes=len(cache.get("sequence_hashes") or []),
            )
            save(ledger.with_name("control-size.json"), proof)
            print("Bound receipt", proof, flush=True)
            require(
                size < 65536 and proof["block_size"] == BLOCK,
                "control receipt size or block geometry",
            )
    field.reconcile(checks, ledger_rows(ledger, start))
    code, final = stack.control_call("finalize", actor)
    require(code == 200 and final["finalized"], "probe retirement")


def ledger_rows(ledger, offset):
    with ledger.open("rb") as stream:
        stream.seek(offset)
        return list(map(json.loads, stream))


def record_body(source, data):
    messages = data[source["previous_sha256"]]["messages"]
    return next(
        m["content"] for m in reversed(messages) if m["role"] == "tool" and m["content"]
    )


def run_one(route, folder, base, token, first, i, document):
    c = Client(base, token, timeout=450)
    sid = folder.name + "-s" + str(i)
    source = PANEL[i]
    gap = GAPS[i][2] / 1000
    initial = first + i * STEP_MS / 1000
    time.sleep(max(0, initial - time.time()))
    actor = live.create(c, sid, queued_inference=True, group=route.group)
    log = folder / (sid + ".json")
    task = dict(
        session=sid,
        index=i,
        task=source["task"],
        start=initial,
        created=time.time(),
        gap=gap,
        requests=[],
    )
    save(log, task)

    def call(phase, arrival):
        key = source[phase + "_sha256"]
        logical = sid + "-" + phase
        result = route.call(
            c, sid, actor["epoch"], logical, locator(key), LIMIT, key, phase == "retire"
        )
        require(result["prompt"] == len(route.inputs[key]), "input usage mismatch")
        r = dict(
            phase=phase,
            digest=key,
            arrived=arrival,
            ttft=result["first"] - arrival,
            actor=actor["state"],
            **result,
        )
        task["requests"].append(r)
        save(log, task)
        print(
            sid,
            phase,
            result["prompt"],
            round(result["admission_ms"], 2),
            round(r["ttft"], 3),
            flush=True,
        )

    call("previous", initial)
    if actor["state"] == "WAITING_CAPACITY":
        actor = live.wait_state(c, sid, {"RUNNING"}, timeout=420)
    epoch = actor["epoch"]
    proof = live.memory(c, sid, epoch, True)
    # Persist an actual prior result as inert text. Raw commands never enter a shell.
    write = c.tool(
        sid, epoch, "record", "file_write", path="history.txt", content=document
    )
    require(write["status"] == "COMPLETED", "workspace write")
    task["document_sha256"] = text_hash(document)
    idle_id = sid + "-previous"
    live.idle(c, sid, epoch, "START", idle_id)
    task["parked"] = time.time()
    arrival = task["parked"] + gap
    save(log, task)
    time.sleep(max(0, arrival - 1 - time.time()))
    task["idle_snapshot"] = route.idle(c, sid)
    time.sleep(max(0, arrival - time.time()))
    live.idle(c, sid, epoch, "END", idle_id)
    actor = live.wait_state(c, sid, {"SUSPENDED", "RUNNING"})
    task["return_state"] = actor["state"]
    call("return", arrival)
    if actor["state"] == "SUSPENDED":
        resume_start = time.time()
        actor = live.resume(c, sid, actor)
        task["resume_s"] = time.time() - resume_start
        epoch = actor["epoch"]
        require(live.memory(c, sid, epoch) == proof, "RAM continuity")
        task["ram_match"] = True
    read = c.tool(sid, epoch, "verify", "file_read", path="history.txt")
    require(
        read["status"] == "COMPLETED" and read["result"]["content"] == document,
        "workspace continuity",
    )
    task["completed"] = time.time()
    task["return_total"] = task["completed"] - arrival
    # FINAL bypasses normal admission. A separate, short, authenticated replay
    # of this session's first user input retires the binding after measurement.
    call("retire", time.time())
    c.lifecycle(sid, "suspend", epoch, "terminal")
    task["closed"] = time.time()
    save(log, task)
    return task


def trial(stack, inputs, ledger, documents, pair, width, arm):
    folder = ROOT / f"w{width}-p{pair}-{arm.lower()}"
    require(shutil.disk_usage(".").free >= 5 * 2**30, "disk guard")
    route = field.Route(arm, inputs, long_context=True)
    offset = ledger.stat().st_size
    print("Begin", folder.name, flush=True)
    with live.coordinator(
        folder, True, queued_inference=True, native=stack, model_timeout=420
    ) as c:
        with ThreadPoolExecutor(max_workers=width) as pool:
            first = time.time() + 1
            futures = [
                pool.submit(
                    run_one, route, folder, c.base_url, c.token, first, i, documents[i]
                )
                for i in range(width)
            ]
            tasks = [f.result() for f in as_completed(futures)]
        code, caps = stack.control_call("capabilities")
        require(code == 200 and caps["active_bindings"] == 0, "unretired programs")
        records = ledger_rows(ledger, offset)
        rows = [r for t in tasks for r in t["requests"]]
        field.reconcile(rows, records)
        save(folder / "upstream.json", records)
        for t in tasks:
            save(folder / (t["session"] + ".json"), t)
    cleared = audit.check_teardown(folder)
    result = dict(
        folder=folder.name,
        arm=arm,
        pair=pair,
        width=width,
        first=first,
        last=max(t["closed"] for t in tasks),
        completed=max(t["completed"] for t in tasks),
        models=len(rows),
        prompt=sum(r["prompt"] for r in rows),
        output=sum(r["output"] for r in rows),
        length_stops=sum(r["finish"] == "length" for r in rows),
        active_bindings=caps["active_bindings"],
        cleaned=cleared,
    )
    print("Closed", folder.name, len(rows), cleared, flush=True)
    return result


def main():
    private = os.environ.pop("AGENTCLOUD_ONLINE_QWEN4")
    data = load()
    documents = [record_body(x, data) for x in PANEL]
    del data
    if sys.argv[1:] == ["--preflight"]:
        with native.frontend(
            live.OUT / "context-check", CAPACITY, private, PROTOCOL
        ) as params:
            bound_probe(*params)
            warm(*params, "probe", [7])
        return
    save(ROOT / "plan.json", dict(**plan(), commit=os.environ["GITHUB_SHA"]))
    results = []
    with native.frontend(ROOT / "engine", CAPACITY, private, PROTOCOL) as params:
        for pair, (width, order) in enumerate(PLAN):
            # Identical preconditioning and arrival order for each paired arm.
            for arm in order:
                warm(*params, f"warm-{pair}-{arm.lower()}", range(width - 1, -1, -1))
                time.sleep(4)
                results.append(trial(*params, documents, pair, width, arm))
                save(ROOT / "results.json", results)
                time.sleep(4)


if __name__ == "__main__":
    main()
