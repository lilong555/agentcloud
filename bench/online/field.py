"""Frozen, paired whole-worker and quota replays. External user turns only."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
import shutil
import sys
import time

from bench.online import live, paired, workloads
from bench.online.audit import check_teardown
from bench.online.live import require, save
from bench.online.native import frontend, native, request, budget_receipt
from bench.online.native_worker import (
    FULL_CAPACITY,
    QUOTA,
    FIELD_LIMIT,
    FIELD_SHA,
    text_hash,
)
from bench.online.qwen import MODEL
from runtime.client import CloudError

OUT = live.OUT / "field"
# The same four reviewed workflows run on every arm. Only the arrival
# schedule, trace-based return gaps and experiment-wide ceiling vary.
PROFILES = {
    "burst": (50, workloads.SHORT),
    "spread": (
        12000,
        tuple(
            g for ab in zip(workloads.LONG, workloads.SHORT, strict=True) for g in ab
        ),
    ),
}
PLAN = (
    (FULL_CAPACITY, "burst", "DE"),
    (FULL_CAPACITY, "spread", "ED"),
    (FULL_CAPACITY, "spread", "DE"),
    (FULL_CAPACITY, "burst", "ED"),
    (QUOTA, "spread", "DE"),
    (QUOTA, "spread", "ED"),
)
NOTABLE_MS = 1000
QUEUE_MS = 100


def profile(name, rotation):
    step, gaps = PROFILES[name]
    panel = [
        [
            workloads.FIXED[(i + rotation) % len(workloads.FIXED)],
            row,
            trigger,
            gap * 1_000_000,
        ]
        for i, (row, trigger, gap) in enumerate(gaps)
    ]
    return dict(
        panel=panel, step_ms=step, limit=FIELD_LIMIT, memory_mib=16, kind="recorded"
    )


def signature(key, digest, row):
    return key, digest, row["prompt"], row["output"], row["finish"]


def reconcile(rows, upstream):
    """Concurrent streams may complete out of order. Preserve duplicate multiplicities."""
    expected = Counter(signature(r["digest"], r["text_sha256"], r) for r in rows)
    actual = Counter(
        signature(r["prompt_sha256"], r["text_sha256"], r) for r in upstream
    )
    require(expected == actual, "Qwen/Dynamo stream multiset mismatch")
    kinds = {}
    for r in upstream:
        k = signature(r["prompt_sha256"], r["text_sha256"], r)
        value = r["first_kind"], r["raw_finish"]
        require(kinds.setdefault(k, value) == value, "ambiguous gateway result")
    for r in rows:
        r["kind"], r["model_finish"] = kinds[
            signature(r["digest"], r["text_sha256"], r)
        ]


class Route:
    def __init__(self, group, inputs, *, long_context=False):
        self.group, self.inputs = group, inputs
        self.long_context = long_context

    def idle(self, c, sid):
        snap = budget_receipt(native(c, sid)["snapshot"])
        require(
            snap["program_present"] and snap["phase"] == "Acting",
            "missing idle program",
        )
        if self.group == "D":
            require(not snap["fresh"] and snap["sequence"] == 0, "feedback in control")
        return snap

    def call(self, c, sid, epoch, logical, msgs, limit, key, terminal):
        seen = False
        last = 0

        def sample():
            nonlocal seen, last
            if seen or time.monotonic() < last + 0.2:
                return
            last = time.monotonic()
            try:
                seen = bool(native(c, sid)["snapshot"].get("session_waiting_requests"))
            except CloudError as exc:
                if exc.code != "native_observation_unavailable":
                    raise

        content = []
        result = live.invoke(
            c,
            sid,
            epoch,
            logical,
            msgs,
            limit,
            token_ids=self.inputs[key],
            capture=content,
            terminal=terminal,
            on_dispatch=None if terminal else sample,
            **({"timeout": 435, "poll_interval": 0.25} if self.long_context else {}),
        )
        snap = native(c, sid)["snapshot"]
        events = [
            e
            for e in snap["admission_history"]
            if e["client_request_id"] == result["attempt"]
        ]
        require(
            len(events) == 1 and events[0]["wait_ms"] >= 0, "missing native admission"
        )
        if terminal:
            require(
                not snap["program_present"] and c.session(sid)["dynamo_finalized"],
                "unretired program",
            )
        return dict(
            **result,
            admission_ms=events[0]["wait_ms"],
            terminal=terminal,
            waiting_seen=seen,
            text_sha256=text_hash(content[0]),
        )


def trial(stack, inputs, ledger, folder, arm, spec):
    require(shutil.disk_usage(".").free >= 6 * 2**30, "disk guard")
    route = Route(arm, inputs)
    users = len(spec["panel"])
    offset = ledger.stat().st_size
    with live.coordinator(folder, True, queued_inference=True, native=stack) as c:
        with ThreadPoolExecutor(max_workers=users) as pool:
            start = time.time() + 0.5
            fs = [
                pool.submit(
                    paired.run_one,
                    folder,
                    c.base_url,
                    c.token,
                    None,
                    True,
                    i,
                    start,
                    True,
                    spec,
                    route,
                )
                for i in range(users)
            ]
            tasks = [f.result() for f in fs]
        status, caps = stack.control_call("capabilities")
        require(
            status == 200 and caps["active_bindings"] == 0, "unretired native binding"
        )
        rows = [r for t in tasks for r in t["requests"]]
        with ledger.open("rb") as f:
            f.seek(offset)
            records = [json.loads(line) for line in f]
        reconcile(rows, records)
        save(folder / "upstream.json", records)
        for t in tasks:
            save(folder / (t["session"] + ".json"), t)
    summary = paired.summarize(folder, tasks, spec["panel"])
    summary.update(
        arm=arm,
        folder=folder.name,
        active_bindings=caps["active_bindings"],
        cleaned=check_teardown(folder),
        first=start,
        last=max(t["completed"] for t in tasks),
    )
    return summary


def preflight(stack, inputs, ledger):
    # Include an argument stream, a text stream and the longest coding history.
    cases = [
        item
        for item in workloads.sequence(workloads.FIXED[0])
        if (item[0], item[1]) in {(0, 0), (0, 3), (1, 7)}
    ]
    rows = []
    for t, i, msgs, _ in cases:
        key = workloads.digest(workloads.FIXED[0], msgs)
        code, data = request(
            stack.front,
            "/v1/chat/completions",
            dict(
                model=MODEL,
                messages=msgs,
                nvext={"token_data": inputs[key]},
                max_tokens=FIELD_LIMIT,
                temperature=0,
            ),
            headers={
                "X-Dynamo-Session-ID": f"pilot-{t}-{i}",
                "X-Dynamo-Session-Final": "true",
            },
            timeout=95,
        )
        require(code == 200, f"worker preflight HTTP {code}")
        choice = data["choices"][0]
        rows.append(
            dict(
                digest=key,
                text_sha256=text_hash(choice["message"]["content"]),
                prompt=data["usage"]["prompt_tokens"],
                output=data["usage"]["completion_tokens"],
                finish=choice["finish_reason"],
            )
        )
    reconcile(rows, list(map(json.loads, ledger.read_text().splitlines())))
    print("Content and tool-stream preflight", [r["kind"] for r in rows], flush=True)


def main():
    private = os.environ.pop("AGENTCLOUD_ONLINE_QWEN4")
    ids = os.environ.pop("AGENTCLOUD_ONLINE_IDS")
    if sys.argv[1:] == ["--preflight"]:
        with frontend(live.OUT / "field-probe", FULL_CAPACITY, private, ids) as params:
            preflight(*params)
        return
    import adapters.deerflow.provider  # noqa: F401

    results = []
    save(
        OUT / "plan.json",
        dict(
            plan=PLAN,
            profiles=PROFILES,
            input_ids_sha256=FIELD_SHA,
            material_ms=NOTABLE_MS,
            queue_ms=QUEUE_MS,
            commit=os.environ["GITHUB_SHA"],
        ),
    )
    for cap in (FULL_CAPACITY, QUOTA):
        with frontend(OUT / str(cap), cap, private, ids) as params:
            for pair, (budget, name, order) in enumerate(PLAN):
                if cap != budget:
                    continue
                spec = profile(name, int(order == "ED"))
                for arm in order:
                    label = f"{name}-{pair}-{arm.lower()}"
                    print("Begin", cap, label, flush=True)
                    row = trial(*params, OUT / label, arm, spec)
                    results.append(dict(**row, capacity=cap, profile=name, pair=pair))
                    save(OUT / "results.json", results)
                    print(
                        "Closed",
                        label,
                        row["models"],
                        "calls",
                        row["resumes"],
                        "restores",
                        flush=True,
                    )


if __name__ == "__main__":
    main()
