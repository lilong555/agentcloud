"""Recompute the matched experiment from the public, payload-free Actions artifact."""

import argparse
import json
import math
from collections import Counter
from pathlib import Path
from statistics import mean, median

from bench.online.corpus import PANEL, request_id, sha, text, timeline
from bench.online.budget import CAPACITY
from bench.online.live import require, save, TTL
from bench.online.paired import COUNTS, LIMIT, ORDERS, summarize


def read(path):
    return json.loads(path.read_text())


def check_teardown(path):
    deleted = [
        json.loads(line) for line in (path / "cleanup.jsonl").read_text().splitlines()
    ]
    states = read(path / "sessions.json")
    require(all(d["deleted_or_absent"] for d in deleted), "cleanup failed")
    require(
        len({d["object"]["uid"] for d in deleted}) == len(deleted), "duplicate deletion"
    )
    require(
        sum(d["object"]["kind"] == "actor" for d in deleted) == len(states),
        "missing actor cleanup",
    )
    tags = sum(d["object"]["kind"] == "tag" for d in deleted)
    require(
        tags == sum(r["action"] == "suspend" for s in states for r in s["lifecycle"]),
        "missing snapshot cleanup",
    )
    for s in states:
        require(
            s["state"] == "SUSPENDED"
            and s["fidelity"] == "MEMORY"
            and s["watermark"] == s["tools"],
            "invalid terminal state",
        )
        require(all(r["status"] == "READY" for r in s["admissions"]), "open demand")
        require(
            all(r["status"] == "COMPLETED" for r in s["lifecycle"]), "failed lifecycle"
        )
        require(
            all(
                r["fidelity"] == "MEMORY"
                for r in s["lifecycle"]
                if r["action"] == "suspend"
            ),
            "lost fidelity",
        )
    return len(deleted)


def check_task(t, index, arm, attempts):
    source, row, call, gap = PANEL[index]
    require(
        (t["source"], t["timing_row"], t["trigger_index"], t["gap_ns"])
        == (source, row, call, gap),
        "panel mismatch",
    )
    require(t["status"] == "passed" and len(t["turns"]) == 2, "missing user turn")
    require(
        abs(t["turns"][1]["origin"] - t["turns"][0]["end"] - gap / 1e9) < 0.00001,
        "changed gap",
    )
    for request, (turn, step, msgs, tools) in zip(
        t["requests"], timeline(source), strict=True
    ):
        digest = request_id(msgs)
        require(
            request["digest"] == digest and request["prompt"] == COUNTS[digest],
            "prompt mismatch",
        )
        require(
            (request["turn"], request["step"], request["direct"], request["tool_count"])
            == (turn, step, step == 0, len(tools)),
            "wrong request position",
        )
        require(
            request["arrived"]
            <= request["sent"]
            <= request["first"]
            <= request["done"]
            <= request["stage_end"],
            "causality",
        )
        if step == 0:
            require(
                request["arrived"] == t["turns"][turn]["origin"], "changed user clock"
            )
        require(
            math.isclose(request["ttft"], request["first"] - request["arrived"]),
            "TTFT endpoints",
        )
        require(
            0 < request["output"] <= LIMIT
            and request["attempt"]
            and request["attempt"] not in attempts,
            "invalid physical attempt",
        )
        attempts.add(request["attempt"])
        if request["actor"] == "SUSPENDED":
            require(
                arm in "CD" and turn == 1 and step == 0, "unexpected detached request"
            )
    if t["return_state"] == "SUSPENDED":
        require(t.get("ram_match") and t["resume_s"] > 0, "missing continuity check")


def verify(root):
    plan = read(root / "plan.json")
    require(
        plan["panel"] == list(map(list, PANEL)) and plan["orders"] == list(ORDERS),
        "plan mismatch",
    )
    require(
        plan["logical_capacity"] == CAPACITY
        and plan["ttl_s"] == TTL
        and plan["max_tokens"] == LIMIT,
        "limits changed",
    )
    require(plan["counts"] == sha(text(COUNTS).encode()), "token manifest changed")
    cleanup = read(root / "runner-cleanup.json")
    require(
        cleanup["github_run_id"] == plan["run"]
        and cleanup["status"] == "passed"
        and not cleanup["remaining_containers"],
        "runner teardown",
    )
    smoke = read(root / "smoke/smoke.json")
    require(
        smoke["ram_match"] and smoke["write_fenced"] and smoke["ttl"] == TTL,
        "failed smoke",
    )
    deleted = check_teardown(root / "smoke")
    attempts = set()
    rows = []
    returns = []
    types = Counter()
    schedule = [(block, arm) for block, order in enumerate(ORDERS) for arm in order]
    for (block, arm), record in zip(schedule, read(root / "results.json"), strict=True):
        require([block, arm] == [record["block"], record["arm"]], "pair order changed")
        folder = root / record["folder"]
        require(folder.resolve().parent == root.resolve(), "invalid artifact path")
        tasks = [read(folder / f"{folder.name}-s{i}.json") for i in range(len(PANEL))]
        for i, t in enumerate(tasks):
            check_task(t, i, arm, attempts)
            r = next(r for r in t["requests"] if r["turn"] and r["direct"])
            returns.append(
                dict(
                    arm=arm,
                    block=block,
                    index=i,
                    state=t["return_state"],
                    first_kind=r["kind"],
                    ttft=r["ttft"],
                    logical_queue_s=r["queue_s"],
                    restore_s=t.get("resume_s", 0),
                    first_tool_end_s=r["stage_end"] - r["arrived"],
                    turn_s=t["turns"][1]["end"] - r["arrived"],
                )
            )
        deleted += check_teardown(folder)
        computed = summarize(folder, tasks)
        for k, v in computed.items():
            require(math.isclose(v, record[k], abs_tol=1.0e-8), "stale metric " + k)
        requests = [r for t in tasks for r in t["requests"]]
        types.update(
            (
                ("return" if r["turn"] else "initial") if r["direct"] else "auto",
                r["kind"],
            )
            for r in requests
        )
        demand = [d for s in read(folder / "sessions.json") for d in s["admissions"]]
        loans = [e for e in read(folder / "decisions.json") if e["event"] == "loan"]
        rows.append(
            dict(
                block=block,
                arm=arm,
                **computed,
                return50=median(
                    r["ttft"] for r in requests if r["direct"] and r["turn"]
                ),
                user_within5=sum(r["direct"] and r["ttft"] <= 5 for r in requests),
                user_count=sum(r["direct"] for r in requests),
                auto_count=sum(not r["direct"] for r in requests),
                return_to_first_tool_end50=median(
                    r["stage_end"] - r["arrived"]
                    for r in requests
                    if r["direct"] and r["turn"]
                ),
                non_text=sum(r["kind"] != "content" for r in requests),
                credit_loans=len(loans),
                first_wait_ms=sum(
                    d["capacity_wait_ms"]
                    for d in demand
                    if d["kind"] == "initial_admission"
                ),
                resume_wait_ms=sum(
                    d["capacity_wait_ms"]
                    for d in demand
                    if d["kind"] == "resume_admission"
                ),
                resume_s=sum(t.get("resume_s", 0) for t in tasks),
            )
        )
    groups = {}
    for arm in "ABCD":
        selection = [r for r in rows if r["arm"] == arm]
        groups[arm] = {
            k: mean(s[k] for s in selection)
            for k in selection[0]
            if k not in ("block", "arm")
        }
    pairs = {}
    for alt, base in ("BA", "CA", "DB", "DC", "DA"):
        base_trials = [r for r in rows if r["arm"] == base]
        paired = list(
            zip((r for r in rows if r["arm"] == alt), base_trials, strict=True)
        )
        pairs[alt + "_vs_" + base] = {
            k: [100 * (a[k] / b[k] - 1) for a, b in paired]
            for k in (
                "user95",
                "return95",
                "return50",
                "auto95",
                "turn95",
                "session95",
                "tasks_per_hour",
                "actor_gb_s_per_session",
                "return_to_first_tool_end50",
            )
        }
    return dict(
        plan=plan,
        attempts=len(attempts),
        first_chunks={
            phase + "_" + kind: n for (phase, kind), n in sorted(types.items())
        },
        returns=returns,
        verified_deletions=deleted,
        groups=groups,
        changes_pct_per_block=pairs,
        trials=rows,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    report = verify(args.artifact)
    save(args.out, report)
    print(f"Verified {report['attempts']} requests in {len(report['trials'])} trials")
