"""Recompute the matched experiment from the public, payload-free Actions artifact."""

import argparse
import json
import math
from collections import Counter
from pathlib import Path
from statistics import mean, median

from bench.analysis.resources import integrate
from bench.online import workloads
from bench.online.corpus import PANEL, sha, text
from bench.online.budget import CAPACITY
from bench.online.live import require, save, stamp, TTL
from bench.online.paired import (
    BASELINE_ARM,
    COORDINATION_ORDERS,
    COUNTS,
    LIMIT,
    ORDERS,
    p95,
    summarize,
)
from bench.online.qwen import MODEL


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
    actors = {d["object"]["uid"] for d in deleted if d["object"]["kind"] == "actor"}
    require(
        actors == {s["uid"] for s in states}
        and len(actors) == len(states)
        and all(actors)
        and len({s["session"] for s in states}) == len(states),
        "actor identity mismatch",
    )
    tags = sum(d["object"]["kind"] == "tag" for d in deleted)
    require(
        len(actors) + tags == len(deleted)
        and tags
        == sum(r["action"] == "suspend" for s in states for r in s["lifecycle"]),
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


def check_path(t, state, arm):
    """Cross-check the receipt path independently of the timing comparison."""
    returning = t["return_state"]
    require(returning in {"RUNNING", "SUSPENDED"}, "invalid return state")
    suspended = returning == "SUSPENDED"
    cycles = int(suspended)
    require(
        state["epoch"] == 1 + cycles
        and Counter(r["kind"] for r in state["admissions"])
        == Counter(initial_admission=1, resume_admission=cycles)
        and Counter(r["action"] for r in state["lifecycle"])
        == Counter(suspend=1 + cycles, resume=cycles),
        "unexpected admission or lifecycle",
    )
    suspends = [r["id"] for r in state["lifecycle"] if r["action"] == "suspend"]
    require("terminal" in suspends, "missing final checkpoint")
    causes = [
        name
        for name in ("ttl", "pressure")
        for event in suspends
        if event.startswith("turn-" + name + "-")
    ]
    require(len(causes) == cycles, "missing inter-turn checkpoint cause")
    require(
        bool(t.get("ram_match")) == suspended
        and (t.get("resume_s", 0) > 0) == suspended,
        "missing continuity check",
    )
    for r in t["requests"]:
        if r["actor"] == "WAITING_CAPACITY":
            require(
                arm == "J" and not r["turn"] and r["direct"],
                "unexpected queued inference",
            )
            continue
        detached = suspended and arm in "CDIJ" and r["turn"] == 1 and r["direct"]
        require(
            r["actor"] == ("SUSPENDED" if detached else "RUNNING"),
            "wrong actor state at inference",
        )
    return causes[0] if causes else "resident"


def admission_timeline(task, state, arm):
    """Join model dispatch, placement and actual tool starts on the Runner clock."""
    admissions = {d["kind"]: d for d in state["admissions"]}
    initial = admissions["initial_admission"]
    ready = stamp(initial["ready_at"])
    origin = task["start"]
    request = task["requests"][0]
    early = request["actor"] == "WAITING_CAPACITY"
    clocks = state["tool_clock"]
    require(
        len(clocks) == state["watermark"]
        and sorted(c["receipt_seq"] for c in clocks) == list(range(1, len(clocks) + 1)),
        "tool sequence gap",
    )
    if early:
        require(
            arm == "J"
            and initial["attempt_count"] >= 2
            and initial["capacity_wait_ms"] > 0,
            "missing initial rejection",
        )
    else:
        require(ready <= request["sent"], "dispatch before placement without opt-in")
    first_op = min(stamp(c["started_at"]) for c in clocks)
    require(
        origin
        <= stamp(initial["requested_at"])
        <= ready
        <= task["before_first_operation"]
        and request["done"]
        <= task["before_first_operation"]
        <= first_op
        <= request["tool_start"]
        <= request["stage_end"]
        <= task["turns"][0]["end"],
        "initial tool fence",
    )
    for c in clocks:
        require(
            c["epoch"] in (1, state["epoch"]) and c["status"] == "COMPLETED",
            "tool status or epoch",
        )
        admission = initial if c["epoch"] == 1 else admissions["resume_admission"]
        start, end = stamp(c["started_at"]), stamp(c["finished_at"])
        require(
            stamp(admission["ready_at"]) <= start <= end <= task["completed"],
            "tool outside active epoch",
        )
        if state["epoch"] == 2:
            require(
                (end <= task["turns"][0]["end"]) == (c["epoch"] == 1),
                "cross-turn tool epoch",
            )
    return dict(
        admission_attempts=initial["attempt_count"],
        capacity_s=initial["capacity_wait_ms"] / 1000,
        ready_s=ready - origin,
        early=early,
        dispatch_s=request["sent"] - origin,
        first_kind=request["kind"],
        ttft=request["ttft"],
        done_s=request["done"] - origin,
        inference_before_ready_s=max(0, min(ready, request["done"]) - request["sent"]),
        first_operation_s=first_op - origin,
        first_tool_start_s=request["tool_start"] - origin,
        first_tool_end_s=request["stage_end"] - origin,
        first_turn_s=task["turns"][0]["end"] - origin,
        session_s=task["completed"] - origin,
    )


def check_task(t, index, attempts, profile=None, *, native_counts=None):
    source, row, call, gap = (profile["panel"] if profile else PANEL)[index]
    counts = (
        native_counts
        if native_counts is not None
        else (workloads.COUNTS if profile else COUNTS)
    )
    limit = profile["limit"] if profile else LIMIT
    if profile:
        require(t["memory_mib"] == profile["memory_mib"], "wrong working set")
    require(
        (t["source"], t["timing_row"], t["trigger_index"], t["gap_ns"])
        == (source, row, call, gap),
        "panel mismatch",
    )
    require(t["status"] == "passed" and len(t["turns"]) == 2, "missing user turn")
    a, b = t["turns"]
    require(
        (a["turn"], b["turn"]) == (0, 1)
        and t["start"]
        == a["origin"]
        <= t["created"]
        <= a["end"]
        <= b["origin"]
        <= b["end"]
        <= t["completed"]
        <= t["closed"],
        "invalid session clock",
    )
    require(
        abs(t["turns"][1]["origin"] - t["turns"][0]["end"] - gap / 1e9) < 0.00001,
        "changed gap",
    )
    previous = t["start"]
    for request, (turn, step, msgs, tools) in zip(
        t["requests"], workloads.sequence(source), strict=True
    ):
        digest = workloads.digest(source, msgs)
        if source.startswith("he-"):
            require(
                request["problem"] == workloads.question(source, turn)["task_id"]
                and request["outcome"] in {"passed", "invalid", "wrong", "timeout"}
                and len(request["answer_sha256"]) == 64,
                "invalid answer record",
            )
        require(
            request["digest"] == digest and request["prompt"] == counts[digest],
            "prompt mismatch",
        )
        require(
            (request["turn"], request["step"], request["direct"], request["tool_count"])
            == (turn, step, step == 0, len(tools)),
            "wrong request position",
        )
        require(
            previous
            <= request["arrived"]
            <= request["sent"]
            <= request["first"]
            <= request["done"]
            <= request["stage_end"],
            "causality",
        )
        # Native Rust admission occurs after Go dispatch. External budget
        # admission, when configured instead, occurs before dispatch.
        queue_window = (
            request["first"] - request["sent"]
            if native_counts is not None
            else request["sent"] - request["arrived"]
        )
        require(
            request["stage_end"] <= t["turns"][turn]["end"]
            and 0 <= request["queue_s"] <= queue_window + 1e-5,
            "stage outside turn or invalid logical queue",
        )
        previous = request["stage_end"]
        if step == 0:
            require(
                request["arrived"] == t["turns"][turn]["origin"], "changed user clock"
            )
        require(
            math.isclose(request["ttft"], request["first"] - request["arrived"]),
            "TTFT endpoints",
        )
        require(
            0 < request["output"] <= limit
            and request["attempt"]
            and request["attempt"] not in attempts,
            "invalid physical attempt",
        )
        attempts.add(request["attempt"])


def check_decisions(events, tasks, arm):
    expected = {
        t["session"]: [(r["decision"], r["prompt"], r["direct"]) for r in t["requests"]]
        for t in tasks
    }
    observed = {k: [] for k in expected}
    for e in events:
        if e["event"] == "loan":
            require(arm in "BD" and e["tokens"] > 0, "unexpected loan")
            continue
        require(e["session"] in expected, "foreign budget session")
        if e["event"] != "restore":
            require(
                e["event"] in {"active", "initial", "paused"}
                or (e["event"] == "user_reserve" and arm in "BD" and not e["direct"]),
                "unexpected logical rule",
            )
            observed[e["session"]].append(
                (e["event"], e["request_tokens"], e["direct"])
            )
    require(observed == expected, "budget log disagrees with model requests")


def queue_core(request):
    """Intersection of all possible queue intervals inside [arrival, dispatch]."""
    left = request["sent"] - request["queue_s"]
    right = request["arrived"] + request["queue_s"]
    return left, max(left, right)


def queued_actors(folder, tasks, states):
    samples = list(map(json.loads, (folder / "workers.jsonl").read_text().splitlines()))
    result = []
    for i, task in enumerate(tasks):
        uid = states[task["session"]]["uid"]
        for r in task["requests"]:
            if r["direct"] or r["decision"] == "active":
                continue
            left, right = queue_core(r)
            usage = integrate(samples, {uid}, [], [], left, right, 2)
            overlaps = {}
            for j, other in enumerate(tasks):
                if j == i:
                    continue
                for d in states[other["session"]]["admissions"]:
                    if d["kind"] == "resume_admission":
                        # This interval includes backend service as well as queueing.
                        overlap = min(right, stamp(d["ready_at"])) - max(
                            left, stamp(d["requested_at"])
                        )
                        if overlap > 0:
                            overlaps[str(j)] = overlap
            result.append(
                dict(
                    index=i,
                    turn=r["turn"],
                    step=r["step"],
                    reason=r["decision"],
                    queue_s=r["queue_s"],
                    core_s=right - left,
                    core_reserved_gb_s=usage["actor_reserved_gb_s"],
                    core_coverage=usage["resource_coverage_fraction"],
                    other_resume_overlap_s=overlaps,
                )
            )
    return result


def verify(root):
    plan = read(root / "plan.json")
    require(plan.get("study") in (None, "coordination", "varied"), "unknown study")
    varied = plan.get("study") == "varied"
    coordination = plan.get("study") in ("coordination", "varied")
    orders = COORDINATION_ORDERS if coordination else ORDERS
    profiles = (
        workloads.CASES
        if varied
        else {None: dict(panel=PANEL, orders=orders, step_ms=50, limit=LIMIT)}
    )
    counts = workloads.COUNTS if varied else COUNTS
    probe = read(root / "preflight.json")
    require(
        probe["model"] == MODEL
        and probe["done"]
        and probe["context"]
        >= max(counts.values()) + max(p["limit"] for p in profiles.values()),
        "model identity or context mismatch",
    )
    if varied:
        require(
            plan["profiles"] == profiles
            and plan["source_sha256"] == workloads.HUMAN_SHA,
            "profile mismatch",
        )
    else:
        require(
            plan["panel"] == list(map(list, PANEL))
            and plan["orders"] == list(orders)
            and plan["max_tokens"] == LIMIT,
            "plan mismatch",
        )
    # The archived four-arm run predates baseline selection. Preserve its plan.
    if coordination or "baseline_arm" in plan:
        require(plan.get("baseline_arm") == BASELINE_ARM, "baseline mismatch")
    require(
        plan["logical_capacity"] == CAPACITY and plan["ttl_s"] == TTL,
        "limits changed",
    )
    require(plan["counts"] == sha(text(counts).encode()), "token manifest changed")
    cleanup = read(root / "runner-cleanup.json")
    require(
        cleanup["github_run_id"] == plan["run"]
        and cleanup["status"] == "passed"
        and not cleanup["remaining_containers"],
        "runner teardown",
    )
    smoke = read(root / "smoke/smoke.json")
    require(
        smoke["status"] == "passed"
        and smoke["model"] == MODEL
        and smoke["ram_match"]
        and smoke["write_fenced"]
        and smoke["ttl"] == TTL,
        "failed smoke",
    )
    deleted = check_teardown(root / "smoke")
    attempts = set()
    rows = []
    returns = []
    queues = []
    initials = []
    types = Counter()
    schedule = [
        (name, block, arm)
        for name, config in profiles.items()
        for block, order in enumerate(config["orders"])
        for arm in order
    ]
    for (name, block, arm), record in zip(
        schedule, read(root / "results.json"), strict=True
    ):
        require(
            [name, block, arm]
            == [record.get("profile"), record["block"], record["arm"]],
            "pair order changed",
        )
        require("failed" not in record, "incomplete trial " + record["folder"])
        config = profiles[name]
        panel = config["panel"]
        tag = {"profile": name} if varied else {}
        folder = root / record["folder"]
        require(folder.resolve().parent == root.resolve(), "invalid artifact path")
        tasks = [read(folder / f"{folder.name}-s{i}.json") for i in range(len(panel))]
        states = {s["session"]: s for s in read(folder / "sessions.json")}
        events = read(folder / "decisions.json")
        check_decisions(events, tasks, arm)
        batch = []
        for i, t in enumerate(tasks):
            require(
                t["session"] == f"{folder.name}-s{i}"
                and abs(t["start"] - tasks[0]["start"] - i * config["step_ms"] / 1000)
                < 1e-5,
                "changed session identity or arrival offset",
            )
            check_task(t, i, attempts, config if varied else None)
            cause = check_path(t, states[t["session"]], arm)
            if coordination:
                require(arm != "I" or cause != "pressure", "TTL control used pressure")
                batch.append(
                    dict(
                        **tag,
                        block=block,
                        arm=arm,
                        index=i,
                        **admission_timeline(t, states[t["session"]], arm),
                    )
                )
                if config.get("kind") == "humaneval":
                    batch[-1]["answers"] = [
                        {
                            k: r[k]
                            for k in (
                                "problem",
                                "answer_sha256",
                                "outcome",
                                "output",
                                "finish",
                            )
                        }
                        for r in t["requests"]
                    ]
            r = next(r for r in t["requests"] if r["turn"] and r["direct"])
            returns.append(
                dict(
                    **tag,
                    arm=arm,
                    block=block,
                    index=i,
                    state=t["return_state"],
                    cause=cause,
                    first_kind=r["kind"],
                    ttft=r["ttft"],
                    pre_dispatch_s=r["sent"] - r["arrived"],
                    dispatch_to_first_s=r["first"] - r["sent"],
                    logical_queue_s=r["queue_s"],
                    restore_s=t.get("resume_s", 0),
                    resume_capacity_s=sum(
                        d["capacity_wait_ms"]
                        for d in states[t["session"]]["admissions"]
                        if d["kind"] == "resume_admission"
                    )
                    / 1000,
                    first_tool_end_s=r["stage_end"] - r["arrived"],
                    turn_s=t["turns"][1]["end"] - r["arrived"],
                )
            )
        deleted += check_teardown(folder)
        computed = summarize(folder, tasks, panel)
        if config.get("kind") == "humaneval":
            passed = [
                sum(r["outcome"] == "passed" for r in t["requests"]) for t in tasks
            ]
            computed.update(checks_passed=sum(passed), both_passed=passed.count(2))
        for k, v in computed.items():
            require(
                (
                    record[k] is None
                    if v is None
                    else math.isclose(v, record[k], abs_tol=1.0e-8)
                ),
                "stale metric " + k,
            )
        requests = [r for t in tasks for r in t["requests"]]
        types.update(
            (
                ("return" if r["turn"] else "initial") if r["direct"] else "auto",
                r["kind"],
            )
            for r in requests
        )
        demand = [d for s in states.values() for d in s["admissions"]]
        loans = [e for e in events if e["event"] == "loan"]
        stalls = queued_actors(folder, tasks, states)
        queues.extend(dict(**tag, block=block, arm=arm, **s) for s in stalls)
        rows.append(
            dict(
                **tag,
                block=block,
                arm=arm,
                **computed,
                return50=median(
                    r["ttft"] for r in requests if r["direct"] and r["turn"]
                ),
                return_turn95=p95(
                    [t["turns"][1]["end"] - t["turns"][1]["origin"] for t in tasks]
                ),
                return_within5=sum(
                    r["direct"] and r["turn"] and r["ttft"] <= 5 for r in requests
                ),
                auto_queued=sum(
                    not r["direct"] and r["decision"] != "active" for r in requests
                ),
                auto_queue_s=sum(r["queue_s"] for r in requests if not r["direct"]),
                auto_queue_core_gb_s=sum(s["core_reserved_gb_s"] for s in stalls),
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
        if coordination:
            initials.extend(batch)
            rows[-1].update(
                initial_tool95=max(v["first_tool_end_s"] for v in batch),
                initial_turn95=max(v["first_turn_s"] for v in batch),
                initial_ready95=max(v["ready_s"] for v in batch),
                initial_early=sum(v["early"] for v in batch),
                initial_done_before_ready=sum(
                    v["done_s"] < v["ready_s"] for v in batch
                ),
            )
    comparisons = {
        name: compare([r for r in rows if r.get("profile") == name], coordination)
        for name in profiles
    }
    groups, pairs = (
        (
            {k: v[0] for k, v in comparisons.items()},
            {k: v[1] for k, v in comparisons.items()},
        )
        if varied
        else comparisons[None]
    )
    return dict(
        plan=plan,
        **({"initials": initials} if coordination else {}),
        baseline_arm=BASELINE_ARM,
        preflight=probe,
        smoke=smoke,
        runner_cleanup=cleanup,
        attempts=len(attempts),
        first_chunks={
            phase + "_" + kind: n for (phase, kind), n in sorted(types.items())
        },
        returns=returns,
        auto_queues=queues,
        verified_deletions=deleted,
        groups=groups,
        changes_pct_per_block=pairs,
        trials=rows,
    )


def compare(rows, coordination):
    groups = {}
    for arm in "ICJ" if coordination else "ABCD":
        selection = [r for r in rows if r["arm"] == arm]
        groups[arm] = {
            k: (None if selection[0][k] is None else mean(s[k] for s in selection))
            for k in selection[0]
            if k not in ("block", "arm", "profile")
        }
    pairs = {}
    contrasts = [arm + BASELINE_ARM for arm in groups if arm != BASELINE_ARM]
    # Retain the original factorial contrasts for the published study.
    secondary = ["CI", "JI"] if coordination else ["BA", "CA", "DB", "DA"]
    extra_metrics = (
        ("initial95", "initial_tool95", "initial_turn95", "initial_ready95")
        if coordination
        else ()
    )
    for alt, base in contrasts + secondary:
        base_trials = [r for r in rows if r["arm"] == base]
        paired = list(
            zip((r for r in rows if r["arm"] == alt), base_trials, strict=True)
        )
        pairs[alt + "_vs_" + base] = {
            k: [100 * (a[k] / b[k] - 1) if b[k] else None for a, b in paired]
            for k in (
                "user95",
                "return95",
                "return50",
                "return_turn95",
                "auto95",
                "turn95",
                "session95",
                "tasks_per_hour",
                "actor_gb_s_per_session",
                "return_to_first_tool_end50",
                *extra_metrics,
            )
        }
    return groups, pairs


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    report = verify(args.artifact)
    save(args.out, report)
    print(f"Verified {report['attempts']} requests in {len(report['trials'])} trials")
    print(f"Online baseline: {BASELINE_ARM} (exponential decay, inference first)")
