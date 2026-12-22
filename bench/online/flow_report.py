"""Audit paired, staggered requests from payload-free CI artifacts and vLLM counters."""

import argparse
from collections import Counter
import csv
from math import ceil
from pathlib import Path
from statistics import mean

from bench.analysis.resources import integrate
from bench.online import audit, field, field_report, flow_inputs as src
from bench.online import flow_run as run
from bench.online.context_report import lines, same
from bench.online.live import require, save, stamp
from bench.online.paired import p95
from bench.online.service import counters


def population(index, checks):
    sessions = [index[src.workspace(0, i)] for i in range(len(src.PANEL["sessions"]))]
    verified = [r for rows in sessions + [index[src.PROBE]] for r in rows]
    require(
        checks == [f"{r['key']} {r['n']} True" for r in verified],
        "incomplete independent tokenizer checks",
    )
    ordinary = [r for rows in sessions for r in rows[:-1]]
    direct = [
        r for rows in sessions for i, r in enumerate(rows[:-1]) if not i or r["gap_ms"]
    ]
    gaps = [r["gap_ms"] for r in direct if r["gap_ms"]]
    turns = [
        [r for r in rows if r["turn"] == t]
        for rows in sessions
        for t in range(rows[-2]["turn"] + 1)
    ]

    def stats(values):
        seq = sorted(values)
        return dict(
            n=len(seq),
            minimum=seq[0],
            p50=seq[ceil(0.5 * len(seq)) - 1],
            p90=seq[ceil(0.9 * len(seq)) - 1],
            maximum=seq[-1],
            mean=mean(seq),
        )

    return dict(
        token_checks=len(verified),
        repositories=dict(Counter(s["repo"] for s in src.PANEL["sessions"])),
        turns_per_window=stats(rows[-2]["turn"] + 1 for rows in sessions),
        calls_per_turn=stats(len(t) for t in turns),
        tools_per_turn=stats(sum(len(r["tools"]) for r in t) for t in turns),
        calls_by_tool=dict(Counter(x["name"] for r in ordinary for x in r["tools"])),
        all_prompt=stats(r["n"] for r in ordinary),
        direct_prompt=stats(r["n"] for r in direct),
        initial_prompt_total=sum(rows[0]["n"] for rows in sessions),
        gap_ms=stats(gaps),
        gap_under_30s=sum(g < 30000 for g in gaps),
        gap_at_least_300s=sum(g >= 300000 for g in gaps),
    )


def check_calls(task, session, index, trial, attempts):
    sid = task["session"]
    i = task["index"]
    require(
        sid == session["session"] == src.workspace(trial["batch"], i)
        and task["task"] == src.PANEL["sessions"][i]["task"]
        and same(task["start"], trial["first"] + i * trial["step"])
        and task["start"] <= task["create_sent"] <= task["created"],
        "workspace or arrival mismatch",
    )
    calls = task["requests"]
    turns = task["turns"]
    expected = index[sid]
    require(
        len(expected) == len(calls)
        and len(turns) == len(src.PANEL["sessions"][i]["edges"]) - 1,
        "missing or extra calls",
    )
    epoch = 1
    previous = task["created"]
    resume = []
    receipts = [1, 1]  # Install and initial proof.
    for j, (r, ref) in enumerate(zip(calls, expected, strict=True)):
        t = ref["turn"]
        direct = j == 0 or ref["gap_ms"] > 0
        require(
            r["digest"] == ref["key"]
            and r["prompt"] == ref["n"]
            and r["turn"] == t
            and r["direct"] is direct
            and r["tools"] == len(ref["tools"])
            and r["terminal"] == (t < 0) == (j == len(calls) - 1)
            and r["epoch"] == epoch
            and 0 < r["output"] <= (src.RETIRE if t < 0 else src.LIMIT)
            and r["attempt"]
            and r["attempt"] not in attempts,
            "identity or duplicate inference",
        )
        attempts.add(r["attempt"])
        require(
            (direct or previous <= r["arrived"])
            and previous <= r["call_at"]
            and r["arrived"]
            <= r["call_at"]
            <= r["sent"]
            <= r["first"]
            <= r["done"]
            <= task["closed"]
            and same(r["ttft"], r["first"] - r["arrived"])
            and 0 <= r["admission_ms"] <= 1000 * (r["first"] - r["sent"]) + 1,
            "invalid receipt clocks",
        )
        previous = r["done"]
        if t < 0:
            continue
        turn = turns[t]
        if direct:
            target = turns[t - 1]["end"] + ref["gap_ms"] / 1000 if t else task["start"]
            require(
                turn["turn"] == t
                and turn["arrival"] == r["arrived"]
                and same(turn["arrival"], target)
                and turn["gap"] == ref["gap_ms"] / 1000
                and turn["actor"] == r["actor"]
                and turn["actor"]
                in ({"RUNNING", "SUSPENDED"} if t else {"RUNNING", "WAITING_CAPACITY"}),
                "turn timing",
            )
            if t:
                snap = turns[t - 1]["snapshot"]
                if snap.get("program_present"):
                    require(
                        snap["phase"] == "Acting"
                        and not snap["session_active_requests"]
                        and snap["baseline_tokens"]
                        == calls[j - 1]["prompt"] + calls[j - 1]["output"]
                        and snap["logical_budget_tokens"]
                        == int(snap["baseline_tokens"] * snap["execution_multiplier"]),
                        "idle accounting",
                    )
                    if trial["arm"] == "D":
                        require(
                            not snap["fresh"]
                            and not snap["sequence"]
                            and snap["execution_multiplier"] == 1,
                            "control feedback",
                        )
            if r["actor"] == "SUSPENDED" and r["tools"]:
                require(
                    turn.get("ram_match")
                    and previous
                    <= turn["resume_start"]
                    < turn["resume_end"]
                    <= r["tool_start"],
                    "resume or proof missing",
                )
                resume.append(turn)
                epoch += 1
                receipts.append(epoch)
                previous = turn["resume_end"]
            else:
                require(
                    "resume_start" not in turn and "ram_match" not in turn,
                    "unneeded resume",
                )
        else:
            require(
                r["actor"] == "RUNNING" and calls[j - 1]["tools"],
                "unbound continuation",
            )
        if not j:
            require(previous <= task["setup_done"], "early setup")
            previous = task["setup_done"]
        if r["tools"]:
            require(
                previous <= r["tool_start"] < r["tool_end"] <= turn["end"], "tool order"
            )
            previous = r["tool_end"]
            for item in ref["tools"]:
                receipts.extend(
                    [epoch] * (1 if item["name"] in {"Edit", "replace"} else 2)
                )
        else:
            require(
                previous <= turn["end"] <= task["completed"]
                and calls[j + 1]["turn"] != t,
                "turn boundary",
            )
            previous = turn["end"]
    require(
        task["completed"] == turns[-1]["end"] <= calls[-1]["arrived"],
        "retirement precedes final turn",
    )
    life = session["lifecycle"]
    require(
        epoch == session["epoch"]
        and Counter(r["action"] for r in life)
        == Counter(resume=epoch - 1, suspend=epoch)
        and sorted(r["epoch"] for r in life if r["action"] == "suspend")
        == list(range(1, epoch + 1))
        and any(r["id"] == "terminal" for r in life)
        == (calls[-1]["actor"] == "RUNNING"),
        "lifecycle accounting",
    )
    tools = sorted(session["tool_clock"], key=lambda r: r["receipt_seq"])
    require(
        len(tools) == len(receipts)
        and all(
            r["status"] == "COMPLETED" and r["epoch"] == e and r["receipt_seq"] == j
            for j, (r, e) in enumerate(zip(tools, receipts, strict=True), 1)
        ),
        "tool accounting",
    )
    adm = sorted(session["admissions"], key=lambda r: stamp(r["requested_at"]))
    require(
        [x["kind"] for x in adm]
        == ["initial_admission"] + ["resume_admission"] * (epoch - 1)
        and max(stamp(adm[0]["ready_at"]), calls[0]["done"])
        <= stamp(tools[0]["started_at"])
        and stamp(tools[1]["finished_at"]) <= task["setup_done"],
        "placement fence",
    )
    for e, (turn, req) in enumerate(zip(resume, adm[1:], strict=True), 2):
        proof = next(t for t in tools if t["epoch"] == e)
        first_tool = next(r for r in calls if r["turn"] == turn["turn"])
        require(
            turn["resume_start"]
            <= stamp(req["requested_at"])
            <= stamp(req["ready_at"])
            <= turn["resume_end"]
            <= stamp(proof["started_at"])
            <= stamp(proof["finished_at"])
            <= first_tool["tool_start"],
            "resume placement fence",
        )


def pair_rows(trial, tasks, index):
    for task in tasks:
        for j, r in enumerate(task["requests"][:-1]):
            turn = task["turns"][r["turn"]]
            ref = index[task["session"]][j]
            before = r["sent"] - r["arrived"]
            wait = r["admission_ms"] / 1000
            info = dict(
                step=trial["step"],
                index=task["index"],
                task=task["task"],
                request=j,
                turn=r["turn"],
                direct=r["direct"],
                gap_ms=ref["gap_ms"],
                prompt=r["prompt"],
                tools=r["tools"],
                history=ref["prefix"],
            )
            values = dict(
                actor=r["actor"],
                ttft=r["ttft"],
                pre_dispatch=before,
                admission=wait,
                after_admission=r["ttft"] - before - wait,
                turn_time=turn["end"] - turn["arrival"] if r["direct"] else None,
                output=r["output"],
                kind=r["kind"],
                finish=r["model_finish"],
                response=r["text_sha256"],
                waiting=r["waiting_seen"],
                attempt=r["attempt"],
                open_peers=sum(
                    other["start"] <= r["arrived"] < other["completed"]
                    and other != task
                    for other in tasks
                ),
                inflight_peers=sum(
                    a["sent"] <= r["arrived"] < a["done"]
                    for other in tasks
                    if other != task
                    for a in other["requests"]
                    if not a["terminal"]
                ),
                waiting_for_first_slot=sum(
                    peer["requests"][0]["done"] <= r["sent"] < peer["slot_at"]
                    for peer in tasks
                    if peer != task
                ),
            )
            yield info, values


def compare(rows):
    results = {}
    for cohort, section in (
        ("users", [x for x in rows if x["direct"]]),
        ("initial", [x for x in rows if x["direct"] and not x["turn"]]),
        ("return", [x for x in rows if x["direct"] and x["turn"]]),
        ("automatic", [x for x in rows if not x["direct"]]),
        ("ordinary", rows),
    ):
        metrics = ["ttft", "admission", "pre_dispatch", "after_admission"]
        if cohort in {"users", "initial", "return"}:
            metrics.append("turn_time")
        out = {
            k: field_report.effects([(x["D_" + k], x["E_" + k]) for x in section])
            for k in metrics
        }
        out["same_output"] = sum(x["D_response"] == x["E_response"] for x in section)
        out["same_first_kind"] = sum(x["D_kind"] == x["E_kind"] for x in section)
        # Descriptive slices only. Selection on the D outcome is not a
        # prospective test and cannot replace the full paired denominator.
        queued = [x for x in section if x["D_admission"] >= field_report.THRESHOLD]
        if queued:
            peers = [x["D_waiting_for_first_slot"] for x in queued]
            out["queued_in_D"] = dict(
                ttft=field_report.effects([(x["D_ttft"], x["E_ttft"]) for x in queued]),
                still_queued_in_E=sum(
                    x["E_admission"] >= field_report.THRESHOLD for x in queued
                ),
                same_kind=sum(x["D_kind"] == x["E_kind"] for x in queued),
                D_completed_before_actor_range=[min(peers), max(peers)],
            )
        content = [
            (x["D_ttft"], x["E_ttft"])
            for x in section
            if x["D_kind"] == x["E_kind"] == "content"
        ]
        out["paired_content"] = field_report.effects(content) if content else None
        for arm in "DE":
            out[arm] = dict(
                queue_100ms=sum(x[arm + "_admission"] >= 0.1 for x in section),
                seen_waiting=sum(x[arm + "_waiting"] for x in section),
                overlaps=sum(x[arm + "_inflight_peers"] > 0 for x in section),
                total_rust_wait_s=sum(x[arm + "_admission"] for x in section),
                wait_fraction=sum(x[arm + "_admission"] for x in section)
                / sum(x[arm + "_ttft"] for x in section),
                within_5s=sum(x[arm + "_ttft"] <= 5 for x in section),
                responses=dict(Counter(x[arm + "_kind"] for x in section)),
                prompt=sum(x["prompt"] for x in section),
                output=sum(x[arm + "_output"] for x in section),
                length=sum(x[arm + "_finish"] == "length" for x in section),
            )
        results[cohort] = out
    return results


def counts(rows):
    return dict(
        models=len(rows),
        length_stops=sum(r["finish"] == "length" for r in rows),
        prompt=sum(r["prompt"] for r in rows),
        output=sum(r["output"] for r in rows),
    )


def check_batch(root, trial, index, ledger, samples, attempts):
    folder = root / trial["folder"]
    states = {s["session"]: s for s in audit.read(folder / "sessions.json")}
    require(
        trial["active_bindings"] == 0
        and trial["cleaned"] == audit.check_teardown(folder),
        "open resources",
    )
    tasks = [
        audit.read(folder / (src.workspace(trial["batch"], i) + ".json"))
        for i in range(len(src.PANEL["sessions"]))
    ]
    require(
        len(tasks) == len(states) == len(list(folder.glob("wf*.json"))),
        "session denominator",
    )
    require(
        trial["completed"] == max(t["completed"] for t in tasks)
        and trial["last"] == max(t["closed"] for t in tasks),
        "batch endpoints",
    )
    for i, t in enumerate(tasks):
        require(t["index"] == i, "session index")
        check_calls(t, states[t["session"]], index, trial, attempts)
        t["slot_at"] = stamp(
            next(
                a["ready_at"]
                for a in states[t["session"]]["admissions"]
                if a["kind"] == "initial_admission"
            )
        )
    rows = [r for t in tasks for r in t["requests"]]
    require(
        all(trial[k] == v for k, v in counts(rows).items())
        and ledger == audit.read(folder / "upstream.json"),
        "worker count mismatch",
    )
    fragments = [(r["kind"], r["model_finish"]) for r in rows]
    field.reconcile(rows, ledger)
    require(fragments == [(r["kind"], r["model_finish"]) for r in rows], "stream kind")
    service = counters(samples, trial["first"], trial["last"], trial)
    retries = {
        r["prompt_sha256"]: r["pre_stream_rejections"]
        for r in ledger
        if r["pre_stream_rejections"]
    }
    require(
        all(len(v) <= 2 and set(v) <= {429, 503} for v in retries.values()),
        "invalid rejection",
    )
    if retries:
        require(service["status"] == "counts_matched", "unreconciled upstream replay")
    idle = [
        dict(uid=states[t["session"]]["uid"], start=a["end"], end=b["arrival"])
        for t in tasks
        for a, b in zip(t["turns"], t["turns"][1:])
    ]
    usage = integrate(
        lines(folder / "workers.jsonl"),
        {s["uid"] for s in states.values()},
        idle,
        [],
        trial["first"],
        trial["completed"],
        2,
    )
    life = [
        event
        for s in states.values()
        for event in s["lifecycle"]
        if event["action"] == "suspend"
    ]
    elapsed = trial["completed"] - trial["first"]
    ordinary = [r for r in rows if not r["terminal"]]
    returns = [turn for t in tasks for turn in t["turns"][1:]]
    snapshots = [u["snapshot"] for t in tasks for u in t["turns"][:-1]]
    observed = [s for s in snapshots if s.get("program_present")]
    final_arrival = max(t["start"] for t in tasks)
    admissions = [a for s in states.values() for a in s["admissions"]]
    tm = [t["completed"] - t["start"] for t in tasks]
    net = [
        x - sum(turn["gap"] for turn in t["turns"])
        for x, t in zip(tm, tasks, strict=True)
    ]
    result = dict(
        **trial,
        service=service,
        retries=retries,
        ordinary=counts(ordinary),
        retire=counts([r for r in rows if r["terminal"]]),
        sessions=len(tasks),
        turns=sum(len(t["turns"]) for t in tasks),
        turns_with_tools=sum(bool(r["tools"]) and r["direct"] for r in ordinary),
        tool_calls=sum(r["tools"] for r in ordinary),
        tool_batches=sum(bool(r["tools"]) for r in ordinary),
        actual_tool_operations=sum(s["tools"] for s in states.values()),
        elapsed_s=elapsed,
        windows_per_min=60 * len(tasks) / elapsed,
        ordinary_calls_per_s=len(ordinary) / elapsed,
        session_mean_s=mean(tm),
        session_p95_s=p95(tm),
        last_window=max(tasks, key=lambda t: t["completed"])["task"],
        initial_queued=sum(
            t["requests"][0]["actor"] == "WAITING_CAPACITY" for t in tasks
        ),
        active_mean_s=mean(net),
        active_p95_s=p95(net),
        initial_trigger_max_error_s=max(t["create_sent"] - t["start"] for t in tasks),
        returns_before_last_start=sum(u["arrival"] < final_arrival for u in returns),
        returns_during_initial_processing=sum(
            any(t["start"] <= u["arrival"] < t["turns"][0]["end"] for t in tasks)
            for u in returns
        ),
        initial_actor_capacity_wait_s=sum(
            r["capacity_wait_ms"]
            for r in admissions
            if r["kind"] == "initial_admission"
        )
        / 1000,
        resume_actor_capacity_wait_s=sum(
            r["capacity_wait_ms"] for r in admissions if r["kind"] == "resume_admission"
        )
        / 1000,
        returns=len(returns),
        suspended_returns=sum(u["actor"] == "SUSPENDED" for u in returns),
        restores=sum(bool(u.get("ram_match")) for u in returns),
        suspended_text_only=sum(
            u["actor"] == "SUSPENDED" and not u.get("ram_match") for u in returns
        ),
        ttl=sum(event["id"].startswith("turn-ttl-") for event in life),
        pressure=sum(event["id"].startswith("turn-pressure-") for event in life),
        terminal=sum(event["id"] == "terminal" for event in life),
        idle_unavailable=sum(bool(s.get("unavailable")) for s in snapshots),
        idle_present=len(observed),
        idle_states=dict(Counter(str(s["state"]) for s in observed)),
        absent_gaps_s=[
            b["gap"]
            for t in tasks
            for a, b in zip(t["turns"], t["turns"][1:])
            if a["snapshot"].get("program_present") is False
        ],
        idle_discount=sum(
            s["logical_budget_tokens"] < s["baseline_tokens"] for s in observed
        ),
        idle_base=sum(s["baseline_tokens"] for s in observed),
        idle_charge=sum(s["logical_budget_tokens"] for s in observed),
        worker={
            k: usage[k]
            for k in (
                "actor_reserved_gb_s",
                "stranded_worker_gb_s",
                "max_assigned_actors",
                "resource_coverage_fraction",
                "resource_sample_max_gap_seconds",
                "resource_transition_uncertainty_estimate_gb_s",
            )
        },
    )
    return result, list(pair_rows(trial, tasks, index))


def report(artifact, metrics, out):
    cfg = audit.read(metrics.parent / "service-config.json")
    require(
        cfg["max_model_len"] == src.ctx.WINDOW
        and cfg["enable_prefix_caching"] == "True"
        and int(cfg["block_size"]) == src.ctx.BLOCK
        and int(cfg["kv_cache_size_tokens"]) // src.ctx.BLOCK * src.ctx.BLOCK
        == run.context_run.CAPACITY,
        "KV geometry",
    )
    cleanup = audit.read(artifact / "runner-cleanup.json")
    require(
        cleanup["status"] == "passed"
        and not cleanup["remaining_containers"]
        and not cleanup["errors"],
        "runner cleanup",
    )
    root = artifact / "flow"
    plan = audit.read(root / "plan.json")
    commit = plan.pop("commit")
    require(plan == run.plan(), "changed plan")
    require(
        src.sha((root / "index.json").read_bytes()) == src.INDEX_SHA, "input inventory"
    )
    index = audit.read(root / "index.json")
    trials = audit.read(root / "results.json")
    reference = audit.read(metrics.parent / "pretrial.json")
    samples = [s for s in lines(metrics) if not s.get("error")]
    require(
        reference in samples
        and all(a["at"] < b["at"] for a, b in zip(samples, samples[1:])),
        "sample sequence",
    )
    preflight = lines(artifact / "flow-check/upstream.jsonl")
    require(
        [r["prompt_sha256"] for r in preflight] == [r["key"] for r in index[src.PROBE]],
        "isolated preflight",
    )
    ledger = lines(root / "engine/upstream.jsonl")
    summaries = []
    matched = {}
    attempts = set()
    offset = 0
    last = reference["at"]
    for trial, spec in zip(trials, run.batch_rows(), strict=True):
        require(
            all(trial[k] == v for k, v in spec.items()) and trial["first"] > last,
            "batch order",
        )
        last = trial["last"]
        n = trial["models"]
        summary, items = check_batch(
            root, trial, index, ledger[offset : offset + n], samples, attempts
        )
        offset += n
        summaries.append(summary)
        for common, values in items:
            key = common["step"], common["index"], common["request"]
            arm = trial["arm"]
            row = matched.setdefault(key, common.copy())
            require(
                all(row[k] == v for k, v in common.items())
                and arm + "_ttft" not in row,
                "paired source mismatch",
            )
            row.update({arm + "_" + k: v for k, v in values.items()})
    require(len(attempts) == offset == len(ledger), "extra model calls")
    pairs = [matched[key] for key in sorted(matched)]
    totals = counts(ledger)
    overall = counters(samples, reference["at"] + 0.01, last, totals)
    result = dict(
        run=cleanup["github_run_id"],
        commit=commit,
        settings=plan,
        population=population(
            index, (metrics.parent / "token-checks.txt").read_text().splitlines()
        ),
        serving=cfg,
        preflight=counts(preflight),
        calls=totals,
        service=overall,
        batches=summaries,
        paired_by_step={
            str(step): compare([x for x in pairs if x["step"] == step])
            for step, _ in src.SCHEDULE
        },
        paired_all=compare(pairs),
    )
    save(out / "summary.json", result)
    with (out / "pairs.csv").open("w", newline="") as f:
        fields = sorted(pairs[0])
        w = csv.DictWriter(f, fields, lineterminator="\n")
        w.writeheader()
        w.writerows(pairs)
    print(
        "Matched",
        len(pairs),
        "ordinary pairs and",
        len(attempts),
        "attempts, engine",
        overall["status"],
    )
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("artifact", type=Path)
    p.add_argument("--metrics", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    report(a.artifact, a.metrics, a.out)
