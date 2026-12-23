"""Validate a paired real replay directly from the receipt ZIP and colocated counters."""

import argparse
from collections import Counter
import gzip
import hashlib
import json
import math
from pathlib import Path
from statistics import mean
import tempfile
import zipfile

from bench.online import audit, service
from bench.online.live import require, save, stamp
from bench.online.triad import history, plan, prompt, run


def equal(a, b):
    return abs(a - b) < 1e-5


def quantile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1]


def stats(seq):
    x = list(seq)
    return (
        dict(
            n=len(x),
            mean=mean(x),
            p50=quantile(x, 0.5),
            p95=quantile(x, 0.95),
            max=max(x),
        )
        if x
        else None
    )


def file_hash(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda: f.read(2**20), b""):
            h.update(b)
    return h.hexdigest()


def integrate(lines, sessions, start, end, spec):
    # Integrate each Worker's actual sampled assignments with a 300 ms gap bound.
    # Do not extrapolate a reservation into unobserved time.
    previous = {}
    seconds = total = coverage = 0.0
    UIDs = {s["uid"] for s in sessions}
    max_gap = peak = 0
    slots = {}
    for line in lines:
        sample = json.loads(line)
        k = sample["worker_name"]
        if sample["capacity"]:
            slots[k] = sample["capacity"]["total_slots"]
            require(
                sample["capacity"]["actor_booked_memory_bytes"]
                == spec["actor_mib"] * 2**20,
                "actor memory contract",
            )
        active = sample["assignments"]["actorAssignments"]
        require(all(a["actorUid"] in UIDs for a in active), "foreign actor")
        now = stamp(sample["at"])
        memory = sum(int(a["resources"]["memoryBytes"]) for a in active)
        if k in previous:
            t, mem, n = previous[k]
            require(now >= t, "backwards worker clock")
            interval = min(now, end, t + 0.3) - max(t, start)
            if interval > 0:
                coverage += interval
                max_gap = max(max_gap, now - t)
                total += mem * interval / 1e9
                seconds += n * interval
        previous[k] = (now, memory, len(active))
        peak = max(peak, sum(x[2] for x in previous.values()))
    require(len(slots) == 2 and sum(slots.values()) == spec["slots"], "wrong capacity")
    return dict(
        reserved_gb_s=total,
        coverage=coverage / (2 * (end - start)),
        max_gap_s=max_gap,
        peak_sampled=peak,
        slot_util=seconds / (spec["slots"] * (end - start)),
    )


def validate_snapshot(s, arm):
    if arm == "B0":
        require(s is None, "program present on B0")
        return
    if arm == "B1":
        require(
            not s["fresh"] and s["sequence"] == 0 and s["state"] is None,
            "sandbox state in B1",
        )
    if not s["program_present"]:
        return
    base = s["baseline_tokens"]
    charged = s["logical_budget_tokens"]
    require(
        base and 0 <= charged <= base and s["phase"] in {"Acting", "Reasoning"},
        "invalid budget",
    )
    if arm == "B1" or s["phase"] == "Reasoning" or not s["fresh"]:
        require(base == charged, "unexpected discount")
    elif charged < base:
        multiplier = dict(SUSPENDED=0, PARKED=0.1, HEAVY_TOOL=0.25)[s["state"]]
        require(
            s["execution_multiplier"] == multiplier
            and charged == int(base * multiplier),
            "wrong charge",
        )


def pending_phases(events, tasks):
    windows = {
        t["session"]: (
            t["completed"],
            t["requests"][-1]["sent"],
            t["requests"][-1]["done"],
        )
        for t in tasks
    }
    phases = Counter()
    for _, at, sid, _, kind, _, _ in events:
        if kind != "signal.pending":
            continue
        end, begin, done = windows[sid]
        t = stamp(at)
        if begin <= t <= done:
            phases["during_final"] += 1
        elif t < end:
            phases["business"] += 1
        else:
            phases["other_teardown"] += 1
    return dict(phases)


def competition(tasks, states, rows):
    """Count other sessions still awaiting their initial Actor after first inference."""
    boundaries = {}
    for t in tasks:
        start = t["requests"][0]["done"]
        initial = next(
            x
            for x in states[t["session"]]["admissions"]
            if x["kind"] == "initial_admission"
        )
        boundaries[t["index"]] = (start, stamp(initial["ready_at"]))
    for row in rows:
        sent = tasks[row["session"]]["requests"][row["call"]]["sent"]
        row["post_inference_waiting"] = sum(
            x <= sent < y and i != row["session"] for i, (x, y) in boundaries.items()
        )
        row["other_open"] = sum(
            t["start"] <= sent < t["completed"] and t["index"] != row["session"]
            for t in tasks
        )


def verify_task(t, state, source, refs, batch, book, seen):
    i = t["index"]
    arm = batch["arm"]
    require(
        t["source"] == source["sid"]
        and t["uid"] == state["uid"]
        and t["session"] == state["session"]
        and "failed" not in t
        and "pending" not in t,
        "identity",
    )
    require(
        equal(t["start"], batch["first"] + batch["offsets"][i])
        and t["start"] <= t["create_sent"] <= t["created"],
        "arrival drift",
    )
    calls = source["calls"]
    require(len(calls) + 1 == len(t["requests"]) == len(refs), "request denominator")
    require(len(t["turns"]) == sum(c[2] is not None for c in calls), "turn denominator")
    clock = {op["receipt_seq"]: op for op in state["tool_clock"]}
    require(
        len(clock) == len(state["tool_clock"]) == state["tools"]
        and set(clock) == set(range(1, state["watermark"] + 1))
        and all(
            op["status"] == "COMPLETED"
            and stamp(op["started_at"]) <= stamp(op["finished_at"])
            for op in clock.values()
        ),
        "missing tool receipts",
    )
    require(
        all(
            t["setup_start"]
            <= stamp(clock[n]["started_at"])
            <= stamp(clock[n]["finished_at"])
            <= t["setup_end"]
            and clock[n]["epoch"] == 1
            for n in [1, 2]
        ),
        "setup proof",
    )
    seq = 2
    last = t["created"]
    turn = -1
    epoch = 1
    rows = []
    for j, (r, ref) in enumerate(zip(t["requests"], refs, strict=True)):
        terminal = j == len(calls)
        n, m, gap, tools = (
            (prompt.BASE, prompt.FINAL, None, []) if terminal else calls[j]
        )
        direct = gap is not None
        if direct:
            turn += 1
            u = t["turns"][turn]
            arrival = (
                t["start"] if turn == 0 else t["turns"][turn - 1]["end"] + gap / 1000
            )
            require(
                u["gap_ms"] == gap
                and u["turn"] == turn
                and u["actor"] == r["actor"]
                and equal(u["arrival"], arrival)
                and equal(r["arrived"], arrival),
                "wrong return",
            )
            if turn and gap >= 1500:
                validate_snapshot(t["turns"][turn - 1]["before_return"], arm)
        require(
            r["epoch"] == epoch
            and r["i"] == j
            and r["terminal"] == terminal
            and r["direct"] == direct
            and r["turn"] == (-1 if terminal else turn)
            and r["source_tools"] == len(tools)
            and r["attempt"] not in seen
            and r["attempt"],
            "duplicate or wrong attempt",
        )
        seen.add(r["attempt"])
        if m is None:
            require(
                batch["cohort"] == "swe" and 0 < r["output"] <= ref["limit"],
                "SWE decode boundary",
            )
            m = r["output"]
        require(
            r["digest"] == ref["key"] and r["prompt"] == n and r["output"] == m,
            "workload drift",
        )
        record = book.pop(r["digest"])
        require(
            all(
                record[k] == r[k] for k in ("prompt", "output", "text_sha256", "finish")
            )
            and record["first_kind"] == r["kind"]
            and (
                r["kind"] == "content"
                or (batch["cohort"] == "swe" and r["kind"] == "tool_arguments")
            )
            and r["model_finish"] == record["raw_finish"],
            "backend mismatch",
        )
        require(
            set(record["pre_stream_rejections"]) <= {429, 503}
            and len(record["pre_stream_rejections"]) <= 2,
            "unexpected retries",
        )
        require(
            last <= r["call_at"]
            and r["arrived"]
            <= r["call_at"]
            <= r["sent"]
            <= record["accepted"]
            <= record["started"]
            <= record["first"]
            <= r["first"]
            <= r["done"]
            <= t["closed"]
            and record["first"] <= record["finished"] <= r["done"]
            and equal(r["ttft"], r["first"] - r["arrived"]),
            "impossible service clock",
        )
        ms = r["admission_ms"]
        validate_snapshot(r["after"], arm)
        require(
            ms is None
            if arm == "B0"
            else 0 <= ms <= (record["accepted"] - r["sent"]) * 1000 + 2,
            "native admission",
        )
        last = r["done"]
        if j == 0:
            require(last <= t["setup_start"], "setup order")
            last = t["setup_end"]
        if r["actor"] == "SUSPENDED" and tools:
            require(
                u["ram_match"]
                and last <= u["resume_start"] <= u["resume_end"] <= u["proof_at"],
                "missing restore",
            )
            epoch += 1
            seq += 1
            require(
                clock[seq]["epoch"] == epoch
                and u["resume_end"] <= stamp(clock[seq]["started_at"]) <= u["proof_at"],
                "proof receipt",
            )
            last = u["proof_at"]
        expected_steps = (
            [None] * history.operations(tools)
            if batch["cohort"] == "swe"
            else run.slices(tools)
        )
        require(
            [z["ms"] for z in r["steps"]] == expected_steps, "critical path mismatch"
        )
        for q in r["steps"]:
            seq += 1
            op = clock[seq]
            require(
                q["sequence"] == seq
                and op["epoch"] == epoch
                and last
                <= q["start"]
                <= stamp(op["started_at"])
                <= stamp(op["finished_at"])
                <= q["end"]
                and q["end"] - q["start"] + 0.005 >= (q["ms"] or 0) / 1000,
                "tool order",
            )
            last = q["end"]
        if not terminal and (j + 1 == len(calls) or calls[j + 1][2] is not None):
            require(last <= u["end"], "unfinished turn")
            last = u["end"]
        if not terminal:
            rows.append(
                dict(
                    session=i,
                    user=source["user"],
                    call=j,
                    turn=turn,
                    trigger="first" if not j else "return" if direct else "auto",
                    prompt=n,
                    output=m,
                    kind=r["kind"],
                    finish=r["model_finish"],
                    response=r["text_sha256"],
                    actor=r["actor"],
                    ttft=r["ttft"],
                    gate_ms=ms,
                    to_dispatch=r["sent"] - r["arrived"],
                    router_s=record["accepted"] - r["sent"],
                    upstream_s=record["first"] - record["started"],
                    decode_s=record["finished"] - record["first"],
                    turn_s=u["end"] - u["arrival"] if direct else None,
                    retries=len(record["pre_stream_rejections"]),
                )
            )
    life = Counter(x["action"] for x in state["lifecycle"])
    demands = Counter(x["kind"] for x in state["admissions"])
    require(
        seq == state["watermark"]
        and t["completed"] == u["end"]
        and epoch == state["epoch"]
        and demands == Counter(initial_admission=1, resume_admission=epoch - 1)
        and life == Counter(suspend=epoch, resume=epoch - 1)
        and sum(bool(v.get("ram_match")) for v in t["turns"]) == epoch - 1,
        "missing MEMORY evidence",
    )
    return rows


def measure_service(samples, batch):
    start, end = batch["first"], batch["last"]
    out = service.counters(samples, start, end, batch)
    require(out["status"] == "counts_matched", "unreconciled service counters")
    a = [s for s in samples if s["at"] < start][-1]
    b = next(s for s in samples if s["at"] > end)
    out["sums"] = {
        k: b[k] - a[k] for k in a.keys() & b.keys() if k.endswith(("_sum", "_count"))
    }
    require(
        out["sums"].get("request_queue_time_seconds_count") == batch["models"],
        "other inference on service",
    )
    work = [s for s in samples if start <= s["at"] <= end]
    out["sampled_busy"] = mean(s["num_requests_running"] > 0 for s in work)
    out["sampled_waiting"] = mean(s["num_requests_waiting"] > 0 for s in work)
    return out


def summarize(rows, elapsed):
    direct = [x for x in rows if x["trigger"] != "auto"]
    return dict(
        users=stats(x["ttft"] for x in direct),
        initial=stats(x["ttft"] for x in rows if x["trigger"] == "first"),
        returning=stats(x["ttft"] for x in rows if x["trigger"] == "return"),
        turns=stats(x["turn_s"] for x in direct),
        all_calls=stats(x["ttft"] for x in rows),
        user_goodput_min={
            str(s): 60 * sum(x["ttft"] <= s for x in direct) / elapsed
            for s in (1, 2, 5, 10, 20, 30, 60, 120)
        },
        admitted_ge100=sum(x["gate_ms"] >= 100 for x in rows)
        if rows[0]["gate_ms"] is not None
        else None,
        direct_ge100=sum(x["gate_ms"] >= 100 for x in direct)
        if rows[0]["gate_ms"] is not None
        else None,
        late_first=sum(x["ttft"] > 300 for x in direct),
        calls_per_s=len(rows) / elapsed,
    )


def batch_audit(z, batch, samples, seen, blocks, run_id, attempt):
    prefix = "triad/" + batch["folder"] + "/"

    def read(name):
        return json.loads(z.read(prefix + name))

    require(batch == read("result.json"), "changed result")
    spec = plan.spec(batch["case"], batch["slot"])
    require(
        spec == read("spec.json") and all(batch[k] == v for k, v in spec.items()),
        "plan mismatch",
    )
    inputs = read("inputs.json")
    namespace = f"{run_id}/{attempt}/{spec['folder']}"
    if spec["cohort"] == "swe":
        panel, expected, _, _ = history.prepare(spec, namespace, read("history.json"))
    else:
        expected = plan.prepare(spec, namespace, write=False)
        panel = plan.load()[spec["cohort"]]
    require(inputs == expected, "token sequence mismatch")
    require(blocks.isdisjoint(inputs["first_blocks"]), "cross-run cache reuse")
    blocks.update(inputs["first_blocks"])
    arm = batch["arm"]
    route = read("engine/route.json")
    require(
        (
            route["kv_mode"],
            route["affinity"],
            route["ttl"],
            route["capacity"],
            route["arm"],
        )
        == ("kv", "soft", 1800, spec["capacity"], arm),
        "routing config",
    )
    params = (
        "  parameters:\n    resume_timeout_seconds: 10.0\n    scheduler_interval_seconds: 0.05\n"
        if spec["short_timeout"]
        else ""
    )
    expected = (
        None
        if arm == "B0"
        else "request_classifier:\n  type: thunderagent\n"
        + params
        + "worker_selection:\n  aggregated: thunderagent\n"
    )
    require(route["policy"] == expected, "wrong policy")
    if arm != "B0":
        require(
            read("bindings.json") == dict(active=0, classifiers=1),
            "bindings still active",
        )
    else:
        require(prefix + "bindings.json" not in z.namelist(), "unexpected classifier")
    with tempfile.TemporaryDirectory() as d:
        for filename in ("sessions.json", "cleanup.jsonl"):
            (Path(d) / filename).write_bytes(z.read(prefix + filename))
        require(audit.check_teardown(Path(d)) == batch["cleaned"], "receipt cleanup")
    sessions = read("sessions.json")
    states = {x["session"]: x for x in sessions}
    raw = list(map(json.loads, z.read(prefix + "engine/upstream.jsonl").splitlines()))
    warm = raw.pop(0)
    require(
        warm["prompt_sha256"] == inputs["warm"]["key"]
        and warm["finished"] < batch["first"],
        "warmup contamination",
    )
    book = {x["prompt_sha256"]: x for x in raw}
    require(
        len(book) == len(raw) == batch["models"]
        and sum(x["output"] for x in raw) == batch["output"]
        and sum(x["prompt"] for x in raw) == batch["prompt"]
        and sum(x["finish"] == "length" for x in raw) == batch["length_stops"],
        "service totals",
    )
    tasks = sorted([read(k + ".json") for k in states], key=lambda t: t["index"])
    require(
        [t["index"] for t in tasks] == list(range(spec["count"]))
        and len(states) == len(sessions),
        "cases missing",
    )
    require(
        max(t["completed"] for t in tasks) == batch["completed"]
        and max(t["closed"] for t in tasks) == batch["last"]
        and batch["first"] == read("start.json")["first"],
        "batch clocks",
    )
    rows = []
    for t in tasks:
        i = t["index"]
        rows.extend(
            verify_task(
                t,
                states[t["session"]],
                panel[i],
                inputs["sessions"][i],
                batch,
                book,
                seen,
            )
        )
    require(not book, "orphan model work")
    competition(tasks, states, rows)
    require(all(t["create_sent"] - t["start"] < 1 for t in tasks), "arrival fidelity")
    svc = measure_service(samples, batch)
    duration = batch["completed"] - batch["first"]
    with z.open(prefix + "workers.jsonl") as lines:
        resources = integrate(lines, sessions, batch["first"], batch["completed"], spec)
    require(resources["coverage"] >= 0.98, "incomplete assignment samples")
    snapshots = [
        u["before_return"] for t in tasks for u in t["turns"] if u.get("before_return")
    ]
    programs = [s for s in snapshots if s["program_present"]]
    telemetry = None
    if spec["case"] != "pilot" or prefix + "events.jsonl" in z.namelist():
        events = list(map(json.loads, z.read(prefix + "events.jsonl").splitlines()))
        require(
            [x[0] for x in events] == list(range(1, len(events) + 1)), "journal gaps"
        )
        kinds = Counter(x[4] for x in events)
        for k in (
            "model.registered",
            "model.dispatching",
            "model.first_token",
            "model.completed",
        ):
            require(kinds[k] == len(raw), "unmatched model event " + k)
        signals = Counter(x[6] for x in events if x[4] == "signal.applied")
        require(bool(signals) == (arm == "J"), "wrong feedback path")
        telemetry = dict(
            events=len(events),
            signals=dict(signals),
            pending=kinds["signal.pending"],
            pending_by_phase=pending_phases(events, tasks),
            binding_pending=kinds["native.binding_pending"],
        )
    summary = dict(
        **spec,
        run=run_id,
        elapsed=duration,
        models=len(raw),
        retire=len(tasks),
        ordinary_prompt=sum(x["prompt"] for x in rows),
        ordinary_output=sum(x["output"] for x in rows),
        max_lag=max(t["create_sent"] - t["start"] for t in tasks),
        retries=sum(len(x["pre_stream_rejections"]) for x in raw),
        max_post_inference_waiting=max(r["post_inference_waiting"] for r in rows),
        max_other_open=max(r["other_open"] for r in rows),
        gate=stats(r["gate_ms"] for r in rows if r["gate_ms"] is not None),
        windows_min=60 * len(tasks) / duration,
        session_s=stats(t["completed"] - t["start"] for t in tasks),
        active_s=stats(
            t["completed"] - t["start"] - sum(u["gap_ms"] for u in t["turns"]) / 1000
            for t in tasks
        ),
        restores=sum(x["epoch"] - 1 for x in sessions),
        before_return=len(snapshots),
        programs=len(programs),
        idle_discount=sum(
            x["baseline_tokens"] > x["logical_budget_tokens"] for x in programs
        ),
        prompt_states=dict(Counter(str(x["state"]) for x in programs)),
        pressure=sum(
            x["id"].startswith("turn-pressure-")
            for s in sessions
            for x in s["lifecycle"]
        ),
        suspends=sum(s["epoch"] for s in sessions),
        deleted=batch["cleaned"],
        tools=sum(s["tools"] for s in sessions),
        events=telemetry,
        pause_events=max(
            [
                r["after"]["pause_events"]
                for t in tasks
                for r in t["requests"]
                if r["after"]
            ],
            default=None,
        ),
        initial_wait_s=stats(
            d["capacity_wait_ms"] / 1000
            for session in sessions
            for d in session["admissions"]
            if d["kind"] == "initial_admission"
        ),
        resume_wait_s=stats(
            d["capacity_wait_ms"] / 1000
            for session in sessions
            for d in session["admissions"]
            if d["kind"] == "resume_admission"
        ),
        service=svc,
        resource=resources,
        **summarize(rows, duration),
    )
    return dict(summary=summary, rows=rows, first_blocks=inputs["first_blocks"])


def check(folder):
    action = json.loads((folder / "action.json").read_bytes())
    runtime = json.loads((folder / "runtime.json").read_bytes())
    settings = runtime["config"]
    require(
        runtime["name"] == "Qwen4-35B-A3B"
        and runtime["max_len"] == 131072
        and runtime["chips"] == [["Ascend910", "OK"]] * 2
        and runtime["mtp"] == ["mtp", "3"]
        and (settings.get("scheduling_policy") or runtime.get("scheduler_default"))
        == "fcfs"
        and settings["tensor_parallel_size"] == settings["max_num_seqs"] == 2
        and settings["dtype"] == "bfloat16"
        and settings["max_num_batched_tokens"] == 4096
        and settings["enable_prefix_caching"]
        and settings["enable_chunked_prefill"]
        and runtime["cache"]["enable_prefix_caching"] == "True"
        and runtime["cache"]["block_size"] == "2048"
        and int(runtime["cache"]["kv_cache_size_tokens"]) // 2048 * 2048
        == plan.CAPACITY,
        "model configuration changed",
    )
    artifact = json.loads((folder / "artifact.json").read_bytes())[0]
    path = folder / "receipts.zip"
    require(artifact["digest"] == "sha256:" + file_hash(path), "archive digest")
    with gzip.open(folder / "service.jsonl.gz", "rt") as f:
        samples = [s for s in map(json.loads, f) if "error" not in s]
    require(
        all(a["at"] < b["at"] for a, b in zip(samples, samples[1:])), "service clock"
    )
    with zipfile.ZipFile(path) as z:
        require(len(z.namelist()) == len(set(z.namelist())), "ambiguous archive")
        cleanup = json.loads(z.read("runner-cleanup.json"))
        manifest = json.loads(z.read("triad/manifest.json"))
        require(
            action["conclusion"] == "success"
            and cleanup["status"] == "passed"
            and not cleanup["remaining_containers"]
            and manifest["sha"] == plan.DIGEST
            and manifest["commit"] == action["head_sha"]
            and str(action["id"]) == manifest["run"] == cleanup["github_run_id"]
            and int(manifest["attempt"]) == action["run_attempt"],
            "unverified run",
        )
        batches = json.loads(z.read("triad/results.json"))
        specs = plan.schedule(manifest["case"])
        require(
            [x["folder"] for x in batches] == [x["folder"] for x in specs]
            and specs == manifest["specs"]
            and all(a["last"] < b["first"] for a, b in zip(batches, batches[1:])),
            "missing, reordered or overlapping arms",
        )
        attempts = set()
        blocks = set()
        results = [
            batch_audit(
                z, b, samples, attempts, blocks, manifest["run"], manifest["attempt"]
            )
            for b in batches
        ]
        return dict(
            manifest=manifest,
            runtime=runtime,
            receipts=artifact["digest"],
            metrics=file_hash(folder / "service.jsonl.gz"),
            runner=json.loads(z.read("runner.json")),
            results=results,
        )


if __name__ == "__main__":
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument("folder", type=Path)
    args = command.parse_args()
    result = check(args.folder)
    save(args.folder / "verified.json", result)
    for batch in result["results"]:
        x = batch["summary"]
        print(
            x["folder"],
            x["users"],
            x["windows_min"],
            x["restores"],
            x["admitted_ge100"],
        )
