"""Reconcile 128K user reentries with controller, native, gVisor and model receipts."""

import argparse
from collections import Counter
import csv
import gzip
import json
import math
from pathlib import Path
from statistics import mean
from bench.online import audit, context_run as run, field, field_report
from bench.online.context_inputs import PHASES, WINDOW
from bench.online.live import require, save, stamp
from bench.online.service import counters


def same(a, b):
    return math.isclose(a, b, abs_tol=1e-5, rel_tol=0)


def trial_name(pair, arm):
    return f"w{run.PLAN[pair][0]}-p{pair}-{arm.lower()}"


def dispatch_context(tasks, states):
    """Retrospective timing only. A completion before placement is observable,
    while the instantaneous classifier multiplier at that instant is not."""
    ready = {
        sid: stamp(
            next(
                a["ready_at"]
                for a in state["admissions"]
                if a["kind"] == "initial_admission"
            )
        )
        for sid, state in states.items()
    }
    result = {}
    for order, t in enumerate(sorted(tasks, key=lambda x: x["requests"][0]["sent"]), 1):
        at = t["requests"][0]["sent"]
        result[t["index"]] = dict(
            dispatch_order=order,
            done_before_placement=sum(
                u["requests"][0]["done"] <= at < ready[u["session"]] for u in tasks
            ),
            parked_before_dispatch=sum(u["parked"] <= at for u in tasks),
        )
    return result


def checked_task(task, state, arm, start, index, attempts):
    p = run.PANEL[index]
    require(
        task["task"] == p["task"]
        and task["index"] == index
        and state["session"] == task["session"]
        and same(task["start"], start + run.STEP_MS * index / 1000)
        and task["gap"] == run.GAPS[index][2] / 1000,
        "arrival or source drift",
    )
    rows = task["requests"]
    require(
        [r["phase"] for r in rows] == list(PHASES), "expected previous, return, retire"
    )
    a, b, end = rows
    for r, phase, n in zip(
        rows, PHASES, ("before", "tokens", "retire_tokens"), strict=True
    ):
        require(
            r["attempt"] and r["attempt"] not in attempts,
            "duplicate or missing Go attempt",
        )
        attempts.add(r["attempt"])
        require(
            r["terminal"] == (phase == "retire")
            and r["digest"] == p[phase + "_sha256"]
            and r["prompt"] == p[n]
            and 0 < r["output"] <= run.LIMIT,
            "prompt/phase drift",
        )
        require(
            r["arrived"] <= r["sent"] <= r["first"] <= r["done"]
            and same(r["ttft"], r["first"] - r["arrived"])
            and 0 <= r["admission_ms"] <= (r["first"] - r["sent"]) * 1000 + 1,
            "invalid model clock",
        )
    require(
        a["arrived"] == task["start"]
        and a["done"] <= task["parked"]
        and same(b["arrived"], task["parked"] + task["gap"])
        and b["done"]
        <= task["completed"]
        <= end["arrived"]
        <= end["done"]
        <= task["closed"]
        and same(task["return_total"], task["completed"] - b["arrived"]),
        "return not caused by previous completion",
    )
    snap = task["idle_snapshot"]
    require(
        snap["program_present"]
        and snap["phase"] == "Acting"
        and snap["session_active_requests"] == 0
        and snap["baseline_tokens"] == a["prompt"] + a["output"]
        and snap["logical_budget_tokens"]
        == int(snap["baseline_tokens"] * snap["execution_multiplier"]),
        "idle budget mismatch",
    )
    if arm == "D":
        require(
            not snap["fresh"]
            and not snap["sequence"]
            and snap["execution_multiplier"] == 1,
            "control received feedback",
        )
    suspended = task["return_state"] == "SUSPENDED"
    require(
        task["return_state"] == b["actor"]
        and b["actor"] in {"RUNNING", "SUSPENDED"}
        and a["actor"] in {"RUNNING", "WAITING_CAPACITY"}
        and end["actor"] == "RUNNING"
        and bool(task.get("ram_match")) == suspended
        and (task.get("resume_s", 0) > 0) == suspended,
        "Actor continuity mismatch",
    )
    require(
        state["epoch"] == 1 + int(suspended)
        and Counter(s["action"] for s in state["lifecycle"])
        == Counter(suspend=1 + int(suspended), resume=int(suspended))
        and "terminal"
        in [s["id"] for s in state["lifecycle"] if s["action"] == "suspend"],
        "lifecycle mismatch",
    )
    admissions = {d["kind"]: d for d in state["admissions"]}
    require(
        len(admissions) == len(state["admissions"]) == 1 + int(suspended),
        "admission mismatch",
    )
    tools = sorted(state["tool_clock"], key=lambda x: x["receipt_seq"])
    require(
        len(tools) == 4 + int(suspended)
        and all(
            t["receipt_seq"] == i + 1
            and t["status"] == "COMPLETED"
            and t["epoch"] == 1 + int(suspended and i >= 3)
            for i, t in enumerate(tools)
        ),
        "missing proof or workspace receipt",
    )
    require(
        max(a["done"], stamp(admissions["initial_admission"]["ready_at"]))
        <= stamp(tools[0]["started_at"])
        and stamp(tools[2]["finished_at"]) <= task["parked"]
        and b["done"]
        <= stamp(tools[3]["started_at"])
        <= stamp(tools[-1]["finished_at"])
        <= task["completed"],
        "tool fence mismatch",
    )
    if suspended:
        d = admissions["resume_admission"]
        require(
            b["done"]
            <= stamp(d["requested_at"])
            <= stamp(d["ready_at"])
            <= stamp(tools[3]["started_at"]),
            "resume precedes return inference",
        )
    return dict(
        previous_ttft=a["ttft"],
        previous_admission=a["admission_ms"] / 1000,
        ttft=b["ttft"],
        pre_dispatch=b["sent"] - b["arrived"],
        admission=b["admission_ms"] / 1000,
        after_admission=b["first"] - b["sent"] - b["admission_ms"] / 1000,
        return_total=task["return_total"],
        restore=task.get("resume_s", 0),
        active_window=task["completed"] - task["start"] - task["gap"],
        suspended=suspended,
        base=snap["baseline_tokens"],
        charge=snap["logical_budget_tokens"],
        feedback=snap["state"],
        fresh=snap["fresh"],
        waiting=b["waiting_seen"],
        previous_waiting=a["waiting_seen"],
        attempt=b["attempt"],
        previous_attempt=a["attempt"],
        retire_attempt=end["attempt"],
        output=b["output"],
        kind=b["kind"],
        finish=b["model_finish"],
        text_hash=b["text_sha256"],
        initial_actor_wait=admissions["initial_admission"]["capacity_wait_ms"] / 1000,
        resume_actor_wait=(admissions.get("resume_admission") or {}).get(
            "capacity_wait_ms", 0
        )
        / 1000,
    )


def collapse(rows, trials):
    out = {}
    for w in sorted({r["width"] for r in rows}):
        sub = [r for r in rows if r["width"] == w]
        summary = {}
        for metric in (
            "ttft",
            "admission",
            "pre_dispatch",
            "after_admission",
            "restore",
            "return_total",
            "previous_ttft",
            "previous_admission",
            "active_window",
            "initial_actor_wait",
            "resume_actor_wait",
        ):
            pairs = [(r["D_" + metric], r["E_" + metric]) for r in sub]
            summary[metric] = field_report.effects(pairs)
        summary["same_return_output"] = sum(
            r["D_text_hash"] == r["E_text_hash"] for r in sub
        )
        summary["same_return_kind"] = sum(r["D_kind"] == r["E_kind"] for r in sub)
        summary["matched_fragments"] = {
            kind: field_report.effects(pairs)
            for kind in ("content", "tool_arguments")
            if (
                pairs := [
                    (r["D_ttft"], r["E_ttft"])
                    for r in sub
                    if r["D_kind"] == r["E_kind"] == kind
                ]
            )
        }
        summary["both_better"] = sum(
            all(r["D_" + k] - r["E_" + k] >= 1 for k in ("admission", "ttft"))
            for r in sub
        )
        summary["both_worse"] = sum(
            all(r["E_" + k] - r["D_" + k] >= 1 for k in ("admission", "ttft"))
            for r in sub
        )
        summary["ordered_replays"] = {
            str(k): {
                name: field_report.effects(
                    [(r["D_" + name], r["E_" + name]) for r in sub if r["pair"] == k]
                )
                for name in ("admission", "ttft", "return_total")
            }
            for k in sorted({r["pair"] for r in sub})
        }
        for arm in "DE":
            t = [x for x in trials if x["arm"] == arm and x["width"] == w]
            elapsed = sum(x["completed"] - x["first"] for x in t)
            summary[arm] = dict(
                n=len(sub),
                batches=len(t),
                window_s=elapsed,
                windows_per_min=len(sub) * 60 / elapsed,
                ttft_5s=sum(r[arm + "_ttft"] <= 5 for r in sub),
                p50_ttft=sorted(r[arm + "_ttft"] for r in sub)[(len(sub) - 1) // 2],
                responses=dict(Counter(r[arm + "_kind"] for r in sub)),
                queue_100ms=sum(r[arm + "_admission"] >= 0.1 for r in sub),
                previous_queue_100ms=sum(
                    r[arm + "_previous_admission"] >= 0.1 for r in sub
                ),
                discounted=sum(r[arm + "_charge"] < r[arm + "_base"] for r in sub),
                suspended=sum(r[arm + "_suspended"] for r in sub),
                charged_at_idle_mean=mean(r[arm + "_charge"] for r in sub),
                service_windows_matched=sum(
                    x["service"]["status"] == "counts_matched" for x in t
                ),
            )
        out[str(w)] = summary
    return out


def lines(path):
    with gzip.open(path, "rt") if path.suffix == ".gz" else path.open() as f:
        return list(map(json.loads, f))


def report(artifact, metrics, out):
    root = artifact / "context"
    probe = audit.read(artifact / "context-check" / "control-size.json")
    require(
        probe["block_size"] == run.BLOCK
        and probe["prompt"] == run.PANEL[0]["before"]
        and 0 < probe["control_bytes"] < 65536,
        "long-context observation failed",
    )
    cfg = audit.read(metrics.parent / "service-config.json")
    require(
        cfg["max_model_len"] == WINDOW
        and cfg["enable_prefix_caching"] == "True"
        and int(cfg["block_size"]) == run.BLOCK
        and int(cfg["kv_cache_size_tokens"]) // run.BLOCK * run.BLOCK == run.CAPACITY,
        "model or KV capacity mismatch",
    )
    plan = audit.read(root / "plan.json")
    commit = plan.pop("commit")
    require(plan == run.plan(), "unexpected experiment settings")
    cleanup = audit.read(artifact / "runner-cleanup.json")
    require(
        cleanup["status"] == "passed"
        and not cleanup["errors"]
        and not cleanup["remaining_containers"],
        "runner cleanup",
    )
    batches = audit.read(root / "results.json")
    require(
        [x["folder"] for x in batches]
        == [trial_name(i, a) for i, (_, order) in enumerate(run.PLAN) for a in order],
        "missing or reordered arm",
    )
    samples = [s for s in lines(metrics) if "error" not in s]
    require(
        all(a["at"] < b["at"] for a, b in zip(samples, samples[1:])),
        "nonmonotonic samples",
    )
    ledger = lines(root / "engine/upstream.jsonl")
    documents = audit.read(metrics.parent / "input-checks.json")["tool_results"]
    require(len(documents) == len(run.PANEL), "incomplete reference documents")
    # Delimit the performance run independently of machine-clock alignment.
    # No service activity is allowed between the pretrial sample and warmup.
    initial = audit.read(metrics.parent / "pretrial.json")
    full = dict(
        models=len(ledger),
        length_stops=sum(r["finish"] == "length" for r in ledger),
        prompt=sum(r["prompt"] for r in ledger),
        output=sum(r["output"] for r in ledger),
    )
    full_service = counters(samples, initial["at"] + 0.01, batches[-1]["last"], full)
    attempts = set()
    rows = {}
    offset = 0
    for batch in batches:
        w, arm, pair = batch["width"], batch["arm"], batch["pair"]
        require(
            batch["folder"] == trial_name(pair, arm)
            and w == run.PLAN[pair][0]
            and batch["active_bindings"] == 0,
            "binding leak or width",
        )
        folder = root / batch["folder"]
        require(audit.check_teardown(folder) == batch["cleaned"], "cleanup drift")
        states = {s["session"]: s for s in audit.read(folder / "sessions.json")}
        require(len(states) == w, "Actor count")
        tasks = []
        for i, p in enumerate(run.PANEL[:w]):
            sid = batch["folder"] + "-s" + str(i)
            t = audit.read(folder / (sid + ".json"))
            tasks.append(t)
            features = checked_task(t, states[sid], arm, batch["first"], i, attempts)
            row = rows.setdefault(
                (pair, i),
                dict(
                    pair=pair,
                    width=w,
                    index=i,
                    task=p["task"],
                    gap_s=t["gap"],
                    input_tokens=p["tokens"],
                    document_sha256=t["document_sha256"],
                ),
            )
            require(
                row["document_sha256"] == t["document_sha256"] == documents[i],
                "different workspace input",
            )
            row.update({arm + "_" + k: v for k, v in features.items()})
        for i, values in dispatch_context(tasks, states).items():
            rows[pair, i].update({arm + "_" + k: v for k, v in values.items()})
        batch["suspensions"] = dict(
            Counter(
                cause
                for state in states.values()
                for event in state["lifecycle"]
                for cause in ("ttl", "pressure")
                if event["action"] == "suspend"
                and event["id"].startswith("turn-" + cause + "-")
            )
        )
        require(
            sum(batch["suspensions"].values())
            == sum(t.get("ram_match", False) for t in tasks),
            "unattributed suspension",
        )
        require(
            max(t["completed"] for t in tasks) == batch["completed"]
            and max(t["closed"] for t in tasks) == batch["last"],
            "batch end drift",
        )
        raw = [r for t in tasks for r in t["requests"]]
        upstream = audit.read(folder / "upstream.json")
        require(
            [r["prompt_sha256"] for r in ledger[offset : offset + w]]
            == [p["previous_sha256"] for p in reversed(run.PANEL[:w])],
            "preconditioning",
        )
        offset += w
        require(ledger[offset : offset + w * 3] == upstream, "worker stream mismatch")
        offset += w * 3
        kinds = [(r["kind"], r["model_finish"]) for r in raw]
        field.reconcile(raw, upstream)
        require(
            kinds == [(r["kind"], r["model_finish"]) for r in raw], "gateway provenance"
        )
        require(
            len(raw) == batch["models"]
            and sum(r["prompt"] for r in raw) == batch["prompt"]
            and sum(r["output"] for r in raw) == batch["output"]
            and sum(r["finish"] == "length" for r in raw) == batch["length_stops"],
            "usage drift",
        )
        batch["service"] = counters(samples, batch["first"], batch["last"], batch)
        batch["resumes"] = sum(t.get("ram_match", False) for t in tasks)
        batch["mean_ttft"] = mean(t["requests"][1]["ttft"] for t in tasks)
        batch["mean_admission"] = mean(
            t["requests"][1]["admission_ms"] / 1000 for t in tasks
        )
        batch["windows_per_min"] = w * 60 / (batch["completed"] - batch["first"])
    require(
        len(ledger) == offset and len(attempts) == len(rows) * 6,
        "unmatched denominators",
    )
    pairs = list(rows.values())
    summary = dict(
        run=cleanup["github_run_id"],
        commit=commit,
        serving=cfg,
        control_probe=probe,
        worker_including_warmups=full,
        service_including_warmups=full_service,
        attempts=len(attempts),
        warmups=len(ledger) - len(attempts),
        trials=batches,
        summary=collapse(pairs, batches),
    )
    save(out / "summary.json", summary)
    with (out / "pairs.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(pairs[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(pairs)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    print(
        json.dumps(report(args.artifact, args.metrics, args.out)["summary"], indent=2)
    )
