"""Offline audit of the field pairs. Positive deltas in seconds mean less user waiting."""

import argparse
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import statistics as st

from bench.online import audit, field, paired
from bench.online.live import require, save
from bench.online.service import counters

COUNTS = audit.read(Path(__file__).with_name("field_counts.json"))
MATERIAL = field.NOTABLE_MS / 1000
THRESHOLD = field.QUEUE_MS / 1000


def effects(values, threshold=MATERIAL):
    d, e = zip(*values, strict=True)
    diff = [a - b for a, b in values]
    return dict(
        n=len(values),
        D_mean=st.mean(d),
        E_mean=st.mean(e),
        D_p95=paired.p95(d),
        E_p95=paired.p95(e),
        D_max=max(d),
        E_max=max(e),
        mean_saved=st.mean(diff),
        median_saved=st.median(diff),
        better=sum(x >= threshold for x in diff),
        worse=sum(x <= -threshold for x in diff),
        within=sum(abs(x) < threshold for x in diff),
    )


def summarize(rows):
    stats = {}
    for label, pred in (
        ("direct", lambda r: r["direct"]),
        ("initial", lambda r: r["direct"] and not r["turn"]),
        ("return", lambda r: r["direct"] and r["turn"]),
        ("automatic", lambda r: not r["direct"] and not r["terminal"]),
        ("ordinary", lambda r: not r["terminal"]),
    ):
        section = [r for r in rows if pred(r)]
        if not section:
            continue
        keys = ["admission", "ttft", "pre_dispatch", "after_admission"]
        if label in {"direct", "initial", "return"}:
            keys += ["turn_time", "first_tool"]
        out = {k: effects([(r["D_" + k], r["E_" + k]) for r in section]) for k in keys}
        for arm in "DE":
            out[arm + "_queued"] = sum(
                r[arm + "_admission"] >= THRESHOLD for r in section
            )
            out[arm + "_observed_waiting"] = sum(r[arm + "_waiting"] for r in section)
            out[arm + "_within5"] = sum(r[arm + "_ttft"] <= 5 for r in section)
        out["both_better"] = sum(
            all(r["D_" + k] - r["E_" + k] >= MATERIAL for k in ("admission", "ttft"))
            for r in section
        )
        out["both_worse"] = sum(
            all(r["E_" + k] - r["D_" + k] >= MATERIAL for k in ("admission", "ttft"))
            for r in section
        )
        out["sensitivity"] = {
            str(ms): effects(
                [(r["D_admission"], r["E_admission"]) for r in section], ms / 1000
            )["better"]
            for ms in (100, 500, 1000, 5000)
        }
        stats[label] = out
    return stats


def trial(root, raw, attempts, samples, label, spec):
    path = root / label
    states = {s["session"]: s for s in audit.read(path / "sessions.json")}
    n = len(spec["panel"])
    require(
        len(states) == n and raw["active_bindings"] == 0 and raw["folder"] == label,
        "incomplete batch",
    )
    require(audit.check_teardown(path) == raw["cleaned"], "teardown count")
    tasks = []
    for index in range(n):
        name = label + "-s" + str(index)
        task = audit.read(path / (name + ".json"))
        require(
            task["session"] == name
            and abs(task["start"] - raw["first"] - spec["step_ms"] * index / 1000)
            < 1e-5,
            "user alignment",
        )
        state = states[name]
        audit.check_task(task, index, attempts, spec, native_counts=COUNTS)
        # J identifies the shared queued-inference + detached-return path
        # in the original workload auditor, independently of the classifier.
        task["cause"] = audit.check_path(task, state, "J")
        task["timeline"] = audit.admission_timeline(task, state, "J")
        snap = task["idle_snapshot"]
        require(
            snap["program_present"]
            and snap["phase"] == "Acting"
            and not snap["session_active_requests"],
            "idle receipt",
        )
        if raw["arm"] == "D":
            require(
                snap["sequence"] == 0
                and not snap["fresh"]
                and snap["execution_multiplier"] == 1,
                "control contamination",
            )
        require(
            snap["logical_budget_tokens"]
            == int(snap["baseline_tokens"] * snap["execution_multiplier"]),
            "budget receipt",
        )
        for r in task["requests"]:
            require(
                r["terminal"] == (r is task["requests"][-1])
                and r["queue_s"] == r["admission_ms"] / 1000,
                "admission path",
            )
        tasks.append(task)
    summary = paired.summarize(path, tasks, spec["panel"])
    for k, v in summary.items():
        require(
            raw[k] == v or math.isclose(raw[k], v, abs_tol=1e-6), "summary drift: " + k
        )
    require(raw["last"] == max(t["completed"] for t in tasks), "trial end")
    rows = [r for t in tasks for r in t["requests"]]
    upstream = audit.read(path / "upstream.json")
    source = [(r["kind"], r["model_finish"]) for r in rows]
    field.reconcile(rows, upstream)
    require(
        source == [(r["kind"], r["model_finish"]) for r in rows], "gateway provenance"
    )
    service = counters(samples, raw["first"], raw["last"], summary)
    idle = [t["idle_snapshot"] for t in tasks]
    stats = dict(
        **raw,
        service=service,
        discounted=sum(s["logical_budget_tokens"] < s["baseline_tokens"] for s in idle),
        idle_states=dict(Counter(str(s["state"]) for s in idle)),
        idle_sum_base=sum(s["baseline_tokens"] for s in idle),
        idle_sum_charge=sum(s["logical_budget_tokens"] for s in idle),
        early=sum(t["timeline"]["inference_before_ready_s"] > 0 for t in tasks),
        kinds=dict(Counter(r["kind"] for r in rows if r["direct"])),
    )
    return tasks, stats, upstream


def join(pair, cap, name, arms):
    out = []
    for i, (d, e) in enumerate(zip(arms["D"], arms["E"], strict=True)):
        for a, b in zip(d["requests"], e["requests"], strict=True):
            require(
                all(
                    a[k] == b[k]
                    for k in ("turn", "step", "digest", "prompt", "terminal", "direct")
                ),
                "unpaired call",
            )
            row = dict(
                pair=pair,
                capacity=cap,
                profile=name,
                user=i,
                turn=a["turn"],
                step=a["step"],
                direct=a["direct"],
                terminal=a["terminal"],
                prompt=a["prompt"],
                digest=a["digest"],
                gap_s=d["gap_ns"] / 1e9,
            )
            for arm, t, r in (("D", d, a), ("E", e, b)):
                turn = t["turns"][r["turn"]]
                values = dict(
                    attempt=r["attempt"],
                    output=r["output"],
                    kind=r["kind"],
                    admission=r["queue_s"],
                    ttft=r["ttft"],
                    pre_dispatch=r["sent"] - r["arrived"],
                    after_admission=r["first"] - r["sent"] - r["queue_s"],
                    waiting=r["waiting_seen"],
                    actor=r["actor"],
                    return_cause=t["cause"],
                    turn_time=turn["end"] - turn["origin"] if r["direct"] else None,
                    first_tool=r["stage_end"] - r["arrived"] if r["direct"] else None,
                )
                row.update({arm + "_" + k: v for k, v in values.items()})
            out.append(row)
    return out


def report(artifact, samples):
    root = artifact / "field"
    plan = audit.read(root / "plan.json")
    require(
        plan["plan"] == [list(p) for p in field.PLAN]
        and plan["profiles"] == json.loads(json.dumps(field.PROFILES))
        and plan["input_ids_sha256"] == field.FIELD_SHA
        and plan["material_ms"] == field.NOTABLE_MS
        and plan["queue_ms"] == field.QUEUE_MS,
        "plan drift",
    )
    cleanup = audit.read(artifact / "runner-cleanup.json")
    require(
        cleanup["status"] == "passed"
        and not cleanup["errors"]
        and not cleanup["remaining_containers"],
        "cluster cleanup",
    )
    recorded = audit.read(root / "results.json")
    require(len(recorded) == 2 * len(field.PLAN), "incomplete trial list")
    ids = set()
    rows = []
    trials = []
    receipts = defaultdict(list)
    for pair, (cap, name, order) in enumerate(field.PLAN):
        tasks = {}
        for arm in order:
            raw = recorded[len(trials)]
            label = f"{name}-{pair}-{arm.lower()}"
            require(
                (raw["capacity"], raw["profile"], raw["pair"], raw["arm"])
                == (cap, name, pair, arm),
                "order mismatch",
            )
            tasks[arm], stats, records = trial(
                root, raw, ids, samples, label, field.profile(name, int(order == "ED"))
            )
            trials.append(stats)
            receipts[cap] += records
        rows.extend(join(pair, cap, name, tasks))
    for cap, items in receipts.items():
        require(
            items
            == list(
                map(
                    json.loads,
                    (root / str(cap) / "upstream.jsonl").read_text().splitlines(),
                )
            ),
            "unmatched model streams",
        )
    require(len(rows) * 2 == len(ids), "attempt count")
    return dict(
        run=cleanup["github_run_id"],
        commit=plan["commit"],
        matched_attempts=len(ids),
        trials=trials,
        groups={
            label: summarize(
                [
                    r
                    for r in rows
                    if r["capacity"] == cap and (not name or r["profile"] == name)
                ]
            )
            for label, cap, name in (
                ("full", field.FULL_CAPACITY, None),
                ("burst", field.FULL_CAPACITY, "burst"),
                ("spread", field.FULL_CAPACITY, "spread"),
                ("quota", field.QUOTA, "spread"),
            )
        },
    ), rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    samples = [
        s
        for s in map(json.loads, args.metrics.read_text().splitlines())
        if "error" not in s
    ]
    require(
        all(x["at"] < y["at"] for x, y in zip(samples, samples[1:])), "clock reversal"
    )
    result, rows = report(args.artifact, samples)
    save(args.out / "summary.json", result)
    with (args.out / "pairs.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for label, g in result["groups"].items():
        print(
            label,
            g["direct"]["admission"],
            g["direct"]["ttft"],
            g["automatic"]["admission"],
            flush=True,
        )


if __name__ == "__main__":
    main()
