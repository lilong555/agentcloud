"""Reconcile native receipts, per-call Qwen streams and isolated Actor cleanup."""

import argparse
from pathlib import Path
import json

from bench.online.audit import check_teardown, read
from bench.online.live import require, save
from bench.online.native import verify_budget
from bench.online.native_worker import IDS_SHA, LIMIT
from bench.online.qwen import MODEL
from bench.online.service import counters

STATES = {
    "running": ("RUNNING_FAST", 1),
    "idle": ("PARKED", 0.1),
    "suspended": ("SUSPENDED", 0),
    "detached": ("SUSPENDED", 0),
    "restored": ("RUNNING_FAST", 1),
}
ORDER = [
    ("he-0", 0, False),
    ("he-1", 0, False),
    ("he-2", 0, True),
    ("he-0", 1, False),
    ("he-2", 0, True),
]


def check_trial(row):
    linked = row["group"] == "E"
    require(
        row["group"] in ("D", "E") and set(row["states"]) == set(STATES),
        "incomplete comparison",
    )
    for name, expected in STATES.items():
        state, factor = expected if linked else (None, 1)
        require(
            verify_budget(row["states"][name], state, factor),
            f"incorrect {name} budget",
        )
    calls = row["calls"]
    require(
        [(c["source"], c["turn"], c["terminal"]) for c in calls] == ORDER,
        "unmatched requests",
    )
    require(
        all(
            c["sent"] <= c["first"] <= c["done"]
            and 0 < c["output"] <= LIMIT
            and c["prompt"] > 0
            and c["admission_ms"] >= 0
            for c in calls
        ),
        "invalid inference clocks",
    )
    require(
        all(a["done"] <= b["sent"] for a, b in zip(calls, calls[1:])),
        "overlapping probe requests",
    )
    require(
        row["queue"]["attempts"] >= 2
        and row["queue"]["dispatched_before_ready"]
        == (calls[1]["sent"] < row["queue"]["ready"]),
        "invalid capacity clock",
    )
    returning = calls[3]
    active = returning["reasoning"]
    require(
        returning["submitted_in"] == "SUSPENDED"
        and active
        and active["logical_budget_tokens"] == active["baseline_tokens"] > 0,
        "returning inference",
    )
    require(
        calls[-1]["epoch"] == 2
        and row["ram_match"]
        and row["write_fenced"]
        and row["generation_rotated"]
        and row["retired_epoch_rejected"]
        and row["active_bindings"] == 0,
        "invalid recovery or retirement",
    )


def audit(root, samples):
    report = read(root / "native/summary.json")
    cleanup = read(root / "runner-cleanup.json")
    require(
        cleanup["status"] == "passed"
        and not cleanup["remaining_containers"]
        and not cleanup["errors"],
        "runner cleanup",
    )
    require(
        report["status"] == "passed"
        and report["model"] == MODEL
        and report["input_ids_sha256"] == IDS_SHA,
        "run identity",
    )
    trials = report["trials"]
    require(
        [(r["logical_capacity"], r["group"]) for r in trials]
        == [(8192, "D"), (8192, "E"), (320, "E"), (320, "D")],
        "incomplete paired run",
    )
    seen = set()
    panel = None
    by_capacity = {}
    rows = []
    for row in trials:
        check_trial(row)
        capacity, group = row["logical_capacity"], row["group"]
        folder = root / "native" / str(capacity)
        original = read(folder / group / "trial.json")
        require(
            dict(original, logical_capacity=capacity) == row,
            "summary differs from receipts",
        )
        objects = check_teardown(folder / group)
        ledger = by_capacity.setdefault(
            capacity,
            [
                json.loads(line)
                for line in (folder / "upstream.jsonl").read_text().splitlines()
            ],
        )
        calls = row["calls"]
        prompts = []
        for call in calls:
            require(
                call["attempt"] and call["attempt"] not in seen and ledger,
                "nonunique attempt or missing stream",
            )
            seen.add(call["attempt"])
            upstream = ledger.pop(0)
            require(
                all(upstream[k] == call[k] for k in ("prompt", "output", "finish")),
                "token count mismatch",
            )
            prompts.append(upstream["prompt_sha256"])
        panel = panel or prompts
        require(panel == prompts, "prompt sequence changed")
        totals = dict(
            models=len(calls),
            prompt=sum(x["prompt"] for x in calls),
            output=sum(x["output"] for x in calls),
            length_stops=sum(x["finish"] == "length" for x in calls),
        )
        service = counters(samples, calls[0]["sent"] - 1, calls[-1]["done"] + 2, totals)
        rows.append(
            dict(
                logical_capacity=capacity,
                group=group,
                **totals,
                cleanup_receipts=objects,
                competing_admission_ms=calls[1]["admission_ms"],
                waiting_seen=calls[1]["waiting_seen"],
                service=service,
            )
        )
    require(not any(by_capacity.values()), "unmatched upstream call")
    return dict(
        run=cleanup["github_run_id"],
        commit=report["commit"],
        matched_attempts=len(seen),
        trials=rows,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--metrics", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    series = (
        [
            r
            for r in map(json.loads, args.metrics.read_text().splitlines())
            if "error" not in r
        ]
        if args.metrics
        else []
    )
    require(
        all(a["at"] < b["at"] for a, b in zip(series, series[1:])),
        "non-monotonic service time",
    )
    save(args.out, audit(args.artifact, series))
