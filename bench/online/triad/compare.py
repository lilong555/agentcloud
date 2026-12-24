"""Paired batch estimands with stratification, user clustering and sensitivity checks."""

import argparse
from collections import Counter
import csv
from hashlib import sha256
from itertools import combinations
import json
from math import exp, log
from pathlib import Path
from random import Random
from statistics import mean

from bench.online.triad import audit, plan
from bench.online.live import require, save

RATES = ("half", "medium", "ref")
ARMS = plan.ARMS
COMPARISONS = (("J", "B1"), ("B1", "B0"), ("J", "B0"))
KEYS = (
    "users.p95",
    "users.p50",
    "users.mean",
    "initial.p95",
    "returning.p95",
    "turns.p95",
    "windows_min",
    "calls_per_s",
    "resource.reserved_gb_s",
    "active_s.mean",
)


def value(row, key):
    for k in key.split("."):
        row = row[k]
    return row


def geometric(x):
    return exp(mean(log(i) for i in x))


def interval(values):
    seq = sorted(values)
    return [audit.quantile(seq, p) for p in (0.025, 0.975)]


def strata_interval(groups):
    """Resample only whole paired runs within each rate. Every rate has equal weight."""
    rng = Random(24680)
    logs = [[log(v) for v in values] for values in groups]
    draws = []
    for _ in range(10000):
        draws.append(
            exp(sum(sum(rng.choices(g, k=len(g))) / len(g) for g in logs) / len(logs))
        )
    return interval(draws)


def inputs(data):
    return [
        (
            r["session"],
            r["call"],
            r["turn"],
            r["trigger"],
            r["prompt"],
            r["output"] if data["summary"]["cohort"] != "swe" else None,
            r["user"],
        )
        for r in data["rows"]
    ]


def match(block):
    require(set(block) == set(ARMS), "unmatched arms")
    reference = block["B0"]
    for arm in ARMS:
        candidate = block[arm]
        require(
            candidate["summary"]["arm"] == arm
            and all(
                value(reference["summary"], k) == value(candidate["summary"], k)
                for k in (
                    "cohort",
                    "seed",
                    "count",
                    "offsets",
                    "capacity",
                    "slots",
                    "actor_mib",
                    "short_timeout",
                )
            )
            and inputs(candidate) == inputs(reference),
            "unmatched causal work",
        )
    if reference["summary"]["cohort"] in ("validation", "swe"):
        require(
            len({x["summary"]["run"] for x in block.values()}) == 1, "different Runners"
        )
    for a, b in combinations(ARMS, 2):
        require(
            set(block[a]["first_blocks"]).isdisjoint(block[b]["first_blocks"]),
            "shared first block",
        )


def pair_stats(block, a, b):
    ref = block[b]["rows"]
    arm = block[a]["rows"]
    pairs = [(r, q) for r, q in zip(arm, ref, strict=True) if r["trigger"] != "auto"]
    changes = [x["ttft"] - y["ttft"] for x, y in pairs]
    return dict(
        mean_change=mean(changes),
        earlier_s=sum(x <= -1 for x in changes),
        later_s=sum(x >= 1 for x in changes),
        direct=len(pairs),
        p95_change=block[a]["summary"]["users"]["p95"]
        - block[b]["summary"]["users"]["p95"],
        median_change=audit.quantile(changes, 0.5),
    )


def paired_summary(blocks):
    result = {}
    for a, b in COMPARISONS:
        records = {}
        for k in KEYS:
            values = [
                value(t[a]["summary"], k) / value(t[b]["summary"], k) for t in blocks
            ]
            records[k] = dict(ratio=geometric(values), each=values)
        result[f"{a}_vs_{b}"] = dict(
            ratios=records, paired=[pair_stats(t, a, b) for t in blocks]
        )
    return result


def heaviest(cohort):
    cases = plan.load()[cohort]
    return max(
        range(len(cases)),
        key=lambda i: sum(max([0] + [t[1] for t in c[3]]) for c in cases[i]["calls"]),
    )


def user_values(blocks, arm):
    return [
        sorted(
            (r["ttft"], r["user"], r["session"])
            for r in t[arm]["rows"]
            if r["trigger"] != "auto"
        )
        for t in blocks
    ]


def user_effect(arms, a, b, weights=None, drop=None):
    def q(s):
        if weights is None:
            return audit.quantile([x for x, u, i in s if i != drop], 0.95)
        # Weights replicate entire contributors, preserving correlations across runs.
        left = (95 * sum(weights.get(u, 0) for _, u, _ in s) + 99) // 100
        for x, u, _ in s:
            left -= weights.get(u, 0)
            if left <= 0:
                return x
        raise ValueError("empty cluster resample")

    return geometric(q(x) / q(y) for x, y in zip(arms[a], arms[b], strict=True))


def sensitivity(blocks, draws=10000):
    cohort = blocks[0]["B0"]["summary"]["cohort"]
    arms = {arm: user_values(blocks, arm) for arm in ARMS}
    users = sorted({u for _, u, _ in arms["B0"][0]})
    rng = Random(24680)
    weights = [Counter(rng.choices(users, k=len(users))) for _ in range(draws)]
    largest = heaviest(cohort)
    pairs = {}
    for a, b in COMPARISONS:

        def effect(w):
            return user_effect(arms, a, b, w)

        # Identical cluster weights can occur many times with six contributors.
        memo = {}
        vals = []
        for w in weights:
            key = tuple(w.get(u, 0) for u in users)
            if key not in memo:
                memo[key] = effect(w)
            vals.append(memo[key])
        pairs[f"{a}_vs_{b}"] = dict(
            omit_largest_tool=user_effect(arms, a, b, drop=largest),
            omit_user=[
                effect({u: 1 for u in users if u != excluded}) for excluded in users
            ],
            user_interval=interval(vals),
        )
    return dict(
        largest_tool=largest,
        user_count=len(users),
        user_sessions=[sum(x["user"] == u for x in plan.load()[cohort]) for u in users],
        order=users,
        contrasts=pairs,
    )


def main_effect(strata):
    blocks = [r for group in strata for r in group]
    require(len(strata) == 3 and all(len(g) == 3 for g in strata), "unbalanced design")
    for group in strata:
        for position in range(3):
            require(
                sorted(t[ARMS[position]]["summary"]["slot"] for t in group)
                == [0, 1, 2],
                "unbalanced ordering",
            )
    result = paired_summary(blocks)
    for a, b in COMPARISONS:
        report = result[f"{a}_vs_{b}"]
        for k in ("users.p95", "windows_min", "turns.p95", "users.mean"):
            groups = [
                [value(t[a]["summary"], k) / value(t[b]["summary"], k) for t in g]
                for g in strata
            ]
            report["ratios"][k]["batch_interval"] = strata_interval(groups)
        report["order_sensitivity"] = [
            geometric(
                t[a]["summary"]["users"]["p95"] / t[b]["summary"]["users"]["p95"]
                for t in blocks
                if t[a]["summary"]["slot"] == position
            )
            for position in range(3)
        ]
        report["runner_sensitivity"] = runner_sensitivity(blocks, a, b)
    return dict(contrasts=result, sensitivity=sensitivity(blocks))


def runner_sensitivity(blocks, a, b):
    """Leave out one complete Runner at a time and resample the remaining run units."""
    by_run = {}
    for t in blocks:
        x = t[a]["summary"]
        y = t[b]["summary"]
        by_run.setdefault(x["run"], []).append(
            log(x["users"]["p95"] / y["users"]["p95"])
        )
    ids = sorted(by_run)
    require(len(ids) >= 2, "insufficient separate Runners")
    rng = Random(24680)

    def estimate(selected):
        total = sum(sum(by_run[k]) for k in selected)
        n = sum(len(by_run[k]) for k in selected)
        return exp(total / n)

    return dict(
        omit={i: estimate([k for k in ids if k != i]) for i in ids},
        interval=interval(
            [estimate(rng.choices(ids, k=len(ids))) for _ in range(10000)]
        ),
    )


def pressure_checks(groups):
    """Keep repeats separate from both the reference batch and the primary effect."""
    result = {}
    for name in ("reverse", "fast", "two"):
        labels = [f"{name}-{i}" for i in (1, 2, 3)]
        if not all(x in groups for x in labels):
            continue
        for i, label in enumerate(labels, 1):
            baseline = groups[f"burst-{i}"]
            for a in ARMS:
                x, y = baseline[a], groups[label][a]
                require(
                    inputs(x) == inputs(y)
                    and x["summary"]["offsets"] == y["summary"]["offsets"]
                    and x["summary"]["slot"] + y["summary"]["slot"] == 2,
                    "unmatched pressure replication",
                )
            if name == "fast" and f"reverse-{i}" in groups:
                require(
                    groups[f"reverse-{i}"]["B0"]["summary"]["run"]
                    == groups[label]["B0"]["summary"]["run"],
                    "timing comparison spans Runners",
                )
        result[name] = paired_summary([groups[k] for k in labels])
    return result


def render(paths, folder, partial=False):
    groups = {}
    meta = {}
    seen = set()
    engine = None
    for p in paths:
        data = json.loads(p.read_bytes())
        record = data["manifest"]
        case = record["case"]
        if case in ("pilot", "aa"):
            continue
        observed = {
            k: v
            for k, v in data["runtime"].items()
            if k not in ("collected", "health_log_sha256")
        }
        engine = engine or observed
        require(engine == observed, "heterogeneous engine configuration")
        meta[record["run"]] = dict(
            case=case,
            sha=record["commit"],
            artifact=data["receipts"],
            service=data["metrics"],
            runner={k: v for k, v in data["runner"].items() if k != "access"},
        )
        for item in data["results"]:
            label = item["summary"]["case"]
            require(label in case.split("+"), "unlisted block")
            if label.startswith("long-"):
                label = "long"
            block = groups.setdefault(label, {})
            arm = item["summary"]["arm"]
            require(
                arm not in block and seen.isdisjoint(item["first_blocks"]),
                "duplicate arm or prefix",
            )
            seen.update(item["first_blocks"])
            block[arm] = item
    for t in groups.values():
        match(t)
    ordered = {
        r: [groups[f"{r}-{i}"] for i in range(1, 4) if f"{r}-{i}" in groups]
        for r in (*RATES, "burst")
    }
    out = dict(
        engine=engine,
        sources=meta,
        rates={r: paired_summary(v) for r, v in ordered.items() if v},
        arms={k: {a: c["summary"] for a, c in b.items()} for k, b in groups.items()},
    )
    if all(len(ordered[r]) == 3 for r in RATES):
        out["main"] = main_effect([ordered[r] for r in RATES])
    elif not partial:
        raise ValueError("primary design incomplete")
    if "long" in groups:
        out["long"] = paired_summary([groups["long"]])
        out["long_sensitivity"] = sensitivity([groups["long"]])
    checks = pressure_checks(groups)
    if checks:
        out["pressure_checks"] = checks
    natural = {k: v for k, v in groups.items() if k.startswith("swe-")}
    if natural:
        out["natural"] = {}
        for label, block in natural.items():
            aligned = list(zip(*(block[a]["rows"] for a in ARMS), strict=True))
            shifts = {
                key: sum(len({r[key] for r in trio}) != 1 for trio in aligned)
                for key in ("response", "output", "kind", "finish")
            }
            out["natural"][label] = dict(
                differing=shifts,
                matched=len(aligned),
                all_text_direct=sum(
                    all(r["kind"] == "content" for r in trio)
                    for trio in aligned
                    if trio[0]["trigger"] != "auto"
                ),
                paired=paired_summary([block]),
            )
        if all("swe-" + str(i) in natural for i in (1, 2, 3)):
            out["natural_burst"] = paired_summary(
                [natural[f"swe-{i}"] for i in (1, 2, 3)]
            )
        keys = ("swe-ref", "swe-ref2", "swe-ref3")
        if all(k in natural for k in keys):
            out["natural_reference"] = paired_summary([natural[k] for k in keys])
        short = [f"swe-fast-{i}" for i in (1, 2, 3)]
        if all(k in natural for k in short):
            for i, k in enumerate(short, 1):
                for a in ARMS:
                    x, y = natural[k][a], natural[f"swe-{i}"][a]
                    require(
                        inputs(x) == inputs(y)
                        and all(
                            x["summary"][p] == y["summary"][p]
                            for p in (
                                "slot",
                                "seed",
                                "slots",
                                "actor_mib",
                                "capacity",
                                "offsets",
                            )
                        )
                        and x["summary"]["short_timeout"]
                        and not y["summary"]["short_timeout"],
                        "history timing comparison",
                    )
            out["natural_short_timeout"] = paired_summary([natural[k] for k in short])
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "direct.csv").open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(
            ["case", "session", "turn", "trigger", "input"]
            + [
                f"{a}_{name}"
                for a in ARMS
                for name in (
                    "output",
                    "kind",
                    "ttft_s",
                    "turn_s",
                    "admission_ms",
                    "to_dispatch_s",
                    "router_s",
                    "upstream_s",
                )
            ]
        )
        for name in sorted(groups):
            for rows in zip(*(groups[name][a]["rows"] for a in ARMS), strict=True):
                x = rows[0]
                if x["trigger"] == "auto":
                    continue
                writer.writerow(
                    [
                        name,
                        x["session"],
                        x["turn"],
                        x["trigger"],
                        x["prompt"],
                    ]
                    + [
                        "" if r[k] is None else r[k] if k == "kind" else round(r[k], 6)
                        for r in rows
                        for k in (
                            "output",
                            "kind",
                            "ttft",
                            "turn_s",
                            "gate_ms",
                            "to_dispatch",
                            "router_s",
                            "upstream_s",
                        )
                    ]
                )
    out["direct_sha256"] = sha256((folder / "direct.csv").read_bytes()).hexdigest()
    save(folder / "analysis.json", out)
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, nargs="+")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--partial", action="store_true")
    options = parser.parse_args()
    report = render(options.inputs, options.out, options.partial)
    print(
        "Paired blocks",
        len(report["arms"]),
        "primary design complete",
        bool(report.get("main")),
    )
