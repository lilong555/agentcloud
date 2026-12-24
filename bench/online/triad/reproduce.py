"""Recompute the published comparisons using only the small files in the repository."""

import argparse
from collections import Counter, defaultdict
import csv
import itertools
import json
import math
from pathlib import Path
from statistics import fmean, stdev

from bench.online.live import require
from bench.online.triad import audit, compare, plan, population

DEFAULT = Path("docs/evidence/online-turn/triad-51308283549")
RATES = ("half", "medium", "ref")
CASES = {
    x: [f"{x}-{i}" for i in (1, 2, 3)]
    for x in (*RATES, "burst", "reverse", "fast", "two")
}
CASES["main"] = [k for x in RATES for k in CASES[x]]
CASES["long"] = ["long"]
CASES["swe-ref"] = ["swe-ref", "swe-ref2", "swe-ref3"]
CASES["swe-burst"] = ["swe-1", "swe-2", "swe-3"]
CASES["swe-fast"] = [f"swe-fast-{n}" for n in (1, 2, 3)]
TERMS = ("users_p95", "turns_p95", "windows_min", "users_mean")
ARMS = plan.ARMS


def number(value):
    if value == "":
        return None
    if value in {"True", "False"}:
        return value == "True"
    try:
        result = float(value)
    except ValueError:
        return value
    require(math.isfinite(result), "invalid number")
    return int(result) if result.is_integer() else result


def table(path):
    with path.open() as f:
        return [{k: number(v) for k, v in row.items()} for row in csv.DictReader(f)]


def near(x, y, eps=1.01e-6):
    require(abs(x - y) <= eps, f"mismatch {x} vs {y}")


def exact_interval(groups):
    """Enumerate all 3^9 ordered stratified draws as a check on the Monte Carlo CI."""
    require(
        len(groups) == 3 and all(len(g) == 3 for g in groups),
        "requires three balanced strata",
    )
    logs = [
        [sum(map(math.log, t)) for t in itertools.product(g, repeat=3)] for g in groups
    ]
    ratios = [math.exp(sum(x) / 9) for x in itertools.product(*logs)]
    return compare.interval(ratios)


def check_rows(case, block, observations):
    """Nearest ranks and wall times use published per-user clocks rounded to microseconds."""
    require(set(block) == set(ARMS) and bool(observations), "missing arm")
    require(
        len({(x["session"], x["turn"]) for x in observations}) == len(observations),
        "duplicate direct trigger",
    )
    for a, r in block.items():
        require(r["direct"] == len(observations), "direct denominator")
        first = [x for x in observations if x["turn"] == 0]
        require(
            len(first) == r["count"]
            and {x["session"] for x in first} == set(range(len(first))),
            "source coverage",
        )
        ttft = a + "_ttft_s"
        for label, values in (
            ("users", [x[ttft] for x in observations]),
            ("initial", [x[ttft] for x in first]),
            ("returning", [x[ttft] for x in observations if x["turn"]]),
            ("turns", [x[a + "_turn_s"] for x in observations]),
        ):
            stats = audit.stats(values)
            for metric in ("p50", "p95", "mean", "max"):
                near(stats[metric], r[label + "_" + metric])
        for x in observations:
            delay = x[a + "_admission_ms"]
            require(
                (x["trigger"] == ("return" if x["turn"] else "first"))
                and (delay is None) == (a == "B0")
                and 0 < x[ttft] <= x[a + "_turn_s"]
                and (delay or 0) <= 1000 * x[a + "_router_s"] + 2.001
                and x[a + "_to_dispatch_s"] + x[a + "_router_s"] + x[a + "_upstream_s"]
                <= x[ttft] + 0.000003,
                "invalid user timeline: " + case,
            )
        for k in ("to_dispatch_s", "router_s", "upstream_s"):
            near(
                fmean(x[a + "_" + k] for x in observations),
                r["direct_" + ("to_dispatch" if k == "to_dispatch_s" else k)],
            )
        near(
            sum(x[a + "_kind"] == "tool_arguments" for x in observations),
            r["direct_tools"],
        )
        if a != "B0":
            near(
                sum(x[a + "_admission_ms"] >= 100 for x in observations),
                r["direct_ge100"],
            )
        for k in (1, 2, 5, 10, 20, 30, 60, 120):
            observed = sum(x[ttft] <= k for x in observations)
            near(r[f"goodput_{k}"], 60 * observed / r["elapsed"])
        near(60 * r["count"] / r["elapsed"], r["windows_min"], 1e-10)
        near(r["business"] / r["elapsed"], r["calls_per_s"], 1e-10)
    if block["B0"]["cohort"] != "swe":
        require(
            len({(r["ordinary_prompt"], r["ordinary_output"]) for r in block.values()})
            == 1
            and all(len({x[a + "_output"] for a in ARMS}) == 1 for x in observations),
            "unequal fixed workload",
        )
    else:
        require(
            len({r["ordinary_prompt"] for r in block.values()}) == 1,
            "unequal input lengths",
        )


def check_long_returns(rows, triggers):
    expected = {
        (i, j, c[2])
        for i, s in enumerate(plan.load()["core"])
        for j, c in enumerate(s["calls"])
        if (c[2] or 0) > 600000
    }
    lookup = {(r["session"], r["turn"]): r for r in triggers}
    require(len(rows) == len(expected) * len(ARMS), "long return denominator")
    for a in ARMS:
        actual = {(r["session"], r["call"], r["gap_ms"]) for r in rows if r["arm"] == a}
        require(actual == expected, "missing or changed long return")
    for r in rows:
        a = r["arm"]
        require(
            (r["program_before"] is None) == (a == "B0")
            and (r["program_after"] is None) == (a == "B0")
            and (
                r["ram_match"] is True
                if r["resumed_in_turn"]
                else r["ram_match"] is None
            ),
            "inconsistent return evidence",
        )
        x = lookup[r["session"], r["turn"]]
        near(r["ttft_s"], x[a + "_ttft_s"])
        if a != "B0":
            near(r["admission_ms"], x[a + "_admission_ms"])


def read_tables(path, complete=True):
    sources = json.loads((path / "sources.json").read_bytes())
    stored = json.loads((path / "contrasts.json").read_bytes())
    pop = sources["population"]
    require(
        pop["workload"] == plan.DIGEST
        and pop["tokenizer_checks"] == 871
        and pop["tokenizer_sha256"] == population.TOKEN_CHECKS
        and sources["parity"]["differences"] == 0,
        "panel or plugin verification",
    )
    for name, cases in plan.load().items():
        require(pop["cohorts"][name] == population.profile(cases), "cohort " + name)
    require(
        audit.file_hash(path / "direct.csv") == sources["direct_sha256"],
        "changed direct observations",
    )
    direct = defaultdict(list)
    for x in table(path / "direct.csv"):
        direct[x["case"]].append(x)
    attempts = sources["attempts"]
    records = table(path / "batches.csv")
    require(len({a["run"] for a in attempts}) == len(attempts), "duplicate experiment")
    ordered = [(int(a["run"]), s) for a in attempts for s in plan.schedule(a["case"])]
    require(len(ordered) == len(records), "attempt count")
    require(
        sum(r["count"] + 1 for r in records) == sources["unique_first_blocks"],
        "cache domains",
    )
    aa = []
    blocks = defaultdict(dict)
    for (run, s), r in zip(ordered, records, strict=True):
        require(
            r["run"] == run and all(r[k] == v for k, v in s.items() if k != "offsets"),
            "assignment drift",
        )
        require(
            r["retire"] == r["count"]
            and r["business"] + r["retire"] == r["models"]
            and r["suspends"] == r["restores"] + r["count"]
            and r["coverage"] >= 0.98
            and r["service_gap_s"] <= 2
            and 0 <= r["apc_hits"] <= r["apc_queries"]
            and r["peak_sampled"] <= r["slots"],
            "resource ledger",
        )
        if s["case"] == "aa":
            aa.append(r)
        elif s["case"] != "pilot":
            name = "long" if s["case"].startswith("long-") else s["case"]
            require(r["arm"] not in blocks[name], "duplicate result")
            blocks[name][s["arm"]] = r
    require(set(direct) == set(blocks), "trigger coverage")
    if complete:
        expected = {
            k for name, values in CASES.items() if name != "swe-fast" for k in values
        }
        if set(blocks) & set(CASES["swe-fast"]):
            expected.update(CASES["swe-fast"])
        require(
            set(blocks) == expected and len(aa) == 9,
            "incomplete trial set",
        )
    for name, group in blocks.items():
        check_rows(name, group, direct[name])
    if "long" in blocks:
        check_long_returns(table(path / "returns.csv"), direct["long"])
    if aa:
        for metrics in stored["repeatability"]["repeats"].values():
            same = [x for x in aa if x["seed"] == metrics["seed"]]
            for k in TERMS:
                key = k.replace("_", ".", 1) if k != "windows_min" else k
                v = metrics["metrics"][key]
                x = [r[k] for r in same]
                require(x == v["values"] and len(x) == 3, "A/A observations")
                near(stdev(x) / fmean(x), v["cv"], 1e-10)
    totals = sources["independently_checked"]
    require(
        totals["batches"] == 3 * len(blocks)
        and totals["direct_triplets"] == sum(map(len, direct.values())),
        "matched workload",
    )
    for k, field in (
        ("ordinary", "business"),
        ("direct", "direct"),
        ("restores", "restores"),
    ):
        near(
            sum(r[field] for t in blocks.values() for r in t.values()),
            totals["counts"][k],
        )
    delays = table(path / "delays.csv")
    require(
        len({(d["case"], d["session"], d["call"]) for d in delays}) == len(delays),
        "duplicate delays",
    )
    for arm in ("B1", "J"):
        counts = Counter(x["case"] for x in delays if x[arm + "_gate_ms"] >= 100)
        for name, group in blocks.items():
            near(counts[name], group[arm]["admitted_ge100"])
    return dict(blocks), dict(direct), stored


def summarize(blocks):
    result = {}
    for profile, labels in CASES.items():
        if not all(x in blocks for x in labels):
            continue
        series = [blocks[k] for k in labels]
        values = {}
        for a in ARMS:
            rows = [t[a] for t in series]
            summary = {
                k: compare.geometric(r[k] for r in rows)
                for k in (
                    *TERMS,
                    "users_p50",
                    "initial_p95",
                    "returning_p95",
                    "calls_per_s",
                    "session_s_p95",
                    "active_s_mean",
                    "reserved_gb_s",
                )
            }
            for k in (
                "direct",
                "business",
                "restores",
                "retries",
                "late_first",
                "ordinary_prompt",
                "ordinary_output",
                "admitted_ge100",
                "direct_ge100",
                "idle_discount",
                "programs",
            ):
                summary[k] = sum(r[k] for r in rows) if rows[0][k] is not None else None
            values[a] = summary
        result[profile] = values
    return result


def checks(blocks, stored):
    results = {}
    for a, b in compare.COMPARISONS:
        name = a + "_vs_" + b
        raw = stored["main"]["contrasts"][name]["ratios"]
        results[name] = {}
        for field in TERMS:
            key = field.replace("_", ".", 1) if field != "windows_min" else field
            ratios = [
                [blocks[k][a][field] / blocks[k][b][field] for k in CASES[rate]]
                for rate in RATES
            ]
            all_ratios = [x for g in ratios for x in g]
            effect = compare.geometric(all_ratios)
            near(raw[key]["ratio"], effect, 1e-12)
            for x, y in zip(raw[key]["each"], all_ratios, strict=True):
                near(x, y, 1e-12)
            for x, y in zip(
                compare.strata_interval(ratios), raw[key]["batch_interval"], strict=True
            ):
                near(x, y, 1e-12)
            results[name][field] = dict(
                ratio=effect,
                bootstrap=raw[key]["batch_interval"],
                exact=exact_interval(ratios),
                differences=[
                    blocks[k][a][field] - blocks[k][b][field] for k in CASES["main"]
                ],
            )
    return results


def run(folder, complete=True):
    blocks, _, stored = read_tables(folder, complete)
    results = checks(blocks, stored)
    primary = results["J_vs_B1"]
    stable = (
        primary["users_p95"]["ratio"] <= 0.95
        and primary["users_p95"]["bootstrap"][1] < 1
        and primary["windows_min"]["ratio"] > 0.95
    )
    print(
        f"{len(blocks)} complete matched batches. Latency and throughput criteria met: {stable}"
    )
    for name, values in results.items():
        for field, row in values.items():
            rate = 100 * (row["ratio"] - 1)
            low, high = [100 * (v - 1) for v in row["bootstrap"]]
            exact = [round(100 * (v - 1), 3) for v in row["exact"]]
            print(
                f"{name:10s} {field:14s} {rate:+7.3f}% [{low:+.3f}, {high:+.3f}] exact {exact}"
            )
    print(
        "Profile    Arm  P50     P95     First   Return  Turn    Windows/min   Long gates"
    )
    for k, group in summarize(blocks).items():
        for a, r in group.items():
            print(
                f"{k:10} {a:3} {r['users_p50']:7.2f} {r['users_p95']:7.2f} "
                f"{r['initial_p95']:7.2f} {r['returning_p95']:7.2f} {r['turns_p95']:7.2f} "
                f"{r['windows_min']:10.4f}       {r['admitted_ge100']}"
            )
    return results


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path, nargs="?", default=DEFAULT)
    p.add_argument("--partial", action="store_true")
    args = p.parse_args()
    run(args.folder, not args.partial)
