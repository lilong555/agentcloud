"""Recompute long-context sensitivity and paired tail decomposition from native replay logs."""

import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import statistics as st

from bench.online.long_sessions import (
    CAPACITY,
    SEEDS,
    WIDTHS,
    NS,
    compare,
    digest,
    require,
    save,
)


def inspect(root):
    result = json.loads((root / "sensitivity.json").read_text())
    plan = result["plan"]
    require(
        plan["capacity"] == CAPACITY and tuple(plan["widths"]) == WIDTHS,
        "pressure grid",
    )
    require(
        [(r["seed"], r["width"]) for r in result["rows"]]
        == [(s, n) for s in SEEDS for n in WIDTHS],
        "incomplete replay",
    )
    groups = defaultdict(lambda: dict(D={}, E={}))
    pairs = []
    for row in result["rows"]:
        seed, w = row["seed"], row["width"]
        tags = json.loads((root / f"tags-{seed}.json").read_text())
        meta = plan["panels"][str(seed)]
        require(len(tags) == meta["users"] == 24, "population")
        snapshots = {}
        for arm in "DE":
            path = root / f"replay-{seed}-{w}-{arm}.json.gz"
            data = json.loads(gzip.decompress(path.read_bytes()))
            steps = data.pop("steps")
            require(
                data == row["arms"][arm]
                and len(steps) == meta["calls"] == data["completed"],
                "model conservation",
            )
            require(
                data["parked"] == (meta["text_boundaries"] if arm == "E" else 0),
                "wrong state population",
            )
            direct = {}
            calls = {}
            gaps = {}
            for r in steps:
                i, j = r["chain"], r["turn"]
                require(
                    (i, j) not in calls
                    and r["arrival"] <= r["sent"] <= r["first"] <= r["done"],
                    "event order",
                )
                gap = (r["arrival"] - gaps[i]) if j else None
                calls[i, j] = (r["prompt"], r["output"], gap)
                gaps[i] = r["done"]
                if j in tags[i]:
                    direct[seed, i, j] = dict(
                        admission=(r["sent"] - r["arrival"]) / NS,
                        ttft=(r["first"] - r["arrival"]) / NS,
                        engine=(r["first"] - r["sent"]) / NS,
                    )
            require(len(direct) == meta["direct"], "direct count")
            snapshots[arm] = (calls, direct)
            groups[w][arm].update(direct)
        require(snapshots["D"][0] == snapshots["E"][0], "work changed")
        check = compare(snapshots["D"][1], snapshots["E"][1])
        require(all(row[k] == v for k, v in check.items()), "paired receipt mismatch")
        pairs.append(
            dict(
                seed=seed,
                width=w,
                n=check["n"],
                d95=check["ttft"]["d95"],
                e95=check["ttft"]["e95"],
                joint_improved=check["joint_improved"],
                joint_regressed=check["joint_regressed"],
            )
        )
    aggregate = []
    for width, groups_by_arm in sorted(groups.items()):
        d, e = groups_by_arm["D"], groups_by_arm["E"]
        stats = compare(d, e)
        stats["missed_transfer"] = sum(
            d[k]["admission"] - e[k]["admission"] >= 1
            and d[k]["ttft"] - e[k]["ttft"] < 1
            for k in d
        )
        stats["first_n"] = sum(not k[-1] for k in d)
        for part, is_first in (("initial", True), ("return", False)):
            subset = [
                {k: v for k, v in data.items() if (k[-1] == 0) == is_first}
                for data in (d, e)
            ]
            stats[part] = compare(*subset)
        for arm, values in groups_by_arm.items():
            stats[arm + "_mean_engine"] = st.mean(r["engine"] for r in values.values())
            stats[arm + "_engine95"] = sorted(r["engine"] for r in values.values())[
                (95 * len(values) - 1) // 100
            ]
            stats[arm + "_queued"] = sum(r["admission"] >= 0.1 for r in values.values())
            stats[arm + "_forced"] = sum(
                r["arms"][arm]["forced"] for r in result["rows"] if r["width"] == width
            )
            stats[arm + "_preemptions"] = sum(
                r["arms"][arm]["preemptions"]
                for r in result["rows"]
                if r["width"] == width
            )
            stats[arm + "_elapsed_s"] = (
                sum(
                    r["arms"][arm]["duration"]
                    for r in result["rows"]
                    if r["width"] == width
                )
                / NS
            )
        stats["p95_seed_wins"] = sum(
            r["d95"] > r["e95"] for r in pairs if r["width"] == width
        )
        stats["p95_seed_losses"] = sum(
            r["d95"] < r["e95"] for r in pairs if r["width"] == width
        )
        aggregate.append(dict(width=width, **stats))
    return dict(
        aggregate=aggregate,
        pairs=pairs,
        plan=plan,
        binary_sha256=result["binary_sha256"],
    )


def summarize(root, repeat):
    data = inspect(root)
    if repeat:
        other = inspect(repeat)
        require(
            data["plan"] == other["plan"]
            and data["binary_sha256"] == other["binary_sha256"],
            "rerun identity",
        )
        files = [p.name for p in root.glob("replay-*.json.gz")]
        data["repeat_identical"] = sum(
            digest(root / name) == digest(repeat / name) for name in files
        )
        data["repeat_total"] = len(files)
        data["repeat_summary_equal"] = data["aggregate"] == other["aggregate"]
        if not data["repeat_summary_equal"]:
            data["repeat_aggregate"] = other["aggregate"]
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("--repeat", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    data = summarize(args.root, args.repeat)
    save(args.out, data)
    for r in data["aggregate"]:
        print(
            r["width"],
            r["joint_improved"],
            r["joint_regressed"],
            round(r["ttft"]["d95"], 2),
            round(r["ttft"]["e95"], 2),
        )
