"""Same-policy repeatability as an ancillary diagnostic, separate from the treatment."""

import argparse
import json
from itertools import combinations
from pathlib import Path
from statistics import mean, stdev

from bench.online.triad import compare, plan
from bench.online.live import require, save


def characterize(verified):
    require(verified["manifest"]["case"] == "aa", "expected A/A")
    groups = verified["results"]
    require(len(groups) == 9, "A/A denominator")
    series = {}
    seen = set()
    for i, label in enumerate(("ref", "half", "medium")):
        observations = groups[3 * i : 3 * i + 3]
        key = label + "-3"
        expected = next(r for r in plan.schedule(key) if r["arm"] == "B1")
        first = compare.inputs(observations[0])
        for arm in observations:
            summary = arm["summary"]
            require(
                all(
                    summary[k] == expected[k]
                    for k in (
                        "arm",
                        "cohort",
                        "mean_step",
                        "seed",
                        "offsets",
                        "slots",
                        "capacity",
                    )
                )
                and first == compare.inputs(arm)
                and seen.isdisjoint(arm["first_blocks"]),
                "unmatched repeats",
            )
            seen.update(arm["first_blocks"])
        results = {}
        for field in compare.KEYS:
            x = [compare.value(t["summary"], field) for t in observations]
            results[field] = dict(
                values=x,
                cv=stdev(x) / mean(x),
                span_ratio=max(x) / min(x),
                pair_absolute_symmetric_fraction=[
                    2 * abs(a - b) / (a + b) for a, b in combinations(x, 2)
                ],
            )
        series[key] = dict(
            seed=expected["seed"],
            metrics=results,
            delayed=[t["summary"]["admitted_ge100"] for t in observations],
            restores=[t["summary"]["restores"] for t in observations],
        )
    return dict(
        run=verified["manifest"]["run"],
        artifact=verified["receipts"],
        service=verified["metrics"],
        repeats=series,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("input", type=Path)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    save(args.out, characterize(json.loads(args.input.read_bytes())))
