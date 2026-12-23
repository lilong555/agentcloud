"""Predeclared paired blocks. The only input from execution is the B0 pilot duration."""

from bench.online.triad.plan import ARMS
from random import Random
import json
from pathlib import Path
import sys


def build(reference):
    if type(reference) is not int or reference <= 0:
        raise ValueError("invalid B0 reference interval")
    # Rows of a Latin square place each policy first, middle and last once per rate.
    # Interleave the rates across Runner allocations.
    rng = Random(12041)
    orders = {}
    for label in ("half", "medium", "ref", "burst"):
        order = list(ARMS)
        if label in ("medium", "burst"):
            order.reverse()
        # Alternate the orientation across rates to balance adjacent transitions.
        offset = rng.randrange(3)
        order = order[offset:] + order[:offset]
        orders[label] = [order[i:] + order[:i] for i in range(3)]
    cases = {}
    rates = {"half": 0.5, "medium": 0.8, "ref": 1.0, "burst": None}
    for i in range(3):
        for k, key in enumerate(("ref", "medium", "half", "burst")):
            seed = 7301 + 3 * k + i
            dt = reference / rates[key] if rates[key] else 3.0
            cases[f"{key}-{i + 1}"] = [
                ["validation", seed, dt, arm, 24] for arm in orders[key][i]
            ]
    # A full session is much longer than a double turn. Keep the same 24
    # sources and external clock, rather than compressing any return.
    for arm in ARMS:
        cases["long-" + arm.lower()] = [["core", 7301, float(reference), arm, 24]]
    return cases


def freeze(verified):
    row = verified["results"][0]["summary"]
    if not (
        row["cohort"] == "pilot"
        and row["arm"] == "B0"
        and row["models"] == 94
        and row["service"]["status"] == "counts_matched"
        and row["count"] == 16
    ):
        raise ValueError("missing qualified calibration")
    step = round(row["elapsed"] / 16)
    return dict(
        pilot_run=row["run"],
        elapsed=row["elapsed"],
        reference_step=step,
        cases=build(step),
    )


if __name__ == "__main__":
    print(
        json.dumps(
            freeze(json.loads(Path(sys.argv[1]).read_bytes())), indent=2, sort_keys=True
        )
    )
