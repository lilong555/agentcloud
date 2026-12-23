"""Independent nearest-rank, completion and paired arithmetic from raw Runner clocks."""

import argparse
from collections import Counter
import csv
import gzip
import json
from math import ceil, isclose, log, exp
from pathlib import Path
import statistics
import zipfile


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def metrics(requests):
    values = sorted(requests)
    n = len(values)
    return dict(
        n=n,
        p50=values[(n - 1) // 2],
        p95=values[ceil(n * 95 / 100) - 1],
        mean=statistics.fmean(values),
        max=values[-1],
    )


def recompute(archive):
    with (
        zipfile.ZipFile(archive / "receipts.zip") as z,
        gzip.open(archive / "service.jsonl.gz") as f,
    ):

        def read(path):
            return json.loads(z.read(path))

        service = [s for s in map(json.loads, f) if "error" not in s]
        for item in read("triad/results.json"):
            root = "triad/" + item["folder"] + "/"
            tasks = [
                read(k)
                for k in z.namelist()
                if k.startswith(root + "tt") and k.endswith(".json")
            ]
            check(len(tasks) == item["count"], "session count")
            tasks.sort(key=lambda t: t["index"])
            starts = min(t["start"] for t in tasks)
            ends = max(t["turns"][-1]["end"] for t in tasks)
            last = max(t["closed"] for t in tasks)
            elapsed = ends - starts
            calls = [r for t in tasks for r in t["requests"][:-1]]
            check(
                all(
                    t["requests"][-1]["terminal"]
                    and not any(x["terminal"] for x in t["requests"][:-1])
                    for t in tasks
                ),
                "retirement",
            )
            check(starts == item["first"] and ends == item["completed"], "timing")
            before = max(
                (s for s in service if s["at"] < starts), key=lambda x: x["at"]
            )
            after = min((s for s in service if s["at"] > last), key=lambda x: x["at"])
            for counter, field in [
                ("prompt_tokens_total", "prompt"),
                ("generation_tokens_total", "output"),
            ]:
                count = sum(r[field] for t in tasks for r in t["requests"])
                check(count == after[counter] - before[counter], "wrong work " + field)
            direct = []
            for t in tasks:
                for turn, u in enumerate(t["turns"]):
                    r = next(row for row in t["requests"] if row["turn"] == turn)
                    check(r["direct"] and r["arrived"] == u["arrival"], "wrong trigger")
                    direct.append(
                        dict(
                            session=t["index"],
                            turn=turn,
                            prompt=r["prompt"],
                            output=r["output"],
                            ttft_s=r["first"] - u["arrival"],
                            turn_s=u["end"] - u["arrival"],
                            admission_ms=r["admission_ms"],
                        )
                    )
            result = dict(
                users=metrics(x["ttft_s"] for x in direct),
                returns=metrics(x["ttft_s"] for x in direct if x["turn"]),
                initial=metrics(x["ttft_s"] for x in direct if not x["turn"]),
                turns=metrics(x["turn_s"] for x in direct),
                windows_min=60 * len(tasks) / elapsed,
                calls_per_s=len(calls) / elapsed,
                ordinary_output=sum(r["output"] for r in calls),
                ordinary_prompt=sum(r["prompt"] for r in calls),
                ordinary=len(calls),
                restores=sum(t["epoch"] - 1 for t in read(root + "sessions.json")),
                gate=sum((r["admission_ms"] or 0) >= 100 for r in calls)
                if item["arm"] != "B0"
                else None,
            )
            label = "long" if item["case"].startswith("long-") else item["case"]
            yield label, item["arm"], direct, result


def check_report(paths, output, primary=True):
    report = json.loads((output / "analysis.json").read_bytes())
    with (output / "direct.csv").open() as f:
        rows = list(csv.DictReader(f))
    by_key = {(r["case"], int(r["session"]), int(r["turn"])): r for r in rows}
    check(len(rows) == len(by_key), "duplicate CSV")
    all_rows = set()
    verified = {}
    totals = Counter()
    contrasts = {}
    for path in paths:
        for label, arm, requests, x in recompute(path):
            if label in ("pilot", "aa"):
                continue
            check((label, arm) not in verified, "duplicate Runner")
            verified[label, arm] = x
            summary = report["arms"][label][arm]
            for raw, key in (
                ("users", "users"),
                ("initial", "initial"),
                ("returns", "returning"),
                ("turns", "turns"),
            ):
                for k, v in x[raw].items():
                    check(
                        isclose(v, summary[key][k], abs_tol=1e-6),
                        "mismatch " + raw + "." + k,
                    )
            for k in (
                "windows_min",
                "calls_per_s",
                "ordinary_output",
                "ordinary_prompt",
                "restores",
            ):
                check(isclose(x[k], summary[k], abs_tol=1e-6), "mismatch " + k)
            check(x["gate"] == summary["admitted_ge100"], "gate")
            totals["ordinary"] += x["ordinary"]
            totals["direct"] += len(requests)
            totals["restores"] += x["restores"]
            for r in requests:
                key = (label, r["session"], r["turn"])
                row = by_key[key]
                check(
                    row["trigger"] == ("return" if r["turn"] else "first")
                    and int(row["input"]) == r["prompt"],
                    "CSV key",
                )
                for field in ("ttft_s", "turn_s", "output", "admission_ms"):
                    cell = row[f"{arm}_{field}"]
                    check(
                        cell == ""
                        if r[field] is None
                        else abs(float(cell) - r[field]) <= 0.000001,
                        "CSV value " + field,
                    )
                all_rows.add(key)
    check(set(by_key) == all_rows, "CSV denominator")
    check(len(verified) == 3 * len(report["arms"]), "arm denominator")
    if primary:
        for a, b in [("J", "B1"), ("J", "B0"), ("B1", "B0")]:
            values = []
            for prefix in ("ref", "half", "medium"):
                for n in (1, 2, 3):
                    label = f"{prefix}-{n}"
                    values.append(
                        log(verified[label, a]["users"]["p95"])
                        - log(verified[label, b]["users"]["p95"])
                    )
            ratio = exp(statistics.fmean(values))
            contrasts[a + "_vs_" + b] = ratio
            expected = report["main"]["contrasts"][a + "_vs_" + b]["ratios"][
                "users.p95"
            ]["ratio"]
            check(abs(ratio - expected) < 1e-10, "main ratio")
    return dict(
        counts=totals,
        direct_triplets=len(rows),
        batches=len(verified),
        contrast=contrasts,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("dirs", type=Path, nargs="+")
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--partial", action="store_true")
    args = p.parse_args()
    print(
        json.dumps(
            check_report(args.dirs, args.report, not args.partial),
            sort_keys=True,
            indent=2,
        )
    )
