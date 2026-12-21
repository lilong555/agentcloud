"""Align global vLLM samples to the aggregate calls of each isolated trial."""

import argparse
import json
from pathlib import Path
from bench.online.live import save
from bench.online.audit import read


def counters(samples, start, end, trial):
    window = [r for r in samples if start <= r["at"] <= end]
    before = [r for r in samples if start - 2 <= r["at"] < start]
    after = [r for r in samples if end < r["at"] <= end + 2]
    if not window or not before or not after:
        return {"status": "unobserved"}
    first, last = before[-1], after[0]
    deltas = {
        k: last[k] - first[k]
        for k in sorted(first.keys() & last.keys())
        if "_total" in k
    }
    series = [first] + window + [last]
    gap = max(b["at"] - a["at"] for a, b in zip(series, series[1:]))
    actual = deltas.get("request_success_total_length", 0) + deltas.get(
        "request_success_total_stop", 0
    )
    matched = (
        actual == trial["models"]
        and deltas.get("request_success_total_length") == trial["length_stops"]
        and not any(
            v
            for k, v in deltas.items()
            if k.startswith("request_success_total_")
            and k not in {"request_success_total_length", "request_success_total_stop"}
        )
        and deltas.get("prompt_tokens_total") == trial["prompt"]
        and deltas.get("generation_tokens_total") == trial["output"]
        and gap <= 2
        and all(
            k in a and k in b and a[k] <= b[k]
            for k in deltas
            for a, b in zip(series, series[1:])
        )
    )
    maxima = {
        k: max(r[k] for r in window)
        for k in ("num_requests_running", "num_requests_waiting", "kv_cache_usage_perc")
        if all(k in r for r in window)
    }
    queried = deltas.get("prefix_cache_queries_total")
    return dict(
        status="counts_matched" if matched else "global_only",
        deltas=deltas,
        peak_sample=maxima,
        samples=len(window),
        sample_gap_s=gap,
        prefix_ratio=deltas["prefix_cache_hits_total"] / queried
        if matched
        and queried
        and 0 <= deltas.get("prefix_cache_hits_total", -1) <= queried
        else None,
    )


def summarize_service(root, path):
    data = [
        r for r in map(json.loads, path.read_text().splitlines()) if "error" not in r
    ]
    if any(a["at"] >= b["at"] for a, b in zip(data, data[1:])):
        raise ValueError("non-monotonic service samples")
    result = []
    for trial in read(root / "results.json"):
        folder = root / trial["folder"]
        if folder.resolve().parent != root.resolve():
            raise ValueError("trial path")
        tasks = [read(f) for f in folder.glob(folder.name + "-s*.json")]
        start = min(t["start"] for t in tasks)
        end = max(t["closed"] for t in tasks)
        result.append(
            dict(
                **({"profile": trial["profile"]} if "profile" in trial else {}),
                block=trial["block"],
                arm=trial["arm"],
                **counters(data, start, end, trial),
            )
        )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("metrics", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    save(args.out, summarize_service(args.artifact, args.metrics))
