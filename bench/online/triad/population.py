"""Audit source sizes, tool overlap and the work actually replayed for each split."""

import argparse
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

from bench.online.live import require, save
from bench.online.triad import plan, prompt, scan

TOKEN_CHECKS = "a588420b866de1025da068f11fbe78bfda02dca79730161dce7d3c917493052b"


def distribution(values):
    seq = sorted(values)
    require(bool(seq), "empty population")

    def rank(p):
        return seq[(len(seq) * p + 99) // 100 - 1]

    return dict(
        n=len(seq),
        p50=rank(50),
        p90=rank(90),
        p95=rank(95),
        p99=rank(99),
        maximum=seq[-1],
    )


def union(segments):
    last = None
    total = 0
    for a, b, _ in sorted(segments):
        require(a <= b and a <= 0, "unmapped tool offset")
        total += b - a if last is None else max(0, b - max(a, last))
        last = b if last is None else max(last, b)
    return total


def profile(cases):
    turns = []
    calls = [r for s in cases for r in s["calls"]]
    gaps = []
    rpc = []
    residual = []
    for source in cases:
        seen = 0
        allocated = duration = 0
        for n, d, g, tools in source["calls"]:
            if g is not None:
                if seen:
                    gaps.append(g)
                turns.append([0, 0])
                seen += 1
            require(seen and n + d <= 131072, "unusable history")
            turns[-1][0] += 1
            turns[-1][1] += len(tools)
            allocated += union(tools)
            duration += max([0] + [t[1] for t in tools])
        rpc.append(allocated)
        residual.append(duration)
    users = Counter(s["user"] for s in cases)
    tools = [u for r in calls for u in r[3]]
    require(
        len(turns) - len(cases) == len(gaps) and max(rpc) * 5 <= sum(rpc),
        "source denominator or concentration",
    )
    return dict(
        windows=len(cases),
        users=len(users),
        max_windows_per_user=max(users.values()),
        user_turns=len(turns),
        returns=len(gaps),
        calls=len(calls),
        total_prompt=sum(v[0] for v in calls),
        total_output=sum(v[1] for v in calls),
        turns=distribution(sum(r[2] is not None for r in x["calls"]) for x in cases),
        input=distribution(v[0] for v in calls),
        output=distribution(v[1] for v in calls),
        initial_input=distribution(x["calls"][0][0] for x in cases),
        gaps_ms=distribution(gaps),
        calls_per_turn=distribution(x[0] for x in turns),
        tools_per_turn=distribution(x[1] for x in turns),
        automatic_fraction=1 - len(turns) / len(calls),
        text_only_fraction=turns.count([1, 0]) / len(turns),
        tools=len(tools),
        overlapping_calls=sum(u[0] < 0 for u in tools),
        source_tool_errors=sum(u[2] for u in tools),
        censored_process_windows=sum(x["process_end_unknown"] for x in cases),
        source_rpc_union_ms=sum(rpc),
        observed_residual_ms=sum(residual),
        max_rpc_share=max(rpc) / sum(rpc),
        max_residual_share=max(residual) / sum(residual),
        residual_alert=[i for i, v in enumerate(residual) if v * 5 > sum(residual)],
        tool_batches=sum(bool(r[3]) for r in calls),
        long_gap_count=sum(g > 600000 for g in gaps),
    )


def verify_tokenizer(data, path):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == TOKEN_CHECKS, "changed tokenizer receipt")
    lines = iter(raw.decode().splitlines())
    expected = 0
    for key in sorted(data):
        for case in data[key]:
            for j, c in enumerate(case["calls"] + [[prompt.BASE]]):
                ids, _ = prompt.render("independent-tokenizer", case["sid"], j, c[0])
                require(
                    next(lines).split()
                    == [case["sid"], str(j), str(c[0]), prompt.token_hash(ids)],
                    "model host tokenizer failed",
                )
                expected += 1
    require(next(lines, None) is None and expected == 871, "token verification count")
    return expected


def selection(folder):
    """Public denominators without per-person or per-step source data."""

    def read(name):
        return json.loads((folder / (name + ".json")).read_bytes())

    summary = {}
    for name in ("train", "val"):
        raw = read(name)
        require(
            raw["source"] == scan.SOURCE
            and raw["sessions"]
            == len(raw["features"]) + sum(raw["exclusions"].values()),
            "split exclusions",
        )
        summary[name] = dict(
            total=raw["sessions"],
            exclusions=raw["exclusions"],
            eligible=len(raw["features"]),
        )
    for name, meta in dict(core=read("core"), **read("windows")).items():
        require(
            [r["session"] for r in meta["records"]]
            == [x["sid"] for x in plan.load()[name]],
            "selected sessions changed",
        )
        summary[name] = {
            k: v
            for k, v in meta.items()
            if k not in ("records", "controlled_arrivals", "profile")
        }
    return summary


def summarize(path, folder=None):
    data = plan.load()
    result = dict(
        source=scan.SOURCE,
        workload=plan.DIGEST,
        tokenizer_sha256=TOKEN_CHECKS,
        tokenizer_checks=verify_tokenizer(data, path),
        cohorts={k: profile(v) for k, v in data.items()},
    )
    if folder:
        result["selection"] = selection(folder)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("receipts", type=Path)
    p.add_argument("--selection", type=Path)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    save(args.out, summarize(args.receipts, args.selection))
