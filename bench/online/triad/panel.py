"""Select a development workload using only pre-service trace characteristics."""

import json
import random
import sys
import math
from collections import Counter
from statistics import mean

SEED = 7301
DRAWS = 4096
# Development quotas over whole sessions. They are a design choice, not a population estimate.
BUCKETS = [(19, 10**7, 1), (8, 18, 4), (4, 7, 3), (3, 3, 5), (2, 2, 5), (1, 1, 6)]
REFERENCE = {
    "turns_p50": 3,
    "calls_p50": 3,
    "calls_p90": 16,
    "tools_p50": 3,
    "tools_p90": 23,
    "prompt_p50": 61000,
    "output_p50": 179,
    "llm_only_fraction": 0.202,
    "auto_fraction": 0.86,
}


def describe(rows):
    def stats(key, values):
        seq = sorted(values)
        return {
            key + "_p50": seq[math.ceil(len(seq) * 0.5) - 1],
            key + "_p90": seq[math.ceil(len(seq) * 0.9) - 1],
        }

    turns = [t for s in rows for t in s["turns"]]
    prompts = [v for r in rows for v in r["prompts"]]
    outputs = [v for r in rows for v in r["outputs"]]
    gaps = [g for r in rows for g in r["gaps_ms"]]
    calls = [c for c, _ in turns]
    tools = [n for _, n in turns]
    assert len(gaps) + len(rows) == len(turns) and sum(calls) == len(prompts) == len(
        outputs
    )
    return dict(
        sessions=len(rows),
        contributors=len(set(s["contributor"] for s in rows)),
        turns=len(turns),
        calls=sum(calls),
        tools=sum(tools),
        tool_errors=sum(x["tool_errors"] for x in rows),
        **stats("turns", [len(x["turns"]) for x in rows]),
        **stats("calls", calls),
        **stats("tools", tools),
        **stats("prompt", prompts),
        **stats("output", outputs),
        **stats("return_ms", gaps),
        max_return_ms=max(gaps),
        calls_per_turn=mean(calls),
        return_bins_ms=[
            sum(lo <= g < hi for g in gaps)
            for lo, hi in [
                (0, 30000),
                (30000, 300000),
                (300000, 1800000),
                (1800000, math.inf),
            ]
        ],
        llm_only_fraction=turns.count([1, 0]) / len(turns),
        auto_fraction=1 - len(turns) / len(prompts),
        total_prompt=sum(prompts),
        total_output=sum(outputs),
        max_output=max(outputs),
        above_192=sum(x > 192 for x in outputs),
        max_context=max(p + o for p, o in zip(prompts, outputs)),
        largest_session_call_share=max(len(r["prompts"]) for r in rows) / len(prompts),
    )


def select(data):
    rng = random.Random(SEED)
    selected = []
    others = Counter()
    f = data["features"]
    for x in f:
        if x["harness"] != "claude":
            others["separate_provider"] += 1
        elif x["span_ms"] > 3600000:
            others["over_one_hour"] += 1
        elif x["mixed"] or x["overlap"] or any(g < 0 for g in x["gaps_ms"]):
            others["mixed_or_overlapping_triggers"] += 1
        else:
            selected.append(x)
    pools = [
        ([x for x in selected if lo <= len(x["turns"]) <= hi], n)
        for lo, hi, n in BUCKETS
    ]
    best = None
    for j in range(DRAWS):
        cand = []
        used = Counter()
        for pool, n in pools:
            for x in rng.sample(pool, len(pool)):
                u = x["contributor"]
                if used[u] >= 2:
                    continue
                cand.append(x)
                used[u] += 1
                n -= 1
                if n == 0:
                    break
            if n:
                break
        if len(cand) != 24:
            continue
        union = [r["tool_union_ms"] for r in cand]
        if not sum(union) or max(union) / sum(union) > 0.2:
            continue
        profile = describe(cand)
        profile["largest_tool_union_share"] = max(union) / sum(union)
        if profile["largest_session_call_share"] > 0.2:
            continue
        loss = sum(
            abs(math.log(max(profile[k], 1e-6) / v)) for k, v in REFERENCE.items()
        )
        if not best or loss < best[0]:
            best = (loss, j, cand, profile)
    if not best:
        raise ValueError("no complete sample")
    loss, j, cand, profile = best
    chosen = []
    for x in sorted(cand, key=lambda s: s["session"]):
        chosen.append(
            dict(
                session=x["session"],
                contributor=x["contributor"],
                turns=len(x["turns"]),
                llm_calls=len(x["prompts"]),
                tools=sum(t for c, t in x["turns"]),
                span_ms=x["span_ms"],
            )
        )
    seqs = []
    for seed in (7301, 7302, 7303):
        ids = list(range(len(chosen)))
        prng = random.Random(seed)
        prng.shuffle(ids)
        spacings = [prng.expovariate(1) for _ in ids[1:]]
        # Dimensionless interarrival gaps, tied to no source wall-clock or arm.
        a = [0]
        for z in spacings:
            a.append(a[-1] + z / mean(spacings))
        seqs.append(
            dict(
                seed=seed,
                session_indices=ids,
                offsets_in_mean_interarrivals=[round(z, 9) for z in a],
            )
        )
    return dict(
        scope="development_profile_only",
        source_sha256=data["source"],
        split=data["split"],
        harness="claude",
        seed=SEED,
        total=data["sessions"],
        initial_exclusions=data["exclusions"],
        first_screen=len(f),
        separate_cohorts=others,
        eligible=len(selected),
        sampled=24,
        quotas=BUCKETS,
        candidates=DRAWS,
        draw=j,
        absolute_log_error_sum=loss,
        reference=REFERENCE,
        profile=profile,
        records=chosen,
        controlled_arrivals=seqs,
    )


if __name__ == "__main__":
    data = json.load(sys.stdin)
    print(json.dumps(select(data), sort_keys=True, indent=2))
