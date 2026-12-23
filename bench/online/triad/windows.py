"""A user-disjoint two-turn test and a short, independent calibration replay."""

import json
import math
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path
from bench.online.triad.panel import describe, REFERENCE


def windows(x, horizon):
    if x["harness"] != "claude" or x["mixed"] or x["overlap"]:
        return
    begin = 0
    for t, (n, _) in enumerate(x["turns"][:-1]):
        end = begin + n + x["turns"][t + 1][0]
        idx = slice(begin, end)
        left = begin
        begin += n
        span = x["end"][end - 1] - x["arrival"][left]
        if not (
            0 < span <= horizon
            and x["gaps_ms"][t] >= 0
            and 2048
            <= min(x["prompts"][idx])
            <= max(x["prompts"][idx])
            <= 131072 - 6400
            and max(x["outputs"][idx]) <= 6400
            and all(x["arrival"][k] >= x["end"][k - 1] for k in range(left + 1, end))
        ):
            continue
        last = total = 0
        for a, b in sorted(s for batch in x["call_rpc"][idx] for s in batch):
            total += max(0, b - max(last, a))
            last = max(last, b)
        yield dict(
            session=x["session"],
            contributor=x["contributor"],
            range=[left, end],
            turns=x["turns"][t : t + 2],
            prompts=x["prompts"][idx],
            outputs=x["outputs"][idx],
            tool_union_ms=total,
            span_ms=span,
            gaps_ms=[x["gaps_ms"][t]],
            tool_errors=0,
        )


def sample(data, excluded, count, horizon, seed):
    choices = defaultdict(list)
    for x in data["features"]:
        if x["session"] not in excluded:
            for w in windows(x, horizon):
                choices[x["session"]].append(w)
    rng = random.Random(seed)
    best = None
    for i in range(4096):
        panel = [rng.choice(choices[k]) for k in rng.sample(sorted(choices), count)]
        total = sum(x["tool_union_ms"] for x in panel)
        if not total or 5 * max(x["tool_union_ms"] for x in panel) > total:
            continue
        counts = Counter(x["contributor"] for x in panel)
        if max(counts.values()) > count * 0.55:
            continue
        profile = describe(panel)
        if profile["largest_session_call_share"] > 0.20:
            continue
        loss = sum(
            abs(math.log(max(1e-6, profile[k]) / v))
            for k, v in REFERENCE.items()
            if k != "turns_p50"
        )
        if not best or loss < best[0]:
            best = loss, i, panel
    if not best:
        raise ValueError("no balanced two-turn sample")
    loss, draw, panel = best
    records = [
        {k: x[k] for k in ("session", "contributor", "range", "span_ms")} for x in panel
    ]
    return dict(
        records=records,
        source_sha256=data["source"],
        split=data["split"],
        horizon_ms=horizon,
        seed=seed,
        draw=draw,
        loss=loss,
        eligible_sessions=len(choices),
        eligible_windows=sum(map(len, choices.values())),
        sessions=data["sessions"],
    )


if __name__ == "__main__":
    train, val, core = (json.loads(Path(x).read_bytes()) for x in sys.argv[1:])
    calibration = sample(
        train, {x["session"] for x in core["records"]}, 16, 120000, 9031
    )
    validation = sample(val, set(), 24, 240000, 9032)
    print(
        json.dumps(
            dict(pilot=calibration, validation=validation), sort_keys=True, indent=2
        )
    )
