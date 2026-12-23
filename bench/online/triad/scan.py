"""Inspect training metadata only. No prompt generation or model calls."""

from collections import Counter, defaultdict
import datetime
import math
import gzip
import hashlib
import json
import sys
from pathlib import Path
from functools import lru_cache

SOURCE = "11ce51ec0a25e3d1d95b025bca2f7d1647e47571eb7cc968acd5fc64d4b4fb65"
WINDOW = 131072


def opaque(*v):
    return hashlib.sha256(
        ("agentcloud-human-relative-v1/" + "/".join(map(str, v))).encode()
    ).hexdigest()[:24]


@lru_cache(None)
def split(u):
    bucket = int(opaque(22026, u), 16) % 100
    return "train" if bucket < 60 else "val" if bucket < 80 else "holdout"


def ms(x):
    if x:
        return round(
            1000 * datetime.datetime.fromisoformat(x.replace("Z", "+00:00")).timestamp()
        )


def extract(row):
    ev = row["timing_events"]
    tools = row["tools"]
    spans = [(ms(t["emitted_at"]), ms(t["result_at"])) for t in tools]
    seq = [(t["event_type"], ms(t["timestamp"])) for t in ev]
    users = [time for k, time in seq if k == "user_message"]
    outs = [
        time
        for k, time in seq
        if k in {"text", "tool_call", "reasoning"} and time is not None
    ]
    ins = [
        time
        for k, time in seq
        if k in {"user_message", "tool_result"}
        and time is not None
        and outs
        and time <= min(outs)
    ]
    bad = (
        not (ins and outs)
        or any(t is None for k, t in seq)
        or any(a is None or b is None or b < a for a, b in spans)
    )
    return dict(
        index=row["round_index"],
        n=row["input_tokens_total"],
        o=row["output_tokens"],
        trigger=seq[0][0] if seq else "unknown",
        tools=len(tools),
        events=len(users),
        errors=sum(bool(t.get("is_error")) for t in tools),
        start=max(ins, default=None),
        first=seq[0][1] if seq else None,
        end=max(outs, default=None),
        finish=max(
            [t for k, t in seq if t is not None]
            + [b for a, b in spans if b is not None],
            default=None,
        ),
        spans=spans,
        reversal=not bad and any(a[1] > b[1] for a, b in zip(seq, seq[1:])),
        bad=bad,
    )


def scan(p, partition="train"):
    if partition not in ("train", "val"):
        raise ValueError("unsupported split")
    with open(p, "rb") as f:
        h = hashlib.sha256()
        for b in iter(lambda: f.read(2**20), b""):
            h.update(b)
    if h.hexdigest() != SOURCE:
        raise ValueError("unexpected source")
    groups = defaultdict(list)
    with gzip.open(p, "rt") as stream:
        for row in map(json.loads, stream):
            u = row["user"]
            if split(u) == partition:
                key = (
                    row["provider"],
                    opaque("tracelab-user", u),
                    opaque("tracelab", u, row["provider"], row["session_id"]),
                )
                groups[key].append(extract(row))
    if partition == "train" and len(groups) != 3132:
        raise ValueError("unexpected train split")
    counts = Counter()
    features = []
    for (provider, u, sid), steps in sorted(groups.items()):
        steps.sort(key=lambda x: x["index"])
        if any(
            type(r["n"]) is not int
            or r["n"] <= 0
            or type(r["o"]) is not int
            or r["o"] <= 0
            for r in steps
        ):
            counts["token_missing_or_nonpositive"] += 1
            continue
        if any(r["n"] + r["o"] > WINDOW for r in steps):
            counts["outside_model_window"] += 1
            continue
        if steps[0]["trigger"] != "user_message" or any(r["bad"] for r in steps):
            counts["missing_boundary_or_invalid_time"] += 1
            continue
        if len(set(r["index"] for r in steps)) != len(steps) or any(
            b["index"] != a["index"] + 1 for a, b in zip(steps, steps[1:])
        ):
            counts["nonconsecutive_indices"] += 1
            continue
        if any(r["reversal"] for r in steps):
            counts["event_order_unresolved"] += 1
            continue
        total = 0
        last = -math.inf
        for left, right in sorted(slot for r in steps for slot in r["spans"]):
            total += max(0, right - max(left, last))
            last = max(right, last)
        turns = []
        gaps = []
        for j, r in enumerate(steps):
            if r["trigger"] == "user_message":
                turns.append([0, 0])
                if j:
                    gaps.append(r["first"] - steps[j - 1]["finish"])
            turns[-1][0] += 1
            turns[-1][1] += r["tools"]
        features.append(
            dict(
                session=sid,
                contributor=u,
                harness=provider,
                span_ms=max(r["finish"] for r in steps)
                - min(r["first"] for r in steps),
                tool_union_ms=total,
                turns=turns,
                gaps_ms=gaps,
                prompts=[r["n"] for r in steps],
                outputs=[r["o"] for r in steps],
                call_rpc=[r["spans"] for r in steps],
                arrival=[r["start"] for r in steps],
                end=[r["finish"] for r in steps],
                mixed=sum(
                    r["events"] != int(r["trigger"] == "user_message") for r in steps
                ),
                overlap=sum(b["start"] < a["end"] for a, b in zip(steps, steps[1:])),
                tool_errors=sum(r["errors"] for r in steps),
            )
        )
    if sum(counts.values()) + len(features) != len(groups):
        raise ValueError("bad totals")
    return dict(
        source=SOURCE,
        split=partition,
        sessions=len(groups),
        exclusions=counts,
        features=features,
    )


if __name__ == "__main__":
    print(json.dumps(scan(Path(sys.argv[1]), *sys.argv[2:]), separators=(",", ":")))
