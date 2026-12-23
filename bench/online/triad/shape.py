"""Export per-call sizing/timing metadata and observed tool RPCs, without prompts or user IDs."""

import gzip
import json
import sys
import hashlib
from collections import defaultdict
from pathlib import Path


def emit(path, plan):
    from scripts.human_trace_timeline import (
        timestamp,
        opaque,
        tracelab,
        normalize,
        group_split,
    )

    order = {s["session"]: i for i, s in enumerate(plan["records"])}
    with open(path, "rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != plan["source_sha256"]:
            raise ValueError("source digest mismatch")
    history = defaultdict(list)
    with gzip.open(path, "rt") as f:
        for x in map(json.loads, f):
            if x["provider"] != "claude" or group_split(x["user"]) != plan["split"]:
                continue
            key = opaque("tracelab", x["user"], x["provider"], x["session_id"])
            if key in order:
                history[key].append(x)
    assert set(history) == set(order)
    for sid, i in order.items():
        data = sorted(history[sid], key=lambda r: r["round_index"])
        observed = normalize(tracelab(data))
        ref = plan["records"][i]
        if "range" in ref:
            data = data[slice(*ref["range"])]
        first = timestamp(data[0]["timing_events"][0]["timestamp"])

        def rel(t):
            return (timestamp(t) - first) // 1000000

        prev_end = None
        turn = -1
        for j, row in enumerate(data):
            events = row["timing_events"]
            tools = [
                dict(
                    emitted_ms=rel(t["emitted_at"]),
                    result_ms=rel(t["result_at"]),
                    error=bool(t.get("is_error")),
                )
                for t in row["tools"]
            ]
            end = max(
                [rel(e["timestamp"]) for e in events] + [t["result_ms"] for t in tools]
            )
            early = min(
                rel(e["timestamp"])
                for e in events
                if e["event_type"] in ("text", "reasoning", "tool_call")
            )
            last = max(
                rel(e["timestamp"])
                for e in events
                if e["event_type"] in ("text", "reasoning", "tool_call")
            )
            start = max(
                rel(e["timestamp"])
                for e in events
                if e["event_type"] in ("user_message", "tool_result")
                and rel(e["timestamp"]) <= early
            )
            direct = events[0]["event_type"] == "user_message"
            if direct:
                turn += 1
            gap = (
                rel(events[0]["timestamp"]) - prev_end
                if direct and prev_end is not None
                else None
            )
            assert turn >= 0 and (gap is None or gap >= 0)
            obj = dict(
                session_index=i,
                call_index=j,
                turn_index=turn,
                direct=direct,
                client_input_ms=start,
                last_output_ms=last,
                user_gap_ms=gap,
                input_tokens=row["input_tokens_total"],
                output_tokens=row["output_tokens"],
                reported_prefix_tokens=row.get("prefix_tokens"),
                tool_rpc=tools,
                session_process_end_unknown=observed["censoring"][
                    "process_end_unknown"
                ],
            )
            print(json.dumps(obj, sort_keys=True, separators=(",", ":")))
            prev_end = end


if __name__ == "__main__":
    sys.path.insert(0, str(Path.cwd()))
    emit(sys.argv[1], json.load(sys.stdin))
