"""Export only anonymous, fixed-work replay metadata from the selected records."""

from collections import Counter
import json
from pathlib import Path
import sys
from bench.online.triad.scan import SOURCE


def pack(spec, rows):
    assert spec["source_sha256"] == SOURCE and spec["split"] in {"train", "val"}
    sessions = []
    for i, rec in enumerate(spec["records"]):
        selected = [r for r in rows if r["session_index"] == i]
        assert (
            selected and selected[0]["direct"] and selected[0]["client_input_ms"] == 0
        )
        calls = []
        previous = None
        for j, r in enumerate(selected):
            assert r["call_index"] == j and 0 < r["output_tokens"] <= 6400
            assert 2048 <= r["input_tokens"] <= 124672
            if j:
                assert r["client_input_ms"] - previous == (r["user_gap_ms"] or 0)
            assert (
                r["turn_index"] == sum(1 for a in selected[: j + 1] if a["direct"]) - 1
            )
            last = r["last_output_ms"]
            tools = [
                [t["emitted_ms"] - last, t["result_ms"] - last, int(t["error"])]
                for t in r["tool_rpc"]
            ]
            assert all(a <= b and a <= 0 for a, b, _ in tools)
            previous = last + max([0] + [t[1] for t in tools])
            calls.append(
                [
                    r["input_tokens"],
                    r["output_tokens"],
                    (r["user_gap_ms"] or 0) if r["direct"] else None,
                    tools,
                ]
            )
        sessions.append(
            dict(
                sid=rec["session"],
                user=rec["contributor"],
                source_range=rec.get("range", [0, len(calls)]),
                process_end_unknown=selected[0]["session_process_end_unknown"],
                calls=calls,
            )
        )
    assert len(rows) == sum(len(s["calls"]) for s in sessions)
    return sessions


def main(folder):
    windows = json.loads((folder / "windows.json").read_bytes())
    specs = dict(core=json.loads((folder / "core.json").read_bytes()), **windows)
    out = {}
    for name, spec in specs.items():
        rows = list(
            map(json.loads, (folder / (name + ".jsonl")).read_text().splitlines())
        )
        out[name] = pack(spec, rows)
        print(
            name,
            len(rows),
            sum(r["output_tokens"] for r in rows),
            sum(r["input_tokens"] for r in rows if not r["call_index"]),
            Counter(x["user"] for x in out[name]),
            file=sys.stderr,
        )
    assert not (
        {x["user"] for x in out["validation"]}
        & {x["user"] for x in out["core"] + out["pilot"]}
    )
    assert len({x["sid"] for v in out.values() for x in v}) == sum(
        map(len, out.values())
    )
    print(json.dumps(out, separators=(",", ":"), sort_keys=True))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
