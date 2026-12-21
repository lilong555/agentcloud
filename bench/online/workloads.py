"""Frozen workload profiles for the online I/C/J comparison. No generated arrivals inside turns."""

import gzip
import hashlib
import json
import math
from pathlib import Path
from functools import lru_cache
import urllib.request

from bench.online.corpus import timeline, request_id, TOOLS, sha, text

HUMAN_REV = "b9453e8f1865df0a0057a1383767caa400acfbcf"
HUMAN_SHA = "b796127e635a67f93fb35c04f4cb03cf06f38c8072ee7cee8833d7bee06979ef"
HUMAN_FILE = Path("artifacts/varied/HumanEval.jsonl.gz")
HUMAN_URL = f"https://raw.githubusercontent.com/openai/human-eval/{HUMAN_REV}/data/HumanEval.jsonl.gz"
# TraceLab Claude development: row, direct request ordinal, gap in ms.
SHORT = ((13, 5, 5414), (4, 4, 5641), (0, 10, 14216), (2, 3, 14401))
LONG = ((3, 7, 54138), (16, 14, 63560), (12, 10, 74862), (9, 5, 92075))
MIX = (SHORT[0], LONG[1], SHORT[2], LONG[3], (17, 3, 26116), (23, 11, 43312))
FIXED = ("5b80fdc027c8", "406e455fc4dd", "f1c226e84ad1", "ab7bd4e7b2bb")
COUNTS = json.loads(Path(__file__).with_name("varied_counts.json").read_text())


def case(gaps, orders, *, step_ms=50, mib=16, recorded=False):
    return dict(
        panel=[
            [FIXED[i] if recorded else f"he-{i}", a, b, c * 1_000_000]
            for i, (a, b, c) in enumerate(gaps)
        ],
        orders=list(orders),
        step_ms=step_ms,
        memory_mib=mib,
        limit=64 if recorded else 384,
        kind="recorded" if recorded else "humaneval",
    )


CASES = {
    "fit": case(SHORT[:2], ("ICJ", "JCI")),
    "short": case(SHORT, ("CJI", "IJC")),
    "long": case(LONG, ("JIC", "CIJ")),
    "spread": case(LONG, ("ICJ",), step_ms=12000),
    "memory": case(SHORT, ("CJI",), mib=64),
    "mixed": case(MIX, ("JIC",)),
    "workflow": case(MIX[:4], ("ICJ",), recorded=True),
}


@lru_cache(maxsize=1)
def problems():
    raw = HUMAN_FILE.read_bytes()
    if hashlib.sha256(raw).hexdigest() != HUMAN_SHA:
        raise ValueError("unexpected HumanEval data")
    rows = {x["task_id"]: x for x in map(json.loads, gzip.decompress(raw).splitlines())}
    if len(rows) != 164:
        raise ValueError("expected full upstream data")
    return rows


def question(source, turn):
    number = int(source.removeprefix("he-")) + 6 * turn
    if not 0 <= number < 12:
        raise ValueError("unreviewed task")
    return problems()[f"HumanEval/{number}"]


def messages(source, turn):
    return [
        dict(
            role="system",
            content="Complete the Python function. Return only executable Python code, including the entire function definition and necessary typing imports. No markdown, examples or test calls.",
        ),
        dict(role="user", content=question(source, turn)["prompt"]),
    ]


def sequence(source):
    if source.startswith("he-"):
        for turn in (0, 1):
            yield turn, 0, messages(source, turn), [{"name": "check_answer"}]
    else:
        yield from timeline(source)


def digest(source, msgs):
    return (
        sha(text(dict(messages=msgs)).encode())
        if source.startswith("he-")
        else request_id(msgs)
    )


def check_answer(box, source, turn, answer):
    item = question(source, turn)
    if turn == 0:
        box.write_file(
            "actor_check.py", Path(__file__).with_name("actor_check.py").read_text()
        )
    box.write_file("question.json", text({k: item[k] for k in ("test", "entry_point")}))
    box.write_file("answer.py.txt", answer)
    if box.read_file("answer.py.txt") != answer:
        raise RuntimeError("answer did not persist")
    result = box._call("shell", command="python3 -I -B -S actor_check.py")
    if result["exit_code"] == 142 or result["exit_code"] == -14:
        return "timeout"
    status = result["stdout"].strip()
    if result["exit_code"] or status not in {"passed", "wrong", "invalid"}:
        raise RuntimeError(
            "answer checker execution failed: " + str(result["exit_code"])
        )
    return status


def generate_inputs():
    result = {}
    for i in range(6):
        for turn in (0, 1):
            body = dict(messages=messages(f"he-{i}", turn))
            result[sha(text(body).encode())] = body
    for source in FIXED:
        for _, _, msgs, _ in timeline(source):
            result[request_id(msgs)] = {"messages": msgs, "tools": TOOLS}
    return result


def check_gaps(archive):
    from bench.online.timings import development_gaps

    lookup = {(i, j): g for i, row in development_gaps(archive) for j, g in row}
    for config in CASES.values():
        for _, i, j, gap in config["panel"]:
            if lookup[i, j] != gap:
                raise ValueError((i, j, gap, lookup[i, j]))
    print(f"TraceLab timing verified across {len(CASES)} profiles")


def context_audit(archive):
    from bench.online.timings import load

    rows = load(archive, "")
    lengths = sorted(c["prompt"] for r in rows for c in r["calls"])
    actual = generate_inputs()
    return dict(
        tracelab_source_prompt=dict(
            sessions=len(rows),
            calls=len(lengths),
            quantiles={
                str(q): lengths[math.ceil(q * len(lengths) / 100) - 1]
                for q in (50, 90, 95, 99, 100)
            },
            calls_over={
                str(n): sum(x > n for x in lengths)
                for n in (32768, 65536, 131072, 262144, 524288, 1048576)
            },
        ),
        qwen_template_inputs={
            name: dict(
                distinct=len(keys),
                minimum=min(COUNTS[k] for k in keys),
                maximum=max(COUNTS[k] for k in keys),
                max_output=limit,
            )
            for name, limit, keys in [
                ("humaneval", 384, [k for k, v in actual.items() if "tools" not in v]),
                ("recorded", 64, [k for k, v in actual.items() if "tools" in v]),
            ]
        },
    )


if __name__ == "__main__":
    import sys

    if sys.argv[1:] == ["--fetch"]:
        HUMAN_FILE.parent.mkdir(parents=True, exist_ok=True)
        if not HUMAN_FILE.exists():
            with urllib.request.urlopen(HUMAN_URL, timeout=45) as response:
                raw = response.read(200000)
            if sha(raw) != HUMAN_SHA:
                raise ValueError("source digest")
            HUMAN_FILE.write_bytes(raw)
        if generate_inputs().keys() != COUNTS.keys():
            raise ValueError("prompt inventory mismatch")
        print(f"Verified {len(problems())} tasks and {len(COUNTS)} distinct prompts")
    elif sys.argv[1:2] == ["--contexts"]:
        print(json.dumps(context_audit(Path(sys.argv[2])), indent=2))
    elif len(sys.argv) > 1:
        check_gaps(Path(sys.argv[1]))
    else:
        print(text(generate_inputs()))
