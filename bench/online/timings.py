"""Verify the public timing projection from the frozen development archive."""

from pathlib import Path
import json
import hashlib
import subprocess
import sys

DIGESTS = {
    "": "e919b184e59cbe2b1825d020909fca407d3db158589adb80a2a535d42bf742ae",
    ".tags": "c0ce0a8deca46c1cca8f94427339e13d08b3eeb557d43538031f77f46a2281b4",
}


def load(archive, suffix):
    name = "inputs/claude_development" + suffix + ".json"
    blob = subprocess.check_output(["tar", "--zstd", "-xOf", str(archive), name])
    if hashlib.sha256(blob).hexdigest() != DIGESTS[suffix]:
        raise ValueError("timing input changed")
    return json.loads(blob)


def development_gaps(archive):
    sessions = load(archive, "")
    tags = load(archive, ".tags")
    for i, (session, tag) in enumerate(zip(sessions, tags, strict=True)):
        if tag["id"] != session["id"]:
            raise ValueError("mismatched sources")
        yield i, [(j, session["calls"][j - 1]["gap_ns"]) for j in tag["direct"][1:]]


def select(archive):
    rows = []
    for i, gaps in development_gaps(archive):
        for j, gap in gaps[:3]:
            if 35_000_000_000 <= gap <= 40_000_000_000:
                rows.append([i, j, gap])
                break
    return rows[:3]


def short_returns(archive):
    # Request gaps are a screening proxy. Actual epoch boundaries require live receipts.
    gaps = [row for _, row in development_gaps(archive)]
    counts = [
        sum(0 < x < 30_000_000_000 <= y for (_, x), (_, y) in zip(row, row[1:]))
        for row in gaps
    ]
    return dict(
        sessions=len(gaps),
        transitions=sum(max(0, len(row) - 1) for row in gaps),
        short_then_long=sum(counts),
        sessions_with_pattern=sum(n > 0 for n in counts),
    )


if __name__ == "__main__":
    operation = short_returns if sys.argv[2:] == ["--short-returns"] else select
    print(json.dumps(operation(Path(sys.argv[1]))))
