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


def select(archive):
    sessions = load(archive, "")
    tags = load(archive, ".tags")
    rows = []
    for i, (session, tag) in enumerate(zip(sessions, tags, strict=True)):
        if tag["id"] != session["id"]:
            raise ValueError("mismatched sources")
        for j in tag["direct"][1:4]:
            gap = session["calls"][j - 1]["gap_ns"]
            if 35_000_000_000 <= gap <= 40_000_000_000:
                rows.append([i, j, gap])
                break
    return rows[:3]


if __name__ == "__main__":
    print(json.dumps(select(Path(sys.argv[1]))))
