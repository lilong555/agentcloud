"""Deterministic, bounded code vocabulary for trace-sized Qwen4 chat requests.

The model host independently checks the token basis and the constructed prompts.
Only the request worker knows the recorded amount of decode work.
"""

from hashlib import sha256, shake_256
from functools import lru_cache
from pathlib import Path
import json

from bench.online.context_inputs import token_hash

PROTOCOL = "tracelab-triad"
ROOT = Path("artifacts/triad-input")
LIMIT = 6400
FINAL = 4
WORDS = "class def return while for in if else switch match case main string integer double sum assert count value number sort array list map data token queue code user node heap stack path file read write run job tool unit test call check input output print length key error result block work item row hash group object model memory limit start end time long short first last index next range table event wait cache add remove update delete open close save state request reset default load build debug log status response source window version batch type module server client size command make import control bool process".split()
IDS = [
    523,
    687,
    460,
    1345,
    364,
    303,
    413,
    745,
    3289,
    2353,
    1105,
    1822,
    886,
    7308,
    1923,
    2542,
    1992,
    1698,
    869,
    1324,
    3269,
    1287,
    1103,
    2336,
    795,
    3817,
    6951,
    1970,
    1156,
    2357,
    16853,
    5436,
    1752,
    999,
    1301,
    3165,
    1542,
    2531,
    5224,
    4821,
    1228,
    1562,
    1716,
    1879,
    2468,
    1133,
    2984,
    1328,
    1412,
    1067,
    2424,
    944,
    1455,
    2713,
    5010,
    1809,
    1576,
    1558,
    4779,
    3798,
    1151,
    809,
    854,
    1248,
    2716,
    1118,
    1483,
    1857,
    1727,
    2020,
    1898,
    1484,
    3655,
    6297,
    884,
    3921,
    2560,
    3572,
    1724,
    3160,
    3462,
    1528,
    1622,
    7345,
    1581,
    2706,
    1870,
    7156,
    1433,
    2552,
    1965,
    2450,
    3136,
    2243,
    6937,
    913,
    4536,
    3421,
    2849,
    1331,
    3108,
    1236,
    1120,
    2444,
    1744,
    1817,
]
HEADER = [
    248045,
    8678,
    198,
    24342,
    286,
    4879,
    369,
    716,
    310,
    974,
    13,
    248046,
    198,
    248045,
    846,
    198,
    44446,
    220,
]
RECORD = [198, 6269, 220]
END = [
    13,
    8984,
    264,
    47193,
    1103,
    314,
    12654,
    4821,
    6813,
    364,
    264,
    14733,
    3269,
    709,
    13,
    4980,
    440,
    220,
    16,
    13,
    14569,
    2980,
    279,
    3798,
    13,
    248046,
    198,
    248045,
    74455,
    198,
    248068,
    248069,
]
INSTRUCTION = ". Output a numbered list of Python unit tests for a stable sort function. Start with 1. Continue until the limit."
BASE = len(HEADER) + 20 + len(RECORD) + 6 + len(END)


def digits(s):
    return [15 + int(x) for x in s]


@lru_cache(maxsize=64)
def sequence(name):
    return shake_256(("triad1/" + name).encode("ascii")).digest(131072)


def render(namespace, name, index, n):
    if not (BASE <= n <= 131072 - LIMIT and 0 <= index < 10**6):
        raise ValueError("unrepresentable record")
    # Separate even repeat attempts and warmups in the first cache block.
    wid = "%020d" % (
        int(sha256(f"{namespace}/{name}".encode()).hexdigest(), 16) % 10**20
    )
    record = f"{index:06d}"
    code = sequence(name)[: n - BASE]
    ids = (
        HEADER
        + digits(wid)
        + [IDS[b % len(IDS)] for b in code]
        + RECORD
        + digits(record)
        + END
    )
    content = (
        "Workspace "
        + wid
        + "".join(" " + WORDS[b % len(WORDS)] for b in code)
        + "\nRecord "
        + record
        + INSTRUCTION
    )
    return ids, content


class Inventory:
    """Both processes use a read-only digest allowlist constructed before the trial."""

    def __init__(self):
        self.rows = json.loads((ROOT / "index.json").read_text())

    def __getitem__(self, key):
        row = self.rows[key]
        if "history" in row:
            from bench.online import flow_inputs

            return flow_inputs.ids_for(row["history"])
        tokens, _ = render(*row["args"])
        if token_hash(tokens) != key:
            raise ValueError("input drift")
        return tokens

    def resolve(self, tokens, limit):
        key = token_hash(tokens)
        row = self.rows[key]
        if "history" in row:
            from bench.online import flow_inputs

            if (
                limit != row["limit"]
                or limit != flow_inputs.LIMIT
                or self[key] != tokens
            ):
                raise ValueError("unreviewed coding history")
            return key, flow_inputs.body_for(row["history"]), None
        expected, content = render(*row["args"])
        if (
            tokens != expected
            or limit != row["limit"]
            or not 1 <= row["output"] <= limit
        ):
            raise ValueError("unreviewed workload")
        return key, {"messages": [dict(role="user", content=content)]}, row["output"]
