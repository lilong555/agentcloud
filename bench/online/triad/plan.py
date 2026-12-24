"""Fixed input inventory, cache domains and external session arrivals."""

from hashlib import sha256
import json
from pathlib import Path
from random import Random
from statistics import mean

from bench.online import context_run
from bench.online.live import require, save
from bench.online.triad import prompt

SOURCE = Path(__file__).with_name("workload.json")
DIGEST = "0d8875d2182d644473ece3d552df3a9a7cb551d6904b1960ee66b5e4cf995295"
ARMS = ("B0", "B1", "J")
GROUP = dict(B0="", B1="D", J="E")
CAPACITY = context_run.CAPACITY
SLOTS = 4
MIB = 512
WARM = [8192, 32, None, []]
# The first run calibrates only B0, and independently exercises both plugin paths.
PILOT = [
    ("pilot", 9031, 3.0, "B0", 16),
    ("pilot", 9031, 3.0, "B1", 4),
    ("pilot", 9031, 3.0, "J", 4),
]
EXPERIMENTS = {"pilot": PILOT}
FREEZE = SOURCE.with_name("freeze.json")
if FREEZE.exists():
    EXPERIMENTS.update(json.loads(FREEZE.read_bytes())["cases"])
    # A/A diagnostic. Use the still-unseen third seed of each rate. Within
    # each rate B1 runs three times with the same closed-loop source work.
    EXPERIMENTS["aa"] = [
        next(row for row in EXPERIMENTS[k + "-3"] if row[3] == "B1")
        for k in ("ref", "half", "medium")
        for _ in range(3)
    ]
    # Mechanism checks only. Match the original arrival seeds exactly and
    # reverse the route order in every repeat, including the unchanged B0.
    for number in (1, 2, 3):
        for profile in ("reverse", "fast", "two"):
            EXPERIMENTS[f"{profile}-{number}"] = list(
                reversed(EXPERIMENTS[f"burst-{number}"])
            )

# Secondary content transfer only. Keep the natural decode budget separate.
for k, order in enumerate((("B0", "B1", "J"), ("B1", "J", "B0"), ("J", "B0", "B1"))):
    EXPERIMENTS[f"swe-{k + 1}"] = [("swe", 8411 + k, 3.0, a, 20) for a in order]
    EXPERIMENTS[f"swe-fast-{k + 1}"] = list(EXPERIMENTS[f"swe-{k + 1}"])
EXPERIMENTS["swe-ref"] = [("swe", 8414, 21.0, a, 20) for a in ("J", "B1", "B0")]
for k, order in enumerate((("B1", "B0", "J"), ("B0", "J", "B1"))):
    EXPERIMENTS[f"swe-ref{k + 2}"] = [("swe", 8415 + k, 21.0, a, 20) for a in order]


def load():
    data = SOURCE.read_bytes()
    require(sha256(data).hexdigest() == DIGEST, "input checksum mismatch")
    return json.loads(data)


def offsets(n, seed):
    rng = Random(seed)
    ids = list(range(n))
    rng.shuffle(ids)
    gaps = [rng.expovariate(1) for _ in ids[1:]]
    result = {ids[0]: 0}
    t = 0
    for i, g in zip(ids[1:], gaps, strict=True):
        t += g / mean(gaps)
        result[i] = round(t, 9)
    return [result[i] for i in range(n)]


def spec(case, n):
    cohort, seed, step, arm, count = EXPERIMENTS[case][n]
    two = case.startswith("two-")
    return dict(
        case=case,
        slot=n,
        cohort=cohort,
        seed=seed,
        mean_step=step,
        arm=arm,
        count=count,
        offsets=[v * step for v in offsets(count, seed)],
        slots=2 if two else SLOTS,
        actor_mib=896 if two else MIB,
        capacity=CAPACITY,
        short_timeout=case.startswith(("fast-", "two-", "swe-fast-")),
        folder=f"{case}-{n}-{arm}",
    )


def schedule(label):
    cases = label.split("+")
    require(
        (
            1 <= len(cases) <= 2
            or label
            in {
                "two-1+two-2+two-3",
                "swe-fast-1+swe-fast-2+swe-fast-3",
            }
        )
        and len(set(cases)) == len(cases),
        "invalid batch list",
    )
    if len(cases) > 1:
        require(
            len({EXPERIMENTS[k][0][0] for k in cases}) == 1
            and EXPERIMENTS[cases[0]][0][0] in ("validation", "swe"),
            "only verified two-turn blocks may share a runner",
        )
    rows = [spec(case, n) for case in cases for n in range(len(EXPERIMENTS[case]))]
    require(len({x["actor_mib"] for x in rows}) == 1, "mixed worker profiles")
    require(len(rows) <= 9, "too many stages on one Runner")
    return rows


def prepare(spec, namespace, *, write=True):
    data = load()[spec["cohort"]][: spec["count"]]
    rows = {}
    sessions = []
    blocks = set()

    def add(name, i, call, terminal=False):
        n, m = call[:2]
        args = [namespace, name, i, n]
        tokens, body = prompt.render(*args)
        require(
            len(tokens) == n
            and len(json.dumps(tokens)) + 2048 < (1 << 20)
            and len(body.encode()) + 2048 < (2 << 20),
            "input or payload limit",
        )
        key = prompt.token_hash(tokens)
        if i == 0:
            block = prompt.token_hash(tokens[:2048])
            require(block not in blocks, "duplicate initial block")
            blocks.add(block)
        require(key not in rows, "duplicate prompt")
        limit = prompt.FINAL if terminal else prompt.LIMIT
        rows[key] = dict(args=args, output=m, limit=limit)
        return dict(key=key, n=n, m=m, limit=limit)

    for i, session in enumerate(data):
        calls = session["calls"]
        items = [add(session["sid"], j, call) for j, call in enumerate(calls)]
        items.append(add(session["sid"], len(calls), [prompt.BASE, prompt.FINAL], True))
        sessions.append(items)
    warm = add("warm", 0, WARM)
    if write:
        save(prompt.ROOT / "index.json", rows)
    return dict(
        namespace=namespace, warm=warm, sessions=sessions, first_blocks=sorted(blocks)
    )
