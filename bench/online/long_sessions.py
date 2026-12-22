"""Closed-population sensitivity study on real TraceLab client clocks, with no Actor operations."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import gzip
import json
from pathlib import Path
import random
import statistics
import subprocess

TRACE_SHA = "e82d2e45814a4485e1f32b087a4a7874c63f4298d2aed88cda0b6d536a12768a"
SEEDS = (7401, 7402, 7403)
WIDTHS = (4, 8, 12, 16, 24)
CAPACITY = 660672
NS = 10**9
BLOCK = 16


def require(value, why):
    if not value:
        raise ValueError(why)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def save(path, value):
    path.write_text(
        json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")) + "\n"
    )


def identity(value):
    return sha256(str(value).encode()).hexdigest()[:24]


def project(session):
    """Construct prompt lengths and preserve entire serial histories. No text is exported."""
    by_row = defaultdict(list)
    for at, row, _, kind, _ in session["activity"]:
        by_row[row].append((at, kind))
    result = []
    previous_model = None
    for step in session["model_steps"]:
        events = by_row[step["source_row"]]
        outputs = [
            at for at, kind in events if kind in {"text", "reasoning", "tool_call"}
        ]
        start = max(
            (
                at
                for at, kind in events
                if kind in {"user_message", "tool_result"}
                and at <= min(outputs, default=-1)
            ),
            default=None,
        )
        if start is None or max(outputs) <= start:
            return "missing_or_invalid_clock", []
        end = max(outputs)
        usage = step["usage"]
        prompt, output = usage["input_tokens_total"], usage["output_tokens"]
        if min(prompt, output) <= 0:
            return "nonpositive_io", []
        if result and start < result[-1]["end"]:
            return "concurrent_calls", []
        if previous_model and step["model"] != previous_model:
            return "changed_model", []
        previous_model = step["model"]
        # Text ending a response, with no emitted call in that response and
        # no still-open tool RPC at that instant. No next user or gap lookup.
        terminal_text = (end, "text") in events and not any(
            kind == "tool_call" for _, kind in events
        )
        open_rpc = any(
            x["emitted_us"] <= end and (x["result_us"] is None or x["result_us"] > end)
            for x in session["tools"]
        )
        result.append(
            dict(
                start=start,
                end=end,
                prompt=prompt,
                output=output,
                prefix=usage["prefix_tokens"],
                direct=(start, "user_message") in events,
                turn_end=terminal_text and not open_rpc,
            )
        )
    if sum(r["direct"] for r in result) < 2:
        return "fewer_than_two_user_requests", []
    return "included", result


def encode(index, calls):
    # Session-private proxy blocks from reported prefix reads, with no
    # cross-user hits or credit for unobserved history before the first call.
    previous = []
    counter = (index + 1) << 22
    rows = []
    direct = []
    for j, item in enumerate(calls):
        p = item["prompt"]
        require(
            0 <= item["prefix"] <= p and p + item["output"] <= CAPACITY,
            "context bounds",
        )
        keep = min(len(previous), item["prefix"] // BLOCK)
        new = (p + BLOCK - 1) // BLOCK - keep
        blocks = previous[:keep] + list(range(counter + 1, counter + 1 + new))
        counter += new
        require(counter < (index + 2) << 22, "prefix namespace")
        previous = blocks[: p // BLOCK]
        gap = (
            (calls[j + 1]["start"] - item["end"]) * 1000 if j + 1 < len(calls) else None
        )
        rows.append(
            dict(
                prompt=p,
                output=item["output"],
                blocks=blocks,
                gap_ns=gap,
                turn_end=item["turn_end"],
            )
        )
        if item["direct"]:
            direct.append(j)
    return dict(id=str(index), calls=rows), direct


def prepare(source, root):
    require(digest(source) == TRACE_SHA, "TraceLab projection digest")
    pool = defaultdict(list)
    population = Counter()
    folds = {}
    with gzip.open(source, "rt") as records:
        for s in map(json.loads, records):
            if s["provider"] != "claude":
                continue
            require(
                folds.setdefault(s["user"], s["split"]) == s["split"],
                "contributor overlap",
            )
            if s["split"] not in {"holdout", "calibration"}:
                continue
            outcome, calls = project(s)
            population[s["split"] + "_" + outcome] += 1
            if calls:
                pool[s["user"]].append((identity(s["session_id"]), s["split"], calls))
    require(sum(population.values()) == 110, "unexpected source denominator")
    panels = {}
    for seed in SEEDS:
        rng = random.Random(seed)
        selected = [rng.choice(sorted(pool[u])) for u in sorted(pool)]
        rng.shuffle(selected)
        programs = []
        direct = []
        stats = Counter()
        for i, (_, fold, calls) in enumerate(selected):
            program, marks = encode(i, calls)
            programs.append(program)
            direct.append(marks)
            stats[fold] += 1
            for j, row in enumerate(calls):
                stats["calls"] += 1
                stats["direct"] += int(row["direct"])
                stats["over_32k"] += int(row["prompt"] + row["output"] > 32768)
                if j + 1 < len(calls) and row["turn_end"]:
                    stats["text_boundaries"] += 1
                    stats["before_direct"] += int(calls[j + 1]["direct"])
        path = root / f"panel-{seed}.json"
        save(path, programs)
        save(root / f"tags-{seed}.json", direct)
        panels[seed] = dict(**stats, users=len(selected), panel_sha256=digest(path))
    save(root / "order.json", list(range(len(pool))))
    meta = dict(
        source=TRACE_SHA,
        population=population,
        users=len(pool),
        panels=panels,
        capacity=CAPACITY,
        widths=sorted(set([w for w in WIDTHS if w <= len(pool)] + [len(pool)])),
    )
    save(root / "plan.json", meta)
    return meta


def compare(a, b):
    def p95(data):
        return sorted(data)[(len(data) * 95 - 1) // 100]

    keys = list(a)
    require(set(keys) == set(b) and keys, "paired denominator")
    out = {}
    for metric in ("admission", "ttft"):
        d = [a[k][metric] for k in keys]
        e = [b[k][metric] for k in keys]
        delta = [x - y for x, y in zip(d, e)]
        out[metric] = dict(
            d95=p95(d),
            e95=p95(e),
            d_mean=statistics.mean(d),
            e_mean=statistics.mean(e),
            improved=sum(t >= 1 for t in delta),
            regressed=sum(t <= -1 for t in delta),
        )
    out["n"] = len(a)
    out["joint_improved"] = sum(
        all(a[k][metric] - b[k][metric] >= 1 for metric in ("admission", "ttft"))
        for k in keys
    )
    out["joint_regressed"] = sum(
        all(b[k][metric] - a[k][metric] >= 1 for metric in ("admission", "ttft"))
        for k in keys
    )
    return out


def score(panel, marks, log):
    visits = set()
    direct = {}
    previous = {}
    for r in log["steps"]:
        i, j = r["chain"], r["turn"]
        call = panel[i]["calls"][j]
        require(
            (i, j) not in visits
            and r["output"] == r["generated"] == call["output"]
            and r["prompt"] == call["prompt"]
            and r["arrival"] <= r["sent"] <= r["first"] <= r["done"],
            "invalid call",
        )
        if j:
            require(
                previous[i] + panel[i]["calls"][j - 1]["gap_ns"] == r["arrival"],
                "gap drift",
            )
        previous[i] = r["done"]
        visits.add((i, j))
        if j in marks[i]:
            direct[i, j] = dict(
                admission=(r["sent"] - r["arrival"]) / NS,
                ttft=(r["first"] - r["arrival"]) / NS,
            )
    require(
        len(visits) == sum(len(p["calls"]) for p in panel) == log["completed"]
        and len(panel) == log["finished"],
        "missing calls",
    )
    require(len(direct) == sum(map(len, marks)), "direct denominator")
    return direct


def run(binary, root, meta):
    tasks = [(seed, w) for seed in SEEDS for w in meta["widths"]]

    def pair(item):
        seed, w = item
        path = root / f"panel-{seed}.json"
        require(
            digest(path) == meta["panels"][str(seed)]["panel_sha256"], "changed panel"
        )
        panel = json.loads(path.read_text())
        tags = json.loads((root / f"tags-{seed}.json").read_text())
        metrics = {}
        calls = {}
        for arm in "DE":
            raw = subprocess.check_output(
                [
                    str(binary.resolve()),
                    str(path),
                    str(root / "order.json"),
                    arm,
                    str(CAPACITY),
                    str(w),
                ],
                timeout=720,
            )
            data = json.loads(raw)
            require(
                data["arm"] == arm
                and data["concurrency"] == w
                and data["cap"] == CAPACITY,
                "arm identity",
            )
            calls[arm] = score(panel, tags, data)
            metrics[arm] = {k: v for k, v in data.items() if k != "steps"}
            (root / f"replay-{seed}-{w}-{arm}.json.gz").write_bytes(
                gzip.compress(raw, mtime=0)
            )
        stats = compare(calls["D"], calls["E"])
        print(
            seed,
            w,
            stats["joint_improved"],
            stats["joint_regressed"],
            stats["n"],
            flush=True,
        )
        return dict(seed=seed, width=w, arms=metrics, **stats)

    with ThreadPoolExecutor(max_workers=4) as pool:
        rows = list(pool.map(pair, tasks))
    save(
        root / "sensitivity.json",
        dict(binary_sha256=digest(binary), plan=meta, rows=rows),
    )


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("root", type=Path)
    cli.add_argument("--input", type=Path)
    cli.add_argument("--binary", type=Path)
    args = cli.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    if args.input:
        print(json.dumps(prepare(args.input, args.root)))
    if args.binary:
        run(args.binary, args.root, json.loads((args.root / "plan.json").read_text()))
