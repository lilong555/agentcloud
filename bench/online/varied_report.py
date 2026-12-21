"""Publish compact per-profile results from a verified I/C/J workload run."""

import argparse
from collections import Counter
import csv
from pathlib import Path
from statistics import mean

from bench.online.audit import verify
from bench.online.live import require, save
from bench.online.service import summarize_service
from bench.online.workloads import CASES

LABELS = {
    "fit": "两会话 · 短回访",
    "short": "四会话 · 短回访",
    "long": "四会话 · 长回访",
    "spread": "四会话 · 长回访错峰",
    "memory": "四会话 · 短回访 64 MiB",
    "mixed": "六会话 · 混合回访",
    "workflow": "四会话 · 研究与修复回放",
}


def write_csv(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=list(dict.fromkeys(k for row in rows for k in row)),
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(rows)


def relative(candidate, baseline):
    if not baseline:
        return None
    return 100 * (candidate / baseline - 1)


def build(report, services):
    rows = report["trials"]
    require(report["plan"]["study"] == "varied", "expected varied profiles")
    answers = []
    sessions = []
    for initial, ret in zip(report["initials"], report["returns"], strict=True):
        ids = {k: initial[k] for k in ("profile", "block", "arm", "index")}
        require(all(ret[k] == v for k, v in ids.items()), "different session at return")
        sessions.append(
            dict(
                **{k: v for k, v in initial.items() if k != "answers"},
                **{"return_" + k: v for k, v in ret.items() if k not in ids},
            )
        )
        for turn, answer in enumerate(initial.get("answers", [])):
            answers.append(dict(**ids, turn=turn, **answer))
    checked = Counter(a["outcome"] for a in answers)
    require(
        sum(checked.values()) == sum(t["models"] for t in rows if "checks_passed" in t)
        and checked["passed"] == sum(t.get("checks_passed", 0) for t in rows),
        "answer count mismatch",
    )
    expanded = []
    for t, s in zip(rows, services, strict=True):
        require(
            all(t[k] == s[k] for k in ("profile", "block", "arm")),
            "service identity mismatch",
        )
        item = dict(**t, service=s["status"], prefix_ratio=s.get("prefix_ratio"))
        if "both_passed" in t:
            item["both_passed_per_hour"] = 3600 * t["both_passed"] / t["elapsed"]
        expanded.append(item)
    summary = {}
    for name, config in CASES.items():
        sub = [r for r in expanded if r["profile"] == name]
        n = len(config["orders"])
        require(
            len(sub) == 3 * n and len({s["prompt"] for s in sub}) == 1,
            "workload changed",
        )
        ref = {}
        for arm in "ICJ":
            by_arm = [r for r in sub if r["arm"] == arm]
            require([r["block"] for r in by_arm] == list(range(n)), "missing replicate")
            ref[arm] = {
                k: mean(t[k] for t in by_arm)
                for k in (
                    "initial95",
                    "return95",
                    "initial_turn95",
                    "return_turn95",
                    "session95",
                    "tasks_per_hour",
                    "actor_gb_s_per_session",
                    "first_wait_ms",
                    "resume_wait_ms",
                    "resumes",
                    "initial_done_before_ready",
                    "output",
                    "length_stops",
                )
            }
            if config["kind"] == "humaneval":
                ref[arm].update(
                    tests=sum(t["models"] for t in by_arm),
                    passed=sum(t["checks_passed"] for t in by_arm),
                    both_passed_per_hour=mean(
                        t["both_passed_per_hour"] for t in by_arm
                    ),
                )
        summary[name] = ref
    compact = dict(
        plan=report["plan"],
        preflight=report["preflight"],
        smoke=report["smoke"],
        runner_cleanup=report["runner_cleanup"],
        verified_deletions=report["verified_deletions"],
        totals={
            k: sum(r[k] for r in rows)
            for k in (
                "users",
                "models",
                "operations",
                "ttl",
                "pressure",
                "resumes",
                "initial_early",
                "initial_done_before_ready",
                "prompt",
                "output",
                "length_stops",
            )
        },
        min_coverage=min(t["coverage"] for t in rows),
        first_chunks=report["first_chunks"],
        answer_status=dict(checked),
        service_status=dict(Counter(s["status"] for s in services)),
        groups=summary,
    )
    return compact, expanded, sessions, answers


def figure(groups):
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1260" height="654" viewBox="0 0 1260 654">',
        "<title>七种负载下的调度收益与代价</title>",
        '<rect width="1260" height="654" fill="white"/>',
        '<g font-family="Noto Sans CJK SC, Microsoft YaHei, sans-serif">',
    ]

    def text(x, y, value, size=16, anchor="start", color="#18324A", weight=400):
        svg.append(
            f'<text x="{x}" y="{y}" font-size="{size}" text-anchor="{anchor}" fill="{color}" font-weight="{weight}">{value}</text>'
        )

    text(28, 42, "七种负载下的调度收益与代价", 27, weight=700)
    text(
        28,
        75,
        "表内为相对变化率。绿色表示改善，橙色表示退化。用时和内存成本越低越好，吞吐越高越好。",
    )
    cols = [
        ("initial95", "首片段"),
        ("initial_turn95", "首轮完成"),
        ("return_turn95", "回访完成"),
        ("tasks_per_hour", "任务吞吐"),
        ("actor_gb_s_per_session", "内存成本"),
    ]
    for j, title in enumerate(["C 对 I   ·   提前回收", "J 对 C   ·   首次推理前移"]):
        x = 226 + j * 512
        text(x + 249, 119, title, 20, "middle", weight=700)
        for k, (_, name) in enumerate(cols):
            text(x + 49 + k * 100, 153, name, 16, "middle")
    for i, (profile, label) in enumerate(LABELS.items()):
        y = 172 + i * 58 + (10 if i == 6 else 0)
        text(27, y + 31, label, 16, weight=600)
        for j, (c, b) in enumerate(("CI", "JC")):
            for k, (key, _) in enumerate(cols):
                value = relative(groups[profile][c][key], groups[profile][b][key])
                benefit = value if key == "tasks_per_hour" else -value
                color = "#00705B" if benefit > 0 else "#B24B17"
                if abs(value) < 0.05:
                    color = "#687581"
                x = 226 + j * 512 + k * 100
                alpha = 0.04 + 0.21 * min(abs(value) / 60, 1)
                svg.append(
                    f'<rect x="{x}" y="{y}" width="96" height="51" fill="{color}" fill-opacity="{alpha:.3f}" rx="5"/>'
                )
                text(x + 48, y + 32, f"{value:+.1f}%", 16, "middle", color, 600)
    text(
        28,
        620,
        "用时取每批最慢会话，内存成本按每会话 Actor 预留 GB·s。重复场景先取各组均值，百分比按同一行的对照组计算。",
        15,
    )
    text(
        28,
        643,
        "前六行是 HumanEval 生成与沙箱测试，末行为固定分支回放。前 3 行各两轮，其余各一轮。",
        14,
        color="#566B80",
    )
    return "\n".join(svg + ["</g></svg>\n"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("samples", type=Path)
    p.add_argument("out", type=Path)
    args = p.parse_args()
    report = verify(args.root)
    services = summarize_service(args.root, args.samples)
    summary, trials, sessions, answers = build(report, services)
    args.out.mkdir(parents=True, exist_ok=True)
    save(args.out / "summary.json", summary)
    save(args.out / "service.json", services)
    for stem, rows in (
        ("trials", trials),
        ("sessions", sessions),
        ("answers", answers),
    ):
        write_csv(args.out / (stem + ".csv"), rows)
    (args.out / "comparison.svg").write_text(figure(summary["groups"]))
    print(
        len(trials),
        "trials",
        len(sessions),
        "sessions",
        report["attempts"],
        "model calls",
        summary["answer_status"],
    )


if __name__ == "__main__":
    main()
