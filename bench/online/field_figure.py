"""Small dependency-free charts from verified field summaries."""

from html import escape
from pathlib import Path
import json
import sys

INK, SUB, BLUE, GREEN, RED = "#112f46", "#4a6275", "#376db1", "#037968", "#b84c26"


def chart(title, subtitle, rows, *, simulation):
    height = 205 + len(rows) * 80
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="1160" height="{height}" viewBox="0 0 1160 {height}">',
        f"<title>{escape(title)}</title>",
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        '<g font-family="Noto Sans CJK SC, Microsoft YaHei, sans-serif">',
    ]

    def text(x, y, s, size=17, color=INK, weight=400, anchor="start"):
        svg.append(
            f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{size}" font-weight="{weight}" fill="{color}">{escape(str(s))}</text>'
        )

    def bar(x, y, w, h, color):
        svg.append(
            f'<rect x="{x:.2f}" y="{y:.2f}" width="{w:.2f}" height="{h}" rx="3" fill="{color}"/>'
        )

    text(30, 42, title, 27, weight=700)
    text(30, 75, subtitle, 16, SUB)
    text(30, 120, "并发数" if simulation else "场景", 17, weight=700)
    text(235, 120, "准入与首片段同时改善 ≥ 1 秒", 16, GREEN, 700)
    text(235, 144, "准入与首片段同时恶化 ≥ 1 秒", 16, RED, 700)
    text(664, 120, "首片段 P95（秒）", 17, weight=700)
    text(664, 144, "D  独立", 15, BLUE, 700)
    text(772, 144, "E  联动", 15, GREEN, 700)
    count_max = max(max(row[2], row[3]) / row[1] for row in rows) or 1
    time_max = max(max(row[4], row[5]) for row in rows)
    for i, (name, total, win, loss, d, e) in enumerate(rows):
        y = 160 + i * 80
        bar(20, y, 1120, 75, "#f2f6fa" if i % 2 == 0 else "#fafbfd")
        text(33, y + 32, name, 18, INK, 700)
        text(33, y + 56, f"{total} 对请求", 15, SUB)
        for j, (val, color) in enumerate(((win, GREEN), (loss, RED))):
            pos = y + 17 + 25 * j
            width = 246 * val / total / count_max
            if val:
                bar(235, pos, width, 14, color)
            text(
                round(245 + width),
                pos + 13,
                f"{val}  ({100 * val / total:.1f}%)",
                15,
                color,
                600,
            )
        for j, (val, color) in enumerate(((d, BLUE), (e, GREEN))):
            pos = y + 17 + 25 * j
            width = 355 * val / time_max
            bar(665, pos, width, 14, color)
            text(round(675 + width), pos + 13, f"{val:.2f}", 16, color, 600)
    text(
        30,
        height - 13,
        "同一请求的两段耗时须同方向变化，各至少 1 秒。右图按每个场景的全部用户触发请求计算。",
        14,
        SUB,
    )
    return "\n".join(svg + ["</g>", "</svg>", ""])


def simulated(data):
    return chart(
        "长上下文模拟  /  并发升高时，准入收益与尾延迟出现分化",
        "TraceLab · Dynamo Mocker · 每档汇总三个抽样顺序，重复使用同一群用户。时间为模拟时钟。",
        [
            (
                r["width"],
                r["n"],
                r["joint_improved"],
                r["joint_regressed"],
                r["ttft"]["d95"],
                r["ttft"]["e95"],
            )
            for r in data["aggregate"]
        ],
        simulation=True,
    )


def measured(data):
    rows = []
    for key, label in (
        ("burst", "整机 · 4 用户"),
        ("spread", "整机 · 8 用户"),
        ("quota", "小配额 · 8 用户"),
    ):
        s = data["groups"][key]["direct"]
        rows.append(
            (
                label,
                s["ttft"]["n"],
                s["both_better"],
                s["both_worse"],
                s["ttft"]["D_p95"],
                s["ttft"]["E_p95"],
            )
        )
    return chart(
        "真实 Qwen4 与 gVisor  /  用户请求的准入和首片段",
        "原生 ThunderAgent · 两个沙箱槽位 · 整机参考 660,672 Token，小配额 10,240 Token。首片段包含工具参数。",
        rows,
        simulation=False,
    )


if __name__ == "__main__":
    root = Path(sys.argv[1])
    for name, fn in (("long", simulated), ("summary", measured)):
        (root / (name + ".svg")).write_text(
            fn(json.loads((root / (name + ".json")).read_text()))
        )
