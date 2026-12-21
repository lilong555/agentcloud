"""Render the audited turn study or the matched initial admission timelines."""

import argparse
import json
import math
from pathlib import Path
from statistics import median


def figure(rows):
    labels = ["指数 · 先恢复", "预留 · 先恢复", "指数 · 先推理", "预留 · 先推理"]
    panels = [
        ("ttft", "模型首片段"),
        ("first_tool_end_s", "首批工具完成"),
        ("turn_s", "回访整轮完成"),
    ]
    data = {(r["arm"], r["block"], r["index"]): r for r in rows}
    if len(rows) != 24 or len(data) != 24:
        raise ValueError("expected two blocks of four arms with three returns each")
    colors = ["#145D92", "#A23F1B"]
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="500" viewBox="0 0 1200 500">',
        "<title>用户回访后到三个里程碑的实测延迟</title>",
        '<rect width="1200" height="500" fill="white"/>',
        '<g font-family="Noto Sans CJK SC, Microsoft YaHei, sans-serif" fill="#162E43">',
    ]

    def label(x, y, text, size=16, color="#162E43", weight=400, anchor="start"):
        svg.append(
            f'<text x="{x:g}" y="{y}" font-size="{size}" font-weight="{weight}" '
            f'fill="{color}" text-anchor="{anchor}">{text}</text>'
        )

    label(25, 39, "用户回访后，三个阶段分别等了多久？", 25, weight=700)
    label(
        25,
        68,
        "同一回访时刻起算，单位为秒。每行三个点代表三条会话，右侧数字为该行中位数。",
        16,
    )
    for b, order in enumerate(["ABDC", "CDBA"]):
        label(927, 37 + b * 28, f"顺序 {b + 1}   {order}", 17, colors[b], 700)
    for i, arm in enumerate("ABCD"):
        y = 130 + i * 78
        svg.append(
            f'<rect x="18" y="{y}" width="1164" height="72" rx="6" fill="#F3F6F9"/>'
        )
        label(30, y + 43, arm, 22, weight=700)
        label(62, y + 42, labels[i])
    for col, (key, title) in enumerate(panels):
        x = 220 + col * 326
        limit = math.ceil(max(r[key] for r in rows))
        label(x, 113, title, 18, weight=700)
        for tick in range(5):
            tx = x + tick * 58
            svg.append(f'<path d="M{tx} 130v306" stroke="#D3DEE7"/>')
            label(tx, 456, f"{limit * tick / 4:g}", 13, "#50697D", anchor="middle")
        for i, arm in enumerate("ABCD"):
            for block, color in enumerate(colors):
                values = [data[arm, block, j][key] for j in range(3)]
                y = 152 + i * 78 + block * 28
                for j, value in enumerate(values):
                    cx = x + value / limit * 232
                    svg.append(
                        f'<circle cx="{cx:.2f}" cy="{y + (j - 1) * 7}" r="4" fill="{color}"/>'
                    )
                label(x + 294, y + 5, f"{median(values):.2f}", 16, color, 700, "end")
    label(
        25,
        488,
        "三个横轴分别从零起算，刻度独立。每组重复同三条任务，首片段可包含工具调用参数。",
        15,
        "#50697D",
    )
    return "\n".join(svg + ["</g></svg>\n"])


def coordination_figure(report):
    """Fixed panel position prevents choosing different sessions for each metric."""
    data = {(r["arm"], r["block"]): r for r in report["initials"] if r["index"] == 2}
    if set(data) != {(a, b) for a in "ICJ" for b in range(3)}:
        raise ValueError("incomplete third-session panel")
    limit = 10 * math.ceil(max(r["first_turn_s"] for r in data.values()) / 10)
    colors = ["#88B6DB", "#D46A21", "#00796F", "#253D58"]
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="615" viewBox="0 0 1200 615">',
        "<title>三种调度方式下第三条会话的首轮时间线</title>",
        '<rect width="1200" height="615" fill="#fff"/>',
        '<g font-family="Noto Sans CJK SC, Microsoft YaHei, sans-serif" fill="#162E43">',
    ]

    def text(x, y, title, size=16, weight=400, color="#162E43", anchor="start"):
        svg.append(
            f'<text x="{x:g}" y="{y}" font-size="{size}" text-anchor="{anchor}" '
            f'font-weight="{weight}" fill="{color}">{title}</text>'
        )

    def x(t):
        return 205 + 675 * t / limit

    text(24, 40, "沙箱就绪与模型首响应的先后顺序", 26, 700)
    text(
        24,
        73,
        "每批第三条会话，按计划到达时刻对齐。用时均为秒，数据来自同一台 Runner。",
    )
    for j, title in enumerate(
        ["到达至沙箱就绪", "模型首片段", "首批工具完成", "首轮结束"]
    ):
        px = 26 + j * 211
        svg.append(
            f'<rect x="{px}" y="97" width="14" height="14" rx="{7 if j else 2}" fill="{colors[j]}"/>'
        )
        text(px + 23, 110, title)
    for a, name in enumerate(["独立 TTL", "压力回收", "压力回收＋推理前移"]):
        top = 153 + a * 135
        svg.append(
            f'<rect x="18" y="{top}" width="1164" height="126" rx="7" fill="#F1F5F9"/>'
        )
        text(32, top + 59, "ICJ"[a], 24, 700)
        text(32, top + 85, name, 14)
    for sec in range(0, limit + 1, 10):
        svg.append(f'<path d="M{x(sec):.2f} 153v396" stroke="#CBD8E2"/>')
        text(x(sec), 143, str(sec), 14, anchor="middle")
    for j, title in enumerate(["首片段", "工具完成", "首轮结束"]):
        text(962 + 97 * j, 143, title, 15, 700, colors[j + 1], "end")
    for a, arm in enumerate("ICJ"):
        for b in range(3):
            v = data[arm, b]
            y = 178 + a * 135 + b * 38
            text(183, y + 5, str(b + 1), 14, anchor="middle")
            svg.append(
                f'<rect x="205" y="{y - 5}" width="{x(v["ready_s"]) - 205:.2f}" height="10" rx="3" fill="{colors[0]}"/>'
            )
            svg.append(
                f'<path d="M{x(v["ready_s"]):.2f} {y}H{x(v["first_turn_s"]):.2f}" stroke="#97ACBB"/>'
            )
            for j, key in enumerate(["ttft", "first_tool_end_s", "first_turn_s"]):
                svg.append(
                    f'<circle cx="{x(v[key]):.2f}" cy="{y}" r="6" fill="{colors[j + 1]}" stroke="#fff"/>'
                )
                text(
                    962 + j * 97, y + 5, f"{v[key]:.2f}", 16, 600, colors[j + 1], "end"
                )
    text(
        24,
        586,
        "每组三行依次为三次配对。蓝条包括排队、创建与接入。工具完成时间包含工作集准备和文件核验。",
        15,
    )
    return "\n".join(svg + ["</g></svg>\n"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
    args.out.write_text(
        coordination_figure(report)
        if report["plan"].get("study") == "coordination"
        else figure(report["returns"])
    )
