"""Draw every return latency on its own row from the audited public summary."""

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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.write_text(figure(json.loads(args.report.read_text())["returns"]))
