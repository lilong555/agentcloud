"""Render mean user-triggered latency and its native queue component, in seconds."""

import json
from pathlib import Path
import sys

NAVY = "#153047"
MUTED = "#48657b"
PORTIONS = (
    ("pre_dispatch", "#6099bd", "到达至 Go 派发"),
    ("admission", "#db742e", "ThunderAgent 准入等待"),
    ("after_admission", "#168578", "其余耗时（含网络与模型服务）"),
)


def render(data):
    rows = [
        (step, label, group[key])
        for step, group in data["paired_by_step"].items()
        for key, label in (("initial", "窗口首次"), ("return", "跨轮回访"))
    ]
    width = 490 / max(row["ttft"][arm + "_mean"] for _, _, row in rows for arm in "DE")
    s = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="616" viewBox="0 0 1100 616">',
        "<title>持续到达下首次与回访的首段耗时分解</title>",
        '<rect width="1100" height="616" fill="#f4f8fa"/>',
        '<g font-family="Noto Sans CJK SC, Microsoft YaHei, sans-serif">',
    ]

    def text(x, y, value, size=15, weight=400, fill=MUTED, end=False):
        anchor = "end" if end else "start"
        s.append(
            f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" fill="{fill}" text-anchor="{anchor}">{value}</text>'
        )

    def box(x, y, w, h, fill):
        s.append(
            f'<rect x="{x:.4f}" y="{y}" width="{w:.4f}" height="{h}" fill="{fill}"/>'
        )

    text(30, 46, "用户触发的首段耗时", 25, 700, NAVY)
    text(1070, 45, "D  独立调度       E  沙箱反馈联动", 16, 600, NAVY, True)
    for x, (_, color, desc) in zip([32, 235, 510], PORTIONS, strict=True):
        box(x, 69, 15, 15, color)
        text(x + 24, 83, desc)
    for x, label in [
        (30, "到达间隔"),
        (139, "请求类型"),
        (277, "平均首段耗时分解"),
        (857, "均值 / 秒"),
        (956, "P95 / 秒"),
        (1066, "准入均值 / 毫秒"),
    ]:
        text(x, 121, label, 14, 500, MUTED, x >= 800)
    for i, (step, kind, row) in enumerate(rows):
        y = 132 + i * 103
        box(14, y, 1072, 97, "#ffffff")
        text(31, y + 55, f"{step} 秒", 19, 600, NAVY)
        text(139, y + 43, kind, 17, 500, NAVY)
        text(139, y + 68, str(row["ttft"]["n"]) + " 对", 14)
        for j, arm in enumerate("DE"):
            line = y + 34 + 39 * j
            text(240, line, arm, 16, 700, NAVY)
            x = 277
            for key, color, _ in PORTIONS:
                w = width * row[key][arm + "_mean"]
                box(x, line - 17, w, 22, color)
                x += w
            for pos, num in (
                (857, row["ttft"][arm + "_mean"]),
                (956, row["ttft"][arm + "_p95"]),
                (1066, 1000 * row["admission"][arm + "_mean"]),
            ):
                text(pos, line, f"{num:,.2f}", 15, 500, NAVY, True)
    text(
        30,
        583,
        "每档 20 个新窗口，每个窗口保留已有的编程历史。首段为第一段正文或工具参数。柱长使用统一秒数比例。",
        15,
    )
    return "\n".join(s + ["</g></svg>", ""])


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    (folder / "comparison.svg").write_text(
        render(json.loads((folder / "summary.json").read_text()))
    )
