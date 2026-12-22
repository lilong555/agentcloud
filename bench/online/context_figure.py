"""Draw the observed blocked calls and all paired user returns from the public CSV."""

import csv
from pathlib import Path
import sys

INK = "#153247"
MUTED = "#466074"
BLUE = "#2268b1"
TEAL = "#008375"
RUST = "#c86327"


def render(rows):
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1120" height="504" viewBox="0 0 1120 504">',
        "<title>长上下文配对实验中的上轮准入等待和回访首段延迟</title>",
        '<rect width="1120" height="504" fill="#f5f8fb"/>',
        '<g font-family="Noto Sans CJK SC, Microsoft YaHei, sans-serif">',
    ]

    def label(x, y, txt, size=14, color=MUTED, weight=400, anchor="start"):
        svg.append(
            f'<text x="{x}" y="{y}" fill="{color}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}">{txt}</text>'
        )

    for x, w in ((12, 590), (615, 493)):
        svg.append(
            f'<rect x="{x}" y="12" width="{w}" height="480" rx="12" fill="#ffffff"/>'
        )
    label(38, 52, "上轮末次调用 · 16 会话", 22, INK, 700)
    label(38, 82, "明显排队的两个样本来自同一会话 cli-task-c01017")
    for x, c, txt in [(38, RUST, "Rust 准入等待"), (205, BLUE, "其他首段耗时")]:
        svg.append(f'<rect x="{x}" y="108" width="13" height="13" fill="{c}"/>')
        label(x + 22, 120, txt)
    chosen = [
        r for r in rows if max(float(r[a + "_previous_admission"]) for a in "DE") >= 0.1
    ]
    if len(chosen) != 2 or any(r["task"] != "cli-task-c01017" for r in chosen):
        raise ValueError("check figure scope")
    for idx, r in enumerate(chosen):
        y = 161 + idx * 136
        label(
            38,
            y,
            "执行顺序  " + ("E → D" if int(r["pair"]) == 1 else "D → E"),
            15,
            INK,
            600,
        )
        for j, a in enumerate("DE"):
            wait = float(r[a + "_previous_admission"])
            total = float(r[a + "_previous_ttft"])
            line = y + 16 + 38 * j
            label(38, line + 18, a + " " + ("独立" if j == 0 else "联动"), 14, INK)
            svg.append(
                f'<rect x="104" y="{line}" width="{total * 20:.3f}" height="24" fill="{BLUE}"/>'
            )
            svg.append(
                f'<rect x="104" y="{line}" width="{wait * 20:.3f}" height="24" fill="{RUST}"/>'
            )
            if wait > 1:
                label(
                    104 + wait * 10,
                    line + 17,
                    f"{wait:.2f} s",
                    14,
                    "white",
                    600,
                    "middle",
                )
            label(114 + total * 20, line + 17, f"{total:.2f} s", 14, INK, 600)
    label(38, 453, "计时从预定到达至收到首段正文或工具参数。")
    label(641, 52, "用户回访 · 全部 48 对", 22, INK, 700)
    label(641, 82, "点在虚线下方时，联动组更快。")
    for x, c, n in [(641, BLUE, 8), (786, TEAL, 16)]:
        svg.append(f'<circle cx="{x + 7}" cy="115" r="6" fill="{c}"/>')
        label(x + 21, 120, f"{n} 会话")
    label(660, 152, "E 首段延迟（秒）", 13)

    def coord(v):
        return (v - 1.2) * 162.5

    for tick in (1.2, 1.6, 2.0, 2.4, 2.8):
        x = 746 + coord(tick)
        y = 423 - coord(tick)
        svg.append(
            f'<path d="M{x} 163 V423 M746 {y} H1006" stroke="#dce6eb" fill="none"/>'
        )
        label(x, 445, str(tick), 13, MUTED, 400, "middle")
        label(733, y + 5, str(tick), 13, MUTED, 400, "end")
    svg.append(
        '<path d="M746 423 L1006 163" stroke="#738692" stroke-dasharray="6 4" stroke-width="1.7"/>'
    )
    for r in rows:
        d, e = float(r["D_ttft"]), float(r["E_ttft"])
        if min(d, e) < 1.2 or max(d, e) > 2.8:
            raise ValueError("axis range")
        color = BLUE if int(r["width"]) == 8 else TEAL
        svg.append(
            f'<circle cx="{746 + coord(d):.3f}" cy="{423 - coord(e):.3f}" r="4.7" fill="{color}" fill-opacity="0.78" stroke="white" stroke-width="0.8"><title>#{r["index"]} · D {d:.3f} s · E {e:.3f} s</title></circle>'
        )
    label(876, 474, "D 首段延迟（秒）", 13, MUTED, 400, "middle")
    return "\n".join([*svg, "</g></svg>", ""])


if __name__ == "__main__":
    d = Path(sys.argv[1])
    with (d / "pairs.csv").open() as f:
        (d / "comparison.svg").write_text(render(list(csv.DictReader(f))))
