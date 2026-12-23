"""Deterministic vector figures from the public tables. No external font or script fetches."""

import argparse
from html import escape
from pathlib import Path
from statistics import fmean

from bench.online.triad.reproduce import CASES, DEFAULT, ARMS, read_tables, summarize

INK = "#102A41"
MUTED = "#4E6377"
LINE = "#D9E3E9"
TINT = "#EDF8F5"
DARK = "#086454"
BLUE = "#2E56AD"
ORANGE = "#B1481B"
COLORS = {"B0": "#5C7287", "B1": BLUE, "J": DARK}
WIDTH = 1320


class Page:
    def __init__(self, n, height, name, subtitle):
        self.body = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" width="{WIDTH}" height="{height}" role="img" aria-labelledby="t d">',
            f'<title id="t">{escape(name)}</title><desc id="d">{escape(subtitle)}</desc>',
            '<style>text{font-family:Inter,"Noto Sans CJK SC","PingFang SC","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}</style>',
        ]
        self.rect(0, 0, WIDTH, height, "#FFFFFF")
        self.rect(40, 32, 7, 22, DARK)
        self.text(60, 50, f"AGENTCLOUD     /     {n:02d}", 17, DARK, 700)
        self.text(
            1280, 50, "Qwen4-35B-A3B     ×     gVisor MEMORY", 16, MUTED, 500, "end"
        )
        self.text(40, 100, name, 32, INK, 700)
        self.text(40, 138, subtitle, 19, MUTED)
        self.line(40, 161, 1280, 161)

    def text(self, x, y, txt, size=18, fill=INK, weight=400, anchor="start"):
        self.body.append(
            f'<text x="{x:g}" y="{y:g}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}" fill="{fill}">{escape(str(txt))}</text>'
        )

    def line(self, x, y, a, b, stroke=LINE, width=1, dashed=False):
        extra = ' stroke-dasharray="5 5"' if dashed else ""
        self.body.append(
            f'<path d="M{x:.2f} {y:.2f}L{a:.2f} {b:.2f}" fill="none" stroke="{stroke}" stroke-width="{width}"{extra}/>'
        )

    def rect(self, x, y, w, h, fill, r=0):
        self.body.append(
            f'<rect x="{x:.2f}" y="{y:.2f}" width="{w:.2f}" height="{h:.2f}" rx="{r}" fill="{fill}"/>'
        )

    def dot(self, x, y, r, color):
        self.body.append(
            f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{r}" fill="{color}" stroke="white" stroke-width="2"/>'
        )

    def finish(self):
        return "\n".join(self.body + ["</svg>", ""])


def signed(x, n=2):
    return f"{100 * (x - 1):+.{n}f}".replace("-", "−")


def effects(stored):
    data = stored["main"]["contrasts"]
    p = Page(
        1,
        703,
        "常规负载下，三组的主要指标区间都覆盖零变化",
        "按到达率分层，9 批配对比较。圆点为几何平均变化，横线为 95% 条件区间。每行右侧的组为比较基准。",
    )
    p.text(40, 211, "对照组", 20, INK, 600)
    p.rect(32, 369, 1256, 104, TINT, 8)
    cols = [
        (390, "users.p95", "用户首段 P95   ↓", 15),
        (740, "turns.p95", "整轮完成 P95   ↓", 16),
        (1090, "windows_min", "完整窗口 / 分钟   ↑", 4),
    ]
    for cx, _, title, limit in cols:
        p.text(cx, 211, title, 20, INK, 600, "middle")
        for v in (-limit, 0, limit):
            x = cx + v * 135 / limit
            p.line(x, 259, x, 584, MUTED if v == 0 else LINE, 1.3, v != 0)
            tick = "0" if not v else f"{v:+d}%".replace("-", "−")
            p.text(x, 247, tick, 16, MUTED, 400, "middle")
    p.line(345, 259, 345, 584, ORANGE, 1.5, True)
    for j, (a, b, label) in enumerate(
        (
            ("B1", "B0", "引入原生调度"),
            ("J", "B1", "增加沙箱反馈"),
            ("J", "B0", "两层调度合计"),
        )
    ):
        y = 295 + 109 * j
        color = COLORS[a] if j < 2 else INK
        p.text(49, y + 5, a + " 相对 " + b, 21, color, 700)
        p.text(49, y + 35, label, 17, MUTED)
        for cx, key, _, limit in cols:
            row = data[f"{a}_vs_{b}"]["ratios"][key]
            v = row["ratio"]
            lo, hi = row["batch_interval"]
            left, pos, right = [cx + (x - 1) * 13500 / limit for x in (lo, v, hi)]
            p.line(left, y, right, y, color, 4)
            for x in (left, right):
                p.line(x, y - 7, x, y + 7, color, 2)
            p.dot(pos, y, 8, color)
            p.rect(cx - 143, y + 13, 286, 34, TINT if j == 1 else "#FFFFFF")
            p.text(
                cx,
                y + 37,
                f"{signed(v)}%    [{signed(lo)}, {signed(hi)}]",
                17,
                color,
                600,
                "middle",
            )
    p.line(40, 600, 1280, 600)
    p.line(45, 631, 77, 631, ORANGE, 2, True)
    p.text(
        89,
        637,
        "首段 P95 降低 5% 为预设实用门槛。J 相对 B1 的区间覆盖 0，完整窗口吞吐也未见稳定提升。",
        18,
        INK,
    )
    p.text(
        43,
        674,
        "B0 常规请求调度　｜　B1 原生 ThunderAgent　｜　J 原生调度加沙箱状态反馈　｜　区间按整批配对重抽样 10,000 次",
        16,
        MUTED,
    )
    return p.finish()


def rates(blocks):
    data = summarize(blocks)
    p = Page(
        2,
        880,
        "接入间隔缩短时，推理引擎排队占比上升",
        "TraceLab 受控双轮窗口。每档三次配对，外部平均到达间隔逐步缩短，回访间隔和工具执行工作量固定。",
    )
    for x, title in [
        (40, "平均接入间隔"),
        (211, "方案"),
        (323, "首段 P95（秒）"),
        (625, "完整窗口 / 分钟"),
        (906, "引擎排队采样占比"),
    ]:
        p.text(x, 201, title, 18, INK, 600)
    p.text(1268, 201, "准入 ≥100 ms", 17, INK, 600, "end")
    for i, (name, label, detail) in enumerate(
        [
            ("half", "42 秒", "0.5× 参考速率"),
            ("medium", "26.25 秒", "0.8× 参考速率"),
            ("ref", "21 秒", "1.0× 参考速率"),
            ("burst", "3 秒", "突发压力对照"),
        ]
    ):
        y = 247 + 139 * i
        if i == 3:
            p.rect(30, y - 25, 1260, 123, "#FCF5EB", 8)
        else:
            p.line(39, y + 105, 1280, y + 105)
        p.text(40, y + 29, label, 22, INK, 600)
        p.text(40, y + 58, detail, 16, ORANGE if i == 3 else MUTED, 500)
        for k, a in enumerate(ARMS):
            v = y + 36 * k
            p.text(211, v + 6, a, 18, COLORS[a], 700)
            subset = [blocks[x][a] for x in CASES[name]]
            wait = fmean(q["queued"] for q in subset)
            r = data[name][a]
            for x, w, limit, value, fmt in (
                (323, 190, 150, r["users_p95"], ".2f"),
                (625, 175, 3, r["windows_min"], ".3f"),
                (906, 144, 1, wait, ".1%"),
            ):
                p.rect(x, v - 6, w, 12, "#E2EAF1", 3)
                p.rect(x, v - 6, w * value / limit, 12, COLORS[a], 3)
                p.text(x + w + 76, v + 6, format(value, fmt), 17, INK, 500, "end")
            count = r["admitted_ge100"]
            p.text(
                1268,
                v + 6,
                "—" if count is None else f"{count} / {r['business']}",
                17,
                ORANGE if count else INK,
                600 if count else 400,
                "end",
            )
    p.line(40, 781, 1280, 781)
    p.text(
        40,
        817,
        "首段与吞吐取批内指标的几何平均。排队占比为引擎至少有一条请求等待的采样比例，按批取算术平均。",
        17,
        MUTED,
    )
    p.text(
        40,
        850,
        "准入等待按业务调用计，阈值为 100 毫秒。B0 走常规请求路由。突发对照单列，4 次长等待均为自主续调。",
        17,
        MUTED,
    )
    return p.finish()


def case_study(delays, direct):
    affected = [d for d in delays if d["case"] == "burst-3"]
    assert len(affected) == 4 and all(
        x["turn"] == 0 and x["call"] == 1 for x in affected
    )
    p = Page(
        3,
        909,
        "一次突发压力下，长等待出现在首段之后",
        "种子 7312，按窗口内的第一轮用户请求对齐。条形从该轮到达延伸到整轮完成，橙色是第二次推理的准入等待。",
    )
    segments = [
        (BLUE, "到用户首段"),
        ("#ACC2DC", "首段后至续调派发"),
        (ORANGE, "续调准入"),
        ("#297D79", "续调至首段的其余时间"),
        ("#CBD8D9", "其余轮内耗时"),
    ]
    for x, (color, txt) in zip((48, 250, 490, 665, 983), segments, strict=True):
        p.rect(x, 189, 22, 15, color, 2)
        p.text(x + 32, 202, txt, 17, INK, 500)
    left = 194
    scale = 1.64
    p.text(45, 247, "窗口", 16, MUTED)
    for i in range(0, 551, 100):
        x = left + i * scale
        p.text(x, 247, str(i) + " s", 16, MUTED, 500, "middle")
        p.line(x, 260, x, 794, LINE, 1, True)
    for x, txt in ((1146, "准入 / s"), (1267, "整轮 / s")):
        p.text(x, 247, txt, 16, MUTED, 500, "end")
    for i, d in enumerate(affected):
        source = next(
            x
            for x in direct[d["case"]]
            if x["session"] == d["session"] and x["turn"] == d["turn"]
        )
        y = 284 + i * 136
        p.text(48, y + 43, f"#{d['session']:02d}", 21, INK, 600)
        for j, a in enumerate(ARMS):
            v = y + j * 36
            p.text(124, v + 6, a, 18, COLORS[a], 700)
            x = left
            first = source[a + "_ttft_s"]
            dispatch = d[a + "_turn_to_dispatch_s"]
            gate = (d[a + "_gate_ms"] or 0) / 1000
            second = d[a + "_ttft"] - d[a + "_to_dispatch"]
            total = d[a + "_full_turn_s"]
            durations = [
                first,
                dispatch - first,
                gate,
                second - gate,
                total - dispatch - second,
            ]
            assert 0 <= min(durations) and total < 540
            for (color, _), duration in zip(segments, durations, strict=True):
                p.rect(x, v - 10, duration * scale, 20, color)
                x += duration * scale
            display = "—" if a == "B0" else "<0.001" if gate < 0.001 else f"{gate:.1f}"
            p.text(1146, v + 6, display, 17, ORANGE if gate > 0.1 else INK, 600, "end")
            p.text(1267, v + 6, f"{total:.1f}", 18, INK, 600, "end")
        if i != 3:
            p.line(42, y + 103, 1280, y + 103)
    p.line(40, 811, 1280, 811)
    p.text(
        41,
        847,
        "每条记录取自同一窗口、同一轮次、同一调用序号。浅蓝段涵盖解码、等待沙箱就绪、环境准备和工具调用。",
        17,
        MUTED,
    )
    p.text(
        41,
        879,
        "按 B1 或 J 的准入等待达到 100 毫秒筛出这 4 组。颜色表示时长分解，橙色按准入计时长度绘制。",
        17,
        MUTED,
    )
    return p.finish()


def variation(blocks, stored):
    p = Page(
        4,
        706,
        "固定到达计划后的首段 P95 波动",
        "左侧比较每份计划上的联动效果。右侧只运行 B1，保持同一计划与工作量，每档独立重建环境三次。",
    )
    p.text(44, 205, "J 相对 B1   ·   首段 P95 变化", 20, INK, 600)
    p.text(728, 205, "B1 重复测量   ·   首段 P95（秒）", 20, INK, 600)
    xmin, xmax = 194, 556
    max_abs = max(
        abs(blocks[k]["J"]["users_p95"] / blocks[k]["B1"]["users_p95"] - 1)
        for k in CASES["main"]
    )
    lim = int(max_abs * 100 / 5 + 1) * 5
    zero = (xmin + xmax) / 2
    for sign in (-1, 0, 1):
        x = zero + (xmax - xmin) * sign / 2
        p.line(x, 254, x, 599, LINE if sign else MUTED, 1.3, sign != 0)
        p.text(x, 242, str(sign * lim) + "%", 16, MUTED, 500, "middle")
    for x, title in (
        (770, "种子"),
        (902, "三次实测"),
        (1104, "极差 / 最小值"),
        (1241, "CV"),
    ):
        p.text(x, 243, title, 16, MUTED, 500, "middle")
    p.line(693, 194, 693, 603, LINE)
    for i, (label, rate) in enumerate(
        zip(("42 秒", "26.25 秒", "21 秒"), CASES["main"][::3], strict=True)
    ):
        y = 276 + 119 * i
        p.text(44, y + 39, label, 17, INK, 600)
        for j, k in enumerate(CASES["main"][i * 3 : i * 3 + 3]):
            r = blocks[k]
            v = y + j * 33
            ratio = r["J"]["users_p95"] / r["B1"]["users_p95"]
            dx = (ratio - 1) * 100 * (xmax - xmin) / 2 / lim
            color = DARK if dx < 0 else ORANGE
            p.text(160, v + 5, r["J"]["seed"], 15, MUTED, 400, "middle")
            p.rect(min(zero + dx, zero), v - 7, abs(dx), 14, color, 2)
            p.text(650, v + 6, signed(ratio) + "%", 17, color, 600, "end")
        row = stored["repeatability"]["repeats"][rate.split("-")[0] + "-3"]
        metric = row["metrics"]["users.p95"]
        p.text(770, y + 39, row["seed"], 18, INK, 600, "middle")
        for j, val in enumerate(metric["values"]):
            p.text(902, y + 6 + j * 33, f"{val:.3f}", 17, BLUE, 500, "middle")
        p.text(1104, y + 39, f"{metric['span_ratio'] - 1:.2%}", 18, INK, 600, "middle")
        p.text(1241, y + 39, f"{metric['cv']:.2%}", 18, INK, 600, "middle")
        if i < 2:
            p.line(42, y + 93, 1280, y + 93)
    p.line(40, 615, 1280, 615)
    p.text(
        42,
        651,
        "左图向左为首段提前。右图 CV 为三次 P95 的样本标准差除以均值。每次运行有 48 个用户直接触发请求。",
        17,
        MUTED,
    )
    p.text(
        42,
        681,
        "重复实验使用每档的第三份到达种子，独立于主表计分。极差反映这三次测量的范围。",
        17,
        MUTED,
    )
    return p.finish()


def generate(folder, complete=True):
    blocks, direct, stats = read_tables(folder, complete)
    from bench.online.triad.reproduce import table

    plots = {
        "effects.svg": effects(stats),
        "rates.svg": rates(blocks),
        "example.svg": case_study(table(folder / "delays.csv"), direct),
    }
    if stats.get("repeatability"):
        plots["variation.svg"] = variation(blocks, stats)
    return plots


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path, nargs="?", default=DEFAULT)
    p.add_argument("--check", action="store_true")
    p.add_argument("--partial", action="store_true")
    args = p.parse_args()
    for name, svg in generate(args.folder, not args.partial).items():
        path = args.folder / name
        if args.check:
            if path.read_text() != svg:
                raise ValueError("outdated figure " + name)
        else:
            path.write_text(svg)
        print(name)
