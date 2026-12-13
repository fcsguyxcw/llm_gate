"""把 results/ 里的压测结果画成 docs/images/bench.png。

uv run --with matplotlib python bench/plot.py
"""

import json
from pathlib import Path

import matplotlib.pyplot as plt

RESULTS = Path(__file__).parent / "results"
OUT = Path(__file__).parent.parent / "docs" / "images" / "bench.png"

INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
# (名称, 文件, 只取哪种 mode 的行, 颜色, 左图末端标签的上下偏移（点）)
SERIES = [
    ("直连假上游（对照）", "1_per_attempt_client.jsonl", "direct", "#257de0", 0),
    ("原版：每次新建客户端", "1_per_attempt_client.jsonl", "gateway", "#f47230", 9),
    ("共享连接池", "2_shared_pool.jsonl", None, "#00b894", -7),
    ("最终：共用 SSL 上下文", "4_final.jsonl", None, "#f2a600", 9),
]


def load(name, mode):
    rows, current = [], None
    for line in (RESULTS / name).read_text().splitlines():
        d = json.loads(line)
        if "mode" in d:
            current = d["mode"]
        elif mode is None or current == mode:
            rows.append(d)
    return rows


plt.rcParams["font.family"] = ["PingFang SC", "sans-serif"]
fig, (left, right) = plt.subplots(1, 2, figsize=(12, 4.6), dpi=160)
fig.patch.set_facecolor("white")

for label, name, mode, color, dy in SERIES:
    rows = load(name, mode)
    c = [r["concurrency"] for r in rows]
    left.plot(c, [r["ok_per_s"] for r in rows], color=color, lw=2, marker="o", ms=5,
              markeredgecolor="white", markeredgewidth=1.5)
    # 延迟只画成功率 ≥ 90% 的点：大部分请求失败时，剩下的少数成功请求的延迟没有代表性
    ok = [r for r in rows if r["success_rate"] >= 0.9]
    right.plot([r["concurrency"] for r in ok], [r["ttft_ms"]["p99"] for r in ok], color=color, lw=2,
               marker="o", ms=5, markeredgecolor="white", markeredgewidth=1.5)
    for ax, x, y, off in ((left, c[-1], rows[-1]["ok_per_s"], dy), (right, ok[-1]["concurrency"], ok[-1]["ttft_ms"]["p99"], 0)):
        ax.annotate(label, (x, y), xytext=(6, off), textcoords="offset points", va="center",
                    fontsize=8.5, color=INK)

for ax, title, ylabel in (
    (left, "吞吐：每秒成功完成的流式请求", "请求 / 秒"),
    (right, "首个内容块延迟 p99（只画成功率 ≥ 90% 的点）", "毫秒（对数刻度）"),
):
    ax.set_xscale("log")
    ax.set_xticks([1, 10, 50, 100, 200, 500, 1000])
    ax.set_xticklabels(["1", "10", "50", "100", "200", "500", "1000"])
    ax.set_xlim(0.8, 6000)
    ax.set_xlabel("并发流数量", color=INK2)
    ax.set_ylabel(ylabel, color=INK2)
    ax.set_title(title, loc="left", fontsize=11, color=INK)
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
    ax.tick_params(colors=INK2, labelsize=9)
right.set_yscale("log")
left.set_ylim(bottom=0)

fig.text(0.01, 0.01, "单进程网关，Apple M5；假上游每个流 20 块 × 50ms ≈ 1 秒；每档测 15 秒。"
         "直连在 1000 并发时封顶是因为压测端自己到了上限。详见 bench/README.md",
         fontsize=8, color=INK2)
fig.tight_layout(rect=(0, 0.04, 1, 1))
OUT.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(OUT, facecolor="white")
print(OUT)
