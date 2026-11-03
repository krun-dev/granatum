#!/usr/bin/env python3
"""Plot a completed summarize-performance.py summary (requires matplotlib)."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.font_manager import FontProperties
    font_path = Path("/System/Library/Fonts/Supplemental/Arial Unicode.ttf")
    font = FontProperties(fname=str(font_path)) if font_path.exists() else FontProperties()
    data = json.loads(args.summary.read_text())
    if data["run"]["status"] != "complete":
        parser.error("plots require a completed run")
    lookup = {(x["rows"], x["backend"], x["stage"]): x for x in data["groups"]}
    args.output.mkdir(parents=True, exist_ok=True)
    stages = [("hot", "热读"), ("segment_random", "Segment 点查"),
              ("base_random", "Base 点查"), ("write_batch_1", "写 1 行"),
              ("write_batch_10", "写 10 行"), ("write_batch_100", "写 100 行"),
              ("segment_range_1000", "Segment 范围"), ("base_range_1000", "Base 范围")]
    for rows in data["run"]["rows"]:
        fig, axes = plt.subplots(2, 1, figsize=(13, 8), layout="constrained")
        for ax, metric, title in zip(axes, ("p50_ms", "p99_ms"), ("中位延迟", "p99 延迟")):
            for offset, backend, label, color in ((-.18, "native", "本地 SQLite", "#6b7280"),
                                                   (.18, "granatum", "Granatum", "#147d92")):
                values = [lookup[rows, backend, stage][metric]["median"] for stage, _ in stages]
                lows = [lookup[rows, backend, stage][metric]["min"] for stage, _ in stages]
                highs = [lookup[rows, backend, stage][metric]["max"] for stage, _ in stages]
                ax.bar([i + offset for i in range(len(stages))], values, width=.34,
                       color=color, label=label, yerr=([a-b for a,b in zip(values,lows)],
                       [b-a for a,b in zip(values,highs)]), capsize=2)
            ax.set_yscale("log")
            ax.set_ylabel("毫秒（对数刻度）", fontproperties=font)
            description = ("：首轮结果（单次独立运行）" if data["run"]["repeats"] == 1
                           else "：各次独立重复的中位数，误差线为最小/最大")
            ax.set_title(title + description, fontproperties=font)
            ax.set_xticks(range(len(stages)), [label for _, label in stages], fontproperties=font)
            ax.grid(axis="y", alpha=.18)
            ax.legend(prop=font)
        fig.suptitle("真实 TOS 内网 · {} MiB payload · 单连接 · 非 HTTP".format(rows // 1024),
                     fontproperties=font, fontsize=15)
        fig.savefig(args.output / "latency-{}mib.png".format(rows // 1024), dpi=160)
        plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5), layout="constrained")
    labels, gets, byte_counts = [], [], []
    for rows in data["run"]["rows"]:
        for stage, label in (("segment_random", "Segment"), ("base_random", "Base")):
            group = lookup[rows, "granatum", stage]
            labels.append("{} MiB\n{}".format(rows // 1024, label))
            gets.append(group["http_get_per_query"]["median"])
            byte_counts.append(group["page_bytes_per_query"]["median"] / 1024)
    colors = ["#147d92", "#dc8b30"] * len(data["run"]["rows"])
    for ax, values, title in zip(axes, (gets, byte_counts), ("测量期 HTTP GET / 点查", "成功页面下载 KiB / 点查")):
        ax.bar(range(len(labels)), values, color=colors)
        ax.set_xticks(range(len(labels)), labels)
        ax.set_title(title, fontproperties=font)
        ax.grid(axis="y", alpha=.18)
        for i, value in enumerate(values):
            ax.text(i, value, "{:.2f}".format(value), ha="center", va="bottom", fontsize=10)
        ax.set_ylim(0, max(values) * 1.18)
    description = "首轮结果" if data["run"]["repeats"] == 1 else "各次重复中位数"
    fig.suptitle("冷随机点查：请求量与读取字节（" + description + "）", fontproperties=font, fontsize=14)
    fig.savefig(args.output / "read-amplification.png", dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    main()
