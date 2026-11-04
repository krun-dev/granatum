#!/usr/bin/env python3
"""Plot old/new Granatum measurements without mixing reused system baselines."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('result', type=Path)
    parser.add_argument('--previous', type=Path, required=True)
    args = parser.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.font_manager import FontProperties
    font_path = Path('/System/Library/Fonts/Supplemental/Arial Unicode.ttf')
    font = FontProperties(fname=str(font_path)) if font_path.exists() else FontProperties()
    datasets = [json.loads((p / 'summary.json').read_text()) for p in [args.previous, args.result]]
    assert all(d['status'] == 'complete' for d in datasets)
    lookups = [{(r['rows'], r['topology'], r['stage']): r for r in d['groups']} for d in datasets]
    stages = [('hot', '热读'), ('write_batch_1', '写 1 行'), ('write_batch_10', '写 10 行'),
              ('write_batch_100', '写 100 行'), ('segment_random', '合并前点查'),
              ('base_random', '合并后点查'), ('segment_range_1000', '合并前范围'),
              ('base_range_1000', '合并后范围')]
    styles = [(0, 'one', '旧单节点', '#97bfc3'), (1, 'one', '新单节点', '#137c89'),
              (0, 'three', '旧三节点', '#e7c7a0'), (1, 'three', '新三节点', '#b96a17')]
    for size in [65536, 262144]:
        fig, axes = plt.subplots(2, 1, figsize=(14, 8), layout='constrained')
        for ax, metric, title in zip(axes, ['p50_ms', 'wall_ops_per_second'],
                ['p50 延迟 · 毫秒（越低越好）', '吞吐 · 次/秒，写入为事务/秒（越高越好）']):
            for i, (which, mode, label, color) in enumerate(styles):
                groups = [lookups[which][size, mode, stage][metric] for stage, _ in stages]
                values = [g['median'] for g in groups]
                ax.bar([j + (i - 1.5) * .2 for j in range(len(stages))], values, width=.19,
                    color=color, label=label,
                    yerr=([g['median']-g['minimum'] for g in groups],
                          [g['maximum']-g['median'] for g in groups]), capsize=2)
            ax.set_yscale('log')
            ax.set_title(title, fontproperties=font)
            ax.set_xticks(range(len(stages)), [label for _, label in stages], fontproperties=font)
            ax.grid(axis='y', alpha=.15)
            ax.legend(prop=font, ncol=4)
        fig.suptitle(f'{size//1024} MiB payload · 同机不同批次 · 三轮中位数及最小/最大\n'
                     '本轮仅重跑 Granatum；新增 8 MiB 节点范围缓存', fontproperties=font, fontsize=14)
        fig.savefig(args.result / f'comparison-{size//1024}mib.png', dpi=160)
        plt.close(fig)


if __name__ == '__main__':
    main()
