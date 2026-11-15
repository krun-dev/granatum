#!/usr/bin/env python3
"""Plot intervals from measured archives, preserving real PUT overlap."""
import argparse
import json
from pathlib import Path

from analyze import events
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("root", type=Path)
parser.add_argument("--baseline-sha256", required=True)
parser.add_argument("--candidate-sha256", required=True)
parser.add_argument("--host", default="10.132.20.114")
parser.add_argument("--case", default="counter-b10-w32")
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
parts = {
    "head_scan": ("Journal selection", "#76787d"),
    "successor_scan": ("Journal selection", "#76787d"),
    "build": ("Segment build", "#57a79c"),
    "segment_put": ("Segment PUT", "#2c67a3"),
    "decide": ("Decide / Confirm", "#c82e57"),
    "cache_retain": ("Local cache retain", "#a754a5"),
    "commit_put": ("ArchiveCommit PUT / readback", "#d19a33"),
    "commit_readback": ("ArchiveCommit PUT / readback", "#d19a33"),
    "confirm_raft": ("Decide / Confirm", "#c82e57"),
}
fig, axes = plt.subplots(2, 1, figsize=(12, 6.6), layout="constrained", sharex=True)
legend = {}
cases = [
    ("Baseline", args.baseline_sha256),
    ("Two balanced upload slots", args.candidate_sha256),
]
for (title, digest), ax in zip(cases, axes):
    options = []
    for samples in sorted((args.root / args.host).rglob("samples.jsonl")):
        for line in samples.read_text().splitlines():
            row = json.loads(line)
            if row["binary_sha256"] != digest:
                continue
            if row["case"] != args.case or not row.get("archive_window_ns"):
                continue
            lo, hi = row["archive_window_ns"]
            path = samples.parent / (row["case"] + "-" + row["variant"]) / "keepers/node-1-0.log"
            trace = list(events(path))
            releases = {rev for stage, rev, _, end, _, _ in trace
                        if stage == "release" and lo <= end < hi}
            options.extend((end - start, rev, lo, trace) for stage, rev, start, end, _, _ in trace
                           if stage == "admitted" and lo <= start < end < hi
                           and all(r in releases for r in range(rev - 1, rev + 3)))
    assert options, (args.root, args.host, args.case, title)
    # The illustrative window is the longest observed admission stall for
    # which the previous and next two confirmations are in the same sample.
    _, center, _, trace = max(options, key=lambda x: x[0])
    chain = [x for x in trace if center - 1 <= x[1] <= center + 2]
    first = min(start for stage, _, start, *_ in chain if stage in parts)
    t = lambda n: (n - first) / 1e6
    for stage, rev, start, end, _, _ in chain:
        if stage in parts:
            label, color = parts[stage]
            legend[label] = ax.barh(rev, t(end) - t(start), left=t(start),
                                    color=color, height=.55)
        elif stage == "release":
            legend["Credit released"] = ax.scatter(t(end), rev, color="#151515", s=18,
                                                    zorder=5, marker="D")
        elif stage == "admitted" and rev == center:
            legend["Admission wait"] = ax.barh(center + 3, t(end) - t(start),
                                               left=t(start), color="#aa625a", height=.38)
    ax.set_yticks(range(center - 1, center + 4),
                  [f"r{n}" for n in range(center - 1, center + 3)] + ["wait"])
    ax.invert_yaxis()
    ax.grid(axis="x", alpha=.2)
    ax.set_ylabel("Archive revision")
    ax.set_xlabel("Milliseconds from first work in this window")
    ax.set_title(title, loc="left")

fig.suptitle(f"{args.host} · 32 writer databases · 10 rows / transaction\n"
             "Measured sequence around the largest complete admission stall")
fig.legend(list(legend.values()), list(legend), loc="outside lower center", ncol=4)
fig.savefig(args.output, dpi=160)
