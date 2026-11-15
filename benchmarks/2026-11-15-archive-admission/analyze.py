#!/usr/bin/env python3
"""Summarize archive stages and SQL admission on the same monotonic clock."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

MIB = 1024**2


def distribution(values):
    values = sorted(values)
    if not values:
        return {}
    return {
        "n": len(values),
        "p50": median(values),
        "p95": values[int((len(values) - 1) * .95)],
        "max": values[-1],
        "sum": sum(values),
    }


def ms(ns):
    return ns / 1e6


def events(log):
    for line in log.read_text().splitlines():
        if line.startswith("archive-span "):
            _, stage, region, revision, start, end, size, seq = line.split()
            assert region == "1"
            yield stage, int(revision), int(start), int(end), int(size), int(seq)


def summarize(row, log):
    window_start, window_end = row["archive_window_ns"]
    revisions = defaultdict(dict)
    stages = defaultdict(list)
    measured = []
    for stage, revision, start, end, size, seq in events(log):
        assert end >= start
        if stage not in {"admitted", "successor_short", "schedule", "head_scan"}:
            assert stage not in revisions[revision], (stage, revision)
            revisions[revision][stage] = (start, end, size, seq)
        overlap = min(end, window_end) - max(start, window_start)
        if overlap > 0 or start == end and window_start <= start < window_end:
            measured.append((stage, revision, start, end, size, seq))
            if window_start <= end < window_end:
                stages[stage].append(ms(end - start))
    gaps = defaultdict(list)
    waits = defaultdict(list)
    puts = []
    sizes = []
    scheduled_mib = []
    for stage, revision, start, end, size, _ in measured:
        prev = revisions.get(revision - 1, {})
        if stage == "segment_put":
            puts.append((max(start, window_start), min(end, window_end)))
            sizes.append(size / MIB)
            if "segment_put" in prev:
                prev_start, prev_end, _, _ = prev["segment_put"]
                if prev_start <= start:
                    gaps["put_start_minus_prev_put_end"].append(ms(start - prev_end))
                if "release" in prev:
                    gaps["put_start_minus_prev_release"].append(ms(start - prev["release"][1]))
        if stage == "schedule":
            scheduled_mib.append(size / MIB)
            if "release" in prev:
                gaps["schedule_minus_prev_release"].append(ms(start - prev["release"][1]))
        if stage == "admitted":
            same = revisions[revision]
            release = same["release"][1]
            assert end >= release
            waits["observed_after_release_ms"].append(ms(end - release))
            waits["admission_before_release_ms"].append(ms(max(0, release - start)))
            # Attribute only overlapping wall time. The successor can execute
            # simultaneously, so count the releasing segment's stages only.
            for name, (s, e, _, _) in same.items():
                overlap = min(e, release, end) - max(s, start)
                if overlap > 0:
                    waits[name].append(ms(overlap))
    put_ns = sum(end - start for start, end in puts)
    covered_ns = 0
    work_end = window_start
    for start, end in sorted(puts):
        covered_ns += max(0, end - max(start, work_end))
        work_end = max(work_end, end)
    first, last = row["keeper_before"][0], row["keeper_after"][0]
    timing = {
        stage: {k: last["timing"][stage][k] - first["timing"][stage][k] for k in ("ms", "calls", "bytes")}
        for stage in ("archive", "archive_build", "archive_upload", "archive_decide", "archive_confirm", "admission_wait")
    }
    return {
        "host": row["host"],
        "case": row["case"],
        "variant": row["variant"],
        "binary_sha256": row["binary_sha256"],
        "tps": row["tps"],
        "p99_ms": row["latency_ms"]["p99"],
        "p999_ms": row["latency_ms"]["p999"],
        "archive_failures": last["archiver"]["failures"],
        "http": {k: last["s3_http"][k] - first["s3_http"][k] for k in last["s3_http"]},
        "timing": timing,
        "span_ms": {name: distribution(xs) for name, xs in stages.items()},
        "segment_mib": distribution(sizes),
        "schedule_backlog_mib": distribution(scheduled_mib),
        "gaps_ms": {name: distribution(xs) for name, xs in gaps.items()},
        "admission_ms": {name: distribution(xs) for name, xs in waits.items()},
        "put_active_equivalents": put_ns / (window_end - window_start),
        "put_busy_fraction": covered_ns / (window_end - window_start),
        "overlap_fraction": (put_ns - covered_ns) / (window_end - window_start),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sha256", help="only summarize this binary")
    args = parser.parse_args()
    results = []
    for samples in sorted(args.root.rglob("samples.jsonl")):
        for line in samples.read_text().splitlines():
            row = json.loads(line)
            if args.sha256 and row["binary_sha256"] != args.sha256:
                continue
            if not row.get("archive_window_ns"):
                continue
            assert row["validation"] and row["regions"] == 1 and row["writers"] == 32
            run = samples.parent / (row["case"] + "-" + row["variant"])
            results.append(summarize(row, run / "keepers" / "node-1-0.log"))
    args.output.write_text(json.dumps(results, indent=2) + "\n")
    print(f"{len(results)} traced results")


if __name__ == "__main__":
    main()
