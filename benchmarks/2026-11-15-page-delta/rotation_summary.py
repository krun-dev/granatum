#!/usr/bin/env python3
"""Summarize existing bounded WAL rotation traces, separately from formal runs."""
import argparse
import json
import math
import statistics
from pathlib import Path


def distribution(values):
    values = sorted(values)
    return {
        "mean": statistics.mean(values),
        "p50": statistics.median(values),
        "p99": values[math.ceil(len(values) * 0.99) - 1],
        "max": max(values),
    }


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("run", type=Path)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
metadata = json.loads((args.run / "run.json").read_text())
if metadata.get("status") != "complete":
    parser.error("run is not complete")
stages = ("checkpoint", "get_view", "switch_rpc", "install_view")
rows = []
for path in sorted(args.run.glob("*/stdout.json")):
    result = json.loads(path.read_text())
    if not result.get("validation"):
        parser.error(f"result validation failed: {path}")
    history = result["wal_rotation_traces"]
    samples = [s for s in history["samples"] if s["completed"] and s["rotated"]]
    if not samples:
        parser.error(f"no completed rotations: {path}")
    variant = path.parent.name.rsplit("-", 1)[1]
    total = sum(s["total_ms"] for s in samples)
    rows.append({
        "variant": variant,
        "binary_sha256": metadata["builds"][variant],
        "artifact": str(path),
        "tps": result["tps"],
        "latency_ms": result["latency_ms"],
        "measured_rotations": result["rotations"],
        "retained_samples": len(history["samples"]),
        "dropped_samples": history["dropped"],
        "completed_rotations": len(samples),
        "forced_rotations": sum(s["forced"] for s in samples),
        "total_ms": distribution(s["total_ms"] for s in samples),
        "unaccounted_ms": distribution(s["unaccounted_ms"] for s in samples),
        "stages": {
            stage: {
                "ms": distribution(s[stage]["ms"] for s in samples),
                "share_of_summed_rotation_ms": sum(s[stage]["ms"] for s in samples) / total,
                "reads": {
                    kind: {
                        field: sum(s[stage][kind][field] for s in samples)
                        for field in ("calls", "bytes", "errors", "ms")
                    }
                    for kind in ("keeper_pages", "s3_range", "s3_object")
                },
            }
            for stage in stages
        },
    })
output = {
    "scope": "Diagnostic only; entire process history including load/warmup, not just the measured SQL window. Stage sums span concurrent writers, not wall time. Checkpoint includes SQLite/VFS and checkpoint_progress, which can synchronously call RetainView through Keeper/Raft. Read counters exclude this metadata RPC and background traffic; zero reads do not prove local-only execution.",
    "harness_change": "Only serializes the already-existing bounded trace; see rotation-probe.patch.",
    "run": metadata,
    "results": rows,
}
args.output.parent.mkdir(parents=True, exist_ok=True)
args.output.write_text(json.dumps(output, indent=2) + "\n")
