#!/usr/bin/env python3
"""Summarize raw benchmark samples without pooling independent repetitions."""
import argparse
import csv
import json
import math
from pathlib import Path
import statistics


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)]


def delta(item, section, field):
    before = item.get("measured_before", item.get("before", {})).get(section, {}).get(field, 0)
    after = item.get("measured_after", item.get("after", {})).get(section, {}).get(field, 0)
    return after - before


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--partial", action="store_true")
    args = parser.parse_args()
    metadata = json.loads((args.run / "run.json").read_text())
    if metadata["status"] != "complete" and not args.partial:
        parser.error("run is incomplete; --partial is required for diagnostic summaries")
    args.output.mkdir(parents=True, exist_ok=True)
    samples = [json.loads(line) for line in (args.run / "samples.jsonl").read_text().splitlines()]
    records = []
    for item in samples:
        count = item.get("latency", {}).get("count", 0)
        measured = bool(item.get("measured_before", item.get("before")))
        record = {key: item[key] for key in ("backend", "stage", "rows", "repeat")}
        record.update(samples=count, payload_mib=item["rows"] / 1024,
                      startup_ms=item.get("startup_ms"),
                      preparation_ms=item.get("preparation_ms"),
                      maintenance_ms=item.get("maintenance_ms"),
                      process_seconds=item["process_wall_seconds"],
                      user_cpu_seconds=item["cpu_user_seconds"],
                      system_cpu_seconds=item["cpu_system_seconds"],
                      peak_rss_mib=item["sampled_peak_rss_kib"] / 1024,
                      compaction_ms=item.get("compaction_ms"),
                      load_seconds=item.get("load_wall_seconds"),
                      load_archive_ms=item.get("manual_archive_ms"))
        for metric in ("p50_ms", "p95_ms", "p99_ms", "max_ms", "wall_ops_per_second", "wall_seconds"):
            record[metric] = item.get("latency", {}).get(metric)
        for operation in ("read", "write"):
            values = item.get(operation + "_samples_ms", [])
            for label, fraction in (("p50", .5), ("p95", .95), ("p99", .99)):
                record[operation + "_" + label + "_ms"] = percentile(values, fraction)
        for field in ("get", "head", "put", "post", "delete", "http_errors", "transport_errors"):
            record["http_" + field] = delta(item, "s3_http", field) if measured else None
        for field in ("range_requests", "base_range_requests", "range_bytes",
                      "index_cache_hits", "base_cache_hits", "summary_skips"):
            record[field] = delta(item, "archive_reads", field) if measured else None
        record["http_get_per_query"] = record["http_get"] / count if count else None
        record["page_bytes_per_query"] = record["range_bytes"] / count if count else None
        record["base_requests_per_query"] = record["base_range_requests"] / count if count else None
        record["page_cache_hits"] = delta(item, "vfs", "page_cache_hits") if count else None
        record["page_cache_misses"] = delta(item, "vfs", "page_cache_misses") if count else None
        for field in ("calls", "connects", "reused"):
            record["rpc_" + field] = delta(item, "rpc", field) if measured else None
        for field in ("close_ms", "open_ms", "archive_work_ms", "gc_wait_ms", "reopens"):
            record["connection_" + field] = delta(item, "connection_maintenance", field) if count else None
        phases = ("rpc", "raft_wait", "raft_append", "raft_metadata", "apply", "apply_metadata", "payload_sync", "archive", "archive_build", "archive_upload", "archive_decide", "archive_confirm", "recovery", "compaction", "compaction_source", "compaction_upload", "range_read", "object_get", "object_put")
        for phase in phases:
            before = item.get("measured_before", item.get("before", {})).get("timing", {}).get(phase, {})
            after = item.get("measured_after", item.get("after", {})).get("timing", {}).get(phase, {})
            for field in ("calls", "ms", "bytes"):
                record["timing_" + phase + "_" + field] = after.get(field, 0) - before.get(field, 0) if measured else None
        for field in ("commit_lsn", "archived_lsn", "base_lsn"):
            record[field] = item.get("measured_before", item.get("before", {})).get("region", {}).get(field)
        archiver_before = item.get("measured_before", item.get("before", {})).get("archiver", {})
        archiver_after = item.get("measured_after", item.get("after", {})).get("archiver", {})
        for field in ("attempts", "completed_batches", "failures"):
            record["archiver_" + field] = archiver_after.get(field, 0) - archiver_before.get(field, 0)
        records.append(record)
    with (args.output / "per-repeat.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    groups = {}
    for record in records:
        groups.setdefault((record["rows"], record["backend"], record["stage"]), []).append(record)
    summary = []
    excluded = {"backend", "stage", "rows", "repeat", "payload_mib", "commit_lsn", "archived_lsn", "base_lsn"}
    for (rows, backend, stage), group in sorted(groups.items()):
        entry = {"rows": rows, "payload_mib": rows / 1024, "backend": backend,
                 "stage": stage, "repetitions": len({row["repeat"] for row in group})}
        for field in records[0]:
            if field in excluded:
                continue
            values = [row[field] for row in group if row[field] is not None]
            if values:
                entry[field] = {"median": statistics.median(values), "min": min(values), "max": max(values)}
        summary.append(entry)
    (args.output / "summary.json").write_text(json.dumps({"run": metadata, "groups": summary}, indent=2) + "\n")
    print(json.dumps({"status": metadata["status"], "records": len(records), "groups": len(summary)}))


if __name__ == "__main__":
    main()
