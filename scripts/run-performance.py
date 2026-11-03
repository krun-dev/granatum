#!/usr/bin/env python3
"""Run the opt-in Granatum/native SQLite comparison; credentials remain in memory."""
import argparse
import datetime
import getpass
import json
import os
from pathlib import Path
import resource
import re
import subprocess
import threading
import time
import uuid
from urllib.parse import urlsplit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--endpoint", default="https://tos-s3-cn-beijing.ivolces.com")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--prefix", default="dev/sqlite/perf")
    parser.add_argument("--rows", type=int, nargs="+", default=[65536, 262144])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--read-samples", type=int, default=500)
    parser.add_argument("--hot-samples", type=int, default=10000)
    parser.add_argument("--write-samples", type=int, default=1000)
    parser.add_argument("--large-batch-samples", type=int, default=100)
    parser.add_argument("--mixed-samples", type=int, default=500)
    parser.add_argument("--range-samples", type=int, default=20)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    url = urlsplit(args.endpoint)
    if (url.scheme != "https" or url.hostname != "tos-s3-cn-beijing.ivolces.com"
            or url.username or url.password or url.query or url.fragment or url.path not in ("", "/")):
        parser.error("this runner requires the selected Beijing TOS private HTTPS endpoint")
    if (not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", args.bucket)
            or args.prefix.strip("/") != "dev/sqlite/perf"):
        parser.error("a valid bucket and the dev/sqlite/perf prefix are required")
    if min(args.rows + [args.repeats, args.read_samples, args.hot_samples,
                       args.write_samples, args.large_batch_samples, args.mixed_samples, args.range_samples]) < 1:
        parser.error("sizes, repeats and sample counts must be positive")
    if args.smoke:
        args.rows, args.repeats = [1024], 1
        args.hot_samples = 100
        args.read_samples = args.write_samples = args.mixed_samples = 20
        args.large_batch_samples = 20
        args.range_samples = 2
    os.umask(0o077)
    ak = os.environ.get("S3_ACCESS_KEY_ID") or getpass.getpass("S3 access key (hidden): ")
    sk = os.environ.get("S3_SECRET_ACCESS_KEY") or getpass.getpass("S3 secret key (hidden): ")
    if not ak or not sk:
        parser.error("both S3 credentials are required")
    run_id = "run-" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex
    root = args.workdir / run_id
    root.mkdir(parents=True, exist_ok=False)
    s3_root = args.prefix.strip("/") + "/" + run_id
    base_env = dict(os.environ)
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        base_env.pop(name, None)
    base_env.update(S3_ACCESS_KEY_ID=ak, S3_SECRET_ACCESS_KEY=sk, S3_BUCKET=args.bucket,
                    S3_ENDPOINT=args.endpoint, S3_REGION="cn-beijing", S3_VIRTUAL_HOST_STYLE="true")
    metadata = {"run_id": run_id, "endpoint": args.endpoint, "bucket": args.bucket,
                "s3_root": s3_root, "binary": str(args.binary.resolve()),
                "rows": args.rows, "repeats": args.repeats, "smoke": args.smoke,
                "status": "running", "proxy_disabled": True,
                "sqlite_pager_kib": 2000, "granatum_page_cache_bytes": 4 * 1024 * 1024,
                "wal_autocheckpoint": 0, "synchronous": "FULL", "http_layer": False,
                "native_os_page_cache": "not flushed", "one_voter": True}
    metadata["sample_counts"] = {"hot": args.hot_samples, "read": args.read_samples,
        "write_batch_1_10": args.write_samples, "write_batch_100": args.large_batch_samples,
        "mixed": args.mixed_samples, "range": args.range_samples}
    metadata_path = root / "run.json"
    metadata_path.write_text(json.dumps(metadata, indent=2) + "\n")
    print(json.dumps({"run_directory": str(root), "s3_root": s3_root}), flush=True)

    def redact(text):
        return text.replace(ak, "[redacted]").replace(sk, "[redacted]")

    def execute(backend, action, case, stage, rows, repeat, **settings):
        env = dict(base_env)
        env.update(S3_ROOT=s3_root + "/rows-{}-repeat-{}".format(rows, repeat),
                   BENCH_CLUSTER_ID=run_id + "-{}-{}".format(rows, repeat),
                   BENCH_ROWS=str(rows), BENCH_SAMPLES=str(args.read_samples),
                   BENCH_BACKGROUND="false", BENCH_ROTATE_BYTES="1048576")
        env.update({key: str(value) for key, value in settings.items()})
        command = [str(args.binary.resolve()), "benchmark", backend, action, str(case)]
        print(json.dumps({"starting": stage, "backend": backend, "rows": rows,
                          "repeat": repeat}), flush=True)
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        started = time.monotonic()
        process = subprocess.Popen(command, env=env, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, universal_newlines=True,
                                   errors="replace")
        stop = threading.Event()
        high_water = [0]

        def monitor():
            while not stop.is_set():
                try:
                    for line in Path("/proc/{}/status".format(process.pid)).read_text().splitlines():
                        if line.startswith("VmHWM:"):
                            high_water[0] = max(high_water[0], int(line.split()[1]))
                except (OSError, ValueError):
                    pass
                stop.wait(.01)

        thread = threading.Thread(target=monitor, daemon=True)
        thread.start()
        try:
            stdout, stderr = process.communicate(timeout=3600)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
            raise RuntimeError("benchmark command timed out: " + stage)
        finally:
            stop.set()
            thread.join()
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        safe_stdout, safe_stderr = redact(stdout), redact(stderr)
        with (root / "commands.log").open("a") as log:
            log.write(json.dumps({"stage": stage, "backend": backend, "rows": rows,
                                  "repeat": repeat, "returncode": process.returncode,
                                  "stderr": safe_stderr, "stdout": safe_stdout}) + "\n")
        if process.returncode:
            raise RuntimeError("{} {} failed: {}".format(backend, stage, safe_stderr[-1800:]))
        result = json.loads(safe_stdout)
        result.update(stage=stage, rows=rows, repeat=repeat,
                      process_wall_seconds=time.monotonic() - started,
                      cpu_user_seconds=after.ru_utime - before.ru_utime,
                      cpu_system_seconds=after.ru_stime - before.ru_stime,
                      sampled_peak_rss_kib=high_water[0], settings=settings)
        if stage.startswith(("segment_", "base_")) and backend == "granatum":
            region = result["measured_before"]["region"]
            if region["archived_lsn"] != region["commit_lsn"]:
                raise RuntimeError("cold read requires fully archived data")
            if (stage.startswith("base_") and not args.smoke
                    and region["base_lsn"] == 0):
                raise RuntimeError("base cold read requires an installed Page Base")
            before_io = result["measured_before"]["archive_reads"]
            after_io = result["measured_after"]["archive_reads"]
            if not args.smoke and after_io["range_requests"] <= before_io["range_requests"]:
                raise RuntimeError("cold read did not fetch remote pages")
            if (stage.startswith("base_") and not args.smoke and
                    after_io["base_range_requests"] <= before_io["base_range_requests"]):
                raise RuntimeError("Page Base read did not fetch Base chunks")
        with (root / "samples.jsonl").open("a") as log:
            log.write(json.dumps(result) + "\n")
        print(json.dumps({"finished": stage, "backend": backend, "rows": rows,
                          "repeat": repeat, "p50_ms": result.get("latency", {}).get("p50_ms"),
                          "wall_seconds": result["process_wall_seconds"]}), flush=True)
        return result

    try:
        execute("granatum", "preflight", root / "probe", "protocol_preflight", 1, 0)
        for rows in args.rows:
            for repeat in range(args.repeats):
                backends = ["native", "granatum"] if repeat % 2 == 0 else ["granatum", "native"]
                for backend in backends:
                    case = root / "rows-{}-repeat-{}".format(rows, repeat) / backend
                    execute(backend, "init", case, "load", rows, repeat)
                    execute(backend, "tail", case, "tail", rows, repeat, BENCH_ROTATE_BYTES=1)
                    execute(backend, "hot", case, "hot", rows, repeat, BENCH_SAMPLES=args.hot_samples)
                    for batch in (1, 10, 100):
                        execute(backend, "writes", case, "write_batch_{}".format(batch), rows, repeat,
                                BENCH_BATCH=batch, BENCH_SAMPLES=(args.large_batch_samples
                                    if batch == 100 else args.write_samples))
                    for background in (False, True):
                        for pct in (10, 50):
                            execute(backend, "archive", case, "drain_before_mixed", rows, repeat)
                            execute(backend, "mixed", case, "mixed_{}_background_{}".format(pct, background),
                                    rows, repeat, BENCH_WRITE_PCT=pct, BENCH_SAMPLES=args.mixed_samples,
                                    BENCH_BACKGROUND=str(background).lower(), BENCH_ARCHIVE_INTERVAL_MS=1000)
                    execute(backend, "archive", case, "drain_before_segment", rows, repeat)
                    execute(backend, "random", case, "segment_random", rows, repeat, BENCH_ROTATE_BYTES=1)
                    for length in (100, 1000):
                        execute(backend, "range", case, "segment_range_{}".format(length), rows, repeat,
                                BENCH_ROTATE_BYTES=1, BENCH_RANGE=length, BENCH_SAMPLES=args.range_samples)
                    execute(backend, "compact", case, "compaction", rows, repeat)
                    execute(backend, "archive", case, "drain_after_compaction", rows, repeat)
                    execute(backend, "random", case, "base_random", rows, repeat, BENCH_ROTATE_BYTES=1)
                    execute(backend, "range", case, "base_range_1000", rows, repeat,
                            BENCH_ROTATE_BYTES=1, BENCH_RANGE=1000, BENCH_SAMPLES=args.range_samples)
        metadata["status"] = "complete"
    except Exception as error:
        metadata.update(status="failed", error=redact(str(error)))
        print(json.dumps({"error": metadata["error"]}), flush=True)
    finally:
        metadata["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        metadata_path.write_text(json.dumps(metadata, indent=2) + "\n")
    return 0 if metadata["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
