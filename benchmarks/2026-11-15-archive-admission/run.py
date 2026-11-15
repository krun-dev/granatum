#!/usr/bin/env python3
"""Run one trace and one rotated formal matrix with the existing paired runner."""
import argparse
import os
from pathlib import Path
import subprocess
import sys

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("root", type=Path)
parser.add_argument("host")
parser.add_argument("slot")
parser.add_argument("--traces-only", action="store_true")
args = parser.parse_args()

credentials = sys.stdin.buffer.read()
base = [
    sys.executable, str(args.root / "runner.py"),
    "--root", str(args.root), "--host", args.host, "--slot", args.slot,
    "--case", "counter-b1-w32", "--case", "counter-b10-w32",
]
env = dict(os.environ)
for name in ("GRANATUM_RAFT_SNAPSHOT_LOGS", "GRANATUM_BENCH_COMMIT_TRACE", "GRANATUM_BENCH_ARCHIVE_TRACE"):
    env.pop(name, None)
env.update(
    GRANATUM_ARCHIVE_TARGET_BYTES="67108864",
    GRANATUM_ARCHIVE_ADMISSION_WAIT_MS="20000",
    GRANATUM_ARCHIVE_ADMISSION_POLL_MS="25",
)


def run(name, options, settings):
    with (args.root / (name + ".log")).open("w") as log:
        subprocess.run(base + options, env=settings, input=credentials,
                       stdout=log, stderr=subprocess.STDOUT, check=True)


run("candidate-trace", ["--variant", "delta", "--seconds", "40"],
    dict(env, GRANATUM_BENCH_ARCHIVE_TRACE="1"))
if not args.traces_only:
    run("formal", [], env)
