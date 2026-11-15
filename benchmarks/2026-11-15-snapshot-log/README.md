# Local checkpoint and Raft log reclamation

Branch: `codex/local-snapshot-log`. Product changes: `521f8f7`, `c3fc6fc` and `fc65eb9`, based on main
`92285c29655cfbf73527b9894796140dab9900c4`, plus instrumentation-only commits
`5667974` and `4af4a96`. The receipt-ring experiment remains on
`codex/commit-path-profile`; it is not included here.

## Data ownership

```mermaid
flowchart LR
    SQL[SQL commit] --> RPC[Keeper RPC]
    RPC --> Q[Per-Region batch queue]
    Q --> A[Archive capacity admission]
    A --> R[Append current Raft segment]
    R --> SYNC[fsync before acknowledgement]
    SYNC --> APPLY[Ordered apply to memory state]
    APPLY --> ACK[SQL acknowledgement]
    APPLY -. consistent MVCC cut .-> CUT[Snapshot at the existing 1024-log cadence]
    CUT --> PARTS[Reuse unchanged immutable Journal parts]
    PARTS --> NEW[Write and sync new parts]
    NEW --> MANIFEST[Atomically publish checkpoint manifest]
    MANIFEST --> CPGC[Remove obsolete checkpoint parts]
    MANIFEST --> PURGE[Durable Raft purge marker]
    PURGE --> RM[Publish retained segment list then unlink old prefix]
    APPLY -. background .-> TOS[Archive construction and TOS upload]
    TOS --> CONF[Ordered Decide / Confirm via Raft]
    CONF --> CREDIT[Release unarchived capacity]
    CREDIT -. wakes .-> A
    CONF --> MEMGC[Bounded pass: rows / indexes / payload reclamation]
```

The checkpoint remains the local state-machine recovery baseline. Raft replays
its committed suffix after startup; uncommitted records are not promoted to
committed state by local replay. Checkpoint data is authoritative recovery
storage, not an additional cache. The same checksummed, self-contained wire
snapshot is still used for Raft transfer; no delta chain or new background
worker is introduced.

Local checkpoint storage owns one atomic manifest and immutable content-checked
Journal parts. Sequence groups of 256 rows, split at approximately 4 MiB, keep
unchanged interior parts reusable. Metadata is rewritten at each cut. Snapshot
construction still scans and validates the state and builds a wire image in
memory; this change does not eliminate those CPU and memory costs.

The Raft manifest owns an ordered list of segments. Appends use the final
segment; a segment is sealed at 16 MiB. Reclamation publishes a shorter list and
unlinks its obsolete prefix rather than copying live records. A separate stable
lock inode preserves exclusive ownership across manifest renames. New files
are synced before publication, and the manifest plus its directory are synced
before old files are removed. Recovery rejects missing referenced files and
corrupt sealed segments; only an incomplete active append tail is truncated.

The first candidate exposed payload GC starvation: its prioritized early returns
serviced Journal/index deletions continuously while delaying arena reclamation.
The final candidate coalesces up to eight bounded rounds of logical deletion,
then performs one complete ownership mark/sweep on the existing worker. It removes
the old 1024-object partial sweep, which repeated a full live-table scan each
time, and drops large buffers outside the arena write lock. The intermediate
per-batch GC variant fixed retention but regressed partial-update throughput;
its results are kept separately in `results/per-batch-gc`.
MVCC pins still protect active readers; a regression test keeps
Journal pruning pending while checking that unpinned payloads are reclaimed.
No new worker or configurable limit is introduced.

Local formats intentionally change, as the project is not deployed. Old local
stores cannot be opened by this branch. No compatibility reader is retained.
Snapshot cadence, commit durability, archive cadence and backpressure budgets
are unchanged. The diagnostic snapshot deferral from the previous experiment
is not used in any formal comparison.

## Reproduction

Correctness and release builds run on `10.132.0.5`. Performance runs on
`10.132.16.74`, `10.132.20.114`, and `10.132.32.4` in parallel. Each performance
host runs its variants serially, with variant order rotated between hosts and
cases. Each result is paired with SQLite from the same host.

Place the reference binary at `$ROOT/main`, the candidate at `$ROOT/delta`, and
copy `runner.py` and `scripts/keeper-test-cluster.py` to `$ROOT`. Feed the existing
TOS credentials to stdin through the secure channel; do not include credentials
in command-line arguments or saved artifacts.

```sh
python3 "$ROOT/runner.py" --root "$ROOT" --host "$HOST" --slot "$SLOT" \
  --case counter-b1-w1 --case counter-b1-w32 --case counter-b10-w32 \
  --case partial-64k-w8 --case replace-1024k-w1
```

Each case uses fresh directories and a unique internal TOS prefix, 5 seconds of
warmup and 60 measured seconds. One Compute process and one Keeper process,
one Region and one replica run on each host; each writer owns a distinct
resident database. Thus `w32` means 32 databases, not 32 writers fighting over
one SQLite file. Rows, mutation and batching match between variants. Readback
validation happens after all measurement threads finish.

Granatum keeps background archive and recovery publication enabled, with
automatic Base compaction disabled, matching the previous comparison. The
budgets are Compute cache 128 MiB, Keeper Base cache 1 GiB, Journal cache
256 MiB, archive target 64 MiB, backlog 128 MiB, archive interval 10 seconds,
aggregate cgroup memory 8 GiB, and no CPU quota. SQLite uses the same linked
SQLite engine, WAL + FULL, 2000 KiB connection cache, no mmap, and automatic WAL
checkpoint disabled. This is the established 60-second durable-write comparison;
it does not establish SQLite's indefinite checkpoint/space steady state or
three-replica Granatum performance. Neither side drops kernel caches.

Formal runs have tracing/profiling disabled and no snapshot override. The
reducer rejects diagnostic runs, incomplete runs, failed validation, mismatched
memory/cache budgets and memory-limit hits. Process `write_bytes` is kernel
process I/O accounting, not SSD media writes. New checkpoint byte counters count
application bytes written/reused, not NVMe write amplification.

```sh
python3 benchmarks/2026-11-15-snapshot-log/summarize.py "$RAW" \
  --output benchmarks/2026-11-15-snapshot-log/results \
  --candidate-sha256 "$CANDIDATE_SHA256"
```

Recovery checks cover immutable-part reuse, snapshot transfer and restart,
missing/corrupt parts, interrupted part/manifest publication and reclamation,
segment rotation, conflicting suffix truncation, purge, votes, missing/corrupt
sealed segments, OpenRaft's storage contract, and process crashes plus TOS
restore. Unit log tests use 128 KiB segments to force the same rotation/reclaim
boundaries. Production and process tests use 16 MiB segments. These are process
crash and corruption-injection checks, not physical power-cut experiments.
See `validation/initial`, `validation/final` and the results for actual pass counts.

`followup.py ROOT HOST SLOT --full` runs the full matrix and then separate
8-second diagnostic windows (1-second warmup). Without `--full`, it repeats the
two single-row cases before diagnostics. `--diagnostic-only` skips formal trials.
Raw trace files remain on their source hosts with SHA-256 indexes; compact
joined summaries are retained locally. The pooled slow-tail figure combines
each trial's slowest 0.1%, not percentiles added across phases.

To reproduce compact reports after checkout, extract `evidence.tar.gz` into
`benchmarks/results/` from the repository root. Formal final results are in
`results/final/`; `results/initial/` records the earlier candidate and its
repeat trials. `checksums.sha256` covers the report, code, validation logs and
compressed evidence. Raw evidence is retained without rewriting measurements.

The final matrix first runs `partial-64k-w8` alone to check the discovered
regression. `followup.py ROOT HOST SLOT --rest` then runs the remaining four
cases and the independent diagnostics with the same candidate binary.
