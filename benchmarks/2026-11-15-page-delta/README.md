# Unified independent page encoding

Base: `e763bea24294c8edafa36d83fb078a5cb5805f4c` (`origin/main`). Implementation branch: `codex/unified-page-lz4`. The rejected dictionary prototype is preserved at `bd03bbe` on `codex/page-delta-codec`.

This is a format-breaking experiment, not a deployed format migration. No old-format decoder is retained. Performance acceptance depends on the paired measurements, not the compression ratio.

## Data path

```mermaid
flowchart LR
    SQL[SQLite WAL capture] --> E[PageBlock encoder]
    E --> RPC[Commit RPC]
    RPC --> R[Raft durable log]
    R --> A[Apply: reconstruct and verify WAL checksums]
    A --> J[Immutable Journal bytes in memory]
    A --> I[Derived redb metadata in memory / page offsets]
    A --> ACK[ACK after Raft durability and apply]
    J --> S[Independent archive Segment]
    I --> S
    S --> T[TOS]
    T --> OC[Bounded Keeper object disk cache]
    OC --> P[Batch page reader]
    J --> P
    P --> D[PageBlock decoder]
    D --> C[Compute page cache / SQLite]
    P --> B[Compaction: same PageBlock codec]
    B --> T
```

`PageBlock` is shared by commit transport, Raft payloads, Journal objects and compacted Page Base chunks. Each block contains a 40-byte header (decoded size, stored size, decoded-page checksum and representation checksum), followed by either raw or `lz4_flex` bytes. A page is always a complete image. Incompressible pages stay raw. The decoder has a page-sized output bound and checks both representation and decoded identity.

There are no dictionaries, base-page references, delta chains, new persistent tables or additional cache layers. Commit bytes pass unchanged through Raft and Journal; compaction encodes complete pages with the same codec. Page indexes store variable encoded offsets and lengths. Single-page Page Base reads use the batch reader rather than a second decoding path. Apply validates the reconstructed SQLite WAL checksum chain; immutable metadata/index consumers can inspect encoded blocks without expanding transactions.

Archive admission charges the encoded immutable bytes actually retained by Keeper. SQLite WAL session capacity continues to charge the uncompressed upper bound; compression cannot extend a Compute WAL session past its capacity. Existing bounded page/object caches remain enabled. This distinction is safe because there are no retained decoded dictionaries. Archive selection also accounts for its page indexes and footer, and a batch bounded by index space remains eligible for pipelining. Snapshot validation expands one page at a time and uses the already-validated LSN order for receipt lookup.

The first experiment also used bounded one-level dictionary deltas. Despite much smaller output, its extra state, reclamation and archive fragmentation regressed some sustained workloads, especially the 8-database / 1 MiB partial-update working set. The final implementation removes that machinery rather than keeping an alternative runtime path. Prototype results are diagnostic evidence, not final acceptance results. No old-format decoder is retained; existing test data must be recreated.

## Reproduction and comparison

Use `runner.py` separately on the three authorized NVMe hosts (`10.132.16.74`, `10.132.20.114`, `10.132.32.4`). Each case serially pairs `main`, candidate `delta`, and native `sqlite` **on the same host**; different hosts run independently. The native engine is the same linked SQLite and uses the identical SQL trace. Each Granatum case uses one Compute process and one Keeper process, one Region, internal TOS, and loopback Compute–Keeper traffic. These are single-node comparisons, not three-replica quorum numbers.

Place separately built binaries at `ROOT/main` and `ROOT/delta`, plus `scripts/keeper-test-cluster.py` as `ROOT/keeper-test-cluster.py`. `reads.py` additionally uses `ROOT/scripts/compare-sqlite.py`. Feed the TOS credential JSON on stdin; do not put credentials in arguments or artifact files. Every run uses an isolated local directory, cgroup, cluster identity and TOS prefix. Binaries must not be replaced while an associated test is running.

- Main and candidate builds include the identical `multidb` benchmark driver; the main product source is otherwise the base commit. Record binary SHA-256 and source revision.
- One writer per database, synchronous transactions, WAL + FULL durability for native SQLite. Native WAL checkpoint/reset and Granatum WAL rotation are included in timings. Threshold: 64 MiB. Default admission backlog: 128 MiB; archive target: 64 MiB; background archive interval: 10 seconds. Automatic Page Base compaction is disabled in both Granatum variants to isolate commit and archive behavior; read tests explicitly compact before the Page Base stages. No CPU limit.
- Aggregate cgroup memory limit: 8 GiB for all owned processes in a case. Compute page cache: 128 MiB. Keeper Page Base disk cache: 1 GiB; Journal disk cache: 256 MiB. SQLite pager defaults to 2000 KiB in both engines; native also uses the OS page cache. Cgroup peak includes file cache and diagnostic processes. Any memory limit hit invalidates an unrestricted throughput claim.
- Load precedes a 5-second warmup, then a 60-second sustained measurement. Each writer remains resident. All writers wait at a barrier after the timed loop until the process/CPU/I/O/TOS counters are captured, so result validation cannot contaminate another writer's measurement. Validation checks row count, update sum and every final payload. Report TPS, rows/s, changed-value bytes/s, P99/P99.9, CPU, process I/O, archive/TOS counters, backlog and peak memory. Timers are inclusive: do not add nested/parallel timings as wall time.
- Counter workloads: 1024 rows/database, 1024 pseudorandom payload bytes/row, indexed integer updates; 1/10/100/1000 rows per transaction; 1/32 resident writing databases.
- Large-value workloads: 32 rows/database, 64 KiB/1 MiB BLOB, one row per transaction; 1/8 resident databases. `partial` changes the first 32 bytes of an otherwise pseudorandom BLOB; `replace` alternates two independent pseudorandom full values; `compressible` alternates uniform full values. All update the indexed integer as well. Full replacement SQL includes a hex literal; its construction contributes to wall TPS and SQL parsing contributes to UPDATE time in both engines.
- Kernel `write_bytes` is process-accounted I/O, not a direct NVMe device throughput measurement. Report cancelled writes separately. Upload bytes/transaction over the measured interval have boundary error when backlog changes; always retain beginning/end backlog counters.

`reads.py` loads 65,536 rows with 1024-byte pseudorandom payloads and makes 4096 indexed single-row updates. Granatum is measured both with Journal history and after compaction into Page Base; SQLite uses its local database. Every cold sequence begins with enabled, empty Compute and Keeper caches; native cold uses `posix_fadvise(DONTNEED)` only on its own fsynced database files, then `mincore` verifies zero resident pages. No host-wide cache clearing is used.

A cold sequence performs 1000 random point reads or 50 ranges of 1000 rows, allowing ordinary warming during that sequence. It does **not** clear caches after each query. Warm reads scan the same working set outside the clock, then measure 1,000,000 points or 20,000 ranges. Record startup separately from the first query; record process-wide GETs separately from query-window GETs because startup and prefetch also read TOS. This working set fits the configured Compute cache.

Use `summarize.py RAW_ROOT --output OUTPUT` to reduce saved artifacts. Two-second smoke results are excluded from summaries. Failed runs and superseded candidate hashes must remain explicitly labeled rather than pooled with acceptance measurements.

`suite.py` runs the host's matrix, cold/warm reads and the repeated large working-set case serially. All three hosts run independently. It checks the candidate hash before starting. The final 30-second cache-capacity and commit-trace probes have only two variants and are excluded from formal summaries. `trace_summary.py TRACE --output OUTPUT` joins Sync, Apply and Commit spans by Raft index; it reports retained/matched counts because the bounded trace can discard older events. Those spans describe Keeper proposals, not complete SQL transactions, and do not include the gateway queue.

Keeper phase milliseconds divided by SQL transaction count are amortized work. Batching means that these values are not the latency experienced by one transaction. `sql_txns_per_sync` includes maintenance flushes in its denominator. The mean and worst-transaction stage plots use phases recorded on the same SQL transaction; nested Keeper phase counters are not added to them.

These are 60-second windows with archive, snapshot/recovery publication and WAL rotation enabled, not an hours-long production capacity test. The matrix has one paired trial per case, except the repeated 1 MiB / 8-database partial update. For low-TPS cases P99.9 is determined by only a few transactions. Hosts run concurrently against internal TOS, so shared-service variation remains possible. Do not infer statistical significance from a small percentage difference or generalize this matrix to automatic-compaction or three-replica deployments.

## Validation

The final implementation is commit `f70e054`; build and source hashes are in `provenance.json`. `validation.json` records the remote gates: 288 library tests, strict Clippy, CLI/integration tests, Raft/TOS recovery and publication failpoints, compaction failpoints, deterministic chaos with BLOBs and lost caches, cross-feature wire checks, and SQL conformance (2024 passed, 27 existing skips, zero failures).

`large_recovery.py BINARY OUTPUT_JSON` adds explicit 1 MiB random and 1 MiB compressible replacements in one atomic SQL request. It crashes before and after the apply transaction, starts with only Keeper files and an empty Compute, validates both complete payloads, then publishes and restores from TOS and validates them again. Its wall times come from the correctness host and are not mixed into the NVMe performance results. The fixture initializes an empty durable state before enabling the failpoint, so it cannot accidentally crash while replaying an older load transaction.

The 1 MiB / 8-database partial-update working set exceeds the shared 128 MiB Compute cache and exhibited substantial variance in exploratory runs. The final matrix therefore repeats this case on all three hosts after their original matrix and read tests, rotating variant order. Those repeats must remain distinguishable by host and run ID; compare paired ratios and retain the spread rather than presenting one favorable trial.

The 384 MiB Compute-cache probe on `10.132.32.4` is a separate diagnostic for the 1 MiB partial-update working set, under the same aggregate 8 GiB limit. Its two variants are excluded from formal 128 MiB acceptance summaries. It tests whether page misses dominate UPDATE; it is not reported as a codec improvement.

Both variants reached an 8 GiB cgroup peak in the 32-writer / 1000-row transaction case without OOM or failed charges. A zero `memory.failcnt` does not rule out reclaim pressure. The formal results retain that equal aggregate budget; an additional 16 GiB probe on the same host uses `--memory-gib 16` and remains separate from the formal matrix. Application cache sizes stay unchanged.

The final WAL rotation probe runs `compressible-1024k-w8` for 30 seconds on `10.132.32.4`, with main and candidate binaries built in separate diagnostic directories. `rotation-probe.patch` only serializes the existing bounded rotation trace in the benchmark result; production logic and trace instrumentation are unchanged. These binaries have distinct hashes in `provenance.json` and never replace formal binaries. The trace covers the entire process, including load/warmup, and its per-stage sums across concurrent writers are not wall time. The checkpoint span includes both SQLite/VFS work and `checkpoint_progress`, which can synchronously retain a read view through Keeper/Raft. Read counters do not count that metadata RPC; zero reads do not prove local-only execution or imply that background archiving stopped. Extract `rotation-evidence.tar.gz`, then run `python3 rotation_summary.py rotation-raw/paired-/d998973be9 --output results/rotation.json` to reproduce its separate summary.

Additional Base cold-range repetitions use `reads.py --only-base-range` with the same cache and memory settings; each invocation creates an independent dataset. They are explicitly diagnostic and excluded from the formal cold/warm read summary.

The initial complete-page build (`3d3b3e3`) failed the 8-database / 64 KiB compressible replacement case: physical-byte-only batching exceeded the 8 MiB combined index/footer format limit, archiving stopped, then the 128 MiB backlog filled. The final build accounts for both payload and index space and adds a regression reproducing that failure. Those initial measurements are superseded, even where individual cases completed. The final suite first stress-checks 64 KiB and 1 MiB highly compressible replacements before proceeding with its formal cases.
