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
    A --> J[Immutable local Journal bytes]
    A --> I[Derived metadata / page offsets]
    J --> S[Independent archive Segment]
    I --> S
    S --> T[TOS]
    T --> P[Batch page reader]
    P --> D[PageBlock decoder]
    D --> C[Compute page cache / SQLite]
    P --> B[Compaction: same PageBlock codec]
    B --> T
```

`PageBlock` is shared by commit transport, Raft payloads, Journal objects and compacted Page Base chunks. Each block contains a 40-byte header (decoded size, stored size, decoded-page checksum and representation checksum), followed by either raw or `lz4_flex` bytes. A page is always a complete image. Incompressible pages stay raw. The decoder has a page-sized output bound and checks both representation and decoded identity.

There are no dictionaries, base-page references, delta chains, new persistent tables or additional cache layers. Commit bytes pass unchanged through Raft and Journal; compaction encodes complete pages with the same codec. Page indexes store variable encoded offsets and lengths. Single-page Page Base reads use the batch reader rather than a second decoding path. Apply validates the reconstructed SQLite WAL checksum chain; immutable metadata/index consumers can inspect encoded blocks without expanding transactions.

Archive admission charges the encoded immutable bytes actually retained by Keeper. SQLite WAL session capacity continues to charge the uncompressed upper bound; compression cannot extend a Compute WAL session past its capacity. Existing bounded page/object caches remain enabled. This distinction is safe because there are no retained decoded dictionaries. The normal archive pipeline remains unchanged.

The first experiment also used bounded one-level dictionary deltas. Despite much smaller output, its extra state, reclamation and archive fragmentation regressed some sustained workloads, especially the 8-database / 1 MiB partial-update working set. The final implementation removes that machinery rather than keeping an alternative runtime path. Prototype results are diagnostic evidence, not final acceptance results. No old-format decoder is retained; existing test data must be recreated.

## Reproduction and comparison

Use `runner.py` separately on the three authorized NVMe hosts (`10.132.16.74`, `10.132.20.114`, `10.132.32.4`). Each case serially pairs `main`, candidate `delta`, and native `sqlite` **on the same host**; different hosts run independently. The native engine is the same linked SQLite and uses the identical SQL trace. Each Granatum case uses one Compute process and one Keeper process, one Region, internal TOS, and loopback Compute–Keeper traffic. These are single-node comparisons, not three-replica quorum numbers.

Place separately built binaries at `ROOT/main` and `ROOT/delta`, plus `scripts/keeper-test-cluster.py` as `ROOT/keeper-test-cluster.py`. `reads.py` additionally uses `ROOT/scripts/compare-sqlite.py`. Feed the TOS credential JSON on stdin; do not put credentials in arguments or artifact files. Every run uses an isolated local directory, cgroup, cluster identity and TOS prefix. Binaries must not be replaced while an associated test is running.

- Main and candidate builds include the identical `multidb` benchmark driver; the main product source is otherwise the base commit. Record binary SHA-256 and source revision.
- One writer per database, synchronous transactions, WAL + FULL durability for native SQLite. Native WAL checkpoint/reset and Granatum WAL rotation are included in timings. Threshold: 64 MiB. Default admission backlog: 128 MiB; archive target: 64 MiB; background archive interval: 10 seconds. No CPU limit.
- Aggregate cgroup memory limit: 8 GiB for all owned processes in a case. Compute page cache: 128 MiB. Keeper Page Base disk cache: 1 GiB; Journal disk cache: 256 MiB. SQLite pager defaults to 2000 KiB in both engines; native also uses the OS page cache. Cgroup peak includes file cache and diagnostic processes. Any memory limit hit invalidates an unrestricted throughput claim.
- Load precedes a 5-second warmup, then a 60-second sustained measurement. Each writer remains resident. Validation checks row count, update sum and every final payload. Report TPS, rows/s, changed-value bytes/s, P99/P99.9, CPU, process I/O, archive/TOS counters, backlog and peak memory. Timers are inclusive: do not add nested/parallel timings as wall time.
- Counter workloads: 1024 rows/database, 1024 pseudorandom payload bytes/row, indexed integer updates; 1/10/100/1000 rows per transaction; 1/32 resident writing databases.
- Large-value workloads: 32 rows/database, 64 KiB/1 MiB BLOB, one row per transaction; 1/8 resident databases. `partial` changes the first 32 bytes of an otherwise pseudorandom BLOB; `replace` alternates two independent pseudorandom full values; `compressible` alternates uniform full values. All update the indexed integer as well. Full replacement SQL includes a hex literal; its construction contributes to wall TPS and SQL parsing contributes to UPDATE time in both engines.
- Kernel `write_bytes` is process-accounted I/O, not a direct NVMe device throughput measurement. Report cancelled writes separately. Upload bytes/transaction over the measured interval have boundary error when backlog changes; always retain beginning/end backlog counters.

`reads.py` loads 65,536 rows with 1024-byte pseudorandom payloads and makes 4096 indexed single-row updates. Granatum is measured both with Journal history and after compaction into Page Base; SQLite uses its local database. Every cold sequence begins with enabled, empty Compute and Keeper caches; native cold uses `posix_fadvise(DONTNEED)` only on its own fsynced database files, then `mincore` verifies zero resident pages. No host-wide cache clearing is used.

A cold sequence performs 1000 random point reads or 50 ranges of 1000 rows, allowing ordinary warming during that sequence. It does **not** clear caches after each query. Warm reads scan the same working set outside the clock, then measure 10,000 points or 1000 ranges. Record startup separately from the first query; record process-wide GETs separately from query-window GETs because startup and prefetch also read TOS. This working set fits the configured Compute cache.

Use `summarize.py RAW_ROOT --output OUTPUT` to reduce saved artifacts. Two-second smoke results are excluded from summaries. Failed runs and superseded candidate hashes must remain explicitly labeled rather than pooled with acceptance measurements.
