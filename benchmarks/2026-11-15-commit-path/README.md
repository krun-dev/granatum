# Same-host commit-path investigation

Base: `92285c29655cfbf73527b9894796140dab9900c4` (`origin/main`, PR #16). Branch: `codex/commit-path-profile`.

This work first extends the existing benchmark-only, opt-in trace, without changing commit semantics or wire/storage formats. Requests are joined by `(Region, request_id)` and then by their Raft log index. `CLOCK_MONOTONIC` is comparable only between processes on the same host/boot; do not join timestamps across the three hosts. The instrumentation uses bounded event buffers. Diagnostic and trace-disabled throughput measurements remain separate.

The captured SQL span covers COMMIT, not UPDATE or WAL maintenance. It includes Compute capture/preparation, routing, RPC encode/exchange/decode, server dispatch, gateway queue, admission/encoding, Raft scheduling, append-slot wait, append, sync-worker scheduling, sync, dispatch to apply, state-lock wait, apply, response, and Compute publication. A network-facing gap includes kernel scheduling and framing; it is not pure wire transit. Shared-batch phases are the latency experienced by each request, not per-transaction amortized work. Missing, repeated and unordered spans are explicitly counted rather than filled with zeros.

Keeper trace export uses a local runner-configured file so a large diagnostic snapshot does not require changing the normal RPC frame limit. The path is never provided by a remote RPC caller. The Compute trace is exported in benchmark output after the timed loop. Formal runs disable the trace. Data loading and result validation remain outside measured counters, with the existing all-writer barrier.

The paired runner preserves the prior same-machine SQLite method: 1 Compute + 1 Keeper + 1 Region, single replica, local RPC, internal TOS; native SQLite uses the same linked engine and SQL, WAL + FULL; aggregate 8 GiB, Compute cache 128 MiB, Keeper Base disk cache 1 GiB and Journal cache 256 MiB. WAL rotation is 64 MiB, backlog 128 MiB, archive target 64 MiB. Archive and recovery publication stay on; automatic Base compaction stays off. Each trial uses fresh local state and an isolated TOS prefix; credentials are read on stdin.

The prior rotation trace's checkpoint span also contains `checkpoint_progress()` and potentially a synchronous `RetainView` RPC through Raft. It does not establish that all checkpoint time is local CPU/I/O. This investigation does not assume that locks, fsync, or that maintenance span are the dominant small-transaction cost.

`analyze_trace.py CASE_DIRECTORY --output OUTPUT` joins diagnostic artifacts and partitions each complete SQL COMMIT into consecutive, nonoverlapping intervals. Compare all commits and the same slowest 1% / 0.1% cohorts. Archive raw results and exact binary/source hashes with the final report.
