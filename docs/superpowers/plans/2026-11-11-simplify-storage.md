# Storage simplification implementation plan

Use the Region Journal, Page Base and RecoveryRoot for manual checkpoint and recovery. Delete the standalone frozen WAL/catalog pipeline. Start an empty database from its deterministic SQLite image; Keeper records stream creation atomically with the Journal event. MAIN resolves retained cuts via Keeper. Keep native SQLite checkpoint, Raft snapshots, request receipts, GC fences and WAL limits.

- Exercise checkpoint → recover-open from fresh local state on an S3 test server, including a second commit after checkpoint. Route checkpoint through archive, compact and RecoveryRoot. Retire catalog-specific archive/restore/set-current in favor of the existing Region commands.
- Remove the old catalog codecs, state, RPCs, restore and direct snapshot reads. Reject incompatible persisted state and wire formats explicitly; document the migration boundary. Run existing Journal, native checkpoint, compaction, restore and failure injection tests.
- Use upstream SQLite bindings while linking the existing amalgamation, with the same compile flags and VFS. Verify VFS, SQL and upstream SQLite compatibility tests.
- Replace decoded immutable indexes with weighted, concurrent Moka caches. Preserve object verification and keep existing foreground range budgets. Run reader, compaction and cache correctness tests.
- Run the repository correctness gates; record any unavailable environments. Defer performance runs.
