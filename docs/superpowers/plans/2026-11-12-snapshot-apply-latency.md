# Raft snapshot apply latency implementation plan

Reduce contention between Region snapshot construction and foreground apply. Release the redb read view as soon as the snapshot owns its data, copy immutable FileStore payloads outside the writer mutex, and validate the retained WAL from borrowed page bytes. Preserve the checkpoint format, the captured Raft cut, and all integrity checks.

- [x] Cover retained WAL corruption and the consistency of a captured MVCC cut.
- [x] Shorten shared-resource holds and remove repeated full WAL validation. Add benchmark-only timings for the snapshot stages and slow apply work.
- [x] Verify recovery, snapshot installation and concurrent apply with the full remote suite.
- [x] Compare three-node SQL throughput and latency, including the Raft index window around automatic snapshot creation. Publish only after verification.
