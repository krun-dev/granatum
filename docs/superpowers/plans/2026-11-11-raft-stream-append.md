# Raft AppendEntries streaming implementation plan

OpenRaft 0.10's default adapter waits for each peer RPC response before sending the next request to the same peer. Use its native streaming hook for a bounded, full-duplex Keeper TCP connection. Keep the existing vote, snapshot and unary AppendEntries paths. An older Keeper can decline the stream handshake and continue through unary RPC. Raft owns ordering, conflict handling and the durable acknowledgement. The leader still waits for its own durable log before apply.

- [x] Add a regression that waits for two requests before returning the first acknowledgement.
- [x] Implement the native streaming hook and follower dispatch, with bounded unacknowledged requests, cancellation, deadlines and acknowledgement validation.
- [x] Verify failover, snapshots, a large transaction and mixed transport across peers.
- [x] Compare streaming and unary on the same three-node release binary in normal and delayed follower runs.
- [x] Open a PR only after verification and the SQL performance comparison.
