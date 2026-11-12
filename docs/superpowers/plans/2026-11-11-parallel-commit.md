# Parallel Keeper commit implementation plan

Keep the PR #6 SQL workload and compare leader appends that wait for flush against appends that make the entry readable while its flush runs. Use the upstream OpenRaft asynchronous storage interface. Gate state machine application on local durable completion in addition to OpenRaft's quorum check.

- [x] Adapt Keeper's OpenRaft integration and verify that older WAL records and checkpoints reopen after a coordinated restart. Cover chunked snapshot transfer on the new version.
- [x] Separate the synchronous append write and index publication from the asynchronous flush. Serialize writes, votes, truncation and purge against the outstanding flush. Prevent application on a failed flush.
- [x] Exercise a pending local flush, an uncertain append, crash points at the log flush boundary and a restart. Check that the state machine cannot apply before the local entry is durable.
- [x] Build one release binary and use fresh roots with the same caches for three-host SQL A/B on .6/.5/.7. Compare the measured 1-, 10- and 100-row transaction stages and correlate single-row samples with leader flush and follower acknowledgements.
