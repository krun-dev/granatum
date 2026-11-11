# Default cache implementation plan

> **For agentic workers:** Use superpowers:executing-plans to implement this plan in the current checkout.

**Goal:** Enable bounded Keeper object caching by default, align test configurations and compare the original refactor baseline with the completed working tree under identical cache settings.

**Architecture:** Reuse the existing immutable object cache and its integrity/version checks. Set its default budget to 1 GiB per Keeper; retain explicit zero for cache-disabled tests. Keep Compute cache budgets equal within each before/after workload.

**Tech Stack:** Rust, existing object cache and Moka, shell/Python test runners, local MinIO.

**Spec:** `AGENT.MD` and the user's instruction to implement and run correctness/performance checks.

## Global constraints

- Reuse `codex/simplify-storage-first-pass` and preserve the existing uncommitted refactor.
- No compatibility work, no new cache layer, no durability or checksum relaxation.
- Normal tests explicitly use `GRANATUM_BASE_DISK_CACHE_BYTES=1073741824`; cold tests start with empty caches, not disabled caching.
- Baseline is clean commit `b97febe`; apply the same cache environment to both binaries without modifying baseline code.
- No commits, pushes or deployment are needed for this request.

## Review focus

- Default caching must reuse objects across restart without changing old-snapshot or truncate behavior.
- Test stores need stable cache namespaces; a missing namespace must not cause production stores to alias.
- Explicit zero and small budgets must remain available for cache fault/eviction tests.
- Direct test scripts and remote test processes must receive the same budget as Makefile entry points.
- Performance runs must record configuration, cold/warm state, repeated rounds and exact binary/source fingerprints.

## Task 1: Default and test configurations

- [x] Change the resident-base restart test to use normal host binding; run it without the environment override and observe failure before changing the default.
- [x] Set the production default to 1 GiB, give the in-memory test store an explicit namespace, and remove test-only reader rebinding.
- [x] Set explicit cache defaults in Makefile, standalone shell/Python test entry points and benchmark environments; update operations documentation.
- [x] Run the focused test, cache tests, full Rust suite, integration/failpoint/multinode/chaos gates and S3 recovery/GC gates.

## Task 2: Matched comparison

- [x] Build the current release with benchmark features; reuse the verified clean baseline binary.
- [x] Run four alternating paired query/write rounds and maintenance/recovery workflows with identical 1 GiB Keeper cache budgets and equal Compute budgets.
- [x] Verify restored data; record archive/compact/publish/restore plus first full read and object-store I/O.
- [x] Review changes and save a reproducible configuration, raw outputs and concise comparison; report any regressions or limitations.
