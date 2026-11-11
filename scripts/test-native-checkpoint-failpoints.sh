#!/bin/sh
set -eu
export GRANATUM_BASE_DISK_CACHE_BYTES="${GRANATUM_BASE_DISK_CACHE_BYTES:-1073741824}"
project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$project"
# A fresh lazy-head Runtime intentionally has no WAL to checkpoint. The Rust
# process fixture commits a new transaction, then crashes during its real
# native checkpoint/reset, and restarts with and without disposable state.
"${CARGO:-cargo}" test --locked --features test-failpoints --lib native_checkpoint_crash_process_matrix -- --exact app::manager::tests::native_checkpoint_crash_process_matrix --nocapture
