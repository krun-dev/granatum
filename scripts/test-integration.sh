#!/bin/sh
set -eu

export GRANATUM_ALLOW_LOCAL_CHECKPOINT=1

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
root="${GRANATUM_TEST_ROOT:-$project/.test-state}"
corrupt_root="${root}.corrupt"
limit_root="${root}.wal-limit"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
tests="$project/tests/integration"

rm -rf "$root"
rm -rf "$corrupt_root"
rm -rf "$limit_root"
"$bin" run "$root" "$tests/compat.sql"

# The WAL xSync boundary is only a transaction durability boundary while the
# server-owned WAL/FULL settings remain fixed. User SQL must not weaken them.
if "$bin" run "$root" "$project/tests/reject-storage-pragma.sql" >/dev/null 2>&1; then
  printf '%s\n' 'storage-critical PRAGMA was accepted' >&2
  exit 2
fi

# A complete record with a bad checksum is durable corruption, not a torn tail.
# Startup must fail closed and must not truncate the evidence.
cp -R "$root" "$corrupt_root"
corrupt_log="$corrupt_root/wal-service/commits.log"
corrupt_size=$(wc -c <"$corrupt_log")
printf '\377' | dd of="$corrupt_log" bs=1 seek=64 count=1 conv=notrunc 2>/dev/null
if "$bin" status "$corrupt_root" >/dev/null 2>&1; then
  printf '%s\n' 'corrupted durable command log was accepted' >&2
  exit 2
fi
test "$(wc -c <"$corrupt_log")" -eq "$corrupt_size"
rm -rf "$corrupt_root"

# Stream identity is part of every durable record. A directory mounted as a
# different database must be rejected before recovery applies any page.
if DB_ID=identity-mismatch-test "$bin" status "$root" >/dev/null 2>&1; then
  printf '%s\n' 'durable command log was accepted under the wrong database identity' >&2
  exit 2
fi

"$bin" rollover "$root"
"$bin" run "$root" "$tests/after-rollover.sql"
# Simulate a process dying after extra Compute-WAL bytes and a partial durable
# record header were written. Restart must truncate both to the durable prefix.
printf 'not-a-durable-frame' >>"$root/compute/main.anchor-wal"
printf 'partial-record' >>"$root/wal-service/commits.log"
"$bin" status "$root"
rm -f "$root/compute/main.anchor" "$root/compute/main.anchor-wal" "$root/compute/main.anchor-shm"
"$bin" run "$root" "$tests/after-compute-loss.sql"
"$bin" rollover "$root"
"$bin" run "$root" "$tests/final-check.sql"

# Exercise a multi-megabyte transaction, savepoint rollback, partial and
# expression indexes, WITHOUT ROWID and TEMP sorting. Then delete all Compute
# files so recovery has to rebuild from the durable WAL command log.
"$bin" run "$root" "$project/tests/vfs-stress.sql"
rm -f "$root/compute/main.anchor" "$root/compute/main.anchor-wal" "$root/compute/main.anchor-shm"
"$bin" run "$root" "$project/tests/vfs-stress-verify.sql"
"$bin" rollover "$root"
"$bin" run "$root" "$project/tests/vfs-stress-verify.sql"
"$bin" status "$root"
test ! -s "$root/compute/main.anchor"

# A transaction that would grow the Compute WAL beyond the hard limit must
# fail before durability, preserve the previous log prefix, and remain clean
# after the disposable Compute files are lost.
"$bin" run "$limit_root" "$project/tests/storage-limit-setup.sql"
limit_log="$limit_root/wal-service/commits.log"
limit_log_size=$(wc -c <"$limit_log")
limit_error="$limit_root/overflow.err"
if "$bin" run "$limit_root" "$project/tests/storage-limit-overflow.sql" \
  >"$limit_root/overflow.out" 2>"$limit_error"; then
  printf '%s\n' 'oversize WAL transaction unexpectedly committed' >&2
  exit 2
fi
if ! grep -Eq 'rc=13|database or disk is full' "$limit_error"; then
  printf '%s\n' 'oversize WAL transaction returned the wrong error:' >&2
  sed -n '1,80p' "$limit_error" >&2
  exit 2
fi
test "$(wc -c <"$limit_log")" -eq "$limit_log_size"
rm -f "$limit_root/compute/main.anchor" \
  "$limit_root/compute/main.anchor-wal" \
  "$limit_root/compute/main.anchor-shm"
"$bin" run "$limit_root" "$project/tests/storage-limit-verify.sql"
"$bin" rollover "$limit_root"
"$bin" run "$limit_root" "$project/tests/storage-limit-verify.sql"
printf '%s\n' 'granatum: Rust VFS compatibility checks passed'
