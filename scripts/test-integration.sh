#!/bin/sh
set -eu
export GRANATUM_BASE_DISK_CACHE_BYTES="${GRANATUM_BASE_DISK_CACHE_BYTES:-1073741824}"

# This gate intentionally exercises the unsafe local durability tier. Product
# startup is S3-required unless this exact opt-in is present.
export GRANATUM_UNSAFE_LOCAL_NO_S3=1

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
root="${GRANATUM_TEST_ROOT:-$project/.test-state}"
limit_root="${root}.wal-limit"
session_root="${root}.wal-session"
root_reset="$project/scripts/reset-test-root.py"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
tests="$project/tests/integration"

drop_disposable_state() {
  target=$1
  rm -rf "$target/page-server/pages"
  rm -f "$target/compute/main.anchor" \
    "$target/compute/main.anchor-wal" \
    "$target/compute/main.anchor-shm" \
    "$target/wal-service/state"
}

last_json_field() {
  path=$1
  field=$2
  python3 - "$path" "$field" <<'PY'
import json
import sys

lines = [line for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
print(json.loads(lines[-1])[sys.argv[2]])
PY
}

python3 "$root_reset" --project "$project" --default "$project/.test-state" \
  --purpose integration "$root"
python3 "$root_reset" --project "$project" \
  --default "$project/.test-state.wal-limit" --purpose integration-wal-limit \
  "$limit_root"
python3 "$root_reset" --project "$project" \
  --default "$project/.test-state.wal-session" --purpose integration-wal-session \
  "$session_root"
"$bin" run "$root" "$tests/compat.sql"
test ! -e "$root/page-server/main.db"
test ! -e "$root/wal-service/commits.log"

# The WAL xSync boundary is a transaction durability boundary only while the
# server-owned WAL/FULL settings remain fixed. User SQL must not weaken them.
for rejected in reject-storage-pragma reject-attach reject-vacuum; do
  if "$bin" run "$root" "$project/tests/$rejected.sql" >/dev/null 2>&1; then
    printf '%s\n' "$rejected was accepted" >&2
    exit 2
  fi
done

# Stream identity is replicated in Region state. A checkout mounted as another
# database must fail before any cached page or Compute WAL is trusted.
if DB_ID=identity-mismatch-test "$bin" status "$root" >/dev/null 2>&1; then
  printf '%s\n' 'Region state was accepted under the wrong database identity' >&2
  exit 2
fi

# Compute WAL, local state, and the bounded page cache are disposable. Region
# Raft must reconstruct the committed view without a local main database.
printf 'not-a-durable-frame' >>"$root/compute/main.anchor-wal"
"$bin" status "$root" >/dev/null
drop_disposable_state "$root"
"$bin" run "$root" "$tests/after-compute-loss.sql"
test ! -e "$root/page-server/main.db"
test ! -e "$root/wal-service/commits.log"

# Exercise multi-megabyte transactions, savepoint rollback, expression and
# partial indexes, WITHOUT ROWID, and TEMP sorting, then force another cold
# reconstruction from Region.
"$bin" run "$root" "$project/tests/vfs-stress.sql"
drop_disposable_state "$root"
"$bin" run "$root" "$project/tests/vfs-stress-verify.sql"
"$bin" status "$root"
test ! -s "$root/compute/main.anchor"

# A SQLite WAL file is a bounded, disposable connection/session artifact. A
# fresh idle connection rotates that WAL through Raft without publishing a new
# S3 base or discarding any Region history. This keeps foreground writes
# independent from storage-layer compaction.
GRANATUM_WAL_SESSION_ROTATION_BYTES=1 \
  "$bin" run "$session_root" "$project/tests/wal-session-seed.sql"
session_before="$session_root/wal-session-before.out"
session_after="$session_root/wal-session-after.out"
"$bin" status "$session_root" >"$session_before"
before_generation=$(last_json_field "$session_before" generation)
before_session_start=$(last_json_field "$session_before" wal_session_start_lsn)
before_base_lsn=$(last_json_field "$session_before" base_lsn)
before_archived_lsn=$(last_json_field "$session_before" archived_lsn)
before_retained=$(last_json_field "$session_before" retained_records)
session_count=0
while test "$session_count" -lt 12; do
  GRANATUM_WAL_SESSION_ROTATION_BYTES=1 \
    "$bin" run "$session_root" "$project/tests/wal-session-append.sql"
  session_count=$((session_count + 1))
done
"$bin" status "$session_root" >"$session_after"
after_generation=$(last_json_field "$session_after" generation)
after_session_start=$(last_json_field "$session_after" wal_session_start_lsn)
after_base_lsn=$(last_json_field "$session_after" base_lsn)
after_archived_lsn=$(last_json_field "$session_after" archived_lsn)
after_retained=$(last_json_field "$session_after" retained_records)
test "$after_generation" -eq "$before_generation"
test "$after_session_start" -gt "$before_session_start"
test "$after_base_lsn" -eq "$before_base_lsn"
test "$after_archived_lsn" -eq "$before_archived_lsn"
test "$after_retained" -gt "$before_retained"
GRANATUM_WAL_SESSION_ROTATION_BYTES=1 \
  "$bin" run "$session_root" "$project/tests/wal-session-verify.sql"
test ! -e "$session_root/page-server/main.db"

# A transaction that exceeds the Compute-WAL hard limit must fail before the
# Region commit. Compare authoritative LSNs instead of a removed local log.
wal_limit_bytes=16777216
GRANATUM_MAX_COMPUTE_WAL_BYTES=$wal_limit_bytes \
  "$bin" run "$limit_root" "$project/tests/storage-limit-setup.sql"
before_status="$limit_root/before-status.out"
after_status="$limit_root/after-status.out"
GRANATUM_MAX_COMPUTE_WAL_BYTES=$wal_limit_bytes \
  "$bin" status "$limit_root" >"$before_status"
before_lsn=$(last_json_field "$before_status" commit_lsn)
limit_error="$limit_root/overflow.err"
if GRANATUM_MAX_COMPUTE_WAL_BYTES=$wal_limit_bytes \
  "$bin" run "$limit_root" "$project/tests/storage-limit-overflow.sql" \
  >"$limit_root/overflow.out" 2>"$limit_error"; then
  printf '%s\n' 'oversize WAL transaction unexpectedly committed' >&2
  exit 2
fi
if ! grep -Eq 'rc=13|database or disk is full' "$limit_error"; then
  printf '%s\n' 'oversize WAL transaction returned the wrong error:' >&2
  sed -n '1,80p' "$limit_error" >&2
  exit 2
fi
GRANATUM_MAX_COMPUTE_WAL_BYTES=$wal_limit_bytes \
  "$bin" status "$limit_root" >"$after_status"
after_lsn=$(last_json_field "$after_status" commit_lsn)
test "$after_lsn" -eq "$before_lsn"
drop_disposable_state "$limit_root"
GRANATUM_MAX_COMPUTE_WAL_BYTES=$wal_limit_bytes \
  "$bin" run "$limit_root" "$project/tests/storage-limit-verify.sql"

printf '%s\n' 'granatum: sparse VFS and Region recovery checks passed'
