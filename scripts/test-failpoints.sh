#!/bin/sh
set -eu

export GRANATUM_ALLOW_LOCAL_CHECKPOINT=1

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="${GRANATUM_FAILPOINT_TEST_ROOT:-$project/.failpoint-state}"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
tests="$project/tests/failpoints"

expect_crash() {
  point=$1
  shift
  output="$base/$point.log"
  set +e
  GRANATUM_FAILPOINT="$point" "$@" >"$output" 2>&1
  result=$?
  set -e
  if [ "$result" -ne 86 ]; then
    printf '%s\n' "failpoint $point returned $result instead of 86" >&2
    sed -n '1,120p' "$output" >&2
    exit 2
  fi
  if ! grep -F "crashing at failpoint $point" "$output" >/dev/null; then
    printf '%s\n' "failpoint $point did not identify itself" >&2
    sed -n '1,120p' "$output" >&2
    exit 2
  fi
}

drop_compute() {
  root=$1
  rm -f "$root/compute/main.anchor" \
    "$root/compute/main.anchor-wal" \
    "$root/compute/main.anchor-shm"
}

run_commit_case() {
  point=$1
  verification=$2
  root="$base/$point"
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/setup.sql" >/dev/null
  expect_crash "$point" env DB_ID="failpoint-$point" \
    "$bin" run "$root" "$tests/commit.sql"
  drop_compute "$root"
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/$verification" >/dev/null
}

run_rollover_case() {
  point=$1
  root="$base/$point"
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/setup.sql" >/dev/null
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/commit.sql" >/dev/null
  expect_crash "$point" env DB_ID="failpoint-$point" "$bin" rollover "$root"
  drop_compute "$root"
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/verify-commit.sql" >/dev/null
}

run_page_replay_case() {
  point=page-replay-after-file-sync
  root="$base/$point"
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/setup.sql" >/dev/null
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/commit.sql" >/dev/null
  rm -f "$root/page-server/main.db"
  expect_crash "$point" env DB_ID="failpoint-$point" "$bin" status "$root"
  drop_compute "$root"
  DB_ID="failpoint-$point" "$bin" run "$root" "$tests/verify-commit.sql" >/dev/null
}

rm -rf "$base"
mkdir -p "$base"

# These failures happen while PageServer is materializing its disposable local
# replay cache, after Region Raft has already committed the transaction.  A
# partial or unsynced cache record must be discarded and fetched again from the
# authoritative Region; the committed row may never disappear.
run_commit_case command-log-after-partial-write verify-commit.sql
run_commit_case command-log-after-write verify-commit.sql
run_commit_case command-log-after-file-sync verify-commit.sql
run_commit_case command-log-after-directory-sync verify-commit.sql

# Page replay and atomic state replacement are independently restartable. The
# materialized page file can be written twice, while Region Raft remains the
# authority.
run_page_replay_case
run_rollover_case state-after-temp-sync
run_rollover_case state-after-rename

printf '%s\n' 'granatum: 7 deterministic crash-boundary checks passed'
