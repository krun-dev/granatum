#!/bin/sh
set -eu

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

rm -rf "$base"
mkdir -p "$base"

# An incomplete framed command must be discarded. A complete but unsynced
# command is in the normal commit-ambiguity window and may be present or absent.
# Once the command file has been synced, recovery must retain it even though the
# client never received an acknowledgement.
run_commit_case command-log-after-partial-write verify-base.sql
run_commit_case command-log-after-write verify-either.sql
run_commit_case command-log-after-file-sync verify-commit.sql
run_commit_case command-log-after-directory-sync verify-commit.sql

# Page replay and atomic state replacement are independently restartable. The
# materialized page file can be written twice, while the durable command log
# remains the authority.
run_rollover_case page-replay-after-file-sync
run_rollover_case state-after-temp-sync
run_rollover_case state-after-rename

printf '%s\n' 'granatum: 7 deterministic crash-boundary checks passed'
