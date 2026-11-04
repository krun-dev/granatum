#!/bin/sh
set -eu

# Local failpoint cases do not run an object store. Keep the unsafe policy
# explicit so a missing production S3 configuration can never look like this.
export GRANATUM_UNSAFE_LOCAL_NO_S3=1

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="${GRANATUM_FAILPOINT_TEST_ROOT:-$project/.failpoint-state}"
root_reset="$project/scripts/reset-test-root.py"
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
  grep -F "crashing at failpoint $point" "$output" >/dev/null
}

drop_disposable_state() {
  root=$1
  rm -rf "$root/page-server/pages"
  rm -f "$root/compute/main.anchor" \
    "$root/compute/main.anchor-wal" \
    "$root/compute/main.anchor-shm" \
    "$root/wal-service/state" \
    "$root/wal-service/state.tmp"
}

run_state_cache_case() {
  point=$1
  root="$base/$point"
  db_id="failpoint-$point"
  DB_ID="$db_id" "$bin" run "$root" "$tests/setup.sql" >/dev/null
  DB_ID="$db_id" "$bin" run "$root" "$tests/commit.sql" >/dev/null

  # The crash is inside replacement of a disposable local state cache. Region
  # Raft already contains the committed transaction and is the only recovery
  # authority; deleting every local cache must therefore be harmless.
  expect_crash "$point" env DB_ID="$db_id" "$bin" status "$root"
  drop_disposable_state "$root"
  DB_ID="$db_id" "$bin" run "$root" "$tests/verify-commit.sql" >/dev/null
  test ! -e "$root/page-server/main.db"
  test ! -e "$root/wal-service/commits.log"
}

run_empty_base_case() {
  point=$1
  root="$base/$point"
  db_id="failpoint-$point"

  # Creating the Raft stores, publishing the immutable EmptyBase and
  # replicating its digest are three different durable operations. Every
  # boundary must be restartable without deleting Keeper state or falling
  # back to a local database file.
  expect_crash "$point" env DB_ID="$db_id" "$bin" status "$root"
  DB_ID="$db_id" "$bin" run "$root" "$tests/setup.sql" >/dev/null
  DB_ID="$db_id" "$bin" run "$root" "$tests/verify-base.sql" >/dev/null
  test ! -e "$root/page-server/main.db"
  test ! -e "$root/wal-service/commits.log"
}

run_compute_commit_case() {
  point=$1
  expected=$2
  disposable=$3
  root="$base/$point-$disposable"
  db_id="failpoint-$point-$disposable"
  DB_ID="$db_id" "$bin" run "$root" "$tests/setup.sql" >/dev/null
  expect_crash "$point" env DB_ID="$db_id" "$bin" run "$root" "$tests/commit.sql"
  if [ "$disposable" = drop ]; then
    drop_disposable_state "$root"
  fi
  # With stale local WAL present or all Compute state gone, only Keeper's
  # committed prefix is authoritative. A pre-submit tail must never leak.
  DB_ID="$db_id" "$bin" run "$root" "$tests/$expected.sql" >/dev/null
}

python3 "$root_reset" --project "$project" --default "$project/.failpoint-state" \
  --purpose failpoints "$base"

run_empty_base_case empty-base-before-publish
run_empty_base_case empty-base-after-publish
run_empty_base_case empty-base-after-initialize
run_state_cache_case state-after-temp-sync
run_state_cache_case state-after-rename

for disposable in keep drop; do
  run_compute_commit_case compute-before-keeper-commit verify-base "$disposable"
  run_compute_commit_case compute-after-keeper-commit verify-commit "$disposable"
done

printf '%s\n' 'granatum: 3 EmptyBase, 2 disposable-state and 4 Compute commit crash-boundary checks passed'
