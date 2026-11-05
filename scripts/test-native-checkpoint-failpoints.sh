#!/bin/sh
set -eu
export GRANATUM_UNSAFE_LOCAL_NO_S3=1
project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="$project/.native-checkpoint-failpoint-state"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
python3 "$project/scripts/reset-test-root.py" --project "$project" --default "$base" --purpose native-checkpoint-failpoints "$base"
cat > "$base/seed.sql" <<'SQL'
CREATE TABLE t(v INTEGER, payload BLOB);
INSERT INTO t VALUES(41,zeroblob(80000));
SQL
printf '%s\n' 'UPDATE t SET v=42;' > "$base/append.sql"
cat > "$base/verify.sql" <<'SQL'
SELECT granatum_assert((SELECT v FROM t)=41,'checkpoint/reset crash changed acknowledged data');
PRAGMA integrity_check;
SQL
for point in compute-before-main-publish compute-after-main-publish compute-before-native-wal-reset compute-after-native-wal-reset; do
  for cache in keep drop; do
    root="$base/$point-$cache"
    export DB_ID="native-$point-$cache"
    "$bin" run "$root" "$base/seed.sql" > "$root-seed.log"
    set +e
    GRANATUM_WAL_SESSION_ROTATION_BYTES=1 GRANATUM_FAILPOINT="$point" "$bin" run "$root" "$base/append.sql" > "$root-crash.log" 2>&1
    result=$?
    set -e
    if test "$result" -ne 86; then
      cat "$root-crash.log"
      printf '%s\n' "$point returned $result instead of 86" >&2
      exit 1
    fi
    if test "$cache" = drop; then
      rm -rf "$root/page-server/pages"
      rm -f "$root/compute/main.anchor-wal" "$root/compute/main.anchor-shm"
    fi
    "$bin" run "$root" "$base/verify.sql" > "$root-verify.log"
  done
done
printf '%s\n' 'granatum: 8 native checkpoint/reset crash and cache-loss cases passed'
