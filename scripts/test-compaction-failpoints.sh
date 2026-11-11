#!/bin/sh
set -eu
export GRANATUM_BASE_DISK_CACHE_BYTES="${GRANATUM_BASE_DISK_CACHE_BYTES:-1073741824}"
unset GRANATUM_UNSAFE_LOCAL_NO_S3
export GRANATUM_ARCHIVE_INTERVAL_MS=0
export GRANATUM_COMPACTION_INTERVAL_MS=0
: "${S3_BUCKET:?S3_BUCKET must select a test bucket}"
project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="$project/.compaction-failpoint-state"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
prefix="granatum-compaction-failpoints-$(date +%s)-$$"
python3 "$project/scripts/reset-test-root.py" --project "$project" --default "$base" --purpose compaction-failpoints "$base"
cat > "$base/seed.sql" <<'SQL'
BEGIN;
CREATE TABLE data(value INTEGER);
INSERT INTO data VALUES(41);
COMMIT;
SQL
cat > "$base/check.sql" <<'SQL'
SELECT granatum_assert((SELECT value FROM data)=41, 'compaction lost data');
PRAGMA integrity_check;
SQL
cat > "$base/append.sql" <<'SQL'
UPDATE data SET value=42;
SELECT granatum_assert((SELECT value FROM data)=42, 'write after compaction failed');
SQL
for point in compaction-after-plan compaction-after-output compaction-before-install compaction-after-install; do
    export S3_ROOT="$prefix/$point"
    root="$base/$point"
    "$bin" run "$root" "$base/seed.sql" > "$base/$point-seed.out"
    "$bin" journal-archive "$root" > "$base/$point-archive.out"
    set +e
    GRANATUM_FAILPOINT="$point" "$bin" compact "$root" > "$base/$point-crash.out" 2>&1
    result=$?
    set -e
    if test "$result" -ne 86; then
        cat "$base/$point-crash.out" >&2
        printf '%s\n' "compaction failpoint $point returned $result, expected 86" >&2
        exit 2
    fi
    "$bin" status "$root" > "$base/$point-before.out"
    python3 - "$point" "$base/$point-before.out" <<'PY'
import json, sys
state = json.loads(open(sys.argv[2]).readlines()[-1])
assert (state['base_lsn'] > 0) == (sys.argv[1] == 'compaction-after-install'), state
assert state['base_lsn'] <= state['archived_lsn'] <= state['commit_lsn'], state
PY
    "$bin" compact "$root" > "$base/$point-retry.out"
    "$bin" status "$root" > "$base/$point-after.out"
    python3 - "$base/$point-after.out" <<'PY'
import json, sys
state = json.loads(open(sys.argv[1]).readlines()[-1])
assert state['base_lsn'] == state['archived_lsn'] == state['commit_lsn'] > 0, state
PY
    "$bin" run "$root" "$base/check.sql" > "$base/$point-check.out"
    "$bin" run "$root" "$base/append.sql" > "$base/$point-append.out"
    "$bin" journal-archive "$root" > "$base/$point-rearchive.out"
    "$bin" compact "$root" > "$base/$point-recompact.out"
done
printf '%s\n' 'granatum: 4 Page Base compaction crash boundaries passed'
