#!/bin/sh
set -eu
export GRANATUM_BASE_DISK_CACHE_BYTES="${GRANATUM_BASE_DISK_CACHE_BYTES:-1073741824}"

unset GRANATUM_UNSAFE_LOCAL_NO_S3
# These gates control every publication boundary explicitly.
export GRANATUM_ARCHIVE_INTERVAL_MS=0
export GRANATUM_COMPACTION_INTERVAL_MS=0
: "${S3_BUCKET:?S3_BUCKET must select a test bucket}"
project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="$project/.journal-failpoint-state"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
prefix="granatum-journal-failpoints-$(date +%s)-$$"
python3 "$project/scripts/reset-test-root.py" --project "$project" \
  --default "$base" --purpose journal-failpoints "$base"
cat > "$base/seed.sql" <<'SQL'
BEGIN;
CREATE TABLE journal_test(value INTEGER);
INSERT INTO journal_test VALUES(41);
COMMIT;
SQL
cat > "$base/append.sql" <<'SQL'
UPDATE journal_test SET value=value+1;
SELECT granatum_assert((SELECT value FROM journal_test)=42, 'journal recovered write');
SQL
cat > "$base/check.sql" <<'SQL'
SELECT granatum_assert((SELECT count(*) FROM journal_test)=1, 'journal recovered count');
SELECT granatum_assert((SELECT value FROM journal_test)=41, 'journal recovered value');
SQL
for point in journal-after-segment journal-after-decide journal-after-commit journal-after-confirm journal-confirm-before-local-prune journal-after-local-prune-batch; do
  export S3_ROOT="$prefix/$point"
  root="$base/$point"
  "$bin" run "$root" "$base/seed.sql" > "$base/$point-seed.out"
  set +e
  GRANATUM_FAILPOINT="$point" "$bin" journal-archive "$root" > "$base/$point-crash.out" 2>&1
  result=$?
  set -e
  if test "$result" -ne 86; then
    cat "$base/$point-crash.out" >&2
    printf '%s\n' "journal failpoint $point returned $result, expected 86" >&2
    exit 2
  fi
  "$bin" status "$root" > "$base/$point-before-retry.out"
  python3 - "$point" "$base/$point-before-retry.out" <<'PY_CHECK'
import json, sys
state=json.loads(open(sys.argv[2]).readlines()[-1])
if sys.argv[1] in ('journal-after-segment','journal-after-decide','journal-after-commit'):
    assert state['archived_region_seq']==0 and state['journal_unarchived_bytes']>0, state
    # Backlog charges decoded pages; local bytes count the encoded representation.
    assert state['journal_local_bytes']>0, state
PY_CHECK
  "$bin" journal-archive "$root" > "$base/$point-retry.out"
  "$bin" status "$root" > "$base/$point-status.out"
  python3 - "$base/$point-status.out" "$base/$point-retry.out" <<'PY'
import json, sys
state=json.loads(open(sys.argv[1]).readlines()[-1])
published=json.loads(open(sys.argv[2]).readlines()[-1])['archive']
assert state['base_lsn']==0, state
assert state['archived_lsn']==state['commit_lsn']>0, state
assert state['archived_region_seq']==published['archived_region_seq']>0, (state, published)
# Opening status acquires a WriterSession and ReadView, adding new control
# events after the archived cut even though no SQL writes were performed.
assert state['region_seq']>=state['archived_region_seq'], state
assert state['archive_revision']==published['revision']>=1, (state, published)
assert state['archive_pending'] is False, state
PY
  python3 - "$bin" "$root" <<'PY_PRUNE'
import json, subprocess, sys, time
deadline=time.monotonic()+10
while True:
    state=json.loads(subprocess.check_output([sys.argv[1],'status',sys.argv[2]],universal_newlines=True).splitlines()[-1])
    # New session/retention events remain local; all archived bytes must be
    # pruned. Requiring an entirely empty journal would reject those events.
    if state['journal_local_bytes']==state['journal_unarchived_bytes']: break
    if time.monotonic()>=deadline: raise AssertionError(state)
    time.sleep(0.02)
PY_PRUNE
  # The archived head can now release local WAL records. Prove that pruning
  # preserves reads and the next write after losing every Compute cache.
  rm -rf "$root/compute" "$root/page-server/pages"
  "$bin" run "$root" "$base/check.sql" > "$base/$point-read-after-prune.out"
  GRANATUM_WAL_SESSION_ROTATION_BYTES=1 "$bin" run "$root" "$base/append.sql" > "$base/$point-append.out"
  "$bin" journal-archive "$root" > "$base/$point-second.out"
  # Only the owned test case is removed. Inspection must now use OSS alone.
  rm -rf "$root"
  "$bin" journal-inspect > "$base/$point-inspect.out"
  python3 - "$base/$point-inspect.out" "$base/$point-append.out" \
    "$base/$point-retry.out" "$base/$point-second.out" <<'PY'
import json, sys
archive=json.loads(open(sys.argv[1]).readlines()[-1])
written=json.loads(open(sys.argv[2]).readlines()[-1])
first=json.loads(open(sys.argv[3]).readlines()[-1])['archive']
second=json.loads(open(sys.argv[4]).readlines()[-1])['archive']
assert archive['archive_revision']==second['revision']==first['revision']+1, (archive, first, second)
assert len(archive['streams'])==1, archive
assert archive['streams'][0]['commit_lsn']==written['commit_lsn'], (archive,written)
PY
done
printf '%s\n' 'granatum: 6 Region journal publication/pruning crash boundaries passed'
