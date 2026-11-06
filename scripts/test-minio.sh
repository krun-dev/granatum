#!/bin/sh
set -eu

# The MinIO gate must exercise the production S3Required policy even when the
# caller's shell opted into local-only tests.
unset GRANATUM_UNSAFE_LOCAL_NO_S3
# These gates control every publication boundary explicitly.
export GRANATUM_ARCHIVE_INTERVAL_MS=0
export GRANATUM_COMPACTION_INTERVAL_MS=0

if [ -z "${MINIO_BIN:-}" ] && [ -z "${MINIO_ENDPOINT:-}" ]; then
  printf '%s\n' 'MINIO_BIN or MINIO_ENDPOINT must select a MinIO server' >&2
  exit 2
fi
if [ -n "${MINIO_BIN:-}" ] && [ -n "${MINIO_ENDPOINT:-}" ]; then
  printf '%s\n' 'set exactly one of MINIO_BIN or MINIO_ENDPOINT' >&2
  exit 2
fi

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="${GRANATUM_MINIO_TEST_ROOT:-$project/.minio-test}"
root_reset="$project/scripts/reset-test-root.py"
source_root="$base/source"
chain_root="$base/raft-s3-chain"
chain_restore="$base/raft-s3-restore"
chain_run_output="$base/raft-s3-run.out"
chain_rotate_output="$base/raft-s3-rotate.out"
chain_checkpoint_output="$base/raft-s3-checkpoint.out"
sparse_source="$base/sparse-source"
sparse_restore="$base/sparse-restore"
sparse_seed_output="$base/sparse-seed.out"
sparse_probe_output="$base/sparse-probe.out"
sparse_rebuild_output="$base/sparse-rebuild.out"
sparse_gc_output="$base/sparse-gc.out"
sparse_post_gc_output="$base/sparse-post-gc.out"
sparse_full_output="$base/sparse-full.out"
restore_one="$base/restore-r1"
restore_two="$base/restore-r2"
restore_after_objects="$base/restore-after-objects"
restore_after_manifest="$base/restore-after-manifest"
restore_after_delta="$base/restore-after-delta"
restore_after_commit="$base/restore-after-commit"
restore_after_current="$base/restore-after-current"
restore_corrupt_current="$base/restore-corrupt-current"
data_root="$base/minio-data"
log_path="$base/minio.log"
address="${MINIO_ADDRESS:-127.0.0.1:19100}"
console_address="${MINIO_CONSOLE_ADDRESS:-127.0.0.1:19101}"
endpoint="http://$address"
if [ -n "${MINIO_ENDPOINT:-}" ]; then
  endpoint=$MINIO_ENDPOINT
fi
access_key="${MINIO_ROOT_USER:-granatum-test-access}"
secret_key="${MINIO_ROOT_PASSWORD:-granatum-test-secret}"
bucket="${MINIO_BUCKET:-granatum-test}"
# A shared/external MinIO may retain objects from an earlier run. Catalog keys
# are immutable, so every invocation needs its own bucket prefix or a prior
# run with different WAL digests would make the gate fail for the wrong reason.
suite_prefix="${GRANATUM_MINIO_S3_PREFIX:-granatum-test-$(date +%s)-$$}"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
tests="$project/tests/integration"
bucket_tool="$project/scripts/create-s3-bucket.py"
sparse_guard="$project/scripts/assert-sparse-root.py"
sparse_cache_bytes=1048576
sparse_cache_pages=256
minio_pid=''

cleanup() {
  if [ -n "$minio_pid" ]; then
    kill "$minio_pid" 2>/dev/null || true
    wait "$minio_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

expect_archive_crash() {
  point=$1
  archive_root=$2
  revision=$3
  previous=$4
  output="$base/$point.log"
  set +e
  GRANATUM_FAILPOINT="$point" "$bin" archive "$archive_root" \
    "$revision" "$previous" \
    >"$output" 2>&1
  result=$?
  set -e
  if [ "$result" -ne 86 ]; then
    printf '%s\n' "archive failpoint $point returned $result instead of 86" >&2
    sed -n '1,160p' "$output" >&2
    exit 2
  fi
  grep -F "crashing at failpoint $point" "$output" >/dev/null
}

expect_command_crash() {
  point=$1
  shift
  output="$base/$point-startup.log"
  set +e
  GRANATUM_FAILPOINT="$point" "$@" >"$output" 2>&1
  result=$?
  set -e
  if [ "$result" -ne 86 ]; then
    printf '%s\n' "startup failpoint $point returned $result instead of 86" >&2
    sed -n '1,160p' "$output" >&2
    exit 2
  fi
  grep -F "crashing at failpoint $point" "$output" >/dev/null
}

python3 "$root_reset" --project "$project" --default "$project/.minio-test" \
  --purpose minio "$base"
mkdir -p "$data_root"
: >"$log_path"
if [ -n "${MINIO_BIN:-}" ]; then
  MINIO_ROOT_USER="$access_key" MINIO_ROOT_PASSWORD="$secret_key" \
    "$MINIO_BIN" server "$data_root" --address "$address" \
    --console-address "$console_address" >"$log_path" 2>&1 &
  minio_pid=$!
fi

ready=0
i=0
while [ "$i" -lt 60 ]; do
  if curl -fsS "$endpoint/minio/health/ready" >/dev/null 2>&1; then
    ready=1
    break
  fi
  if [ -n "$minio_pid" ] && ! kill -0 "$minio_pid" 2>/dev/null; then
    printf '%s\n' 'MinIO exited before becoming ready:' >&2
    sed -n '1,200p' "$log_path" >&2
    exit 2
  fi
  i=$((i + 1))
  sleep 1
done
if [ "$ready" -ne 1 ]; then
  printf '%s\n' 'MinIO did not become ready:' >&2
  sed -n '1,200p' "$log_path" >&2
  exit 2
fi

# Bucket creation is deployment-time provisioning, not part of the storage
# protocol. All archive/restore/catalog traffic below goes through OpenDAL.
python3 "$bucket_tool" --endpoint "$endpoint" --access-key "$access_key" \
  --secret-key "$secret_key" --bucket "$bucket" >/dev/null

export S3_ENDPOINT="$endpoint"
export S3_BUCKET="$bucket"
export S3_ACCESS_KEY_ID="$access_key"
export S3_SECRET_ACCESS_KEY="$secret_key"
export S3_REGION=us-east-1

# EmptyBase creation spans local Raft-store creation, immutable S3 publication
# and replicated Region initialization. Exercise every crash boundary
# against real S3; reopening must finish idempotently without a local main DB.
for point in \
  empty-base-before-publish \
  empty-base-after-commit \
  empty-base-after-current \
  empty-base-after-publish \
  empty-base-after-initialize
do
  export S3_ROOT="$suite_prefix/$point"
  export DB_ID="$point"
  init_root="$base/$point-root"
  init_run_output="$base/$point-run.out"
  init_checkpoint_output="$base/$point-checkpoint.out"
  expect_command_crash "$point" "$bin" status "$init_root"
  "$bin" run "$init_root" "$project/tests/failpoints/setup.sql" \
    >"$init_run_output"
  "$bin" checkpoint "$init_root" >"$init_checkpoint_output"
  test ! -e "$init_root/page-server/main.db"
  python3 - "$init_run_output" "$init_checkpoint_output" <<'PY'
import json
import sys

def last_json(path):
    lines = [line for line in open(path, encoding="utf-8") if line.strip()]
    return json.loads(lines[-1])

run = last_json(sys.argv[1])
checkpoint = last_json(sys.argv[2])
assert run["commit_lsn"] > 0, run
assert run["base_lsn"] == 0, run
assert run["archived_lsn"] == 0, run
assert checkpoint["generation"] == run["generation"] + 1, (run, checkpoint)
assert checkpoint["commit_lsn"] == run["commit_lsn"], (run, checkpoint)
assert checkpoint["base_lsn"] == run["commit_lsn"], checkpoint
assert checkpoint["archived_lsn"] == run["commit_lsn"], checkpoint
assert checkpoint["retained_records"] == 0, checkpoint
PY
done

# Prove the normal write path crosses TCP Keeper RPC, Meta/Region Raft and
# sparse PageServer reads without touching S3 checkpoint state. Then exercise
# the explicit checkpoint management command separately.
export S3_ROOT="$suite_prefix/raft-chain"
export DB_ID=raft-s3-chain
"$bin" run "$chain_root" "$tests/compat.sql" >"$chain_run_output"
test -s "$chain_root/keeper/meta/state.checkpoint"
test -s "$chain_root/keeper/regions/1/state.checkpoint"
test ! -e "$chain_root/page-server/main.db"

python3 - "$chain_run_output" <<'PY'
import json
import sys

lines = [line for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
result = json.loads(lines[-1])
assert result["command"] == "run", result
assert result["commit_lsn"] > 0, result
assert result["applied_lsn"] == result["commit_lsn"], result
assert result["archived_lsn"] == 0, result
assert result["base_lsn"] == 0, result
assert result["frozen_generation"] is None, result
assert result["generation_wal_bytes"] > 0, result
assert result["retained_records"] > 0, result
assert result["embedded_transport"] is False, result
assert result["keeper_client_writes"] > 0, result
assert result["keeper_rpc_requests"] > result["keeper_client_writes"], result
assert result["meta_raft_applied_index"] > 0, result
assert result["raft_last_log_index"] == result["raft_committed_index"], result
assert result["raft_committed_index"] == result["raft_applied_index"], result
PY

GRANATUM_WAL_SESSION_ROTATION_BYTES=1 \
  "$bin" run "$chain_root" "$project/tests/wal-session-seed.sql" \
  >"$chain_rotate_output"
python3 - "$chain_run_output" "$chain_rotate_output" <<'PY'
import json
import sys

def last_json(path):
    lines = [line for line in open(path, encoding="utf-8") if line.strip()]
    return json.loads(lines[-1])

before = last_json(sys.argv[1])
after = last_json(sys.argv[2])
assert after["generation"] == before["generation"], (before, after)
assert after["wal_session_start_lsn"] == before["commit_lsn"], (before, after)
assert after["commit_lsn"] > after["wal_session_start_lsn"], after
assert after["generation_wal_bytes"] > before["generation_wal_bytes"], (before, after)
assert after["base_lsn"] == 0, after
assert after["archived_lsn"] == 0, after
PY

"$bin" checkpoint "$chain_root" >"$chain_checkpoint_output"
python3 - "$chain_rotate_output" "$chain_checkpoint_output" <<'PY'
import json
import sys

def last_json(path):
    lines = [line for line in open(path, encoding="utf-8") if line.strip()]
    return json.loads(lines[-1])

before = last_json(sys.argv[1])
after = last_json(sys.argv[2])
assert after["generation"] == before["generation"] + 1, (before, after)
assert after["commit_lsn"] == before["commit_lsn"], (before, after)
assert after["base_lsn"] == before["commit_lsn"], (before, after)
assert after["archived_lsn"] == before["commit_lsn"], (before, after)
assert after["retained_records"] == 0, after
assert after["embedded_transport"] is False, after
assert after["raft_last_log_index"] == after["raft_committed_index"], after
assert after["raft_committed_index"] == after["raft_applied_index"], after
PY

"$bin" restore "$chain_restore"
"$bin" run "$chain_restore" "$tests/raft-s3-chain-check.sql"

# Freeze is the only foreground generation transition. Exercise both durable
# crash boundaries around the disposable local reset. In each case delete all
# Compute/PageServer/WAL-service scratch state, reopen from Region + S3, write
# into the new active generation while the old one is still frozen, then
# checkpoint the frozen and active generations independently.
for point in freeze-after-region freeze-after-local-reset
do
  export S3_ROOT="$suite_prefix/$point"
  export DB_ID="$point"
  crash_root="$base/$point-root"
  seed_output="$base/$point-seed.out"
  active_output="$base/$point-active.out"
  frozen_output="$base/$point-frozen.out"
  final_output="$base/$point-final.out"

  "$bin" run "$crash_root" \
    "$tests/compat.sql" >"$seed_output"
  expect_command_crash "$point" "$bin" checkpoint "$crash_root"
  rm -rf "$crash_root/compute" \
    "$crash_root/page-server" \
    "$crash_root/wal-service"
  "$bin" run "$crash_root" \
    "$tests/after-checkpoint.sql" >"$active_output"
  "$bin" checkpoint "$crash_root" >"$frozen_output"
  "$bin" checkpoint "$crash_root" >"$final_output"

  python3 - "$seed_output" "$active_output" "$frozen_output" "$final_output" <<'PY'
import json
import sys

def last_json(path):
    lines = [line for line in open(path, encoding="utf-8") if line.strip()]
    return json.loads(lines[-1])

seed = last_json(sys.argv[1])
active = last_json(sys.argv[2])
frozen = last_json(sys.argv[3])
final = last_json(sys.argv[4])

# The replicated freeze survives even when all local state is evicted. A new
# transaction commits into generation N+1 before generation N reaches S3.
assert active["generation"] == seed["generation"] + 1, (seed, active)
assert active["commit_lsn"] > seed["commit_lsn"], (seed, active)
assert active["base_lsn"] < seed["commit_lsn"], (seed, active)

# First checkpoint finishes only the already-frozen generation. The concurrent
# active tail remains retained and visible; it is not folded into that image.
assert frozen["generation"] == active["generation"], (active, frozen)
assert frozen["commit_lsn"] == active["commit_lsn"], (active, frozen)
assert frozen["base_lsn"] == seed["commit_lsn"], (seed, frozen)
assert frozen["retained_records"] > 0, frozen

# The next checkpoint freezes and publishes the active generation. Only then
# may Region GC every WAL record through the current head.
assert final["generation"] == active["generation"] + 1, (active, final)
assert final["commit_lsn"] == active["commit_lsn"], (active, final)
assert final["base_lsn"] == final["commit_lsn"], final
assert final["archived_lsn"] == final["commit_lsn"], final
assert final["compacted_lsn"] == final["commit_lsn"], final
assert final["retained_records"] == 0, final
assert final["retained_bytes"] == 0, final
PY
  test ! -e "$crash_root/page-server/main.db"
done

# A large logical database must remain remote. Restore records only immutable
# base metadata; point reads use verified immutable packs and a hard-bounded
# disposable page cache. Opening the committed head must fetch pages lazily
# without rebuilding the active WAL; a frozen-generation checkpoint must then
# compact every archived record without losing the S3 base needed after
# another cache deletion.
export S3_ROOT="$suite_prefix/sparse-cache"
export DB_ID=sparse-cache
export GRANATUM_PAGE_CACHE_BYTES=$sparse_cache_bytes
export GRANATUM_PAGE_CACHE_PAGES=$sparse_cache_pages
"$bin" run "$sparse_source" "$tests/sparse-cache-seed.sql" >"$sparse_seed_output"
"$bin" checkpoint "$sparse_source" >/dev/null
test ! -e "$sparse_source/page-server/main.db"
"$bin" restore "$sparse_restore"
"$bin" run "$sparse_restore" \
  "$tests/sparse-cache-probe.sql" >"$sparse_probe_output"
python3 "$sparse_guard" "$sparse_restore" "$sparse_probe_output" \
  --max-cache-bytes "$sparse_cache_bytes" \
  --max-cache-pages "$sparse_cache_pages"

"$bin" run "$sparse_restore" \
  "$tests/sparse-cache-tail.sql" >/dev/null
rm -rf "$sparse_restore/page-server/pages"
rm -f "$sparse_restore/compute/main.anchor" \
  "$sparse_restore/compute/main.anchor-wal" \
  "$sparse_restore/compute/main.anchor-shm"
"$bin" run "$sparse_restore" "$tests/sparse-cache-tail-verify.sql" \
  >"$sparse_rebuild_output"
python3 "$sparse_guard" "$sparse_restore" "$sparse_rebuild_output" \
  --max-cache-bytes "$sparse_cache_bytes" \
  --max-cache-pages "$sparse_cache_pages"
python3 - "$sparse_rebuild_output" <<'PY'
import json
import sys

lines = [line for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
result = json.loads(lines[-1])
assert result["fetch_rpc_requests"] == 0, result
assert result["replayed_frames"] == 0, result
assert result["wal_session_bytes"] == 0, result
assert result["wal_session_start_lsn"] == result["commit_lsn"], result
assert result["page_read_requests"] > 0, result
assert result["page_cache_misses"] > 0, result
assert result["retained_records"] >= 16, result
PY

"$bin" checkpoint "$sparse_restore" >"$sparse_gc_output"
python3 - "$sparse_gc_output" <<'PY'
import json
import sys

lines = [line for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
result = json.loads(lines[-1])
assert result["compacted_lsn"] == result["commit_lsn"], result
assert result["retained_records"] == 0, result
assert result["retained_bytes"] == 0, result
PY

rm -rf "$sparse_restore/page-server/pages"
rm -f "$sparse_restore/compute/main.anchor" \
  "$sparse_restore/compute/main.anchor-wal" \
  "$sparse_restore/compute/main.anchor-shm"
"$bin" run "$sparse_restore" \
  "$tests/sparse-cache-tail-verify.sql" >"$sparse_post_gc_output"
python3 "$sparse_guard" "$sparse_restore" "$sparse_post_gc_output" \
  --max-cache-bytes "$sparse_cache_bytes" \
  --max-cache-pages "$sparse_cache_pages"
"$bin" run "$sparse_restore" \
  "$tests/sparse-cache-full-verify.sql" >"$sparse_full_output"
python3 "$sparse_guard" "$sparse_restore" "$sparse_full_output" \
  --max-cache-bytes "$sparse_cache_bytes" \
  --max-cache-pages "$sparse_cache_pages"

# Keep explicit archive publication failpoints in their own namespace.
# r1 is the empty base, r2 is the initial data checkpoint, r3 adds a write
# after restore, and r4 proves the crash-after-CURRENT boundary independently.
unset GRANATUM_PAGE_CACHE_BYTES GRANATUM_PAGE_CACHE_PAGES
export S3_ROOT="$suite_prefix/manual-archive"
export DB_ID=db-000001

"$bin" run "$source_root" "$tests/compat.sql" >/dev/null
"$bin" run "$source_root" "$tests/prepare-s3-archive.sql" >/dev/null
"$bin" archive "$source_root" 2 1
"$bin" restore "$restore_one"
"$bin" run "$restore_one" "$tests/final-check.sql"
"$bin" run "$restore_one" "$tests/after-s3-restore.sql"

# Exercise every publication boundary in order. Before the immutable catalog
# commit exists, restore stays at r2. Once r3 exists, it is authoritative even
# while CURRENT remains a stale hint at r2.
expect_archive_crash archive-after-objects "$restore_one" 3 2
"$bin" restore "$restore_after_objects"
"$bin" run "$restore_after_objects" "$tests/final-check.sql"

expect_archive_crash archive-after-manifest "$restore_one" 3 2
"$bin" restore "$restore_after_manifest"
"$bin" run "$restore_after_manifest" "$tests/final-check.sql"

expect_archive_crash archive-after-delta "$restore_one" 3 2
"$bin" restore "$restore_after_delta"
"$bin" run "$restore_after_delta" "$tests/final-check.sql"

expect_archive_crash archive-after-commit "$restore_one" 3 2
"$bin" restore "$restore_after_commit"
"$bin" run "$restore_after_commit" "$tests/after-s3-final-check.sql"

# Retrying the same checkpoint after an ambiguous response is idempotent.
"$bin" archive "$restore_one" 3 2

# Create a distinct r4 so crash-after-CURRENT is actually reached rather than
# short-circuited by the idempotent-existing path for r3.
"$bin" run "$restore_after_commit" "$tests/after-s3-second-write.sql"
expect_archive_crash archive-after-current "$restore_after_commit" 4 3
"$bin" restore "$restore_after_current"
"$bin" run "$restore_after_current" "$tests/after-s3-r4-check.sql"
"$bin" archive "$restore_after_commit" 4 3

# CURRENT is only a mutable hint. Even malformed bytes must fall back to the
# immutable, digest-linked r1 -> rN chain rather than make the DB unavailable.
current_key=$(python3 - "$S3_ROOT" "${TENANT_ID:-tenant-default}" "$DB_ID" \
  "${TIMELINE_ID:-main}" <<'PY'
import hashlib
import sys

root, tenant, database, timeline = sys.argv[1:]

def length_prefixed(hasher, value):
    encoded = value.encode("utf-8")
    hasher.update(len(encoded).to_bytes(8, "big"))
    hasher.update(encoded)

tenant_hasher = hashlib.sha256(b"granatum-tenant-namespace-v1\0")
length_prefixed(tenant_hasher, tenant)
stream_hasher = hashlib.sha256(b"granatum-stream-key-v1\0")
for value in (tenant, database, timeline):
    length_prefixed(stream_hasher, value)
print(
    f"{root}/tenants/{tenant_hasher.hexdigest()}/"
    f"streams/{stream_hasher.hexdigest()}/refs/CURRENT.json"
)
PY
)
python3 "$project/scripts/s3-test-put.py" \
  --endpoint "$endpoint" --bucket "$bucket" --key "$current_key" \
  --value 'not-json' --access-key "$access_key" --secret-key "$secret_key" \
  --region us-east-1
"$bin" restore "$restore_corrupt_current"
"$bin" run "$restore_corrupt_current" "$tests/after-s3-r4-check.sql"

# CURRENT is deliberately made stale. Restore must probe deterministic rN+1
# keys, validate predecessor digests, and recover revision 4 without LIST.
"$bin" set-current 3
"$bin" restore "$restore_two"
"$bin" run "$restore_two" "$tests/after-s3-r4-check.sql"
"$bin" status "$restore_two"
test ! -s "$restore_two/compute/main.anchor"

if [ -n "$minio_pid" ] && \
  grep -E "list-type=|ListObjects|GET /$bucket/[^ ]*\\?" "$log_path" >/dev/null 2>&1; then
  printf '%s\n' 'unexpected S3 LIST request observed' >&2
  exit 2
fi

printf '%s\n' 'granatum: full Raft-to-S3 chain, frozen-generation recovery, restore, and publication failpoints passed'

# Keep the current Journal/Page Base/request-receipt recovery gates in the
# same CI job and server lifetime as the original S3 publication tests.
export S3_ROOT="$suite_prefix/journal-roundtrip"
"${CARGO:-cargo}" test --locked app::manager::tests::region_journal_s3_roundtrip_ -- --ignored
"$project/scripts/test-journal-failpoints.sh"
"$project/scripts/test-compaction-failpoints.sh"
python3 "$project/tests/recovery_failpoints.py" "$bin"
python3 "$project/tests/multinode_process.py" "$bin" --s3
