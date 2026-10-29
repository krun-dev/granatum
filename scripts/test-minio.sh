#!/bin/sh
set -eu

if [ -z "${MINIO_BIN:-}" ] && [ -z "${MINIO_ENDPOINT:-}" ]; then
  printf '%s\n' 'MINIO_BIN or MINIO_ENDPOINT must select a MinIO server' >&2
  exit 2
fi

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="${GRANATUM_MINIO_TEST_ROOT:-$project/.minio-test}"
source_root="$base/source"
chain_root="$base/raft-s3-chain"
chain_restore="$base/raft-s3-restore"
chain_run_output="$base/raft-s3-run.out"
chain_rollover_output="$base/raft-s3-rollover.out"
restore_one="$base/restore-r1"
restore_two="$base/restore-r2"
restore_after_objects="$base/restore-after-objects"
restore_after_manifest="$base/restore-after-manifest"
restore_after_delta="$base/restore-after-delta"
restore_after_commit="$base/restore-after-commit"
restore_after_current="$base/restore-after-current"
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
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
tests="$project/tests/integration"
bucket_tool="$project/scripts/create-s3-bucket.py"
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
  output="$base/$point.log"
  set +e
  GRANATUM_FAILPOINT="$point" "$bin" archive "$restore_one" 2 1 \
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

rm -rf "$base"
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

# Prove the normal write path, rather than the archive CLI, crosses every
# boundary: TCP Keeper RPC, Meta/Region Raft, PageServer materialization and
# automatic S3 publication.  This namespace is kept separate from the crash
# tests below so their explicit revision numbers remain deterministic.
export S3_ROOT=granatum-raft-chain
export DB_ID=raft-s3-chain
unset GRANATUM_AUTO_PUBLISH
"$bin" run "$chain_root" "$tests/compat.sql" >"$chain_run_output"
test -s "$chain_root/keeper/meta/raft.redb"
test -s "$chain_root/keeper/regions/1/raft.redb"
test -s "$chain_root/page-server/main.db"
test -s "$chain_root/wal-service/commits.log"

python3 - "$chain_run_output" <<'PY'
import json
import sys

lines = [line for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
result = json.loads(lines[-1])
assert result["command"] == "run", result
assert result["commit_lsn"] > 0, result
assert result["pageserver_applied_lsn"] == result["commit_lsn"], result
assert result["s3_archived_lsn"] == result["commit_lsn"], result
assert result["s3_revision"] == 1, result
assert result["s3_published"] is True, result
assert result["embedded_transport"] is False, result
assert result["keeper_client_writes"] > 0, result
assert result["keeper_rpc_requests"] > result["keeper_client_writes"], result
assert result["meta_raft_applied_index"] > 0, result
assert result["raft_last_log_index"] == result["raft_committed_index"], result
assert result["raft_committed_index"] == result["raft_applied_index"], result
PY

"$bin" rollover "$chain_root" >"$chain_rollover_output"
python3 - "$chain_run_output" "$chain_rollover_output" <<'PY'
import json
import sys

def last_json(path):
    lines = [line for line in open(path, encoding="utf-8") if line.strip()]
    return json.loads(lines[-1])

before = last_json(sys.argv[1])
after = last_json(sys.argv[2])
assert after["generation"] == before["generation"] + 1, (before, after)
assert after["commit_lsn"] == before["commit_lsn"], (before, after)
assert after["region_base_lsn"] == before["commit_lsn"], (before, after)
assert after["s3_archived_lsn"] == before["commit_lsn"], (before, after)
assert after["embedded_transport"] is False, after
assert after["raft_last_log_index"] == after["raft_committed_index"], after
assert after["raft_committed_index"] == after["raft_applied_index"], after
PY

"$bin" restore "$chain_restore"
"$bin" run "$chain_restore" "$tests/raft-s3-chain-check.sql"

# Keep the existing explicit archive/failpoint checks isolated from automatic
# publication. They continue to test exact r1/r2 crash boundaries.
export S3_ROOT=granatum-manual-archive
export DB_ID=db-000001
export GRANATUM_AUTO_PUBLISH=0
export GRANATUM_ALLOW_LOCAL_CHECKPOINT=1

GRANATUM_TEST_ROOT="$source_root" "$project/scripts/test-integration.sh"
"$bin" archive "$source_root" 1
"$bin" restore "$restore_one"
"$bin" run "$restore_one" "$tests/final-check.sql"
"$bin" run "$restore_one" "$tests/after-s3-restore.sql"
"$bin" rollover "$restore_one"

# Exercise every publication boundary in order. Before the immutable catalog
# commit exists, a restore must stay at revision 1. Once the commit exists,
# revision 2 is authoritative even if CURRENT is still a stale hint.
expect_archive_crash archive-after-objects
"$bin" restore "$restore_after_objects"
"$bin" run "$restore_after_objects" "$tests/final-check.sql"

expect_archive_crash archive-after-manifest
"$bin" restore "$restore_after_manifest"
"$bin" run "$restore_after_manifest" "$tests/final-check.sql"

expect_archive_crash archive-after-delta
"$bin" restore "$restore_after_delta"
"$bin" run "$restore_after_delta" "$tests/final-check.sql"

expect_archive_crash archive-after-commit
"$bin" restore "$restore_after_commit"
"$bin" run "$restore_after_commit" "$tests/after-s3-final-check.sql"

expect_archive_crash archive-after-current
"$bin" restore "$restore_after_current"
"$bin" run "$restore_after_current" "$tests/after-s3-final-check.sql"

# Retrying the exact same archive after any ambiguous response is idempotent.
"$bin" archive "$restore_one" 2 1

# CURRENT is deliberately made stale. Restore must probe deterministic rN+1
# keys, validate the predecessor digest, and recover revision 2 without LIST.
"$bin" set-current 1
"$bin" restore "$restore_two"
"$bin" run "$restore_two" "$tests/after-s3-final-check.sql"
"$bin" status "$restore_two"
test ! -s "$restore_two/compute/main.anchor"

if [ -n "$minio_pid" ] && \
  grep -E "list-type=|ListObjects|GET /$bucket/[^ ]*\\?" "$log_path" >/dev/null 2>&1; then
  printf '%s\n' 'unexpected S3 LIST request observed' >&2
  exit 2
fi

printf '%s\n' 'granatum: full Raft-to-S3 chain, restore, and 5 publication failpoints passed'
