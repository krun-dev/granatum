#!/bin/sh
set -eu
export GRANATUM_BASE_DISK_CACHE_BYTES="${GRANATUM_BASE_DISK_CACHE_BYTES:-1073741824}"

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
# A shared/external MinIO may retain objects from an earlier run. Archive keys
# are immutable, so every invocation needs its own bucket prefix or a prior
# run with different WAL digests would make the gate fail for the wrong reason.
suite_prefix="${GRANATUM_MINIO_S3_PREFIX:-granatum-test-$(date +%s)-$$}"
bin="${GRANATUM_BIN:-$project/target/debug/granatum}"
bucket_tool="$project/scripts/create-s3-bucket.py"
minio_pid=''

cleanup() {
  if [ -n "$minio_pid" ]; then
    kill "$minio_pid" 2>/dev/null || true
    wait "$minio_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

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
# protocol. All archive and recovery traffic below goes through OpenDAL.
python3 "$bucket_tool" --endpoint "$endpoint" --access-key "$access_key" \
  --secret-key "$secret_key" --bucket "$bucket" >/dev/null

export S3_ENDPOINT="$endpoint"
export S3_BUCKET="$bucket"
export S3_ACCESS_KEY_ID="$access_key"
export S3_SECRET_ACCESS_KEY="$secret_key"
export S3_REGION=us-east-1

# The manual checkpoint must leave a Region RecoveryRoot that can recover
# without any files from the original Keeper or Compute.
export S3_ROOT="$suite_prefix/manual-checkpoint"
export CLUSTER_ID=checkpoint-source
export GRANATUM_ARCHIVE_BATCH_BYTES=1
source_root="$base/source"
cat > "$base/seed.sql" <<'SQL'
CREATE TABLE kv(value INTEGER);
INSERT INTO kv VALUES (41);
SQL
cat > "$base/advance.sql" <<'SQL'
UPDATE kv SET value=42;
SQL
cat > "$base/check.sql" <<'SQL'
SELECT granatum_assert((SELECT value FROM kv)=41, 'recovered checkpoint value');
SELECT granatum_assert((SELECT quick_check FROM pragma_quick_check)='ok', 'checkpoint integrity');
SQL
"$bin" run "$source_root" "$base/seed.sql" >/dev/null
"$bin" checkpoint "$source_root" > "$base/checkpoint.out"
python3 - "$base/checkpoint.out" <<'PYTEST'
import json
import sys

with open(sys.argv[1]) as f:
    checkpoint = json.load(f)
assert checkpoint["base_lsn"] == checkpoint["archived_lsn"] == checkpoint["commit_lsn"] == 2, checkpoint
assert checkpoint["region_seq"] == checkpoint["archived_region_seq"], checkpoint
PYTEST
"$bin" run "$source_root" "$base/advance.sql" >/dev/null
"$bin" recover-open "$base/recovered" > "$base/recovered.out"
python3 - "$base/recovered.out" <<'PYTEST'
import json
import sys

with open(sys.argv[1]) as f:
    recovered = json.load(f)
assert recovered["base_lsn"] == recovered["commit_lsn"] == 2, recovered
PYTEST
"$bin" run "$base/recovered" "$base/check.sql" >/dev/null
test ! -e "$base/recovered/page-server/main.db"

# New namespace and Keeper state after complete local state loss.
export CLUSTER_ID=checkpoint-restored
"$bin" restore-region "$base/restored" checkpoint-source >/dev/null
"$bin" run "$base/restored" "$base/check.sql" >/dev/null
"$bin" run "$base/restored" "$base/advance.sql" >/dev/null
"$bin" checkpoint "$base/restored" >/dev/null
"$bin" recover-open "$base/restored-recovered" >/dev/null
sed 's/)=41/)=42/' "$base/check.sql" > "$base/check-advance.sql"
"$bin" run "$base/restored-recovered" "$base/check-advance.sql" >/dev/null
unset CLUSTER_ID GRANATUM_ARCHIVE_BATCH_BYTES

# Verify Journal, compaction and RecoveryRoot on the same object store.
export S3_ROOT="$suite_prefix/journal-roundtrip"
# Keep the crash-enabled CLI built by test-minio: an unrestricted default-feature
# cargo test also builds the CLI for integration tests and overwrites that binary.
"${CARGO:-cargo}" test --locked --features test-failpoints --lib app::manager::tests::region_journal_s3_roundtrip_ -- --ignored
"$project/scripts/test-journal-failpoints.sh"
"$project/scripts/test-compaction-failpoints.sh"
python3 "$project/tests/recovery_failpoints.py" "$bin"
python3 "$project/tests/multinode_process.py" "$bin" --s3
if [ -n "$minio_pid" ] && grep -E "list-type=|ListObjects" "$log_path" >/dev/null 2>&1; then
  printf '%s\n' 'unexpected S3 LIST request observed' >&2
  exit 2
fi
printf '%s\n' 'granatum: manual checkpoint, S3 recovery and publication crash checks passed'
