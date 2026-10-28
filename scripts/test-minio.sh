#!/bin/sh
set -eu

if [ -z "${MINIO_BIN:-}" ]; then
  printf '%s\n' 'MINIO_BIN must point to a MinIO server binary' >&2
  exit 2
fi

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
base="${GRANATUM_MINIO_TEST_ROOT:-$project/.minio-test}"
source_root="$base/source"
restore_one="$base/restore-r1"
restore_two="$base/restore-r2"
data_root="$base/minio-data"
log_path="$base/minio.log"
address="${MINIO_ADDRESS:-127.0.0.1:19100}"
console_address="${MINIO_CONSOLE_ADDRESS:-127.0.0.1:19101}"
endpoint="http://$address"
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

rm -rf "$base"
mkdir -p "$data_root"
MINIO_ROOT_USER="$access_key" MINIO_ROOT_PASSWORD="$secret_key" \
  "$MINIO_BIN" server "$data_root" --address "$address" \
  --console-address "$console_address" >"$log_path" 2>&1 &
minio_pid=$!

ready=0
i=0
while [ "$i" -lt 60 ]; do
  if curl -fsS "$endpoint/minio/health/ready" >/dev/null 2>&1; then
    ready=1
    break
  fi
  if ! kill -0 "$minio_pid" 2>/dev/null; then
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
export S3_ROOT=granatum
export DB_ID=db-000001

GRANATUM_TEST_ROOT="$source_root" "$project/scripts/test-integration.sh"
"$bin" archive "$source_root" 1
"$bin" restore "$restore_one"
"$bin" run "$restore_one" "$tests/final-check.sql"
"$bin" run "$restore_one" "$tests/after-s3-restore.sql"
"$bin" rollover "$restore_one"
"$bin" archive "$restore_one" 2 1

# CURRENT is deliberately made stale. Restore must probe deterministic rN+1
# keys, validate the predecessor digest, and recover revision 2 without LIST.
"$bin" set-current 1
"$bin" restore "$restore_two"
"$bin" run "$restore_two" "$tests/after-s3-final-check.sql"
"$bin" status "$restore_two"
test ! -s "$restore_two/compute/main.anchor"

if grep -E "list-type=|ListObjects|GET /$bucket/[^ ]*\\?" "$log_path" >/dev/null 2>&1; then
  printf '%s\n' 'unexpected S3 LIST request observed' >&2
  exit 2
fi

printf '%s\n' 'granatum: OpenDAL/MinIO archive and restore checks passed'
