#!/bin/sh
set -eu
export GRANATUM_BASE_DISK_CACHE_BYTES="${GRANATUM_BASE_DISK_CACHE_BYTES:-1073741824}"

# SQL conformance isolates the SQLite surface and deliberately does not test
# remote durability; unsafe local mode must therefore be explicit.
export GRANATUM_UNSAFE_LOCAL_NO_S3=1

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
corpus_root="${SQLTEST_ROOT:-$project/third_party/turso}"
runner="${SQLTEST_BIN:-$corpus_root/target/debug/sqltest}"
binary="${SQLTEST_SQLITE_BIN:-$project/target/debug/examples/sqlite-shell}"
suite="$corpus_root/sqlite/conformance/sqlite-sqltests"
manifest="$project/tests/sqltest-files.txt"

if [ ! -x "$runner" ]; then
  printf '%s\n' "sqltest runner not found: $runner (set SQLTEST_ROOT or SQLTEST_BIN)" >&2
  exit 2
fi
if [ ! -x "$binary" ]; then
  printf '%s\n' "Granatum binary not found: $binary" >&2
  exit 2
fi

# Only exact, reviewed ATTACH/PRAGMA boundary cases are annotated in an ephemeral copy. Their
# skips remain visible; other tests in the same files continue to run.
exec python3 "$project/scripts/run-sqltests.py" \
  "$suite" "$manifest" "$project/tests/sqltest-exclusions.txt" "$runner" \
  --backend cli \
  --binary "$binary" \
  --jobs "${SQLTEST_JOBS:-1}" \
  --timeout "${SQLTEST_TIMEOUT:-90}" \
  --snapshot-mode no \
  --output "${SQLTEST_OUTPUT:-json}"
