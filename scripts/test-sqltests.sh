#!/bin/sh
set -eu

# SQL conformance isolates the SQLite surface and deliberately does not test
# remote durability; unsafe local mode must therefore be explicit.
export GRANATUM_UNSAFE_LOCAL_NO_S3=1

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
corpus_root="${SQLTEST_ROOT:-$project/third_party/turso}"
runner="${SQLTEST_BIN:-$corpus_root/target/debug/sqltest}"
binary="${GRANATUM_BIN:-$project/target/debug/granatum}"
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

# SQLTest identifies SQLite-compatible shells by an executable name beginning
# with "sqlite". Keep the public binary name as "granatum" and provide a
# generated, ignored alias for this external test harness.
case "$(basename "$binary")" in
  sqlite*) ;;
  *)
    sqlite_alias="$project/target/debug/sqlite-granatum"
    ln -sf "$binary" "$sqlite_alias"
    binary="$sqlite_alias"
    ;;
esac

set --
while IFS= read -r file || [ -n "$file" ]; do
  case "$file" in
    ''|'#'*) continue ;;
  esac
  path="$suite/$file"
  if [ ! -f "$path" ]; then
    printf '%s\n' "sqltest file not found: $path" >&2
    exit 2
  fi
  set -- "$@" "$path"
done <"$manifest"

exec "$runner" run "$@" \
  --backend cli \
  --binary "$binary" \
  --jobs "${SQLTEST_JOBS:-1}" \
  --timeout "${SQLTEST_TIMEOUT:-90}" \
  --snapshot-mode no \
  --output "${SQLTEST_OUTPUT:-json}"
