#!/bin/sh
# Build both backends from the same vendored SQLite, then run the comparison.
set -eu
project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$project"
case "${1:-}" in
  -h|--help) exec python3 scripts/compare-sqlite.py --help ;;
esac
unset SQLITE_DIR
"${CARGO:-cargo}" build --locked --release --features benchmarks --target-dir "$project/target"
exec python3 scripts/compare-sqlite.py --binary "$project/target/release/granatum" "$@"
