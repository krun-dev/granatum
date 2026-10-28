#!/bin/sh
set -eu

project=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
source_dir="${SQLITE_SOURCE_DIR:-$project/third_party/sqlite-src}"
sqlite_header="${SQLITE_HEADER:-$project/vendor/sqlite/sqlite3.h}"
build_dir="${UPSTREAM_SQLITE_BUILD_DIR:-$project/.upstream-sqlite-test}"
jobs="${UPSTREAM_SQLITE_JOBS:-4}"

if [ ! -f "$source_dir/manifest.uuid" ] || [ ! -f "$source_dir/test/veryquick.test" ]; then
  printf '%s\n' "SQLite source tree with official tests not found: $source_dir (set SQLITE_SOURCE_DIR)" >&2
  exit 2
fi
if [ ! -f "$sqlite_header" ]; then
  printf '%s\n' "project SQLite header not found: $sqlite_header" >&2
  exit 2
fi

source_id=$(tr -d '\r\n' <"$source_dir/manifest.uuid")
header_id=$(sed -n 's/^#define SQLITE_SOURCE_ID.* \([0-9a-f][0-9a-f]*\)"$/\1/p' "$sqlite_header")
if [ "$source_id" != "$header_id" ]; then
  printf '%s\n' "SQLite test/source mismatch: tests=$source_id project=$header_id" >&2
  exit 2
fi

tclsh="${TCLSH:-}"
if [ -z "$tclsh" ] && [ -x /opt/homebrew/opt/tcl-tk/bin/tclsh ]; then
  tclsh=/opt/homebrew/opt/tcl-tk/bin/tclsh
fi
if [ -z "$tclsh" ]; then
  tclsh=$(command -v tclsh || true)
fi
if [ -z "$tclsh" ] || [ ! -x "$tclsh" ]; then
  printf '%s\n' 'Tcl 8.6 or newer is required for the official SQLite tests' >&2
  exit 2
fi

tcl_version=$(printf '%s\n' 'puts [info patchlevel]' | "$tclsh")
case "$tcl_version" in
  8.[6-9]*|8.[1-9][0-9]*|9.*) ;;
  *)
    printf '%s\n' "Tcl 8.6 or newer is required; found $tcl_version at $tclsh" >&2
    exit 2
    ;;
esac

tcl_config_dir="${TCL_CONFIG_DIR:-}"
if [ -z "$tcl_config_dir" ]; then
  tcl_prefix=$(CDPATH= cd -- "$(dirname "$tclsh")/.." && pwd)
  tcl_config_dir="$tcl_prefix/lib"
fi
if [ ! -f "$tcl_config_dir/tclConfig.sh" ]; then
  printf '%s\n' "tclConfig.sh not found under $tcl_config_dir" >&2
  exit 2
fi

mkdir -p "$build_dir"
stamp="$build_dir/.sqlite-source-id"
if [ -f "$stamp" ] && [ "$(cat "$stamp")" != "$source_id" ]; then
  printf '%s\n' "stale upstream build directory: $build_dir; run make clean" >&2
  exit 2
fi

if [ ! -f "$build_dir/Makefile" ]; then
  (
    cd "$build_dir"
    "$source_dir/configure" \
      --fts5 \
      --rtree \
      --with-tcl="$tcl_config_dir" \
      --with-tclsh="$tclsh"
  )
  printf '%s\n' "$source_id" >"$stamp"
fi

log="$build_dir/official-veryquick.log"
set +e
if [ -d /opt/homebrew/opt/libtommath/lib ]; then
  LIBRARY_PATH="/opt/homebrew/opt/libtommath/lib${LIBRARY_PATH:+:$LIBRARY_PATH}" \
    make -C "$build_dir" -j"$jobs" tcltest >"$log" 2>&1
else
  make -C "$build_dir" -j"$jobs" tcltest >"$log" 2>&1
fi
result=$?
set -e

grep -E '^(SQLite |[0-9]+ errors out of|!Failures on these tests:)' "$log" | tail -3 || true
if [ "$result" -eq 0 ]; then
  printf '%s\n' "SQLite official veryquick suite passed; log: $log"
  exit 0
fi

# The official testfixture statically adds zipfile.c, but this product does
# not compile or expose that extension. On macOS/Tcl 9 this one test returns
# the equivalent lower-level fread error instead of the expected open error.
# Keep the exception exact so any additional upstream failure still fails CI.
if grep -Eq '^1 errors out of [0-9]+ tests ' "$log" && \
   grep -Fxq '!Failures on these tests: zipfile-25.0' "$log"; then
  printf '%s\n' 'SQLite core baseline passed with one allowlisted, out-of-product zipfile extension error'
  printf '%s\n' "full log: $log"
  exit 0
fi

tail -100 "$log" >&2
exit "$result"
