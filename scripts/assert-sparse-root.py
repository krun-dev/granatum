#!/usr/bin/env python3
"""Fail if a runtime root materializes a complete SQLite database locally."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("status", type=Path)
    parser.add_argument("--max-cache-bytes", type=int, required=True)
    parser.add_argument("--max-cache-pages", type=int, required=True)
    return parser.parse_args()


def last_json(path: Path) -> dict[str, object]:
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not lines:
        raise AssertionError(f"status output is empty: {path}")
    value = json.loads(lines[-1])
    if not isinstance(value, dict):
        raise AssertionError(f"last status value is not an object: {path}")
    return value


def integer(result: dict[str, object], name: str) -> int:
    value = result.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise AssertionError(f"missing or invalid {name}: {value!r}")
    return value


def main() -> int:
    args = arguments()
    root = args.root.resolve()
    result = last_json(args.status.resolve())
    logical_db_bytes = integer(result, "logical_db_bytes")
    cache_bytes = integer(result, "page_cache_bytes")
    cache_pages = integer(result, "page_cache_pages")
    if logical_db_bytes < 16 * 1024 * 1024:
        raise AssertionError(f"test database is too small: {logical_db_bytes} bytes")
    if cache_bytes > args.max_cache_bytes:
        raise AssertionError(
            f"page cache exceeds byte quota: {cache_bytes} > {args.max_cache_bytes}"
        )
    if cache_pages > args.max_cache_pages:
        raise AssertionError(
            f"page cache exceeds page quota: {cache_pages} > {args.max_cache_pages}"
        )

    forbidden_size = logical_db_bytes // 2
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(root)
        if path.name == "main.db":
            raise AssertionError(f"full SQLite image exists locally: {relative}")
        size = path.stat().st_size
        if path.name == "cache.data" and size > args.max_cache_bytes:
            raise AssertionError(
                f"page-cache file exceeds byte quota: {relative} "
                f"({size} > {args.max_cache_bytes})"
            )
        if path.name != "cache.data":
            with path.open("rb") as stream:
                if stream.read(16) == b"SQLite format 3\0":
                    raise AssertionError(f"renamed SQLite image exists locally: {relative}")
        if path.suffix == ".page" and size > 65_536:
            raise AssertionError(f"page-cache object is larger than one SQLite page: {relative}")
        if size >= forbidden_size:
            raise AssertionError(
                f"local file approximates the complete database: {relative} "
                f"({size} bytes vs logical {logical_db_bytes})"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
