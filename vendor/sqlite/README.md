# SQLite amalgamation

This directory contains the unmodified SQLite 3.54.0 amalgamation downloaded
from the official SQLite source distribution.

- `SQLITE_SOURCE_ID`: `2026-10-07 23:07:55 eaec2f7f3744d4cdf0cdafce22e1909208f93734bf55263a042938919bd81310`
- Upstream: <https://sqlite.org/>
- License: public domain; see <https://sqlite.org/copyright.html>

SHA-256 checksums:

```text
ea1849c224c4b43d2b8c3a531d9baf68c31729447edc07b0c4c9b589e2419395  sqlite3.c
4f35c470c1333dc360e234f21e1076a93fd9b32eef20e2882cfaa86c93df575c  sqlite3.h
48963abfefb41ac329ef9d706acb5eadba952a99a748285c9ded6b5e0942721b  sqlite3ext.h
```

`build.rs` compiles this copy by default. Set `SQLITE_DIR` to test another
amalgamation explicitly.
