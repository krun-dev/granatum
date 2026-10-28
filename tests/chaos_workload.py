#!/usr/bin/env python3
"""Deterministic restart/recovery workload for the remote SQLite VFS."""

from __future__ import annotations

import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile


def main() -> int:
    if len(sys.argv) != 3:
        raise SystemExit("usage: chaos_workload.py BINARY ROOT")
    binary = Path(sys.argv[1]).resolve()
    root = Path(sys.argv[2]).resolve()
    if root.exists():
        shutil.rmtree(root)

    environment = os.environ.copy()
    environment["DB_ID"] = "chaos-db"
    rng = random.Random(0x5A17_2026)
    model: dict[int, tuple[int, int]] = {}
    audit_count = 0

    def command(*arguments: str) -> None:
        result = subprocess.run(
            [str(binary), *arguments],
            env=environment,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"command failed: {arguments!r}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )

    def run_sql(sql: str) -> None:
        with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as script:
            script.write(sql)
            script_path = Path(script.name)
        try:
            command("run", str(root), str(script_path))
        finally:
            script_path.unlink(missing_ok=True)

    run_sql(
        """
        CREATE TABLE kv(
          id INTEGER PRIMARY KEY,
          value INTEGER NOT NULL,
          version INTEGER NOT NULL,
          label TEXT GENERATED ALWAYS AS (printf('%d:%d', id, value)) VIRTUAL
        ) STRICT;
        CREATE INDEX kv_value_idx ON kv(value, id);
        CREATE INDEX kv_positive_idx ON kv(id) WHERE value >= 0;
        CREATE TABLE audit(kind TEXT NOT NULL, id INTEGER NOT NULL);
        CREATE TRIGGER kv_insert AFTER INSERT ON kv BEGIN
          INSERT INTO audit VALUES('I', NEW.id);
        END;
        CREATE TRIGGER kv_update AFTER UPDATE ON kv BEGIN
          INSERT INTO audit VALUES('U', NEW.id);
        END;
        CREATE TRIGGER kv_delete AFTER DELETE ON kv BEGIN
          INSERT INTO audit VALUES('D', OLD.id);
        END;
        """
    )

    for batch in range(1, 31):
        statements = ["BEGIN IMMEDIATE;"]
        for _ in range(30):
            row_id = rng.randrange(1, 201)
            operation = rng.randrange(100)
            if operation < 48:
                value = rng.randrange(-100_000, 100_001)
                statements.append(
                    "INSERT INTO kv(id,value,version) "
                    f"VALUES({row_id},{value},1) "
                    "ON CONFLICT(id) DO UPDATE SET "
                    "value=excluded.value, version=kv.version+1;"
                )
                if row_id in model:
                    _, version = model[row_id]
                    model[row_id] = (value, version + 1)
                else:
                    model[row_id] = (value, 1)
                audit_count += 1
            elif operation < 78:
                delta = rng.randrange(-1000, 1001)
                statements.append(
                    f"UPDATE kv SET value=value+({delta}), version=version+1 WHERE id={row_id};"
                )
                if row_id in model:
                    value, version = model[row_id]
                    model[row_id] = (value + delta, version + 1)
                    audit_count += 1
            else:
                statements.append(f"DELETE FROM kv WHERE id={row_id};")
                if row_id in model:
                    del model[row_id]
                    audit_count += 1
        statements.append("COMMIT;")

        expected_count = len(model)
        expected_ids = sum(model)
        expected_values = sum(value for value, _ in model.values())
        expected_versions = sum(version for _, version in model.values())
        statements.extend(
            [
                f"SELECT poc_assert((SELECT count(*) FROM kv)={expected_count},'chaos count');",
                f"SELECT poc_assert((SELECT coalesce(sum(id),0) FROM kv)={expected_ids},'chaos id sum');",
                f"SELECT poc_assert((SELECT coalesce(sum(value),0) FROM kv)={expected_values},'chaos value sum');",
                f"SELECT poc_assert((SELECT coalesce(sum(version),0) FROM kv)={expected_versions},'chaos version sum');",
                f"SELECT poc_assert((SELECT count(*) FROM audit)={audit_count},'chaos trigger count');",
                "SELECT poc_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','chaos integrity');",
            ]
        )
        run_sql("\n".join(statements))

        if batch % 4 == 0:
            command("rollover", str(root))
        if batch % 7 == 0:
            compute = root / "compute"
            for suffix in ("", "-wal", "-shm"):
                (compute / f"main.anchor{suffix}").unlink(missing_ok=True)
            command("status", str(root))
        if batch % 11 == 0:
            wal = root / "compute" / "main.anchor-wal"
            wal.parent.mkdir(parents=True, exist_ok=True)
            with wal.open("ab") as output:
                output.write(b"torn-compute-tail")
            with (root / "wal-service" / "commits.log").open("ab") as output:
                output.write(b"torn-command-tail")
            command("status", str(root))

    command("rollover", str(root))
    command("status", str(root))
    print(
        "granatum: deterministic chaos checks passed "
        f"(30 restarts, 900 mutations, {len(model)} live rows)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
