#!/usr/bin/env python3
"""Seeded, replayable restart/recovery workload for the remote SQLite VFS."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import tempfile
from typing import Any


FORMAT_VERSION = 2
DEFAULT_SEED = 0x5A17_2026


def parse_seed(value: str) -> int:
    try:
        return int(value, 0)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"invalid seed: {value}") from error


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("--seed", type=parse_seed, default=DEFAULT_SEED)
    parser.add_argument("--batches", type=int, default=30)
    parser.add_argument("--mutations-per-batch", type=int, default=30)
    parser.add_argument("--plan-in", type=Path)
    parser.add_argument("--plan-out", type=Path)
    result = parser.parse_args()
    if result.batches <= 0 or result.mutations_per_batch <= 0:
        parser.error("batches and mutations-per-batch must be positive")
    return result


def generate_plan(seed: int, batches: int, mutations_per_batch: int) -> dict[str, Any]:
    rng = random.Random(seed)
    plan_batches: list[dict[str, Any]] = []
    for batch_number in range(1, batches + 1):
        mutations: list[dict[str, int | str]] = []
        for _ in range(mutations_per_batch):
            operation = rng.randrange(100)
            if operation < 43:
                mutations.append(
                    {
                        "op": "upsert",
                        "id": rng.randrange(1, 201),
                        "value": rng.randrange(-100_000, 100_001),
                    }
                )
            elif operation < 68:
                mutations.append(
                    {
                        "op": "update",
                        "id": rng.randrange(1, 201),
                        "delta": rng.randrange(-1000, 1001),
                    }
                )
            elif operation < 85:
                mutations.append({"op": "delete", "id": rng.randrange(1, 201)})
            else:
                mutations.append(
                    {
                        "op": "blob_upsert",
                        "id": rng.randrange(1, 81),
                        "size": rng.randrange(1, 129) * 256,
                    }
                )
        plan_batches.append(
            {
                "number": batch_number,
                "mutations": mutations,
                "create_blob_index": batch_number % 6 == 0,
                "drop_blob_index": batch_number % 10 == 0,
                "drop_compute": batch_number % 7 == 0,
                "corrupt_compute": batch_number % 11 == 0,
            }
        )
    return {
        "format_version": FORMAT_VERSION,
        "seed": seed,
        "batches": plan_batches,
    }


def load_plan(path: Path) -> dict[str, Any]:
    plan = json.loads(path.read_text(encoding="utf-8"))
    if plan.get("format_version") != FORMAT_VERSION:
        raise ValueError(f"unsupported chaos plan format in {path}")
    if not isinstance(plan.get("seed"), int) or not isinstance(plan.get("batches"), list):
        raise ValueError(f"invalid chaos plan in {path}")
    return plan


def main() -> int:
    args = arguments()
    binary = args.binary.resolve()
    control_root = args.root.resolve()
    database_root = control_root / "database"
    replay_plan = load_plan(args.plan_in.resolve()) if args.plan_in else None
    if control_root.is_symlink():
        raise ValueError(f"chaos control root must not be a symlink: {control_root}")
    control_root.mkdir(parents=True, exist_ok=True)
    if any(control_root.iterdir()):
        raise ValueError(
            f"chaos control root must be empty: {control_root}; "
            "reset it with scripts/reset-test-root.py"
        )

    plan = replay_plan or generate_plan(args.seed, args.batches, args.mutations_per_batch)
    plan_path = (args.plan_out or (control_root / "chaos-plan.json")).resolve()
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    plan_path.write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    environment = os.environ.copy()
    environment.setdefault("GRANATUM_BASE_DISK_CACHE_BYTES", "1073741824")
    environment["DB_ID"] = "chaos-db"
    environment["GRANATUM_UNSAFE_LOCAL_NO_S3"] = "1"
    model: dict[int, tuple[int, int]] = {}
    blobs: dict[int, tuple[int, int]] = {}
    audit_count = 0

    def command(*command_arguments: str) -> None:
        result = subprocess.run(
            [str(binary), *command_arguments],
            env=environment,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"command failed: {command_arguments!r}\n"
                f"replay plan: {plan_path}\n"
                f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
            )

    def run_sql(sql: str) -> None:
        with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as script:
            script.write(sql)
            script_path = Path(script.name)
        try:
            command("run", str(database_root), str(script_path))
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
        CREATE TABLE blobs(
          id INTEGER PRIMARY KEY,
          payload BLOB NOT NULL,
          version INTEGER NOT NULL
        ) STRICT;
        """
    )

    for batch in plan["batches"]:
        batch_number = int(batch["number"])
        statements = ["BEGIN IMMEDIATE;"]
        for mutation in batch["mutations"]:
            operation = mutation["op"]
            row_id = int(mutation["id"])
            if operation == "upsert":
                value = int(mutation["value"])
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
            elif operation == "update":
                delta = int(mutation["delta"])
                statements.append(
                    f"UPDATE kv SET value=value+({delta}), version=version+1 WHERE id={row_id};"
                )
                if row_id in model:
                    value, version = model[row_id]
                    model[row_id] = (value + delta, version + 1)
                    audit_count += 1
            elif operation == "delete":
                statements.append(f"DELETE FROM kv WHERE id={row_id};")
                if row_id in model:
                    del model[row_id]
                    audit_count += 1
            elif operation == "blob_upsert":
                size = int(mutation["size"])
                statements.append(
                    "INSERT INTO blobs(id,payload,version) "
                    f"VALUES({row_id},zeroblob({size}),1) "
                    "ON CONFLICT(id) DO UPDATE SET "
                    "payload=excluded.payload, version=blobs.version+1;"
                )
                version = blobs.get(row_id, (0, 0))[1] + 1
                blobs[row_id] = (size, version)
            else:
                raise ValueError(f"unknown chaos operation {operation!r}")

        # Exercise sub-journal writes without changing the committed model.
        sentinel = 1_000_000 + batch_number
        statements.extend(
            [
                "SAVEPOINT discarded;",
                f"INSERT INTO kv VALUES({sentinel},{batch_number},1);",
                "ROLLBACK TO discarded;",
                "RELEASE discarded;",
                "COMMIT;",
            ]
        )

        expected_count = len(model)
        expected_ids = sum(model)
        expected_values = sum(value for value, _ in model.values())
        expected_versions = sum(version for _, version in model.values())
        expected_blob_count = len(blobs)
        expected_blob_bytes = sum(size for size, _ in blobs.values())
        expected_blob_versions = sum(version for _, version in blobs.values())
        checks = [
            f"SELECT granatum_assert((SELECT count(*) FROM kv)={expected_count},'chaos count');",
            f"SELECT granatum_assert((SELECT coalesce(sum(id),0) FROM kv)={expected_ids},'chaos id sum');",
            f"SELECT granatum_assert((SELECT coalesce(sum(value),0) FROM kv)={expected_values},'chaos value sum');",
            f"SELECT granatum_assert((SELECT coalesce(sum(version),0) FROM kv)={expected_versions},'chaos version sum');",
            f"SELECT granatum_assert((SELECT count(*) FROM audit)={audit_count},'chaos trigger count');",
            f"SELECT granatum_assert((SELECT count(*) FROM blobs)={expected_blob_count},'chaos blob count');",
            f"SELECT granatum_assert((SELECT coalesce(sum(length(payload)),0) FROM blobs)={expected_blob_bytes},'chaos blob bytes');",
            f"SELECT granatum_assert((SELECT coalesce(sum(version),0) FROM blobs)={expected_blob_versions},'chaos blob versions');",
            f"SELECT granatum_assert(NOT EXISTS(SELECT 1 FROM kv WHERE id={sentinel}),'savepoint rollback');",
            "SELECT granatum_assert((SELECT integrity_check FROM pragma_integrity_check)='ok','chaos integrity');",
        ]
        # Aggregates can miss swapped values and payload length alone cannot
        # detect damaged bytes. Compare each committed row with the Python model.
        for row_id, (value, version) in sorted(model.items()):
            checks.append(
                "SELECT granatum_assert(EXISTS(SELECT 1 FROM kv "
                f"WHERE id={row_id} AND value={value} AND version={version} "
                f"AND label='{row_id}:{value}'),'chaos row {row_id}');"
            )
        for row_id, (size, version) in sorted(blobs.items()):
            checks.append(
                "SELECT granatum_assert(EXISTS(SELECT 1 FROM blobs "
                f"WHERE id={row_id} AND payload=zeroblob({size}) AND version={version}),"
                f"'chaos blob {row_id}');"
            )
        statements.extend(checks)
        run_sql("\n".join(statements))

        if batch["create_blob_index"]:
            run_sql("CREATE INDEX IF NOT EXISTS blob_size_idx ON blobs(length(payload), id);")
        if batch["drop_blob_index"]:
            run_sql("DROP INDEX IF EXISTS blob_size_idx;")
        if batch["drop_compute"]:
            compute = database_root / "compute"
            for suffix in ("", "-wal", "-shm"):
                (compute / f"main.anchor{suffix}").unlink(missing_ok=True)
            pages = database_root / "page-server" / "pages"
            if pages.is_symlink():
                raise ValueError(f"unexpected sparse-cache symlink: {pages}")
            if pages.exists():
                # The node cache contains sealed extents and owner-credit
                # directories. Remove the entire disposable cache, retaining
                # the guard against following links outside this test root.
                for entry in pages.rglob("*"):
                    if entry.is_symlink() or not (entry.is_file() or entry.is_dir()):
                        raise ValueError(f"unexpected sparse-cache entry: {entry}")
                shutil.rmtree(pages)
            (database_root / "wal-service" / "state").unlink(missing_ok=True)
            command("status", str(database_root))
            run_sql("\n".join(checks))
        if batch["corrupt_compute"]:
            wal = database_root / "compute" / "main.anchor-wal"
            wal.parent.mkdir(parents=True, exist_ok=True)
            with wal.open("ab") as output:
                output.write(b"torn-compute-tail")
            command("status", str(database_root))
            run_sql("\n".join(checks))

    command("status", str(database_root))
    print(
        "granatum: deterministic chaos checks passed "
        f"(seed={plan['seed']:#x}, {len(plan['batches'])} batches, "
        f"{len(model)} rows, {len(blobs)} blobs; plan={plan_path})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
