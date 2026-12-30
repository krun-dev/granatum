"""Exercise D1 management against a real serve-http process and embedded Keeper."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import secrets
import sqlite3
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

BIN = str(Path(sys.argv.pop(1)).resolve())
ADMIN = "/admin/v1/databases"
DB = ADMIN + "/alpha/orders"
QUERY = "/client/v4/accounts/alpha/d1/database/orders/query"
SELECT = {"sql": "SELECT 1 AS n"}


class Management(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="granatum-d1-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.catalog = self.root / "catalog"
        self.catalog.mkdir()
        self.static = self.root / "static"
        self.static.mkdir()
        self.static_route("fixed")
        self.admin = secrets.token_urlsafe()
        self.sql = secrets.token_urlsafe()
        self.env = {k: v for k, v in os.environ.items()
                    if not k.startswith(("S3_", "GRANATUM_"))}
        self.env.update(
            GRANATUM_UNSAFE_LOCAL_NO_S3="1", GRANATUM_BASE_DISK_CACHE_BYTES="1073741824",
            GRANATUM_HTTP_TOKEN=self.sql, GRANATUM_HTTP_ADMIN_TOKEN=self.admin,
            GRANATUM_HTTP_AUTH_KEYS="current:" + secrets.token_urlsafe(),
            GRANATUM_COMPUTE_ID="compute-a", GRANATUM_HTTP_CATALOG_DIR=str(self.catalog),
            GRANATUM_HTTP_ROUTES_DIR=str(self.static), TENANT_ID="alpha", DB_ID="bootstrap",
            CLUSTER_ID="d1-integration",
        )
        self.process = None
        self.addCleanup(self.stop)

    def static_route(self, db):
        identity = dict(tenant_id="alpha", db_id=db, timeline_id="main",
                        storage_shard_id=1, shard_incarnation=1, placement_epoch=1)
        (self.static / "routes.json").write_text(json.dumps({
            "databases": [{"compute": "compute-a", "identity": identity},
                          {"compute": "compute-b", "identity": dict(identity, db_id="elsewhere")}]
        }))

    def start(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            addr = f"127.0.0.1:{sock.getsockname()[1]}"
        self.origin = "http://" + addr
        output = self.root / "service.log"
        with output.open("w") as log:
            self.process = subprocess.Popen(
                [BIN, "serve-http", self.root / "data", addr], env=self.env,
                stdout=log, stderr=log)
        for _ in range(300):
            if self.process.poll() is not None:
                self.fail(output.read_text())
            try:
                self.call("/healthz")
                return
            except urllib.error.URLError:
                time.sleep(.05)
        self.fail(output.read_text())

    def stop(self, crash=False):
        if self.process is not None and self.process.poll() is None:
            self.process.kill() if crash else self.process.terminate()
            try:
                code = self.process.wait(20)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                self.fail("serve-http shutdown timed out")
            if not crash:
                self.assertEqual(code, 0, (self.root / "service.log").read_text())

    def rejected_start(self, message, **changes):
        result = subprocess.run(
            [BIN, "serve-http", self.root / "second", "127.0.0.1:0"],
            env={**self.env, **changes}, capture_output=True, text=True, timeout=20)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)

    def call(self, path, data=None, *, token=None, method=None, expect=200):
        if token is None:
            token = self.admin if path.startswith(ADMIN) else self.sql
        headers = {"Content-Type": "application/json", "Authorization": "Bearer " + token}
        req = urllib.request.Request(self.origin + path, method=method, headers=headers,
                                     data=None if data is None else json.dumps(data).encode())
        try:
            response = urllib.request.urlopen(req, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            body = response.read()
            if isinstance(expect, tuple):
                self.assertIn(response.status, expect, (path, response.status, body))
                return response.status
            self.assertEqual(response.status, expect, (path, response.status, body))
            return json.loads(body) if body and response.headers.get_content_type() == "application/json" else None

    def create(self, db="orders", tenant="alpha", expect=201):
        return self.call(ADMIN, {"tenant_id": tenant, "db_id": db}, expect=expect)

    def test_lifecycle_and_durability(self):
        self.start()
        self.call(DB, expect=404)
        self.call(DB, method="DELETE", expect=404)
        self.call(DB + "/enable", method="POST", expect=404)
        created = self.create()
        self.assertEqual(self.create(expect=200), created)
        self.assertTrue(self.call(DB)["enabled"])
        self.call(QUERY, {"sql": "CREATE TABLE t(k PRIMARY KEY); INSERT INTO t VALUES(7)"})
        usage = self.call(DB + "/usage")
        self.assertGreater(usage["logical_db_bytes"], 0)
        self.assertGreater(usage["commit_lsn"], 0)
        self.stop(crash=True)
        self.start()
        read = {"sql": "SELECT k FROM t"}
        self.assertEqual(self.call(QUERY, read)["result"][0]["results"], [{"k": 7}])
        for _ in range(2):
            self.assertFalse(self.call(DB, method="DELETE")["enabled"])
        self.create(expect=409)
        self.call(DB + "/usage", expect=404)
        self.stop()
        self.start()
        self.assertFalse(self.call(DB)["enabled"])
        self.call(QUERY, read, expect=404)
        for _ in range(2):
            self.assertTrue(self.call(DB + "/enable", method="POST")["enabled"])
        self.assertEqual(self.call(QUERY, read)["result"][0]["results"], [{"k": 7}])

    def test_credentials_and_scope(self):
        self.start()
        self.create()
        self.create("other")
        self.create(tenant="beta")
        token = subprocess.check_output([BIN, "d1-token", "alpha", "orders", "60"],
                                        env=self.env, text=True).strip()
        self.call(QUERY, SELECT, token=token)
        self.call(QUERY.replace("/query", "/raw"), SELECT, token=token)
        for path in (QUERY.replace("alpha", "beta"), QUERY.replace("orders", "other"),
                     QUERY.replace("orders", "bootstrap"), QUERY.replace("orders", "fixed"),
                     QUERY.replace("orders", "missing")):
            self.call(path, SELECT, token=token, expect=403)
        for path in ("/metrics", "/v3"):
            self.call(path, token=token, expect=403)
        self.call("/v3/pipeline", {}, token=token, expect=403)
        self.call(QUERY, SELECT, token=self.admin, expect=401)
        for credential in (self.sql, token, "unrelated"):
            self.call(DB, token=credential, expect=401)
            self.call(DB, method="DELETE", token=credential, expect=401)
        self.call(QUERY, SELECT, token=token)
        for ttl in ("0", "86401"):
            result = subprocess.run([BIN, "d1-token", "alpha", "orders", ttl],
                                    env=self.env, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(result.stdout)

    def test_isolation_batch_and_raw(self):
        self.start()
        for index, tenant in enumerate(("alpha", "beta")):
            self.create(tenant=tenant)
            path = QUERY.replace("alpha", tenant)
            self.call(path, {"batch": [{"sql": "CREATE TABLE t(k PRIMARY KEY, v BLOB)"},
                                       {"sql": "INSERT INTO t VALUES(?,?)", "params": [index, [0, 255]]}]})
            self.call(path, {"batch": [{"sql": "INSERT INTO t VALUES(9,NULL)"},
                                       {"sql": "INSERT INTO t VALUES(?,NULL)", "params": [index]}]}, expect=400)
        for index, tenant in enumerate(("alpha", "beta")):
            raw = QUERY.replace("alpha", tenant).replace("/query", "/raw")
            self.assertEqual(self.call(raw, {"sql": "SELECT k,v FROM t"})["result"][0]["results"],
                             {"columns": ["k", "v"], "rows": [[index, [0, 255]]]})

    def test_seeded_batches_match_sqlite(self):
        self.start()
        self.create()
        reference = sqlite3.connect(":memory:")
        self.addCleanup(reference.close)
        rng = random.Random(41209)
        schema = "CREATE TABLE t(k INTEGER PRIMARY KEY, v, n INTEGER DEFAULT 0)"
        self.call(QUERY, {"sql": schema})
        reference.execute(schema)
        read = "SELECT k, typeof(v), v, n FROM t ORDER BY k"
        for step in range(64):
            statements = []
            for _ in range(rng.randint(1, 5)):
                key = rng.randrange(12)
                value = rng.choice([None, -42, 2.75, "", "中文;🚀", [0, 128, 255]])
                sql, params = rng.choice([
                    ("INSERT OR REPLACE INTO t(k,v) VALUES(?,?)", [key, value]),
                    ("UPDATE t SET n=n+1, v=? WHERE k=?", [value, key]),
                    ("DELETE FROM t WHERE k=?", [key]),
                ])
                statements.append({"sql": sql, "params": params})
            if step % 7 == 0:
                statements += [{"sql": "INSERT INTO t(k) VALUES(42)"}] * 2
            try:
                with reference:
                    for statement in statements:
                        params = [bytes(v) if isinstance(v, list) else v
                                  for v in statement.get("params", [])]
                        reference.execute(statement["sql"], params)
                expected = 200
            except sqlite3.IntegrityError:
                expected = 400
            self.call(QUERY, {"batch": statements}, expect=expected)
            if step == 31:
                self.stop(crash=True)
                self.start()
            rows = self.call(QUERY.replace("/query", "/raw"), {"sql": read})
            expected_rows = [[list(v) if isinstance(v, bytes) else v for v in row]
                             for row in reference.execute(read)]
            self.assertEqual(rows["result"][0]["results"]["rows"], expected_rows, f"batch {step}")

    def test_concurrent_create_write_and_disable(self):
        self.start()
        with ThreadPoolExecutor(max_workers=8) as pool:
            codes = list(pool.map(lambda _: self.create(expect=(200, 201)), range(16)))
            self.assertEqual(codes.count(201), 1)
            self.call(QUERY, {"sql": "CREATE TABLE t(k INTEGER PRIMARY KEY)"})
            def insert(i):
                return self.call(QUERY, {"sql": "INSERT INTO t VALUES(?)", "params": [i]},
                                 expect=(200, 404))
            self.assertEqual(list(pool.map(insert, range(8))), [200] * 8)
            writers = [pool.submit(insert, i) for i in range(8, 40)]
            self.call(DB, method="DELETE")
            self.assertEqual(list(pool.map(insert, range(40, 48))), [404] * 8)
            committed = [i for i, job in enumerate(writers, 8) if job.result() == 200]
        self.call(DB + "/enable", method="POST")
        rows = self.call(QUERY, {"sql": "SELECT k FROM t ORDER BY k"})["result"][0]["results"]
        self.assertEqual([row["k"] for row in rows], list(range(8)) + committed)

    def test_write_failure_preserves_last_catalog(self):
        self.start()
        self.create()
        staging = self.catalog / "catalog.json.tmp"
        staging.mkdir()
        self.create("failed", expect=503)
        self.call(DB, method="DELETE", expect=503)
        self.call(QUERY, SELECT)
        self.call(DB.replace("orders", "failed"), expect=404)
        staging.rmdir()
        self.stop()
        staging.write_text("{")
        self.start()
        self.call(QUERY, SELECT)
        self.create("failed")

    def test_validation_and_pagination(self):
        self.start()
        for db in ("", ".", "..", "a/b", "x" * 256):
            self.create(db, expect=400)
        for db in ("bootstrap", "fixed"):
            self.create(db, expect=409)
            self.call(ADMIN + "/alpha/" + db, method="DELETE", expect=409)
            self.call(QUERY.replace("orders", db), SELECT)
        self.create("elsewhere", expect=409)
        self.call(QUERY.replace("orders", "elsewhere"), SELECT, expect=404)
        self.create(tenant="beta")
        for i in range(101):
            self.create(f"db{i:03d}")
        page = self.call(ADMIN + "?tenant_id=alpha")
        self.assertEqual(len(page["databases"]), 100)
        self.assertEqual(page["next_after"], "db099")
        last = self.call(ADMIN + "?tenant_id=alpha&after=" + page["next_after"])
        self.assertEqual([db["db_id"] for db in last["databases"]], ["db100"])
        self.assertIsNone(last["next_after"])

    def test_registration_limit_and_restore_validation(self):
        self.start()
        self.stop()
        catalog = self.catalog / "catalog.json"
        snapshot = json.loads(catalog.read_text())
        snapshot["databases"] = [dict(tenant_id="alpha", db_id=f"db{i}", enabled=False)
                                 for i in range(4096)]
        catalog.write_text(json.dumps(snapshot))
        self.start()
        self.assertEqual(self.create(expect=409)["code"], "CATALOG_FULL")
        first = ADMIN + "/alpha/db0"
        self.assertTrue(self.call(first + "/enable", method="POST")["enabled"])
        self.assertFalse(self.call(first, method="DELETE")["enabled"])
        self.stop()
        snapshot["databases"][-1] = snapshot["databases"][0]
        catalog.write_text(json.dumps(snapshot))
        self.rejected_start("conflicting D1 catalog entry")

    def test_catalog_owner_lock_and_conflicts(self):
        self.start()
        self.create()
        self.rejected_start("lock D1 catalog")
        self.stop()
        self.rejected_start("catalog owner", GRANATUM_COMPUTE_ID="other")
        self.rejected_start("dedicated D1 catalog", GRANATUM_HTTP_CATALOG_DIR=str(self.static))
        self.rejected_start("distinct", GRANATUM_HTTP_ADMIN_TOKEN=self.sql)
        self.static_route("orders")
        self.rejected_start("conflicting D1 catalog entry")
        (self.catalog / "catalog.json").write_text("{")
        self.rejected_start("load D1 catalog")

    def test_admin_opt_in(self):
        del self.env["GRANATUM_HTTP_ADMIN_TOKEN"]
        self.rejected_start("set both")
        del self.env["GRANATUM_HTTP_CATALOG_DIR"]
        self.start()
        self.call(ADMIN, expect=404)
        self.call(QUERY.replace("orders", "fixed"), SELECT)


if __name__ == "__main__":
    unittest.main(verbosity=2)
