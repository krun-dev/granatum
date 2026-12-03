"""Exercise both SQL wire protocols against one Granatum database."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

TOKEN = "granatum-http-integration-token"
D1 = "/client/v4/accounts/test/d1/database/testdb"

@contextmanager
def running_server(command, env, log):
    server = subprocess.Popen(command, env=env, stdout=log, stderr=log)
    try:
        yield server
    finally:
        if server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=15)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


with tempfile.TemporaryDirectory(prefix="granatum-sql-http-") as directory:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    env = dict({key: value for key, value in os.environ.items() if not key.startswith("S3_")},
               GRANATUM_UNSAFE_LOCAL_NO_S3="1",
               GRANATUM_BASE_DISK_CACHE_BYTES="1073741824",
               GRANATUM_HTTP_TOKEN=TOKEN, TENANT_ID="test", DB_ID="testdb")
    routes = Path(directory) / "routes"
    routes.mkdir()
    def owner_route(db, compute):
        return {"compute": compute, "identity": {"tenant_id": "test", "db_id": db, "timeline_id": "main",
            "storage_shard_id": 1, "shard_incarnation": 1, "placement_epoch": 1}}
    (routes / "routes.json").write_text(json.dumps({"databases": [
        owner_route("routed", "sql-test"), owner_route("elsewhere", "other-compute")]}))
    env.update(GRANATUM_HTTP_ROUTES_DIR=str(routes), GRANATUM_COMPUTE_ID="sql-test")
    with open(Path(directory) / "server.log", "w+") as log, running_server(
        [sys.argv[1], "serve-http", str(Path(directory) / "db"), f"127.0.0.1:{port}"],
        env, log
    ) as server:
        def call(path, data=None, token=TOKEN, status=200):
            req = urllib.request.Request(url + path, headers={
                "Authorization": "Bearer " + token, "Content-Type": "application/json",
            }, data=None if data is None else json.dumps(data).encode())
            try:
                response = urllib.request.urlopen(req, timeout=15)
            except urllib.error.HTTPError as error:
                response = error
            with response:
                payload = response.read()
                assert response.code == status, (path, response.code, payload)
                return json.loads(payload) if payload else None

        for _ in range(200):
            if server.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read())
            try:
                call("/v3")
                break
            except urllib.error.URLError:
                time.sleep(.05)
        else:
            raise RuntimeError("server did not listen")

        routed = D1.replace("/testdb", "/routed") + "/query"
        call(routed, {"sql": "CREATE TABLE route_marker(n)"})
        call(routed, {"sql": "INSERT INTO route_marker VALUES(17)"})
        assert call(routed, {"sql": "SELECT n FROM route_marker"})["result"][0]["results"] == [{"n": 17}]
        call(D1 + "/query", {"sql": "SELECT n FROM route_marker"}, status=400)
        call(D1.replace("/testdb", "/elsewhere") + "/query", {"sql": "SELECT 1"}, status=404)

        def execute(sql, **stmt):
            return {"type": "execute", "stmt": {"sql": sql, **stmt}}

        def pipeline(*requests, baton=None, status=200):
            return call("/v3/pipeline", {"baton": baton, "requests": list(requests)}, status=status)

        close = {"type": "close"}
        call(D1 + "/query", {"sql": "SELECT 1"}, token="wrong", status=401)
        call(D1.replace("/testdb", "/other") + "/query", {"sql": "SELECT 1"}, status=404)
        assert call(D1 + "/query", {"sql": "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT UNIQUE)"})["success"]
        first = pipeline(execute("BEGIN IMMEDIATE"), execute("INSERT INTO items VALUES (1, :label)",
                         named_args=[{"name": "label", "value": {"type": "text", "value": "hrana"}}]))
        assert all(item["type"] == "ok" for item in first["results"]), first
        baton = first["baton"]
        assert baton
        before = call(D1 + "/raw", {"sql": "SELECT id FROM items"})
        assert before["result"][0]["results"]["rows"] == [], before
        committed = pipeline(execute("COMMIT"), close, baton=baton)
        assert committed["baton"] is None and all(item["type"] == "ok" for item in committed["results"])
        pipeline(execute("SELECT 1"), baton=baton, status=400)
        call(D1 + "/query", {"batch": [
            {"sql": "INSERT INTO items VALUES (?, ?)", "params": [2, "rolled back"]},
            {"sql": "INSERT INTO items VALUES (1, 'conflict')"},
        ]}, status=400)
        assert call(D1 + "/query", {"sql": "SELECT * FROM items"})["result"][0]["results"] == [
            {"id": 1, "label": "hrana"},
        ]
        result = pipeline(execute("SELECT 9223372036854775807, x'0001ff', NULL"), close)
        assert result["results"][0]["response"]["result"]["rows"][0] == [
            {"type": "integer", "value": "9223372036854775807"},
            {"type": "blob", "base64": "AAH/"},
            {"type": "null"},
        ]
        assert call(D1 + "/raw", {"sql": "SELECT id AS x, label AS x FROM items"})["result"][0]["results"] == {
            "columns": ["x", "x"], "rows": [[1, "hrana"]],
        }
        multi = call(D1 + "/query", {
            "sql": "INSERT INTO items VALUES (?, ?); SELECT label FROM items WHERE id = ?;",
            "params": [2, "a;b", 2],
        })
        assert multi["result"][1]["results"] == [{"label": "a;b"}], multi
        rejected = pipeline(execute("INSERT INTO items VALUES (3, 'invalid result') RETURNING CAST(x'ff' AS TEXT)"), close)
        assert rejected["results"][0]["type"] == "error", rejected
        assert call(D1 + "/query", {"sql": "SELECT id FROM items WHERE id = 3"})["result"][0]["results"] == []
        returned = pipeline(execute("INSERT INTO items VALUES (3, 'valid result') RETURNING id"), close)
        assert returned["results"][0]["response"]["result"]["rows"] == [[{"type": "integer", "value": "3"}]], returned
        assert call(D1 + "/query", {"sql": "SELECT id FROM items WHERE id = 3"})["result"][0]["results"] == [{"id": 3}]
        zero_id = pipeline(execute("INSERT INTO items VALUES (0, 'zero rowid')"), close)
        assert zero_id["results"][0]["response"]["result"]["last_insert_rowid"] == "0", zero_id
        read_only = pipeline(
            execute("PRAGMA foreign_keys = ON"),
            {"type": "describe", "sql": "PRAGMA foreign_keys = OFF"},
            execute("SELECT 1; PRAGMA foreign_keys = OFF"),
            execute("PRAGMA foreign_keys"),
            close,
        )
        assert [item["type"] for item in read_only["results"]] == ["ok", "error", "error", "ok", "ok"]
        assert read_only["results"][3]["response"]["result"]["rows"] == [[{"type": "integer", "value": "1"}]]
        alias = "long_" + "x" * 100_000
        too_large = call(D1 + "/query", {"batch": [
            {"sql": "INSERT INTO items VALUES (4, 'over budget')"},
            {"sql": f'WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100) SELECT i AS "{alias}" FROM n'},
        ]}, status=400)
        assert "result exceeds 8 MiB" in too_large["errors"][0]["message"], too_large
        assert call(D1 + "/query", {"sql": "SELECT id FROM items WHERE id = 4"})["result"][0]["results"] == []
        call(D1 + "/query", {"sql": "CREATE TABLE children(parent REFERENCES items(id))"})
        call(D1 + "/query", {"sql": "INSERT INTO children VALUES (999)"}, status=400)
        assert call(D1 + "/query", {"batch": [
            {"sql": "PRAGMA defer_foreign_keys = ON"},
            {"sql": "INSERT INTO children VALUES (5)"},
            {"sql": "INSERT INTO items VALUES (5, 'parent inserted later')"},
        ]})["success"]
        call(D1 + "/query", {"sql": "INSERT INTO items VALUES (19, 'pool')"})
        counters = call(D1 + "/query", {"sql": "SELECT changes() AS c, total_changes() AS t, last_insert_rowid() AS id"})
        assert counters["result"][0]["results"] == [{"c": 0, "t": 0, "id": 0}]
        call(D1 + "/query", {"sql": "PRAGMA query_only = ON"})
        update = call(D1 + "/query", {"sql": "UPDATE items SET label='another request' WHERE id=19 RETURNING id"})
        assert update["result"][0]["results"] == [{"id": 19}]
        # A held Hrana write transaction must be releasable while D1 writes wait.
        # Reads of the hot database and writes to another database still progress.
        call(D1 + "/query", {"sql": "CREATE TABLE independently_committed(n INTEGER PRIMARY KEY)"})
        held = pipeline(execute("BEGIN IMMEDIATE"), execute("INSERT INTO independently_committed VALUES(0)"))
        assert all(item["type"] == "ok" for item in held["results"]), held
        def insert(n, status=200):
            return call(D1 + "/query", {"sql": "INSERT OR ROLLBACK INTO independently_committed VALUES(?)",
                                         "params": [n]}, status=status)
        with ThreadPoolExecutor(max_workers=9) as pool:
            writers = [pool.submit(insert, n) for n in range(1, 9)]
            conflict = pool.submit(insert, 0, 400)
            assert call(D1 + "/query", {"sql": "SELECT n FROM independently_committed"})["result"][0]["results"] == []
            call(routed, {"sql": "UPDATE route_marker SET n=n+1"})
            committed = pipeline(execute("COMMIT"), close, baton=held["baton"])
            assert all(item["type"] == "ok" for item in committed["results"]), committed
            assert all(w.result()["success"] for w in writers)
            assert not conflict.result()["success"]
        rows = call(D1 + "/query", {"sql": "SELECT n FROM independently_committed ORDER BY n"})
        assert rows["result"][0]["results"] == [{"n": n} for n in range(9)]
        print("Passed: Hrana transactions and D1 REST, including isolation, atomic rollback, and foreign keys")
