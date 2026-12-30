"""Check the same managed database from fresh Compute processes across Raft restarts."""
import json
import secrets
import socket
import subprocess
import time
import urllib.error
import urllib.request


def check_managed_d1(binary, root, env, seeds, stage):
    catalog = root / "managed-d1"
    catalog.mkdir(exist_ok=True)
    admin, sql = secrets.token_urlsafe(), secrets.token_urlsafe()
    child_env = dict(env, GRANATUM_HTTP_CATALOG_DIR=str(catalog),
                     GRANATUM_HTTP_ADMIN_TOKEN=admin, GRANATUM_HTTP_TOKEN=sql,
                     GRANATUM_COMPUTE_ID="d1-compute")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        addr = f"127.0.0.1:{sock.getsockname()[1]}"

    def call(path, token, body=None, key=None):
        request = urllib.request.Request(
            "http://" + addr + path,
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
            data=json.dumps(body).encode() if body is not None else None)
        if key is not None:
            request.add_header("Idempotency-Key", key)
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.load(response)

    log_path = root / f"d1-{stage}.log"
    with log_path.open("w") as log:
        child = subprocess.Popen([binary, "serve-http", root / f"d1-compute-{stage}", addr, seeds],
                                 env=child_env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 25
            while True:
                assert child.poll() is None, log_path.read_text()
                try:
                    call("/healthz", sql)
                    break
                except urllib.error.URLError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(.05)
            endpoint = "/client/v4/accounts/workspace/d1/database/orders/query"
            if stage == 0:
                call("/admin/v1/databases", admin, {"tenant_id": "workspace", "db_id": "orders"})
                call(endpoint, sql, {"sql": "CREATE TABLE orders(id INTEGER PRIMARY KEY)"})
            else:
                assert call("/admin/v1/databases/workspace/orders", admin)["enabled"]
            # Replay the original creation of a second table on each new Compute.
            # A lost receipt would turn the replay into a duplicate table error.
            key_file = root / "d1-request-key"
            if stage == 0:
                key_file.write_text(subprocess.check_output([binary, "request-key"], env=env, text=True).strip())
            key = key_file.read_text()
            body = {"sql": "CREATE TABLE events(n); INSERT INTO events VALUES(1)"}
            if stage > 0:
                known = call(endpoint.replace("/query", "/request-status"), sql, body, key)
                assert known["receipt"]["state"] == "completed", known
            outcome = call(endpoint, sql, body, key)
            assert outcome["receipt"]["replayed"] == (stage > 0), outcome
            assert outcome["receipt"]["had_wal"], outcome
            result = call(endpoint, sql, {"batch": [
                {"sql": "INSERT INTO orders VALUES(?)", "params": [stage]},
                {"sql": "SELECT id FROM orders ORDER BY id"},
            ]})
            assert result["result"][1]["results"] == [{"id": i} for i in range(stage + 1)], result
            print(f"granatum: managed D1 fresh Compute stage {stage} passed", flush=True)
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                    raise
