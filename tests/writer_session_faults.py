#!/usr/bin/env python3
"""Exercise one live Compute over TCP against a three-voter Region."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import socketserver
import struct
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import uuid

# bincode Keeper request discriminants. The envelope prefixes a u16 version.
RAFT, ADMIN, APPEND, STATUS, RENEW = 2, 3, 8, 9, 16
COMMIT_OK = struct.pack("<II", 0, 6)
STATUS_COMMITTED = struct.pack("<III", 0, 7, 0)
RENEW_OK = struct.pack("<II", 0, 14)


def read_bytes(sock, length):
    data = bytearray()
    while len(data) < length:
        part = sock.recv(length - len(data))
        if not part:
            raise EOFError()
        data.extend(part)
    return data


def read_frame(sock):
    header = read_bytes(sock, 4)
    return header + read_bytes(sock, struct.unpack(">I", header)[0])


class Faults:
    def __init__(self):
        self.lock = threading.Lock()
        self.mode = "normal"
        self.counts = Counter()

    def set(self, mode):
        with self.lock:
            self.mode = mode

    def count(self, event):
        with self.lock:
            return self.counts[event]


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        faults = self.server.faults
        try:
            with socket.create_connection(self.server.target, timeout=5) as keeper:
                keeper.settimeout(35)
                self.request.settimeout(35)
                while True:
                    request = read_frame(self.request)
                    kind = struct.unpack_from("<I", request, 6)[0]
                    with faults.lock:
                        mode = faults.mode
                        if ((mode == "partition" and kind not in (RAFT, ADMIN))
                                or (mode == "lost-reply" and kind == RENEW)):
                            faults.counts[("dropped", kind)] += 1
                            return
                    keeper.sendall(request)
                    response = read_frame(keeper)
                    delay = False
                    with faults.lock:
                        result = response[6:]
                        if kind == RENEW and result.startswith(RENEW_OK):
                            faults.counts[("renewed", self.server.node)] += 1
                        if faults.mode == "lost-reply":
                            if kind == APPEND and result.startswith(COMMIT_OK):
                                faults.counts["commit_reply_dropped"] += 1
                                return
                            if kind == STATUS and result.startswith(STATUS_COMMITTED):
                                faults.counts["committed_status"] += 1
                                delay = True
                    if delay:
                        # Deliver the matched receipt after the local lease has expired.
                        time.sleep(4.4)
                    self.request.sendall(response)
        except (EOFError, OSError):
            pass


class Proxy(socketserver.ThreadingTCPServer):
    daemon_threads = True


def address(host):
    with socket.socket() as sock:
        sock.bind((host, 0))
        return sock.getsockname()


def eventually(check, seconds=35):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            result = check()
            if result:
                return result
        except (OSError, subprocess.SubprocessError, ValueError):
            pass
        time.sleep(.10)
    raise AssertionError("condition timed out: " + check.__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--hosts", nargs=3, default=["127.0.0.1"] * 3,
                        help="first address is local, remaining addresses require root SSH")
    parser.add_argument("--output", type=Path, help="retain diagnostics in a new directory")
    args = parser.parse_args()
    if args.output:
        exercise(args, args.output.resolve())
    elif len(set(args.hosts)) == 1:
        with tempfile.TemporaryDirectory(prefix="granatum-session-faults-") as temporary:
            exercise(args, (Path(temporary) / "cluster").resolve())
    else:
        parser.error("--output must name the shared test path on all three hosts")


def exercise(args, root):
    root.mkdir(parents=True)
    binary = str(args.binary.resolve())
    local = args.hosts[0]
    cluster = "lease-fault-" + uuid.uuid4().hex
    token = uuid.uuid4().hex
    env = {k: v for k, v in os.environ.items() if not k.startswith("S3_")}
    env["TMPDIR"] = str(root)
    config = dict(CLUSTER_ID=cluster, TENANT_ID="lease", DB_ID="test",
                  TIMELINE_ID="main", STORAGE_SHARD_ID="41", SHARD_INCARNATION="1",
                  PLACEMENT_EPOCH="1", GRANATUM_UNSAFE_LOCAL_NO_S3="1",
                  GRANATUM_BASE_DISK_CACHE_BYTES="1073741824",
                  GRANATUM_PAGE_CACHE_RAM_BYTES="134217728", GRANATUM_HTTP_TOKEN=token)
    env.update(config)
    identity = dict(tenant_id="lease", db_id="test", timeline_id="main",
                    storage_shard_id=41, shard_incarnation=1, placement_epoch=1)
    faults = Faults()
    proxies = []
    processes = {}
    logs = []

    def shell(host, command):
        if host == local:
            return ["sh", "-c", command]
        return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "root@" + host, command]

    def run(host, command, **kwargs):
        return subprocess.run(shell(host, command), check=True, **kwargs)

    try:
        nodes = {}
        for node, host in enumerate(args.hosts, 1):
            if host == local:
                target = address(host)
            else:
                command = ("python3 -c " + shlex.quote("import socket; s=socket.socket(); "
                           f"s.bind(({host!r},0)); print(s.getsockname()[1])"))
                target = (host, int(run(host, command, stdout=subprocess.PIPE).stdout))
            proxy = Proxy((local, 0), Forward)
            proxy.target, proxy.node, proxy.faults = target, node, faults
            proxies.append(proxy)
            threading.Thread(target=proxy.serve_forever, daemon=True).start()
            nodes[node] = (host, target, proxy.server_address, root / f"node-{node}")

        members = {node: "tcp://{}:{}".format(*proxy) for node, (_, _, proxy, _) in nodes.items()}
        seeds = root / "seeds.json"
        seeds.write_text(json.dumps(list(members.values())))
        group = {"region": {"region_id": 41, "incarnation": 1}}
        admin = root / "admin.json"
        admin.write_text(json.dumps(dict(group=group, action="read_status")))

        def start(node):
            host, target, _, home = nodes[node]
            q = shlex.quote
            node_config = json.dumps(dict(node_id=node, listen="{}:{}".format(*target),
                advertise=members[node], initial_members=members, regions=[identity],
                bootstrap=node == 1))
            run(host, f"mkdir -p {q(str(home))} && cat > {q(str(home / 'keeper.json'))}",
                input=node_config.encode())
            log = (root / f"keeper-{node}.log").open("ab")
            logs.append(log)
            values = {k: v for k, v in config.items() if k != "GRANATUM_HTTP_TOKEN"}
            assignments = " ".join(f"{k}={q(v)}" for k, v in values.items())
            command = f"echo $$ > {q(str(home / 'pid'))} && exec env {assignments} "
            command += " ".join(map(q, [binary, "keeper-node", str(home / "state"),
                                         cluster, str(home / "keeper.json")]))
            processes[node] = subprocess.Popen(shell(host, command), stdout=log, stderr=log)

        def stop(node):
            host, _, _, home = nodes[node]
            if processes[node].poll() is None:
                path = shlex.quote(str(home / 'pid'))
                run(host, f"kill -KILL $(cat {path})")
            processes[node].wait(timeout=10)

        def leader():
            for node, child in processes.items():
                if child.poll() is not None:
                    continue
                result = subprocess.run([binary, "raft-admin", members[node], cluster, str(admin)],
                    env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5)
                if result.returncode == 0 and json.loads(result.stdout)["leader"] == node:
                    return node

        for node in nodes:
            start(node)
        old = eventually(leader)
        port = address("127.0.0.1")[1]
        log = (root / "compute.log").open("wb")
        logs.append(log)
        compute = subprocess.Popen([binary, "serve-http", str(root / "compute"),
                                    f"127.0.0.1:{port}", str(seeds)],
                                   env=env, stdout=log, stderr=log)
        try:
            endpoint = f"http://127.0.0.1:{port}"
            auth = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}

            def health(url=endpoint):
                with urlopen(Request(url + "/v2", headers=auth), timeout=2) as response:
                    return response.status == 200

            def sql(statement, success=True, url=endpoint):
                request = Request(url + "/client/v4/accounts/lease/d1/database/test/query",
                                  json.dumps({"sql": statement}).encode(), auth)
                try:
                    response = urlopen(request, timeout=40)
                except HTTPError as error:
                    response = error
                with response:
                    body = json.load(response)
                assert body["success"] == success, body
                if success:
                    return body["result"][0]["results"]
                assert "WriterSession" in str(body), body
                return body

            eventually(health)
            sql("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER); INSERT INTO t VALUES(1, 10)")
            eventually(lambda: faults.count(("renewed", old)))
            stop(old)
            new = eventually(leader)
            assert new != old
            eventually(lambda: faults.count(("renewed", new)))
            assert sql("SELECT v FROM t") == [{"v": 10}]
            sql("UPDATE t SET v=v+1")
            start(old)
            print(f"takeover {old}->{new}: same live Compute renewed and wrote", flush=True)

            faults.set("partition")
            time.sleep(4.4)
            assert "lease expired" in str(sql("SELECT v FROM t", success=False))
            assert "lease expired" in str(sql("UPDATE t SET v=v+1000", success=False))
            assert faults.count(("dropped", RENEW)) > 0
            renewals = faults.count(("renewed", new))
            faults.set("normal")
            eventually(lambda: faults.count(("renewed", new)) > renewals)
            assert sql("SELECT v FROM t") == [{"v": 11}]
            print("partition: expired read and write refused; same Compute recovered", flush=True)

            faults.set("lost-reply")
            started = time.monotonic()
            sql("UPDATE t SET v=v+1")
            assert time.monotonic() - started >= 4.4
            assert faults.count("commit_reply_dropped") == 1
            assert faults.count("committed_status") == 1
            assert "lease expired" in str(sql("SELECT v FROM t", success=False))
            renewals = faults.count(("renewed", new))
            faults.set("normal")
            eventually(lambda: faults.count(("renewed", new)) > renewals)
            assert sql("SELECT v FROM t") == [{"v": 12}]
            assert sql("PRAGMA integrity_check") == [{"integrity_check": "ok"}]
            print("lost receipt: exact status recovered after lease expired; mutation applied once", flush=True)

            # Let a second Compute acquire after the old owner's grant expires.
            # Resuming the original process must never resurrect its old epoch.
            compute.send_signal(signal.SIGSTOP)
            port2 = address("127.0.0.1")[1]
            endpoint2 = f"http://127.0.0.1:{port2}"
            log2 = (root / "compute-2.log").open("wb")
            logs.append(log2)
            replacement = subprocess.Popen([binary, "serve-http", str(root / "compute-2"),
                f"127.0.0.1:{port2}", str(seeds)], env=env, stdout=log2, stderr=log2)
            try:
                eventually(lambda: health(endpoint2))
                assert sql("SELECT v FROM t", url=endpoint2) == [{"v": 12}]
                sql("UPDATE t SET v=v+1", url=endpoint2)
                compute.send_signal(signal.SIGCONT)
                eventually(lambda: "fenced" in str(sql("SELECT v FROM t", success=False)))
                assert "fenced" in str(sql("UPDATE t SET v=v+1000", success=False))
                assert sql("SELECT v FROM t", url=endpoint2) == [{"v": 13}]
                print("writer handoff: old Compute fenced; new owner retained every confirmed write", flush=True)
            finally:
                compute.send_signal(signal.SIGCONT)
                replacement.terminate()
                replacement.wait(timeout=10)
        finally:
            compute.terminate()
            compute.wait(timeout=10)
    finally:
        for node in processes:
            stop(node)
        for proxy in proxies:
            proxy.shutdown()
            proxy.server_close()
        for log in logs:
            log.close()


if __name__ == "__main__":
    main()
