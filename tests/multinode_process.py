#!/usr/bin/env python3
"""Three independent Keeper processes, SIGKILL, elections and SQL recovery."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import uuid

from d1_replication import check_managed_d1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--s3", action="store_true", help="use the configured test S3 namespace")
    parser.add_argument("--snapshot-logs", type=int, default=16)
    parser.add_argument("--restart-binary", type=Path,
                        help="switch binaries after the whole cluster is stopped")
    args = parser.parse_args()
    binary = str(args.binary.resolve())
    env = os.environ.copy()
    env.setdefault('GRANATUM_BASE_DISK_CACHE_BYTES', '1073741824')
    cluster = "raft-process-" + uuid.uuid4().hex
    identity = dict(tenant_id="raft-test", db_id="db-test", timeline_id="main",
                    storage_shard_id=41, shard_incarnation=1, placement_epoch=1)
    env.update(CLUSTER_ID=cluster, TENANT_ID=identity["tenant_id"], DB_ID=identity["db_id"],
               TIMELINE_ID="main", STORAGE_SHARD_ID="41", SHARD_INCARNATION="1",
               PLACEMENT_EPOCH="1", GRANATUM_RAFT_SNAPSHOT_LOGS=str(args.snapshot_logs))
    if args.s3:
        env.pop("GRANATUM_UNSAFE_LOCAL_NO_S3", None)
        env.update(GRANATUM_ARCHIVE_INTERVAL_MS="50", GRANATUM_COMPACTION_INTERVAL_MS="0")
    else:
        for key in list(env):
            if key.startswith("S3_"):
                env.pop(key)
        env["GRANATUM_UNSAFE_LOCAL_NO_S3"] = "1"

    with tempfile.TemporaryDirectory(prefix="granatum-raft-process-") as directory:
        root = Path(directory).resolve()
        ports = []
        for _ in range(3):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            ports.append(sock)
        members = {i + 1: f"tcp://127.0.0.1:{sock.getsockname()[1]}"
                   for i, sock in enumerate(ports)}
        configs = []
        for i in members:
            config = root / f"node-{i}.json"
            config.write_text(json.dumps(dict(node_id=i, listen=members[i][6:],
                                             advertise=members[i], initial_members=members,
                                             regions=[identity], bootstrap=i == 1)))
            configs.append(config)
        seeds = root / "seeds.json"
        seeds.write_text(json.dumps(list(members.values())))
        children = {}
        logs = []
        sequence = 0

        def start(i):
            log = (root / f"node-{i}-{len(logs)}.log").open("w+")
            logs.append(log)
            children[i] = subprocess.Popen(
                [binary, "keeper-node", str(root / f"node-{i}"), cluster, str(configs[i - 1])],
                env=env, stdout=log, stderr=log)

        def command(arguments, timeout=40):
            result = subprocess.run([binary, *arguments], env=env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    universal_newlines=True, timeout=timeout)
            if result.returncode:
                raise AssertionError(f"{arguments[0]} failed: {result.stdout}\n{result.stderr}")
            return result.stdout

        group = {"region": {"region_id": 41, "incarnation": 1}}

        def status(i, target=group, linearizable=False):
            admin = root / "admin.json"
            admin.write_text(json.dumps(dict(group=target,
                                            action="read_status" if linearizable else "status")))
            return json.loads(command(["raft-admin", members[i], cluster, str(admin)], timeout=6))

        def wait_leader(target=group):
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                for i, child in children.items():
                    if child.poll() is not None:
                        continue
                    try:
                        current = status(i, target, linearizable=True)
                        if current["leader"] == i and i in current["voters"]:
                            return i
                    except (AssertionError, subprocess.TimeoutExpired, ValueError):
                        pass
                time.sleep(0.05)
            raise AssertionError(f"no quorum-backed leader for {target}")

        def sql(text):
            nonlocal sequence
            sequence += 1
            script = root / f"sql-{sequence}.sql"
            script.write_text(text)
            return command(["remote-run", str(root / f"compute-{sequence}"), str(seeds), str(script)])

        def wait_application_ready():
            # Quorum-backed Raft status can become available before Meta has
            # republished Region routes after a whole-cluster restart. An
            # in-flight owner change can also fence a new acquisition's CAS.
            # Probe a fresh session without replaying any user mutation;
            # fencing an already acquired session is never retried here.
            deadline = time.monotonic() + 25
            while True:
                try:
                    assert "application-ready" in sql("SELECT 'application-ready';")
                    return
                except AssertionError as error:
                    transient = (
                        "Keeper unavailable: Region 41 is not ready",
                        'acquire WriterSession: Err(Rejected("writer session was fenced"))',
                    )
                    if not any(reason in str(error) for reason in transient):
                        raise
                    if time.monotonic() >= deadline:
                        raise
                    print(f"granatum: application readiness retry: {error}", flush=True)
                    time.sleep(0.05)

        try:
            for i, sock in enumerate(ports, 1):
                sock.close()
                start(i)
            wait_leader("meta")
            wait_leader()
            wait_application_ready()
            sql("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT); BEGIN; "
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<200) "
                "INSERT INTO items SELECT x, printf('value-%d',x) FROM n; COMMIT;")
            assert "verified|200|20100" in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
            if not args.restart_binary:
                check_managed_d1(binary, root, env, seeds, 0)
            killed = wait_leader()
            children[killed].kill()
            children[killed].wait(timeout=5)
            elected = wait_leader()
            assert elected != killed
            wait_leader("meta")
            wait_application_ready()
            assert "verified|200|20100" in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
            sql("INSERT INTO items VALUES(201,'after-failover');")
            if not args.restart_binary:
                check_managed_d1(binary, root, env, seeds, 1)
            start(killed)
            deadline = time.monotonic() + 25
            while True:
                leader_index = status(elected)["applied_index"]
                try:
                    applied = status(killed)["applied_index"]
                except AssertionError as error:
                    if children[killed].poll() is not None or "Connection refused" not in str(error):
                        raise
                    # A spawned Keeper can still be opening its log before it listens.
                else:
                    if applied is not None and applied >= leader_index:
                        break
                assert time.monotonic() < deadline, "restarted node did not catch up"
                time.sleep(0.05)
            if args.s3:
                # Let the new leader publish; the durable state is also checked by MinIO gates.
                time.sleep(0.5)
            assert "verified|201|20301" in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
            assert "integrity|ok" in sql("SELECT 'integrity|'||integrity_check FROM pragma_integrity_check;")
            if not args.s3:
                # Force a snapshot/purge past the original SQL writes. A fresh
                # Compute after SIGKILL must then read those pages from restored
                # Keeper state. Exercise more than the retained 64 Raft entries.
                original = status(elected)["applied_index"]
                sql(";".join(["UPDATE items SET value=value||'x' WHERE id=201"] * 80) + ";")
                (root / "admin.json").write_text(json.dumps(dict(group=group, action="snapshot")))
                command(["raft-admin", members[elected], cluster, str(root / "admin.json")])
                deadline = time.monotonic() + 20
                while (status(elected)["purged_index"] or 0) < original:
                    assert time.monotonic() < deadline, "Raft did not purge the original SQL writes"
                    time.sleep(0.05)
            # No process retains memory. A lone restarted replica must not
            # expose snapshot-only state before quorum confirmation/replay.
            for child in children.values():
                child.kill()
                child.wait(timeout=5)
            if args.restart_binary:
                binary = str(args.restart_binary.resolve())
            start(elected)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                try:
                    status(elected)
                    break
                except (AssertionError, subprocess.TimeoutExpired, ValueError):
                    time.sleep(0.05)
            try:
                status(elected, linearizable=True)
            except (AssertionError, subprocess.TimeoutExpired):
                pass
            else:
                raise AssertionError("restarted minority served a linearizable read")
            for i in members:
                if i != elected:
                    start(i)
            wait_leader("meta")
            wait_leader()
            wait_application_ready()
            assert "verified|201|20301" in sql("SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
            assert "integrity|ok" in sql("SELECT 'integrity|'||integrity_check FROM pragma_integrity_check;")
            if not args.s3:
                assert "length|94" in sql("SELECT 'length|'||length(value) FROM items WHERE id=201;")
            if not args.restart_binary:
                check_managed_d1(binary, root, env, seeds, 2)
            if args.restart_binary:
                sql("INSERT INTO items VALUES(202,'after-upgrade');")
                assert "verified|202|20503" in sql(
                    "SELECT 'verified|'||count(*)||'|'||sum(id) FROM items;")
                print("granatum: snapshot and SQL verified after binary switch")
            print(f"granatum: three-process Raft SQL, SIGKILL failover, whole-cluster restart and minority read gate passed ({'S3' if args.s3 else 'local'})")
        except BaseException:
            for log in logs:
                log.flush()
                log.seek(0)
                print(log.read()[-6000:])
            raise
        finally:
            for sock in ports:
                sock.close()
            for child in children.values():
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=10)
            for log in logs:
                log.close()


if __name__ == "__main__":
    main()
