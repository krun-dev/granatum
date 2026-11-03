#!/usr/bin/env python3
"""Real S3 semantics gate and optional API microbenchmark (requires boto3)."""

import argparse
import datetime
import getpass
import json
import math
import os
from pathlib import Path
import platform
import random
import statistics
import sys
import time
import uuid


def network_probe(host):
    """Bound DNS and probe the resolved addresses directly, without any HTTP proxy."""
    import concurrent.futures
    import ipaddress
    import socket
    import ssl
    import subprocess

    result = {"host": host, "proxy_used": False, "addresses": [], "checks": []}
    try:
        lookup = subprocess.run(
            [sys.executable, "-c",
             "import socket,json,sys; print(json.dumps(sorted({r[4][0] for r in "
             "socket.getaddrinfo(sys.argv[1],443,type=socket.SOCK_STREAM)})))", host],
            capture_output=True, text=True, timeout=8, check=True,
        )
        addresses = json.loads(lookup.stdout)
    except Exception as error:
        result.update(ok=False, dns_error_type=type(error).__name__)
        return result
    result["addresses"] = addresses
    context = ssl.create_default_context()

    def check(address):
        item = {"address": address, "globally_routable": ipaddress.ip_address(address).is_global}
        start = time.perf_counter_ns()
        try:
            with socket.create_connection((address, 443), timeout=3) as connection:
                item["tcp_ms"] = (time.perf_counter_ns() - start) / 1e6
                with context.wrap_socket(connection, server_hostname=host) as tls:
                    item.update(ok=True, tls=tls.version(),
                                tcp_tls_ms=(time.perf_counter_ns() - start) / 1e6)
        except Exception as error:
            item.update(ok=False, error_type=type(error).__name__)
        return item

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        result["checks"] = list(executor.map(check, addresses))
    result["ok"] = any(item["ok"] for item in result["checks"])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--region", default="cn-beijing")
    parser.add_argument("--samples", type=int, default=12)
    parser.add_argument("--microbench", action="store_true")
    parser.add_argument("--oss-native-probe", action="store_true")
    parser.add_argument("--no-proxy", action="store_true")
    parser.add_argument("--allowed-host-suffix")
    parser.add_argument("--network-only", action="store_true",
                        help="check DNS/TCP/TLS without credentials or object operations")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if args.samples < 1 or not args.endpoint.startswith("https://"):
        parser.error("positive samples and an HTTPS endpoint are required")
    # Reject userinfo/query strings so report URLs cannot inadvertently contain secrets.
    from urllib.parse import urlsplit

    url = urlsplit(args.endpoint)
    if url.username or url.password or url.query or url.fragment:
        parser.error("endpoint must not contain credentials, a query or a fragment")
    def host_allowed(host):
        suffix = args.allowed_host_suffix
        return (not suffix or host == suffix or host.endswith("." + suffix))

    if not url.hostname or not host_allowed(url.hostname):
        parser.error("endpoint is outside the allowed host suffix")
    prefix = args.prefix.strip("/")
    if not prefix or any(p in (".", "..") for p in prefix.split("/")):
        parser.error("an explicit, non-root authorized prefix is required")

    if args.network_only:
        report = {
            "kind": "s3-network-preflight-no-object-operations",
            "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "endpoint": args.endpoint, "bucket": args.bucket, "prefix": prefix,
            "network": network_probe(f"{args.bucket}.{url.hostname}"),
        }
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2), flush=True)
        return 0 if report["network"]["ok"] else 1

    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError

    ak = os.environ.get("S3_ACCESS_KEY_ID")
    sk = os.environ.get("S3_SECRET_ACCESS_KEY")
    if not (ak and sk):
        if not sys.stdin.isatty():
            parser.error("set S3_ACCESS_KEY_ID/S3_SECRET_ACCESS_KEY or use a terminal")
        ak = getpass.getpass("S3 access key (hidden): ")
        sk = getpass.getpass("S3 secret key (hidden): ")
    if not (ak and sk):
        parser.error("both credentials are required")

    now = datetime.datetime.now(datetime.timezone.utc)
    run_prefix = f"{prefix}/preflight-{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex}"
    client = boto3.client(
        "s3", endpoint_url=args.endpoint, region_name=args.region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(
            signature_version="s3v4", s3={"addressing_style": "virtual"},
            connect_timeout=5, read_timeout=15, retries={"max_attempts": 0},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            proxies={} if args.no_proxy else None,
        ),
    )

    def restrict_destination(request, **_):
        target = urlsplit(request.url)
        if target.scheme != "https" or not target.hostname or not host_allowed(target.hostname):
            raise ValueError("request destination is outside the allowed HTTPS host suffix")

    client.meta.events.register("before-send.s3", restrict_destination)
    report = {
        "kind": "s3-api-preflight-not-sql-benchmark", "started_utc": now.isoformat(),
        "endpoint": args.endpoint, "region": args.region, "bucket": args.bucket,
        "run_prefix": run_prefix, "platform": platform.platform(),
        "python": platform.python_version(), "boto3": boto3.__version__,
        "proxy_env_present": {k: bool(os.environ.get(k)) for k in
                              ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY")},
        "retries": 0, "probes": [], "microbench": [], "cleanup": [],
        "proxy_disabled": args.no_proxy,
        "allowed_host_suffix": args.allowed_host_suffix,
    }
    owned = set()
    uncertain_writes = set()

    def key(suffix):
        return f"{run_prefix}/{suffix}"

    def error_info(error):
        info = {"exception_type": type(error).__name__}
        if isinstance(error, ClientError):
            info["status"] = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            info["code"] = error.response.get("Error", {}).get("Code")
            message = str(error.response.get("Error", {}).get("Message", ""))
            info["message"] = message.replace(ak, "[redacted]").replace(sk, "[redacted]")[:240]
        return info

    def request(op, object_key, **kwargs):
        assert object_key.startswith(run_prefix + "/")
        start = time.perf_counter_ns()
        try:
            response = getattr(client, op)(Bucket=args.bucket, Key=object_key, **kwargs)
        except Exception as error:
            # A lost PUT response can leave a version we cannot identify without LIST.
            status = (error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
                      if isinstance(error, ClientError) else 0)
            if op == "put_object" and not 400 <= status < 500:
                uncertain_writes.add(object_key)
            raise
        if op == "put_object":
            owned.add((object_key, response.get("VersionId")))
        if "Body" in response:
            body = response["Body"]
            try:
                response["data"] = body.read()
            finally:
                body.close()
        return response, (time.perf_counter_ns() - start) / 1e6

    def probe(name, op, object_key, expected=200, verify=None, **kwargs):
        item = {"name": name}
        try:
            response, elapsed = request(op, object_key, **kwargs)
            status = response["ResponseMetadata"]["HTTPStatusCode"]
            item.update(status=status, ms=elapsed,
                        ok=status == expected and (verify is None or verify(response)))
        except Exception as error:
            item.update(error_info(error))
            # Only actual service rejections can satisfy negative protocol probes.
            item["ok"] = isinstance(error, ClientError) and item.get("status") == expected
            response = None
        report["probes"].append(item)
        print(json.dumps(item, ensure_ascii=False), flush=True)
        return response

    exit_code = 1
    try:
        payload = random.Random(20261103).randbytes(4096)
        initial = probe("ordinary_put", "put_object", key("protocol"), Body=payload)
        if initial is None:
            raise RuntimeError("ordinary PUT failed; no further requests")
        etag = initial["ETag"]
        probe("head", "head_object", key("protocol"),
              verify=lambda r: r["ContentLength"] == len(payload))
        probe("full_get", "get_object", key("protocol"),
              verify=lambda r: r["data"] == payload)
        probe("range_get", "get_object", key("protocol"), expected=206,
              Range="bytes=100-199", verify=lambda r: r["data"] == payload[100:200])
        probe("conditional_get_current", "get_object", key("protocol"), IfMatch=etag,
              verify=lambda r: r["data"] == payload)
        stale = '"' + "0" * 32 + '"'
        probe("conditional_get_stale", "get_object", key("protocol"), expected=412,
              IfMatch=stale)
        probe("create_only_fresh", "put_object", key("create-only"),
              Body=payload, IfNoneMatch="*")
        probe("create_only_existing", "put_object", key("protocol"), expected=412,
              Body=b"must not replace", IfNoneMatch="*")
        probe("cas_current", "put_object", key("protocol"), Body=b"new value", IfMatch=etag)
        probe("cas_stale", "put_object", key("protocol"), expected=412,
              Body=b"must not replace", IfMatch=stale)

        # Test an alternative primitive separately; this does not enable Granatum.
        def forbid_overwrite(request, **_):
            request.headers["x-oss-forbid-overwrite"] = "true"

        if args.oss_native_probe:
            event = "before-sign.s3.PutObject"
            client.meta.events.register(event, forbid_overwrite)
            try:
                probe("oss_native_create_fresh", "put_object", key("native-create"), Body=payload)
                probe("oss_native_create_existing", "put_object", key("native-create"),
                      expected=409, Body=b"must not replace")
            finally:
                client.meta.events.unregister(event, forbid_overwrite)
            probe("oss_native_create_preserved", "get_object", key("native-create"),
                  verify=lambda r: r["data"] == payload)

        by_name = {p["name"]: p["ok"] for p in report["probes"]}
        required = ["ordinary_put", "head", "full_get", "range_get",
                    "conditional_get_current", "conditional_get_stale",
                    "create_only_fresh", "create_only_existing", "cas_current", "cas_stale"]
        report["granatum_protocol_compatible"] = all(by_name[n] for n in required)
        report["oss_native_create_only_verified"] = all(
            by_name[n] for n in ("oss_native_create_fresh", "oss_native_create_existing",
                                 "oss_native_create_preserved")) if args.oss_native_probe else None
        if args.microbench:
            for size in (4096, 65536, 1048576):
                data = random.Random(size).randbytes(size)
                measurements = {op: [] for op in ("put", "head", "full_get", "range_4k")}
                errors = []
                for index in range(args.samples):
                    object_key = key(f"micro-{size}-{index}")
                    for label, op, kwargs in (
                        ("put", "put_object", {"Body": data}),
                        ("head", "head_object", {}),
                        ("full_get", "get_object", {}),
                        ("range_4k", "get_object", {"Range": "bytes=0-4095"}),
                    ):
                        try:
                            response, elapsed = request(op, object_key, **kwargs)
                            if label in ("full_get", "range_4k"):
                                expected = data if label == "full_get" else data[:4096]
                                if response["data"] != expected:
                                    raise ValueError("payload mismatch")
                            measurements[label].append(elapsed)
                        except Exception as error:
                            errors.append({"sample": index, "op": label, **error_info(error)})
                            if label == "put":
                                break
                for label, samples in measurements.items():
                    ordered = sorted(samples)
                    item = {"object_bytes": size, "op": label, "samples_ms": samples,
                            "count": len(samples)}
                    if samples:
                        item.update(min_ms=min(samples), median_ms=statistics.median(samples),
                                    p95_ms=ordered[math.ceil(len(samples) * .95) - 1],
                                    max_ms=max(samples))
                    report["microbench"].append(item)
                report.setdefault("microbench_errors", []).extend(errors)
                print(f"microbenchmark {size} bytes: {args.samples} attempts, {len(errors)} errors", flush=True)
        exit_code = 0 if report["granatum_protocol_compatible"] else 2
    except Exception as error:
        report["fatal_error"] = error_info(error)
    finally:
        # No LIST, no recursive prefix deletion. Delete only versions returned by our PUTs.
        for object_key, version in sorted(owned, key=lambda pair: (pair[0], pair[1] or "")):
            assert object_key.startswith(run_prefix + "/")
            item = {"key": object_key, "version_id": version}
            try:
                extra = {"VersionId": version} if version is not None else {}
                client.delete_object(Bucket=args.bucket, Key=object_key, **extra)
                item["ok"] = True
            except Exception as error:
                item.update(ok=False, **error_info(error))
            report["cleanup"].append(item)
        client.close()
        report["finished_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        report["unresolved_put_keys"] = sorted(uncertain_writes)
        report["cleanup_ok"] = (not uncertain_writes and
                                all(item["ok"] for item in report["cleanup"]))
        if not report["cleanup_ok"] or report.get("microbench_errors"):
            exit_code = 1
        report["exit_code"] = exit_code
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
        print(json.dumps({"report": str(args.report), "exit_code": exit_code,
                          "cleanup_ok": report["cleanup_ok"]}), flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
