#!/usr/bin/env python3
"""Delete only TOS objects inside UUID run prefixes recorded in run.json."""
import argparse
import getpass
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+", help="explicit run.json files")
    args = parser.parse_args()
    # Validate all scopes before connecting or deleting anything.
    scopes = []
    for path in args.runs:
        metadata = json.loads(path.read_text())
        run_id = metadata["run_id"]
        if (not re.fullmatch(r"run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{32}", run_id)
                or metadata["s3_root"] not in ("dev/benchmark/granatum/" + run_id, "dev/sqlite/perf/" + run_id)
                or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", metadata["bucket"])
                or metadata["endpoint"] != "https://tos-s3-cn-beijing.ivolces.com"
                or metadata["status"] not in ("complete", "failed", "stopped")):
            parser.error("refusing an invalid or active run scope: " + str(path))
        scopes.append((path, metadata["bucket"], metadata["s3_root"] + "/"))
    os.umask(0o077)
    ak = os.environ.get("S3_ACCESS_KEY_ID") or getpass.getpass("S3 access key (hidden): ")
    sk = os.environ.get("S3_SECRET_ACCESS_KEY") or getpass.getpass("S3 secret key (hidden): ")
    import boto3
    from botocore.config import Config
    client = boto3.client("s3", endpoint_url="https://tos-s3-cn-beijing.ivolces.com",
        region_name="cn-beijing", aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(signature_version="s3v4", proxies={}, connect_timeout=10,
                      read_timeout=30, retries={"max_attempts": 3},
                      s3={"addressing_style": "virtual"}))

    allowed_hosts = {bucket + ".tos-s3-cn-beijing.ivolces.com" for _, bucket, _ in scopes}

    def private_only(request, **unused):
        host = urlsplit(request.url).hostname or ""
        if host not in allowed_hosts:
            raise RuntimeError("refusing an unexpected storage destination")

    client.meta.events.register("before-send.s3", private_only)
    for path, bucket, prefix in scopes:
        versions = []
        version_bytes = 0
        for page in client.get_paginator("list_object_versions").paginate(
                Bucket=bucket, Prefix=prefix):
            for item in page.get("Versions", []) + page.get("DeleteMarkers", []):
                if not item["Key"].startswith(prefix):
                    raise RuntimeError("listing escaped the selected run prefix")
                versions.append({"Key": item["Key"], "VersionId": item["VersionId"]})
                version_bytes += item.get("Size", 0)
        deleted = 0
        for first in range(0, len(versions), 1000):
            batch = versions[first:first + 1000]
            response = client.delete_objects(Bucket=bucket,
                Delete={"Objects": batch, "Quiet": True})
            if response.get("Errors"):
                raise RuntimeError("object cleanup returned errors")
            deleted += len(batch)
        remaining = client.list_object_versions(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        if remaining.get("Versions") or remaining.get("DeleteMarkers"):
            raise RuntimeError("selected run prefix is not empty after cleanup")
        report = {"prefix": prefix, "deleted_versions": deleted,
                  "deleted_version_bytes": version_bytes, "verified_empty": True}
        path.with_name("cleanup.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
