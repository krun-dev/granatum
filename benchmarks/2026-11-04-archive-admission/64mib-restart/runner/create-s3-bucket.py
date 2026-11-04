#!/usr/bin/env python3
"""Create an S3 bucket for the MinIO integration test using SigV4."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import hmac
import sys
import urllib.error
import urllib.parse
import urllib.request


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def signing_key(secret: str, date: str, region: str) -> bytes:
    key = hmac.new(("AWS4" + secret).encode(), date.encode(), hashlib.sha256).digest()
    key = hmac.new(key, region.encode(), hashlib.sha256).digest()
    key = hmac.new(key, b"s3", hashlib.sha256).digest()
    return hmac.new(key, b"aws4_request", hashlib.sha256).digest()


def create_bucket(
    endpoint: str, bucket: str, access_key: str, secret_key: str, region: str
) -> None:
    parsed = urllib.parse.urlsplit(endpoint.rstrip("/"))
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("endpoint must be an HTTP(S) URL")
    if not bucket or "/" in bucket:
        raise ValueError("invalid bucket name")

    path = "/" + urllib.parse.quote(bucket, safe="-_.~")
    now = dt.datetime.now(dt.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date = now.strftime("%Y%m%d")
    payload_hash = digest(b"")
    headers = {
        "host": parsed.netloc,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    names = sorted(headers)
    canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in names)
    signed_headers = ";".join(names)
    canonical_request = (
        f"PUT\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    )
    scope = f"{date}/{region}/s3/aws4_request"
    string_to_sign = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{digest(canonical_request.encode())}"
    )
    signature = hmac.new(
        signing_key(secret_key, date, region), string_to_sign.encode(), hashlib.sha256
    ).hexdigest()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope},"
        f"SignedHeaders={signed_headers},Signature={signature}"
    )
    request = urllib.request.Request(
        f"{parsed.scheme}://{parsed.netloc}{path}", headers=headers, method="PUT"
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            status = response.status
    except urllib.error.HTTPError as error:
        status = error.code
        if status != 409:
            raise RuntimeError(error.read().decode(errors="replace")) from error
    if status not in (200, 409):
        raise RuntimeError(f"unexpected S3 status: {status}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--access-key", required=True)
    parser.add_argument("--secret-key", required=True)
    parser.add_argument("--region", default="us-east-1")
    args = parser.parse_args()
    create_bucket(
        args.endpoint, args.bucket, args.access_key, args.secret_key, args.region
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError) as error:
        print(f"create-s3-bucket.py: {error}", file=sys.stderr)
        sys.exit(2)
