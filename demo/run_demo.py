"""End-to-end API demonstration.

Re-seeds ``demo.seed`` first (the demo is destructive), then calls the FastAPI
service over HTTP and verifies the outcomes with boto3, including the
"same-name re-upload works" case and the "original URL stays inaccessible"
guarantee.

    docker compose run --rm cleaner python -m demo.run_demo
    CLEANUP_API=http://127.0.0.1:8000 MINIO_ENDPOINT=http://127.0.0.1:9000 python -m demo.run_demo
"""
from __future__ import annotations

import json
import os
import uuid

import boto3
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

# Each run uses a fresh bucket unless DEMO_BUCKET is given, so the demo can be
# re-run without old versions (and old locks) piling up.  demo.seed reads the
# same env var.
if not os.getenv("DEMO_BUCKET"):
    os.environ["DEMO_BUCKET"] = f"videos-{uuid.uuid4().hex[:8]}"

from .seed import BUCKET, EXPIRABLE_KEY, LIVE_KEY, LOCKED_KEY  # noqa: E402

API = os.getenv("CLEANUP_API", "http://127.0.0.1:8000")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def show(title: str, payload) -> None:
    print(f"\n=== {title} ===")
    print(json.dumps(payload, indent=2, ensure_ascii=False, default=str))


def head_key(s3, key: str):
    """Return (http_status, version_id) for a plain GET/HEAD on the original URL."""
    try:
        resp = s3.head_object(Bucket=BUCKET, Key=key)
        return 200, resp.get("VersionId")
    except ClientError as exc:
        return int(exc.response["ResponseMetadata"]["HTTPStatusCode"]), None


def call_cleanup(key: str):
    return requests.post(f"{API}/cleanup", json={"bucket": BUCKET, "key": key}, timeout=30)


def main() -> None:
    import subprocess
    import sys

    # The demo is destructive (it fully clears one key), so always start from
    # a freshly seeded bucket; a second run would otherwise hit key_not_found.
    print("re-seeding demo data…")
    subprocess.run([sys.executable, "-m", "demo.seed"], check=True)

    s3 = s3_client()

    print(f"API endpoint: {API}")
    print(f"bucket: {BUCKET}")

    # 0. Health + initial state ------------------------------------------------
    show("health", requests.get(f"{API}/health", timeout=10).json())
    show("versions before cleanup: locked key",
         requests.get(f"{API}/buckets/{BUCKET}/keys/{LOCKED_KEY}/versions", timeout=10).json())

    # 1. Locked key: cleanup must retain everything and keep the marker --------
    status_before, _ = head_key(s3, LOCKED_KEY)
    print(f"\n[locked] original URL HTTP status before cleanup: {status_before} (expect 404/405)")
    resp = call_cleanup(LOCKED_KEY)
    show(f"POST /cleanup {LOCKED_KEY} -> HTTP {resp.status_code}", resp.json())
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "retained"
    assert len(body["deleted_versions"]) == 0
    assert all(v["reason"] in ("object_locked", "delete_marker_retained")
               for v in body["retained_versions"])
    assert all(m["deleted"] is False for m in body["delete_markers"])
    status_after, _ = head_key(s3, LOCKED_KEY)
    print(f"[locked] original URL HTTP status after cleanup:  {status_after} (must stay 404/405)")
    assert status_after in (404, 405), "takedown marker must keep the original URL inaccessible"

    # 2. Expired-lock key: full cleanup + same-name re-upload ------------------
    resp = call_cleanup(EXPIRABLE_KEY)
    show(f"POST /cleanup {EXPIRABLE_KEY} -> HTTP {resp.status_code}", resp.json())
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "completed", body
    content_deleted = [v for v in body["deleted_versions"] if not v["is_delete_marker"]]
    markers_deleted = [v for v in body["deleted_versions"] if v["is_delete_marker"]]
    assert len(content_deleted) == 2
    assert len(markers_deleted) >= 1

    versions = requests.get(
        f"{API}/buckets/{BUCKET}/keys/{EXPIRABLE_KEY}/versions", timeout=10
    ).json()
    show("versions after full cleanup (expect empty)", versions)
    assert versions["count"] == 0

    # Re-upload under the same key: must work and be downloadable again.
    s3.put_object(Bucket=BUCKET, Key=EXPIRABLE_KEY, Body=b"brand-new-recording")
    status_new, new_version = head_key(s3, EXPIRABLE_KEY)
    downloaded = s3.get_object(Bucket=BUCKET, Key=EXPIRABLE_KEY)["Body"].read()
    print(f"[re-upload] HEAD status={status_new}, new version={new_version}, body={downloaded!r}")
    assert status_new == 200 and downloaded == b"brand-new-recording"

    # 3. Live key without delete marker: must be rejected (HTTP 409) -----------
    resp = call_cleanup(LIVE_KEY)
    show(f"POST /cleanup {LIVE_KEY} -> HTTP {resp.status_code} (expect 409)", resp.json())
    assert resp.status_code == 409
    assert resp.json()["error"] == "latest_not_delete_marker"

    print("\nALL DEMO CHECKS PASSED")


if __name__ == "__main__":
    main()
