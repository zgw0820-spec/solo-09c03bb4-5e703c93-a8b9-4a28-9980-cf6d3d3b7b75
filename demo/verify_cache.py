"""Prove the COMPLIANCE-retention cache against a real MinIO + counting proxy.

Prerequisites (see README §7):

    # real MinIO reachable through the counting proxy on :9002
    python -m scripts.count_proxy --listen 9002 --upstream http://127.0.0.1:9000
    MINIO_ENDPOINT=http://127.0.0.1:9002 uvicorn app.main:app --port 8000

Then:

    MINIO_ENDPOINT=http://127.0.0.1:9002 python -m demo.verify_cache

The script seeds four takedown keys in a dedicated bucket and checks, round by
round, exactly which S3 calls ``/cleanup`` emits:

1. COMPLIANCE key, round 1: one delete + retention lookups (original flow).
2. COMPLIANCE key, round 2 (before the deadline): **zero** delete, retention
   and legal-hold calls; only the snapshot + re-check listings remain.
3. COMPLIANCE key after the deadline: the original flow runs again and the
   content + delete marker are removed.
4. GOVERNANCE / Legal Hold / null-ish cases still use the original flow.
"""
from __future__ import annotations

import datetime as dt
import os
import time
import uuid

import boto3
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

BUCKET_PREFIX = os.getenv("VERIFY_BUCKET_PREFIX", "cache-verify")
# The counting proxy is normally the same endpoint the API talks to; override
# with PROXY_STATS when the API bypasses it.
STATS = (
    os.getenv("PROXY_STATS")
    or os.getenv("MINIO_ENDPOINT")
    or "http://127.0.0.1:9002"
)
API = os.getenv("CLEANUP_API", "http://127.0.0.1:8000")

# Set by main(): every run uses a fresh bucket so no stale version/lock state
# (or stale cache entry from an earlier run) can leak into the checks.
BUCKET = ""

COMPLIANCE_KEY = "compliance-locked.mp4"
GOVERNANCE_KEY = "governance-locked.mp4"
LEGAL_HOLD_KEY = "legal-hold-on.mp4"
CLEAN_KEY = "no-lock.mp4"

COMPLIANCE_SECONDS = 20


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9002"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def reset_stats() -> None:
    requests.post(f"{STATS}/__reset", timeout=10).raise_for_status()


def stats() -> dict:
    body = requests.get(f"{STATS}/__stats", timeout=10).json()
    return body["by_action"]


def delete_all_versions(s3, key: str) -> None:
    entries = s3.list_object_versions(Bucket=BUCKET, Prefix=key)
    objects = [
        {"Key": item["Key"], "VersionId": item["VersionId"]}
        for item in (entries.get("Versions", []) + entries.get("DeleteMarkers", []))
        if item["Key"] == key
    ]
    if objects:
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objects, "Quiet": True})


def put_takedown(s3, key: str, *, lock=None, hold: bool = False) -> str:
    delete_all_versions(s3, key)
    resp = s3.put_object(Bucket=BUCKET, Key=key, Body=b"recording")
    vid = resp["VersionId"]
    if lock is not None:
        s3.put_object_retention(Bucket=BUCKET, Key=key, VersionId=vid, Retention=lock)
    if hold:
        s3.put_object_legal_hold(
            Bucket=BUCKET, Key=key, VersionId=vid, LegalHold={"Status": "ON"}
        )
    s3.delete_object(Bucket=BUCKET, Key=key)  # takedown → latest is a delete marker
    return vid


def cleanup(key: str) -> tuple[int, dict]:
    resp = requests.post(f"{API}/cleanup", json={"bucket": BUCKET, "key": key}, timeout=60)
    return resp.status_code, resp.json()


def _fmt(by_action: dict) -> str:
    if not by_action:
        return "  (no S3 requests)"
    return "\n".join(f"  {count:>3} × {action}" for action, count in by_action.items())


def show_round(title: str, status: int, body: dict, by_action: dict) -> None:
    print(f"\n=== {title} -> HTTP {status} ===")
    print(f"status={body.get('status')} snapshot={body.get('snapshot_version_count')}")
    print("S3 requests this round:")
    print(_fmt(by_action))
    for row in body.get("retained_versions", []):
        print(
            f"  retained {row['version_id'][:8]}… reason={row['reason']} "
            f"source={row.get('lock_source')} until={row.get('retained_until')}"
        )
    for row in body.get("deleted_versions", []):
        marker = "delete-marker" if row["is_delete_marker"] else "content"
        print(f"  deleted  {row['version_id'][:8]}… ({marker})")


def main() -> None:
    global BUCKET
    BUCKET = f"{BUCKET_PREFIX}-{uuid.uuid4().hex[:8]}"
    s3 = s3_client()
    s3.create_bucket(Bucket=BUCKET, ObjectLockEnabledForBucket=True)
    print(f"created fresh bucket '{BUCKET}' with object lock")
    s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})

    now = dt.datetime.now(dt.timezone.utc)
    compliance_until = now + dt.timedelta(seconds=COMPLIANCE_SECONDS)

    compliance_vid = put_takedown(
        s3, COMPLIANCE_KEY,
        lock={"Mode": "COMPLIANCE", "RetainUntilDate": compliance_until},
    )
    put_takedown(
        s3, GOVERNANCE_KEY,
        lock={"Mode": "GOVERNANCE", "RetainUntilDate": now + dt.timedelta(hours=24)},
    )
    put_takedown(s3, LEGAL_HOLD_KEY, hold=True)
    put_takedown(s3, CLEAN_KEY)
    print(f"seeded 4 takedown keys; COMPLIANCE deadline = {compliance_until.isoformat()}")

    # ---------------------------------------------------------------- round 1
    reset_stats()
    status, body = cleanup(COMPLIANCE_KEY)
    by_action = stats()
    show_round("COMPLIANCE round 1 (original flow)", status, body, by_action)
    assert status == 200 and body["status"] == "retained"
    assert any(a.startswith("POST ") and "?delete=" in a for a in by_action), by_action
    assert any("?retention=" in a for a in by_action), by_action
    row = next(r for r in body["retained_versions"] if r["version_id"] == compliance_vid)
    assert row["reason"] == "object_locked" and row["lock_source"] == "minio"
    assert "COMPLIANCE" in row["lock"]
    remaining = {v["VersionId"] for v in
                 s3.list_object_versions(Bucket=BUCKET, Prefix=COMPLIANCE_KEY).get("Versions", [])}
    assert compliance_vid in remaining, "locked content must still be there"

    # ---------------------------------------------------------------- round 2
    reset_stats()
    status, body = cleanup(COMPLIANCE_KEY)
    by_action = stats()
    show_round("COMPLIANCE round 2 (before deadline → cache)", status, body, by_action)
    assert status == 200 and body["status"] == "retained"
    assert not any("?delete" in a for a in by_action), by_action
    assert not any("?retention" in a for a in by_action), by_action
    assert not any("?legal-hold" in a for a in by_action), by_action
    list_calls = sum(count for action, count in by_action.items()
                     if action.startswith("GET ") and "versions=" in action)
    assert list_calls == 2, by_action
    row = next(r for r in body["retained_versions"] if r["version_id"] == compliance_vid)
    assert row["lock_source"] == "retention_cache", row
    assert row["retained_until"] is not None, row
    assert body["delete_markers"] and all(m["deleted"] is False for m in body["delete_markers"])
    # Original URL stays inaccessible throughout.
    try:
        s3.head_object(Bucket=BUCKET, Key=COMPLIANCE_KEY)
        raise AssertionError("takedown marker lost: original URL became readable")
    except ClientError as exc:
        assert exc.response["ResponseMetadata"]["HTTPStatusCode"] in (404, 405)
    # ---------------------------------------------------- GOVERNANCE / hold
    for key, expect in ((GOVERNANCE_KEY, "retention"), (LEGAL_HOLD_KEY, "legal-hold")):
        reset_stats()
        status, body = cleanup(key)
        by_action = stats()
        show_round(f"{key} round 1 (must use original flow)", status, body, by_action)
        assert status == 200 and body["status"] == "retained"
        assert any("?delete=" in a for a in by_action), by_action
        assert any(f"?{expect}=" in a for a in by_action), by_action

        reset_stats()
        status, body = cleanup(key)
        by_action = stats()
        show_round(f"{key} round 2 (still original flow)", status, body, by_action)
        assert status == 200 and body["status"] == "retained"
        assert any("?delete=" in a for a in by_action), by_action
        assert any(f"?{expect}=" in a for a in by_action), by_action
        assert all(r.get("lock_source") == "minio"
                   for r in body["retained_versions"] if not r["is_delete_marker"])

    # -------------------------------------------------- no-lock key (control)
    reset_stats()
    status, body = cleanup(CLEAN_KEY)
    by_action = stats()
    show_round("no-lock key (control)", status, body, by_action)
    assert status == 200 and body["status"] == "completed"

    # ---------------------------------------------------- wait for deadline
    wait = (compliance_until - dt.datetime.now(dt.timezone.utc)).total_seconds()
    if wait > 0:
        print(f"\nwaiting {wait:.1f}s for the COMPLIANCE deadline to pass…")
        time.sleep(wait + 1.5)

    reset_stats()
    status, body = cleanup(COMPLIANCE_KEY)
    by_action = stats()
    show_round("COMPLIANCE round 3 (deadline expired → original flow)", status, body, by_action)
    assert status == 200, body
    assert body["status"] == "completed", body
    assert any("?delete=" in a for a in by_action), by_action
    assert compliance_vid in {v["version_id"] for v in body["deleted_versions"]}
    left = s3.list_object_versions(Bucket=BUCKET, Prefix=COMPLIANCE_KEY)
    assert not left.get("Versions") and not left.get("DeleteMarkers"), left
    print("reclaimed: key fully removed after the deadline")

    print("\nALL CACHE VERIFICATION CHECKS PASSED")


if __name__ == "__main__":
    main()
