"""Seed MinIO with the demo bucket and sample locked/unlocked versions.

Scenario built (all keys share bucket ``videos``):

* videos/locked-recording.mp4
    v1 content under a 24h COMPLIANCE retention
    v2 content with legal hold ON
    -> latest version is a delete marker (takedown)
    -> cleanup must keep both old versions (object lock) and keep the marker,
       so the original URL stays 404.

* videos/expired-lock-recording.mp4
    v1 content whose retention expired 1 day ago (retained in the past)
    v2 content with no lock
    -> latest version is a delete marker (takedown)
    -> cleanup deletes both content versions and reclaims the marker;
       a fresh upload under the same key afterwards works normally.

* videos/not-taken-down.mp4
    plain content, latest version is NOT a delete marker
    -> cleanup API must reject the key (HTTP 409).

Run inside the compose network:
    docker compose run --rm cleaner python -m demo.seed
or against a local MinIO:
    MINIO_ENDPOINT=http://127.0.0.1:9000 python -m demo.seed
"""
from __future__ import annotations

import datetime as dt
import os
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

BUCKET = os.getenv("DEMO_BUCKET", "videos")

LOCKED_KEY = "locked-recording.mp4"
EXPIRABLE_KEY = "expired-lock-recording.mp4"
LIVE_KEY = "not-taken-down.mp4"


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def wait_for_minio(s3, attempts: int = 30) -> None:
    for i in range(attempts):
        try:
            s3.list_buckets()
            return
        except Exception as exc:  # noqa: BLE001 - startup race
            print(f"  waiting for MinIO... ({i + 1}/{attempts}) {type(exc).__name__}")
            time.sleep(2)
    raise RuntimeError("MinIO did not become ready")


def ensure_bucket(s3) -> None:
    try:
        s3.head_bucket(Bucket=BUCKET)
        print(f"bucket '{BUCKET}' already exists")
    except Exception:
        # Object lock must be requested at bucket creation time.
        s3.create_bucket(
            Bucket=BUCKET,
            ObjectLockEnabledForBucket=True,
        )
        print(f"created bucket '{BUCKET}' with object lock enabled")
    s3.put_bucket_versioning(
        Bucket=BUCKET,
        VersioningConfiguration={"Status": "Enabled"},
    )
    print("bucket versioning: Enabled")


def seed(s3) -> None:
    now = dt.datetime.now(dt.timezone.utc)

    # --- Key 1: both old versions protected by object lock / legal hold ----
    s3.put_object(
        Bucket=BUCKET, Key=LOCKED_KEY, Body=b"recording-v1-compliance-locked"
    )
    s3.put_object_retention(
        Bucket=BUCKET,
        Key=LOCKED_KEY,
        Retention={
            "Mode": "COMPLIANCE",
            "RetainUntilDate": now + dt.timedelta(hours=24),
        },
    )
    s3.put_object(Bucket=BUCKET, Key=LOCKED_KEY, Body=b"recording-v2-legal-hold")
    s3.put_object_legal_hold(Bucket=BUCKET, Key=LOCKED_KEY, LegalHold={"Status": "ON"})
    # Takedown: latest entry becomes a delete marker.
    s3.delete_object(Bucket=BUCKET, Key=LOCKED_KEY)
    print(f"seeded {LOCKED_KEY}: 2 locked versions + delete marker")

    # --- Key 2: retention already expired, everything removable -------------
    s3.put_object(
        Bucket=BUCKET, Key=EXPIRABLE_KEY, Body=b"recording-v1-retention-expired"
    )
    try:
        s3.put_object_retention(
            Bucket=BUCKET,
            Key=EXPIRABLE_KEY,
            Retention={
                "Mode": "GOVERNANCE",
                "RetainUntilDate": now - dt.timedelta(days=1),
            },
        )
    except ClientError as exc:
        # Real MinIO refuses to write a retention date in the past
        # (MalformedXML).  The scenario is unchanged: the version carries no
        # lock at cleanup time, so its old content is removable.
        if exc.response["Error"]["Code"] != "MalformedXML":
            raise
        print(f"  MinIO rejected a past RetainUntilDate; {EXPIRABLE_KEY} left unlocked")
    s3.put_object(Bucket=BUCKET, Key=EXPIRABLE_KEY, Body=b"recording-v2-no-lock")
    s3.delete_object(Bucket=BUCKET, Key=EXPIRABLE_KEY)
    print(f"seeded {EXPIRABLE_KEY}: 2 removable versions + delete marker")

    # --- Key 3: no takedown at all ------------------------------------------
    s3.put_object(Bucket=BUCKET, Key=LIVE_KEY, Body=b"still-live-recording")
    print(f"seeded {LIVE_KEY}: 1 live version, no delete marker")


def main() -> None:
    s3 = client()
    wait_for_minio(s3)
    ensure_bucket(s3)
    seed(s3)
    print("\nDemo data ready. Next run: python -m demo.run_demo")


if __name__ == "__main__":
    main()
