"""Unit tests for the single-key cleanup contract (no MinIO required)."""
from __future__ import annotations

import datetime as dt

import pytest
from fastapi.testclient import TestClient

from app import main as web
from app.cleanup import (
    BucketNotFoundError,
    KeyNotFoundError,
    LatestNotDeleteMarkerError,
    TooManyVersionsError,
    cleanup_key,
)
from app.s3 import get_s3_client

from .fake_s3 import FakeS3

BUCKET = "videos"
KEY = "locked-recording.mp4"


@pytest.fixture()
def s3():
    fake = FakeS3()
    fake.create_bucket(BUCKET)
    return fake


def _future_lock(hours: int = 24, mode: str = "COMPLIANCE") -> dict:
    return {
        "mode": mode,
        "until": dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=hours),
    }


def _expired_lock() -> dict:
    return {
        "mode": "GOVERNANCE",
        "until": dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1),
    }


# ------------------------------------------------------------- entry checks
def test_missing_bucket_raises(s3):
    with pytest.raises(BucketNotFoundError):
        cleanup_key(s3, "nope", KEY)


def test_missing_key_raises(s3):
    with pytest.raises(KeyNotFoundError):
        cleanup_key(s3, BUCKET, "ghost.mp4")


def test_rejects_when_latest_is_content(s3):
    s3.put(BUCKET, KEY, b"live")
    with pytest.raises(LatestNotDeleteMarkerError):
        cleanup_key(s3, BUCKET, KEY)


def test_rejects_when_latest_is_old_content_even_with_marker(s3):
    s3.put(BUCKET, KEY, b"v1")
    s3.add_delete_marker(BUCKET, KEY)
    s3.put(BUCKET, KEY, b"v2-uploaded-after-takedown")  # new upload becomes latest
    with pytest.raises(LatestNotDeleteMarkerError):
        cleanup_key(s3, BUCKET, KEY)


def test_too_many_versions_rejected(s3):
    for i in range(60):
        s3.put(BUCKET, KEY, f"v{i}".encode())
    for _ in range(41):
        s3.add_delete_marker(BUCKET, KEY)
    assert len(s3.ids(BUCKET, KEY)) == 101
    with pytest.raises(TooManyVersionsError):
        cleanup_key(s3, BUCKET, KEY, max_versions_per_key=100)


def test_exactly_100_versions_accepted(s3):
    for i in range(50):
        s3.put(BUCKET, KEY, f"v{i}".encode())
    for _ in range(50):
        s3.add_delete_marker(BUCKET, KEY)
    assert len(s3.ids(BUCKET, KEY)) == 100
    result = cleanup_key(s3, BUCKET, KEY, max_versions_per_key=100)
    assert result.status == "completed"


# ------------------------------------------------------------- locked case
def test_locked_versions_keep_marker_and_report_reasons(s3):
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_future_lock())
    v2 = s3.put(BUCKET, KEY, b"v2", hold=True)
    marker = s3.add_delete_marker(BUCKET, KEY)
    before = set(s3.ids(BUCKET, KEY))

    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "retained"
    # Nothing at all was removed.
    assert set(s3.ids(BUCKET, KEY)) == before
    assert result.deleted_versions == []
    retained_ids = {r["version_id"] for r in result.retained_versions}
    assert {v1, v2, marker} <= retained_ids
    by_id = {r["version_id"]: r for r in result.retained_versions}
    assert by_id[v1]["reason"] == "object_locked"
    assert "COMPLIANCE" in (by_id[v1]["lock"] or "")
    assert by_id[v2]["reason"] == "object_locked"
    assert "legal_hold=ON" in (by_id[v2]["lock"] or "")
    assert by_id[marker]["reason"] == "delete_marker_retained"
    assert all(m["deleted"] is False for m in result.delete_markers)


def test_partial_lock_keeps_marker_but_deletes_unlocked(s3):
    locked = s3.put(BUCKET, KEY, b"v1-locked", lock=_future_lock())
    free = s3.put(BUCKET, KEY, b"v2-free")
    marker = s3.add_delete_marker(BUCKET, KEY)

    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "retained"
    remaining = set(s3.ids(BUCKET, KEY))
    assert locked in remaining and marker in remaining
    assert free not in remaining
    assert [v["version_id"] for v in result.deleted_versions if not v["is_delete_marker"]] == [free]
    reasons = {r["version_id"]: r["reason"] for r in result.retained_versions}
    assert reasons[locked] == "object_locked"
    assert reasons[marker] == "delete_marker_retained"


def test_key_only_errors_are_matched_by_request_order(s3):
    """Some S3-compatible servers omit VersionId in delete_objects Errors."""
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_future_lock())
    s3.add_delete_marker(BUCKET, KEY)

    real = type(s3).delete_objects

    def strip_version_ids(self_fake, **kwargs):
        resp = real(self_fake, **kwargs)
        for err in resp.get("Errors", []):
            err.pop("VersionId", None)
        return resp

    s3.delete_objects = lambda **kw: strip_version_ids(s3, **kw)  # type: ignore[assignment]
    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "retained"
    row = next(r for r in result.retained_versions if r["version_id"] == v1)
    assert row["reason"] == "object_locked"
    assert all(m["deleted"] is False for m in result.delete_markers)


def test_batch_level_failure_marks_everything_unconfirmed_keeps_marker(s3):
    v1 = s3.put(BUCKET, KEY, b"v1")
    v2 = s3.put(BUCKET, KEY, b"v2")
    marker = s3.add_delete_marker(BUCKET, KEY)
    s3.raise_batch_access_denied = True

    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "retained"
    assert set(s3.ids(BUCKET, KEY)) == {v1, v2, marker}
    assert result.deleted_versions == []
    assert all(r["reason"] == "object_locked" for r in result.retained_versions
               if not r["is_delete_marker"])


def test_silent_delete_failure_is_detected_by_verification(s3):
    """delete_objects claims success but the version is still listed."""
    v1 = s3.put(BUCKET, KEY, b"v1")
    s3.add_delete_marker(BUCKET, KEY)

    real_delete_objects = s3.delete_objects

    def lying_delete_objects(**kwargs):
        resp = real_delete_objects(**kwargs)
        # Re-inject the version to simulate an unconfirmed backend delete.
        s3.buckets[BUCKET][KEY].insert(0, {
            "version_id": v1, "delete_marker": False,
            "last_modified": dt.datetime.now(dt.timezone.utc),
            "size": 2, "etag": '"x"', "lock": None, "hold": False,
            "is_latest": False,
        })
        return resp

    s3.delete_objects = lying_delete_objects  # type: ignore[assignment]
    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "retained"
    row = next(r for r in result.retained_versions if r["version_id"] == v1)
    assert row["reason"] == "deletion_unconfirmed"
    # Marker must survive because the old bytes are still there.
    assert all(m["deleted"] is False for m in result.delete_markers)


# ------------------------------------------------------------- happy path
def test_full_cleanup_deletes_content_then_marker(s3):
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_expired_lock())
    v2 = s3.put(BUCKET, KEY, b"v2")
    marker = s3.add_delete_marker(BUCKET, KEY)

    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "completed"
    assert s3.ids(BUCKET, KEY) == []
    deleted = {v["version_id"] for v in result.deleted_versions}
    assert {v1, v2, marker} == deleted
    assert result.retained_versions == []


def test_only_snapshot_ids_are_deleted_concurrent_upload_kept(s3):
    v1 = s3.put(BUCKET, KEY, b"v1")
    marker = s3.add_delete_marker(BUCKET, KEY)

    real = s3.delete_objects

    def concurrent_upload(**kwargs):
        # A brand-new upload lands between our first listing and the delete call.
        # In real S3 this makes the new content version IsLatest and demotes the
        # delete marker; that marker must stay so it remains an accessible version.
        s3.put(BUCKET, KEY, b"concurrent")
        return real(**kwargs)

    s3.delete_objects = concurrent_upload  # type: ignore[assignment]
    result = cleanup_key(s3, BUCKET, KEY)

    # Old snapshot content is gone; the concurrent upload is untouched.
    remaining = set(s3.ids(BUCKET, KEY))
    assert v1 not in remaining and marker in remaining
    assert len(remaining) == 2  # new content version + old delete marker
    assert result.status == "retained"
    retained = [r for r in result.retained_versions if r["reason"] == "concurrent_new_version"]
    assert len(retained) == 1
    marker_rows = [r for r in result.retained_versions if r["is_delete_marker"]]
    assert all(r["reason"] == "delete_marker_retained" for r in marker_rows)


def test_marker_delete_failure_is_reported(s3):
    s3.put(BUCKET, KEY, b"v1")
    marker = s3.add_delete_marker(BUCKET, KEY)

    def boom(**kwargs):
        from tests.fake_s3 import _ce
        raise _ce("InternalError", "marker delete failed", status=500)

    s3.delete_object = boom  # type: ignore[assignment]
    result = cleanup_key(s3, BUCKET, KEY)

    assert result.status == "retained"
    row = next(r for r in result.retained_versions if r["version_id"] == marker)
    assert row["reason"] == "delete_marker_delete_failed"


def test_multiple_delete_markers_all_reclaimed(s3):
    s3.put(BUCKET, KEY, b"v1")
    s3.add_delete_marker(BUCKET, KEY)
    s3.put(BUCKET, KEY, b"v2")
    marker2 = s3.add_delete_marker(BUCKET, KEY)
    assert len([v for v in s3.buckets[BUCKET][KEY] if v["delete_marker"]]) == 2

    result = cleanup_key(s3, BUCKET, KEY)
    assert result.status == "completed"
    assert s3.ids(BUCKET, KEY) == []
    assert len([v for v in result.deleted_versions if v["is_delete_marker"]]) == 2
    assert marker2 not in s3.ids(BUCKET, KEY)


def test_paginated_listing_collects_every_version(s3):
    """list_object_versions truncation must be followed via markers."""

    class PagedFake(FakeS3):
        def list_object_versions(self, **kwargs):
            full = super().list_object_versions(**kwargs)
            items = full["Versions"] + full["DeleteMarkers"]
            vm = kwargs.get("VersionIdMarker")
            start = 0
            if vm:
                start = next((i + 1 for i, it in enumerate(items)
                              if it["VersionId"] == vm), 0)
            page = items[start:start + 2]
            truncated = start + 2 < len(items)
            resp = {
                "Versions": [x for x in page if "Size" in x],
                "DeleteMarkers": [x for x in page if "Size" not in x],
                "IsTruncated": truncated,
            }
            if truncated:
                resp["NextKeyMarker"] = page[-1]["Key"]
                resp["NextVersionIdMarker"] = page[-1]["VersionId"]
            return resp

    paged = PagedFake()
    paged.buckets = s3.buckets
    for i in range(3):
        paged.put(BUCKET, KEY, f"v{i}".encode())
    m1 = paged.add_delete_marker(BUCKET, KEY)
    paged.add_delete_marker(BUCKET, KEY)
    assert len(paged.ids(BUCKET, KEY)) == 5

    result = cleanup_key(paged, BUCKET, KEY)
    assert result.status == "completed"
    assert paged.ids(BUCKET, KEY) == []
    assert len(result.deleted_versions) == 5
    assert m1 not in paged.ids(BUCKET, KEY)


def test_marker_only_key_reclaims_marker(s3):
    marker = s3.add_delete_marker(BUCKET, KEY)
    result = cleanup_key(s3, BUCKET, KEY)
    assert result.status == "completed"
    assert s3.ids(BUCKET, KEY) == []
    assert result.deleted_versions == [{
        "version_id": marker,
        "is_delete_marker": True,
        "last_modified": result.deleted_versions[0]["last_modified"],
    }]


# ------------------------------------------------------------- HTTP layer
def test_api_end_to_end_with_fake_client(s3):
    app = web.app
    app.dependency_overrides[get_s3_client] = lambda: s3
    client = TestClient(app)

    # health
    assert client.get("/health").json() == {"status": "ok"}

    s3.put(BUCKET, KEY, b"v1", lock=_future_lock())
    s3.put(BUCKET, KEY, b"v2", hold=True)
    s3.add_delete_marker(BUCKET, KEY)

    # inspection endpoint
    inspected = client.get(f"/buckets/{BUCKET}/keys/{KEY}/versions").json()
    assert inspected["count"] == 3 and inspected["latest_is_delete_marker"] is True

    # locked cleanup over HTTP
    resp = client.post("/cleanup", json={"bucket": BUCKET, "key": KEY})
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "retained"
    assert body["snapshot_version_count"] == 3
    assert len(body["retained_versions"]) == 3

    # rejection path
    live = "live.mp4"
    s3.put(BUCKET, live, b"on")
    resp = client.post("/cleanup", json={"bucket": BUCKET, "key": live})
    assert resp.status_code == 409
    assert resp.json()["error"] == "latest_not_delete_marker"

    # unknown bucket
    resp = client.post("/cleanup", json={"bucket": "ghost", "key": "a"})
    assert resp.status_code == 404

    # validation error for empty key
    resp = client.post("/cleanup", json={"bucket": BUCKET, "key": ""})
    assert resp.status_code == 422

    app.dependency_overrides.clear()
