"""Tests for the MinIO-confirmed COMPLIANCE retention cache used by /cleanup."""
from __future__ import annotations

import datetime as dt

import pytest
from fastapi.testclient import TestClient

from app import main as web
from app.cleanup import cleanup_key
from app.lock_cache import ComplianceRetentionCache
from app.s3 import get_s3_client

from .fake_s3 import FakeS3

BUCKET = "videos"
KEY = "locked-recording.mp4"


class FakeClock:
    def __init__(self, now: dt.datetime) -> None:
        self.now = now

    def __call__(self) -> dt.datetime:
        return self.now

    def advance(self, **kwargs) -> None:
        self.now += dt.timedelta(**kwargs)


def _future_lock(hours: int = 24, mode: str = "COMPLIANCE") -> dict:
    return {
        "mode": mode,
        "until": dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=hours),
    }


@pytest.fixture()
def s3() -> FakeS3:
    fake = FakeS3()
    fake.create_bucket(BUCKET)
    return fake


@pytest.fixture()
def cache() -> ComplianceRetentionCache:
    return ComplianceRetentionCache()


def _reset_counts(s3: FakeS3) -> None:
    for name in s3.counts:
        s3.counts[name] = 0
    s3.delete_objects_requests.clear()


def _total_s3_calls(s3: FakeS3) -> int:
    return sum(s3.counts.values())


# --------------------------------------------------------------- cache unit
def test_lookup_misses_after_confirmed_deadline():
    clock = FakeClock(dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
    cache = ComplianceRetentionCache(clock=clock)
    until = clock.now + dt.timedelta(hours=1)
    assert cache.record(BUCKET, KEY, "v1", until) is True

    clock.advance(minutes=59)
    hit = cache.lookup(BUCKET, KEY, "v1")
    assert hit is not None and hit.retain_until == until

    clock.advance(minutes=1)  # exactly at the deadline: no longer usable
    assert cache.lookup(BUCKET, KEY, "v1") is None
    assert len(cache) == 0
    # Once expired, the entry must not be resurrected by the later lookup.
    assert cache.lookup(BUCKET, KEY, "v1") is None


def test_record_keeps_the_later_confirmed_deadline():
    clock = FakeClock(dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
    cache = ComplianceRetentionCache(clock=clock)
    later = clock.now + dt.timedelta(hours=10)
    sooner = clock.now + dt.timedelta(hours=2)

    cache.record(BUCKET, KEY, "v1", later)
    cache.record(BUCKET, KEY, "v1", sooner)
    assert cache.lookup(BUCKET, KEY, "v1").retain_until == later

    even_later = clock.now + dt.timedelta(hours=12)
    cache.record(BUCKET, KEY, "v1", even_later)
    assert cache.lookup(BUCKET, KEY, "v1").retain_until == even_later


def test_expired_or_null_version_deadlines_are_not_stored():
    clock = FakeClock(dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
    cache = ComplianceRetentionCache(clock=clock)
    past = clock.now - dt.timedelta(minutes=1)

    assert cache.record(BUCKET, KEY, "v1", past) is False
    assert cache.record(BUCKET, KEY, None, clock.now + dt.timedelta(hours=1)) is False
    assert cache.record(BUCKET, KEY, "null", clock.now + dt.timedelta(hours=1)) is False
    assert cache.lookup(BUCKET, KEY, None) is None
    assert cache.lookup(BUCKET, KEY, "null") is None
    assert len(cache) == 0


def test_cache_is_bounded_to_1024_with_lru_eviction():
    clock = FakeClock(dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
    cache = ComplianceRetentionCache(clock=clock)
    until = clock.now + dt.timedelta(hours=1)

    assert cache._max_entries == 1024
    for i in range(1025):
        assert cache.record(BUCKET, KEY, f"v{i}", until) is True
    assert len(cache) == 1024
    assert cache.lookup(BUCKET, KEY, "v0") is None      # evicted (oldest)
    assert cache.lookup(BUCKET, KEY, "v1") is not None
    assert cache.lookup(BUCKET, KEY, "v1024") is not None


def test_lookup_refreshes_lru_position():
    clock = FakeClock(dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc))
    cache = ComplianceRetentionCache(max_entries=2, clock=clock)
    until = clock.now + dt.timedelta(hours=1)
    cache.record(BUCKET, KEY, "v1", until)
    cache.record(BUCKET, KEY, "v2", until)
    cache.lookup(BUCKET, KEY, "v1")          # v2 becomes the oldest
    cache.record(BUCKET, KEY, "v3", until)   # evicts v2
    assert cache.lookup(BUCKET, KEY, "v1") is not None
    assert cache.lookup(BUCKET, KEY, "v2") is None
    assert cache.lookup(BUCKET, KEY, "v3") is not None


# ------------------------------------------------------- cleanup integration
def test_second_cleanup_skips_delete_and_lock_lookups(s3, cache):
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    marker = s3.add_delete_marker(BUCKET, KEY)

    first = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert first.status == "retained"
    assert s3.counts["delete_objects"] == 1
    assert s3.delete_objects_requests[0] == [v1]
    assert s3.counts["get_object_retention"] >= 1
    assert len(cache) == 1

    _reset_counts(s3)
    second = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    assert second.status == "retained"
    # No delete request and no lock lookups at all on the second round.
    assert s3.counts["delete_objects"] == 0
    assert s3.counts["delete_object"] == 0
    assert s3.counts["get_object_retention"] == 0
    assert s3.counts["get_object_legal_hold"] == 0
    # Only the two listings (snapshot + re-check) remain.
    assert s3.counts["list_object_versions"] == 2

    row = next(r for r in second.retained_versions if r["version_id"] == v1)
    assert row["reason"] == "object_locked"
    assert row["lock_source"] == "retention_cache"
    assert row["retained_until"] is not None
    assert "retention=COMPLIANCE until" in row["lock"]
    assert "2026" in row["detail"] or "T" in row["detail"]
    assert marker in {r["version_id"] for r in second.retained_versions}
    assert all(m["deleted"] is False for m in second.delete_markers)
    assert v1 in s3.ids(BUCKET, KEY) and marker in s3.ids(BUCKET, KEY)


def test_after_deadline_the_original_flow_runs_and_reclaims(s3, cache):
    # 1-second COMPLIANCE lock keeps the FakeS3 honest for a real-time test.
    v1 = s3.put(
        BUCKET,
        KEY,
        b"v1",
        lock={
            "mode": "COMPLIANCE",
            "until": dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=1),
        },
    )
    s3.add_delete_marker(BUCKET, KEY)

    first = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert first.status == "retained"
    assert cache.lookup(BUCKET, KEY, v1) is not None

    # Simulate the deadline passing: drop the MinIO-side lock and age the cache.
    for item in s3.buckets[BUCKET][KEY]:
        if item["version_id"] == v1:
            item["lock"] = None
    cache._clock = lambda: dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=2)

    _reset_counts(s3)
    second = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    assert second.status == "completed"
    assert s3.counts["delete_objects"] == 1
    assert s3.counts["get_object_retention"] == 0  # version was deleted, no lookup needed
    assert s3.ids(BUCKET, KEY) == []
    assert cache.lookup(BUCKET, KEY, v1) is None
    assert len(cache) == 0


def test_governance_only_lock_is_never_cached(s3, cache):
    s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24, mode="GOVERNANCE"))
    s3.add_delete_marker(BUCKET, KEY)

    first = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert first.status == "retained"
    assert len(cache) == 0

    _reset_counts(s3)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    # GOVERNANCE keeps the original flow: delete attempted and lock queried again.
    assert s3.counts["delete_objects"] == 1
    assert s3.counts["get_object_retention"] >= 1


def test_legal_hold_on_is_never_cached_even_with_compliance(s3, cache):
    s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24), hold=True)
    s3.add_delete_marker(BUCKET, KEY)

    first = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert first.status == "retained"
    assert len(cache) == 0
    row = next(r for r in first.retained_versions if not r["is_delete_marker"])
    assert row["lock_source"] == "minio"
    assert "legal_hold=ON" in row["lock"]


def test_failed_lock_lookup_is_not_cached(s3, cache):
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker(BUCKET, KEY)

    def broken_lookup(**kwargs):
        from tests.fake_s3 import _ce
        raise _ce("InternalError", "lookup failed", status=500)

    s3.get_object_retention = broken_lookup  # type: ignore[assignment]
    first = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    assert first.status == "retained"
    assert len(cache) == 0
    row = next(r for r in first.retained_versions if r["version_id"] == v1)
    assert row["lock_source"] == "minio"

    _reset_counts(s3)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert s3.counts["delete_objects"] == 1


def test_only_versions_from_this_rounds_first_listing_use_the_cache(s3, cache):
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker(BUCKET, KEY)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert cache.lookup(BUCKET, KEY, v1) is not None

    # A new content version + a new takedown marker appear.  The new version's
    # ID is unknown to the cache and must use the original flow.
    v2 = s3.put(BUCKET, KEY, b"v2")
    s3.add_delete_marker(BUCKET, KEY)

    _reset_counts(s3)
    result = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    assert s3.delete_objects_requests == [[v2]]
    assert s3.counts["get_object_retention"] == 0  # v2 has no lock
    assert result.status == "retained"  # v1 is still under its confirmed lock
    assert v1 in {r["version_id"] for r in result.retained_versions}
    assert v2 not in s3.ids(BUCKET, KEY)


def test_other_bucket_or_key_does_not_reuse_cache(s3, cache):
    s3.create_bucket("other")
    v1 = s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker(BUCKET, KEY)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    # A different key with the *same* version ID must not hit the entry.
    s3.put("other", KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker("other", KEY)
    s3.buckets["other"][KEY][-1]["version_id"] = v1

    _reset_counts(s3)
    cleanup_key(s3, "other", KEY, lock_cache=cache)
    assert s3.counts["delete_objects"] == 1


def test_all_compliance_locked_versions_skip_batch_delete(s3, cache):
    ids = [s3.put(BUCKET, KEY, f"v{i}".encode(), lock=_future_lock(24)) for i in range(3)]
    s3.add_delete_marker(BUCKET, KEY)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert all(cache.lookup(BUCKET, KEY, vid) is not None for vid in ids)

    _reset_counts(s3)
    result = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert s3.counts["delete_objects"] == 0
    assert result.status == "retained"
    assert {r["version_id"] for r in result.retained_versions} >= set(ids)
    assert all(r["lock_source"] == "retention_cache"
               for r in result.retained_versions if not r["is_delete_marker"])


def test_partial_cache_hit_deletes_only_the_uncached_versions(s3, cache):
    locked = s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker(BUCKET, KEY)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    free = s3.put(BUCKET, KEY, b"v2")        # new content, no lock
    s3.add_delete_marker(BUCKET, KEY)

    _reset_counts(s3)
    result = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert s3.delete_objects_requests == [[free]]
    assert locked in s3.ids(BUCKET, KEY)
    assert free not in s3.ids(BUCKET, KEY)
    row = next(r for r in result.retained_versions if r["version_id"] == locked)
    assert row["reason"] == "object_locked" and row["lock_source"] == "retention_cache"


# ------------------------------------------------------------- HTTP / wiring
def test_http_cleanup_reuses_process_wide_cache(s3):
    cache = web.get_lock_cache()
    cache.clear()
    app = web.app
    app.dependency_overrides[get_s3_client] = lambda: s3
    client = TestClient(app)

    s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker(BUCKET, KEY)

    first = client.post("/cleanup", json={"bucket": BUCKET, "key": KEY})
    assert first.status_code == 200
    assert first.json()["status"] == "retained"

    _reset_counts(s3)
    second = client.post("/cleanup", json={"bucket": BUCKET, "key": KEY})
    assert second.status_code == 200
    assert s3.counts["delete_objects"] == 0
    assert s3.counts["get_object_retention"] == 0
    body = second.json()
    assert any(r.get("lock_source") == "retention_cache" for r in body["retained_versions"])

    app.dependency_overrides.clear()
    cache.clear()


# ------------------------------------------------- boto3 wire-format retention
class _BotocoreStyleS3(FakeS3):
    """Mimics what boto3 returns for real MinIO: Retention.Mode/RetainUntilDate."""

    def get_object_retention(self, **kwargs):
        resp = super().get_object_retention(**kwargs)
        return {"Retention": {"Mode": resp["RetentionMode"],
                              "RetainUntilDate": resp["RetainUntilDate"]}}


def test_botocore_retention_shape_is_understood_and_cached():
    fake = _BotocoreStyleS3()
    fake.create_bucket(BUCKET)
    cache = ComplianceRetentionCache()
    v1 = fake.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    fake.add_delete_marker(BUCKET, KEY)

    first = cleanup_key(fake, BUCKET, KEY, lock_cache=cache)
    row = next(r for r in first.retained_versions if r["version_id"] == v1)
    assert "retention=COMPLIANCE until" in row["lock"]
    assert cache.lookup(BUCKET, KEY, v1) is not None

    _reset_counts(fake)
    second = cleanup_key(fake, BUCKET, KEY, lock_cache=cache)
    assert fake.counts["get_object_retention"] == 0
    row = next(r for r in second.retained_versions if r["version_id"] == v1)
    assert row["lock_source"] == "retention_cache"


def test_cached_version_keeps_markers_even_if_other_content_is_deletable(s3, cache):
    """Marker reclamation still requires *zero* content left, cached or not."""
    locked = s3.put(BUCKET, KEY, b"v1", lock=_future_lock(24))
    s3.add_delete_marker(BUCKET, KEY)
    cleanup_key(s3, BUCKET, KEY, lock_cache=cache)

    free = s3.put(BUCKET, KEY, b"v2")
    marker = s3.add_delete_marker(BUCKET, KEY)

    _reset_counts(s3)
    result = cleanup_key(s3, BUCKET, KEY, lock_cache=cache)
    assert free not in s3.ids(BUCKET, KEY)
    assert locked in s3.ids(BUCKET, KEY) and marker in s3.ids(BUCKET, KEY)
    assert result.status == "retained"
    assert s3.counts["delete_object"] == 0
    assert all(m["deleted"] is False for m in result.delete_markers)
