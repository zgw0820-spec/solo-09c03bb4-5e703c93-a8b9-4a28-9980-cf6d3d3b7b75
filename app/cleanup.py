"""Single-key old-version cleanup logic.

Business rules (see README for the full contract):

* The bucket has versioning and object lock enabled.
* One key carries at most ``max_versions_per_key`` entries (content versions
  and delete markers combined).
* Only keys whose *latest* entry is a delete marker are accepted.
* Deletion is driven exclusively by the version IDs captured during the
  first ``list_object_versions`` call ("按首次列出的版本 ID 清理").
* The delete marker is removed only after re-listing confirms that every
  old content version is really gone.
* If any old version is protected by object lock (or legal hold), a delete
  call fails, or the result cannot be confirmed, every delete marker is
  kept, so the original URL stays inaccessible.
* The response reports deleted versions, retained versions and the reason
  why each retained entry could not be removed.
* A bounded in-process cache remembers COMPLIANCE retention deadlines that
  MinIO itself confirmed.  When a later round sees the *same* (bucket, key,
  content version ID) in its first listing and the confirmed deadline is
  still in the future, that version's delete call and lock lookups are
  skipped; at/after the deadline the original flow runs again.  Only
  COMPLIANCE deadlines are cacheable: GOVERNANCE, Legal Hold ON, ``null``
  version IDs and failed lock lookups always use the original flow.
* The cache key includes the exact bucket, key and content version ID from
  this round's first listing, so a missed lookup can never make the cleaner
  act on a version it did not see in that listing.
"""
from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Protocol

from botocore.exceptions import ClientError

from .lock_cache import ComplianceRetentionCache, get_lock_cache

# Status values returned in the response.
STATUS_COMPLETED = "completed"      # all old content gone, delete marker(s) reclaimed
STATUS_RETAINED = "retained"        # some content/marker had to stay; original URL still blocked
STATUS_REJECTED = "rejected"        # request did not satisfy the entry conditions

# Retained-reason vocabulary.
REASON_LOCKED = "object_locked"                 # object lock / legal hold blocked the delete
REASON_DELETE_FAILED = "delete_failed"          # S3 reported an error for this version
REASON_NOT_CONFIRMED = "deletion_unconfirmed"   # still listed after a supposedly successful delete
REASON_MARKER_KEPT = "delete_marker_retained"   # marker kept because content versions remain
REASON_MARKER_FAILED = "delete_marker_delete_failed"
REASON_NEW_VERSION = "concurrent_new_version"   # appeared after the first listing
REASON_NOT_LATEST = "latest_is_not_delete_marker"

# Where a retained version's lock evidence came from.
LOCK_SOURCE_MINIO = "minio"          # delete error / retention query in this round
LOCK_SOURCE_CACHE = "retention_cache"  # previously MinIO-confirmed COMPLIANCE deadline


class CleanupError(Exception):
    """Base class for expected cleanup failures mapped to HTTP 4xx."""

    http_status = 400
    code = "cleanup_failed"

    def __init__(self, message: str, *, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class BucketNotFoundError(CleanupError):
    http_status = 404
    code = "bucket_not_found"


class KeyNotFoundError(CleanupError):
    http_status = 404
    code = "key_not_found"


class TooManyVersionsError(CleanupError):
    http_status = 409
    code = "too_many_versions"


class LatestNotDeleteMarkerError(CleanupError):
    http_status = 409
    code = "latest_not_delete_marker"


class S3ClientLike(Protocol):
    """The small boto3 surface the cleaner depends on (kept narrow for testing)."""

    def list_object_versions(self, **kwargs: Any) -> Dict[str, Any]: ...
    def delete_objects(self, **kwargs: Any) -> Dict[str, Any]: ...
    def delete_object(self, **kwargs: Any) -> Dict[str, Any]: ...
    def get_object_retention(self, **kwargs: Any) -> Dict[str, Any]: ...
    def get_object_legal_hold(self, **kwargs: Any) -> Dict[str, Any]: ...


@dataclass
class VersionEntry:
    """One entry from the first listing (the cleanup snapshot)."""

    version_id: str
    is_delete_marker: bool
    is_latest: bool
    last_modified: Optional[str]
    size: Optional[int] = None
    etag: Optional[str] = None


@dataclass
class CleanupResult:
    bucket: str
    key: str
    status: str
    deleted_versions: List[Dict[str, Any]] = field(default_factory=list)
    retained_versions: List[Dict[str, Any]] = field(default_factory=list)
    delete_markers: List[Dict[str, Any]] = field(default_factory=list)
    message: str = ""
    snapshot_version_count: int = 0


def _iso(value: Any) -> Optional[str]:
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    return value


def list_versions(s3: S3ClientLike, bucket: str, key: str) -> List[VersionEntry]:
    """List every version/delete marker of one key, following truncation."""
    entries: List[VersionEntry] = []
    kwargs: Dict[str, Any] = {"Bucket": bucket, "Prefix": key}
    while True:
        try:
            resp = s3.list_object_versions(**kwargs)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchBucket", "NotFound"):
                raise BucketNotFoundError(f"bucket '{bucket}' does not exist") from exc
            raise
        for item in resp.get("Versions", []) or []:
            # Prefix match is a prefix query; keep only the exact key.
            if item.get("Key") != key:
                continue
            entries.append(
                VersionEntry(
                    version_id=item["VersionId"],
                    is_delete_marker=False,
                    is_latest=bool(item.get("IsLatest", False)),
                    last_modified=_iso(item.get("LastModified")),
                    size=item.get("Size"),
                    etag=item.get("ETag"),
                )
            )
        for marker in resp.get("DeleteMarkers", []) or []:
            if marker.get("Key") != key:
                continue
            entries.append(
                VersionEntry(
                    version_id=marker["VersionId"],
                    is_delete_marker=True,
                    is_latest=bool(marker.get("IsLatest", False)),
                    last_modified=_iso(marker.get("LastModified")),
                )
            )
        if not resp.get("IsTruncated"):
            break
        kwargs = {"Bucket": bucket, "Prefix": key}
        if resp.get("NextKeyMarker") is not None:
            kwargs["KeyMarker"] = resp["NextKeyMarker"]
        if resp.get("NextVersionIdMarker") is not None:
            kwargs["VersionIdMarker"] = resp["NextVersionIdMarker"]
    return entries


def _as_datetime(value: Any) -> Optional[_dt.datetime]:
    if isinstance(value, _dt.datetime):
        parsed = value
    elif isinstance(value, str) and value:
        try:
            parsed = _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=_dt.timezone.utc)
    return parsed.astimezone(_dt.timezone.utc)


@dataclass
class LockState:
    """What the lock lookups learned about one content version."""

    description: Optional[str] = None
    compliance_until: Optional[_dt.datetime] = None
    legal_hold_on: bool = False
    lookup_failed: bool = False

    @property
    def cacheable(self) -> bool:
        # Only a confirmed COMPLIANCE deadline is cacheable, and only when both
        # lock lookups succeeded: a failed lookup, GOVERNANCE-only retention or
        # Legal Hold ON must keep using the original flow.
        return (
            self.compliance_until is not None
            and not self.legal_hold_on
            and not self.lookup_failed
        )


# Error codes that mean "no lock configuration / nothing to report", as opposed
# to "the lookup itself did not answer".  The former leave the version unlocked;
# the latter make the result unconfirmed and therefore uncacheable.
_LOCK_LOOKUP_EMPTY_CODES = frozenset(
    {"NoSuchObjectLockConfiguration", "NoSuchObjectLegalHoldConfiguration",
     "NoSuchKey", "NotFound"}
)
_LOCK_LOOKUP_FAILED_CODES = frozenset(
    {"AccessDenied", "InternalError", "500", "503", "SlowDown", "ServiceUnavailable"}
)


def _lock_state(s3: S3ClientLike, bucket: str, key: str, version_id: str) -> LockState:
    """Best-effort lock details, keeping structured data for the cache.

    ``RetainUntilDate`` comes straight from MinIO's retention API, so a future
    COMPLIANCE deadline seen here is a MinIO-confirmed fact.  Any failed lookup
    marks the state uncacheable.
    """
    parts: List[str] = []
    state = LockState()
    try:
        retention_resp = s3.get_object_retention(Bucket=bucket, Key=key, VersionId=version_id)
        retention = retention_resp.get("Retention", retention_resp) or {}
        # Botocore (real MinIO/S3) parses the response into Retention.Mode;
        # some S3-compatible servers expose the flat ``RetentionMode`` key.
        mode = retention.get("Mode") or retention.get("RetentionMode")
        until = retention.get("RetainUntilDate")
        if mode:
            parts.append(f"retention={mode}" + (f" until {_iso(until)}" if until else ""))
            if mode == "COMPLIANCE":
                state.compliance_until = _as_datetime(until)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in _LOCK_LOOKUP_EMPTY_CODES:
            pass
        else:
            state.lookup_failed = True
            if code not in _LOCK_LOOKUP_FAILED_CODES:
                parts.append(f"retention_lookup={code}")
    try:
        hold_resp = s3.get_object_legal_hold(Bucket=bucket, Key=key, VersionId=version_id)
        hold = hold_resp.get("LegalHold", hold_resp)
        if hold.get("Status") == "ON":
            parts.append("legal_hold=ON")
            state.legal_hold_on = True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in _LOCK_LOOKUP_EMPTY_CODES:
            pass
        else:
            state.lookup_failed = True
            if code not in _LOCK_LOOKUP_FAILED_CODES:
                parts.append(f"legal_hold_lookup={code}")
    state.description = "; ".join(parts) if parts else None
    return state


def _classify_delete_error(error: Dict[str, Any]) -> str:
    code = error.get("Code", "")
    message = error.get("Message", "")
    if code == "AccessDenied" or "Object Lock" in message or "legal hold" in message.lower() \
            or "retain" in message.lower() or "WORM" in message:
        return REASON_LOCKED
    return REASON_DELETE_FAILED


def _delete_content_versions(
    s3: S3ClientLike, bucket: str, key: str, version_ids: List[str]
) -> List[Dict[str, Any]]:
    """Issue the delete call for snapshot content versions.

    Returns per-version errors. Actual removal is decided later by the
    verification re-listing, not by the server's success claims.
    """
    errors: List[Dict[str, Any]] = []
    if not version_ids:
        return errors
    try:
        resp = s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": key, "VersionId": vid} for vid in version_ids], "Quiet": False},
        )
    except ClientError as exc:
        # Whole-batch failure (credentials, bucket gone, ...): nothing confirmed.
        code = exc.response.get("Error", {}).get("Code", "DeleteError")
        reason = REASON_LOCKED if code == "AccessDenied" else REASON_DELETE_FAILED
        for vid in version_ids:
            errors.append({"version_id": vid, "code": code, "reason": reason})
        return errors

    # S3/MinIO usually echo VersionId on each error; some compatible servers
    # (e.g. moto) only echo Key. Fall back to request order in that case.
    for index, bad in enumerate(resp.get("Errors", []) or []):
        version_id = bad.get("VersionId")
        if version_id is None and index < len(version_ids):
            version_id = version_ids[index]
        errors.append(
            {
                "version_id": version_id,
                "code": bad.get("Code", "DeleteError"),
                "message": bad.get("Message", ""),
                "reason": _classify_delete_error(bad),
            }
        )
    return errors


def cleanup_key(
    s3: S3ClientLike,
    bucket: str,
    key: str,
    *,
    max_versions_per_key: int = 100,
    lock_cache: Optional[ComplianceRetentionCache] = None,
) -> CleanupResult:
    """Run the full single-key cleanup contract. Raises ``CleanupError`` on bad input.

    ``lock_cache`` defaults to the process-wide cache.  Pass a fresh
    ``ComplianceRetentionCache`` to isolate a request from earlier rounds.
    """
    cache = lock_cache if lock_cache is not None else get_lock_cache()
    result = CleanupResult(bucket=bucket, key=key, status=STATUS_RETAINED)

    # 1. First listing — this snapshot's version IDs are the only ones we act on.
    snapshot = list_versions(s3, bucket, key)
    result.snapshot_version_count = len(snapshot)
    if not snapshot:
        raise KeyNotFoundError(f"key '{key}' has no versions in bucket '{bucket}'")
    if len(snapshot) > max_versions_per_key:
        raise TooManyVersionsError(
            f"key '{key}' has {len(snapshot)} versions, limit is {max_versions_per_key}",
            details={"count": len(snapshot), "limit": max_versions_per_key},
        )

    latest = next((e for e in snapshot if e.is_latest), None)
    if latest is None or not latest.is_delete_marker:
        raise LatestNotDeleteMarkerError(
            f"key '{key}' is not accepted: its latest version is not a delete marker",
            details={
                "reason": REASON_NOT_LATEST,
                "latest_version_id": latest.version_id if latest else None,
            },
        )

    content = [e for e in snapshot if not e.is_delete_marker]
    markers = [e for e in snapshot if e.is_delete_marker]

    # 1b. Split content versions into those whose COMPLIANCE deadline MinIO
    #     previously confirmed (still in the future → no delete / no lock
    #     lookups) and those that must go through the original flow.
    cached_by_id: Dict[str, Any] = {}
    to_delete: List[VersionEntry] = []
    for entry in content:
        cached = cache.lookup(bucket, key, entry.version_id)
        if cached is None:
            to_delete.append(entry)
        else:
            cached_by_id[entry.version_id] = cached

    # 2. Delete every remaining content version using the IDs from the first listing.
    content_ids = [e.version_id for e in to_delete]
    delete_errors = _delete_content_versions(s3, bucket, key, content_ids)
    error_by_id = {e["version_id"]: e for e in delete_errors}

    # 3. Re-list and confirm what really happened. Nothing is reclaimed until
    #    this second listing proves the old bytes are gone.
    current = list_versions(s3, bucket, key)
    existing_ids = {e.version_id for e in current}

    deleted_versions: List[Dict[str, Any]] = []
    retained_versions: List[Dict[str, Any]] = []

    for entry in content:
        cached = cached_by_id.get(entry.version_id)
        if cached is not None:
            # Still covered by a MinIO-confirmed COMPLIANCE deadline: no delete
            # call and no lock lookups were made this round.  A skipped version
            # that the re-check still lists is reported as retained, noting the
            # deadline it is confirmed to be locked until.
            confirmed_until = _iso(cached.retain_until)
            if entry.version_id in existing_ids:
                retained_versions.append(
                    {
                        "version_id": entry.version_id,
                        "is_delete_marker": False,
                        "last_modified": entry.last_modified,
                        "size": entry.size,
                        "etag": entry.etag,
                        "reason": REASON_LOCKED,
                        "detail": (
                            "skipped: MinIO-confirmed COMPLIANCE retention has not "
                            f"expired yet (until {confirmed_until})"
                        ),
                        "lock": f"retention=COMPLIANCE until {confirmed_until}",
                        "lock_source": LOCK_SOURCE_CACHE,
                        "retained_until": confirmed_until,
                    }
                )
            continue

        err = error_by_id.get(entry.version_id)
        if err is not None:
            # S3 reported a per-version delete error (e.g. object lock). That is
            # authoritative; keep the error reason and enrich with lock details.
            reason = err["reason"]
            detail = err.get("message") or err.get("code")
            lock = _lock_state(s3, bucket, key, entry.version_id)
            if lock.cacheable:
                cache.record(bucket, key, entry.version_id, lock.compliance_until)
            retained_versions.append(
                {
                    "version_id": entry.version_id,
                    "is_delete_marker": False,
                    "last_modified": entry.last_modified,
                    "size": entry.size,
                    "etag": entry.etag,
                    "reason": reason,
                    "detail": detail,
                    "lock": lock.description,
                    "lock_source": LOCK_SOURCE_MINIO,
                }
            )
        elif entry.version_id in existing_ids:
            # No error reported but the version is still listed: the delete was
            # accepted but cannot be confirmed.
            lock = _lock_state(s3, bucket, key, entry.version_id)
            if lock.cacheable:
                cache.record(bucket, key, entry.version_id, lock.compliance_until)
            retained_versions.append(
                {
                    "version_id": entry.version_id,
                    "is_delete_marker": False,
                    "last_modified": entry.last_modified,
                    "size": entry.size,
                    "etag": entry.etag,
                    "reason": REASON_NOT_CONFIRMED,
                    "detail": "version still present after delete call",
                    "lock": lock.description,
                    "lock_source": LOCK_SOURCE_MINIO,
                }
            )
        else:
            deleted_versions.append(
                {
                    "version_id": entry.version_id,
                    "is_delete_marker": False,
                    "last_modified": entry.last_modified,
                    "size": entry.size,
                    "etag": entry.etag,
                }
            )

    # Versions that appeared after the first listing are never touched in this run.
    snapshot_ids = {e.version_id for e in snapshot}
    for entry in current:
        if entry.version_id not in snapshot_ids and not entry.is_delete_marker:
            retained_versions.append(
                {
                    "version_id": entry.version_id,
                    "is_delete_marker": False,
                    "last_modified": entry.last_modified,
                    "size": entry.size,
                    "etag": entry.etag,
                    "reason": REASON_NEW_VERSION,
                    "detail": "uploaded after the cleanup snapshot was taken",
                    "lock": None,
                }
            )

    remaining_content = [
        entry for entry in current if not entry.is_delete_marker
    ]
    content_still_present = bool(remaining_content)

    # 4. Reclaim delete markers only when every old content version is confirmed gone.
    marker_rows: List[Dict[str, Any]] = []
    if content_still_present:
        for entry in markers:
            marker_rows.append(
                {
                    "version_id": entry.version_id,
                    "is_delete_marker": True,
                    "last_modified": entry.last_modified,
                    "deleted": False,
                    "reason": REASON_MARKER_KEPT,
                    "detail": "old content versions remain; original URL must stay inaccessible",
                }
            )
            retained_versions.append(
                {
                    "version_id": entry.version_id,
                    "is_delete_marker": True,
                    "last_modified": entry.last_modified,
                    "size": None,
                    "etag": None,
                    "reason": REASON_MARKER_KEPT,
                    "detail": "old content versions remain; original URL must stay inaccessible",
                    "lock": None,
                }
            )
        result.status = STATUS_RETAINED
        result.message = (
            "old content remains protected or unconfirmed; delete markers kept so the "
            "original URL stays inaccessible"
        )
    else:
        for entry in markers:
            try:
                s3.delete_object(Bucket=bucket, Key=key, VersionId=entry.version_id)
                marker_rows.append(
                    {
                        "version_id": entry.version_id,
                        "is_delete_marker": True,
                        "last_modified": entry.last_modified,
                        "deleted": True,
                        "reason": None,
                        "detail": None,
                    }
                )
            except ClientError as exc:
                err = exc.response.get("Error", {})
                row = {
                    "version_id": entry.version_id,
                    "is_delete_marker": True,
                    "last_modified": entry.last_modified,
                    "deleted": False,
                    "reason": REASON_MARKER_FAILED,
                    "detail": err.get("Message") or err.get("Code", "DeleteError"),
                }
                marker_rows.append(row)
                retained_versions.append(
                    {
                        "version_id": entry.version_id,
                        "is_delete_marker": True,
                        "last_modified": entry.last_modified,
                        "size": None,
                        "etag": None,
                        "reason": REASON_MARKER_FAILED,
                        "detail": row["detail"],
                        "lock": None,
                    }
                )

        # Final confirmation listing: did the marker deletes really take effect?
        final_entries = list_versions(s3, bucket, key)
        final_ids = {e.version_id for e in final_entries}
        for row in marker_rows:
            if row["deleted"] and row["version_id"] in final_ids:
                row["deleted"] = False
                row["reason"] = REASON_NOT_CONFIRMED
                row["detail"] = "delete marker still present after delete call"
                retained_versions.append(
                    {
                        "version_id": row["version_id"],
                        "is_delete_marker": True,
                        "last_modified": row["last_modified"],
                        "size": None,
                        "etag": None,
                        "reason": REASON_NOT_CONFIRMED,
                        "detail": row["detail"],
                        "lock": None,
                    }
                )

        if any(not row["deleted"] for row in marker_rows):
            result.status = STATUS_RETAINED
            result.message = "content removed but one or more delete markers could not be reclaimed"
        else:
            result.status = STATUS_COMPLETED
            if not final_entries:
                result.message = "all old versions and delete markers removed; the key no longer exists"
            else:
                result.message = (
                    "snapshot versions removed; versions uploaded concurrently were left untouched"
                )

    result.deleted_versions = deleted_versions + [
        {
            "version_id": row["version_id"],
            "is_delete_marker": True,
            "last_modified": row["last_modified"],
        }
        for row in marker_rows
        if row["deleted"]
    ]
    # Deduplicate retained rows (a marker could be added twice on failed confirmation).
    seen: set[str] = set()
    deduped: List[Dict[str, Any]] = []
    for row in retained_versions:
        if row["version_id"] in seen:
            continue
        seen.add(row["version_id"])
        deduped.append(row)
    result.retained_versions = deduped
    result.delete_markers = marker_rows
    return result
