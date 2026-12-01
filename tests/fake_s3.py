"""In-memory S3 fake implementing object-lock semantics for unit tests."""
from __future__ import annotations

import datetime as dt
import uuid
from typing import Any, Dict, List, Optional

from botocore.exceptions import ClientError


def _ce(code: str, message: str = "", status: int = 400) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": message}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "FakeS3",
    )


class FakeS3:
    """Stores per-key version lists. Content items:

    {"version_id", "delete_marker": bool, "lock": {"mode","until","hold"}}
    Listings return newest first (like S3).
    """

    def __init__(self) -> None:
        self.buckets: Dict[str, Dict[str, List[dict]]] = {}
        # Force per-version errors: {(key, version_id): (code, message)}
        self.force_errors: Dict[tuple, tuple] = {}
        # When True, delete_objects raises a batch-level AccessDenied.
        self.raise_batch_access_denied = False
        # Call counters, used to prove which S3 requests a cleanup round made.
        self.counts: Dict[str, int] = {
            "list_object_versions": 0,
            "delete_objects": 0,
            "delete_object": 0,
            "get_object_retention": 0,
            "get_object_legal_hold": 0,
        }
        # Version IDs sent to delete_objects, one list per call.
        self.delete_objects_requests: List[List[str]] = []

    # ---------------------------------------------------------------- setup
    def create_bucket(self, name: str) -> None:
        self.buckets.setdefault(name, {})

    def _bucket(self, bucket: str):
        if bucket not in self.buckets:
            raise _ce("NoSuchBucket", status=404)
        return self.buckets[bucket]

    def put(self, bucket: str, key: str, body: bytes = b"x", *,
            lock: Optional[dict] = None, hold: bool = False) -> str:
        versions = self._bucket(bucket).setdefault(key, [])
        vid = str(uuid.uuid4())
        versions.insert(0, {
            "version_id": vid,
            "delete_marker": False,
            "last_modified": dt.datetime.now(dt.timezone.utc),
            "size": len(body),
            "etag": '"%s"' % uuid.uuid4().hex,
            "lock": lock,
            "hold": hold,
        })
        for item in versions:
            item["is_latest"] = False
        versions[0]["is_latest"] = True
        return vid

    def add_delete_marker(self, bucket: str, key: str) -> str:
        versions = self._bucket(bucket).setdefault(key, [])
        vid = str(uuid.uuid4())
        versions.insert(0, {
            "version_id": vid,
            "delete_marker": True,
            "last_modified": dt.datetime.now(dt.timezone.utc),
            "size": None,
            "etag": None,
            "lock": None,
            "hold": False,
        })
        for item in versions:
            item["is_latest"] = False
        versions[0]["is_latest"] = True
        return vid

    def ids(self, bucket: str, key: str) -> List[str]:
        return [v["version_id"] for v in self._bucket(bucket).get(key, [])]

    # ------------------------------------------------------------- S3 surface
    def list_object_versions(self, **kwargs: Dict[str, Any]) -> Dict[str, Any]:
        self.counts["list_object_versions"] += 1
        bucket = kwargs["Bucket"]
        prefix = kwargs["Prefix"]
        data = self._bucket(bucket)
        out_versions: List[dict] = []
        out_markers: List[dict] = []
        for key, versions in data.items():
            if key != prefix:
                continue
            for item in versions:
                row = {
                    "Key": key,
                    "VersionId": item["version_id"],
                    "IsLatest": item["is_latest"],
                    "LastModified": item["last_modified"],
                }
                if item["delete_marker"]:
                    out_markers.append(row)
                else:
                    row.update({"Size": item["size"], "ETag": item["etag"]})
                    out_versions.append(row)
        return {
            "Versions": out_versions,
            "DeleteMarkers": out_markers,
            "IsTruncated": False,
        }

    def _find(self, bucket: str, key: str, version_id: str) -> Optional[dict]:
        for item in self._bucket(bucket).get(key, []):
            if item["version_id"] == version_id:
                return item
        return None

    def _is_protected(self, item: dict) -> Optional[str]:
        if item.get("hold"):
            return "legal hold is ON"
        lock = item.get("lock")
        if lock:
            until = lock["until"]
            if until.tzinfo is None:
                until = until.replace(tzinfo=dt.timezone.utc)
            if dt.datetime.now(dt.timezone.utc) < until:
                return f"{lock['mode']} retention until {until.isoformat()}"
        return None

    def delete_objects(self, **kwargs: Dict[str, Any]) -> Dict[str, Any]:
        self.counts["delete_objects"] += 1
        self.delete_objects_requests.append(
            [obj["VersionId"] for obj in kwargs["Delete"]["Objects"]]
        )
        if self.raise_batch_access_denied:
            raise _ce("AccessDenied", "object lock protects the bucket")
        bucket = kwargs["Bucket"]
        deleted: List[dict] = []
        errors: List[dict] = []
        for obj in kwargs["Delete"]["Objects"]:
            key, vid = obj["Key"], obj["VersionId"]
            forced = self.force_errors.get((key, vid))
            if forced:
                code, message = forced
                errors.append({"Key": key, "VersionId": vid, "Code": code, "Message": message})
                continue
            item = self._find(bucket, key, vid)
            if item is None:
                deleted.append({"Key": key, "VersionId": vid})
                continue
            protected = self._is_protected(item)
            if protected:
                errors.append({
                    "Key": key, "VersionId": vid,
                    "Code": "AccessDenied",
                    "Message": f"Object Lock - {protected}",
                })
                continue
            self.buckets[bucket][key] = [
                v for v in self.buckets[bucket][key] if v["version_id"] != vid
            ]
            deleted.append({"Key": key, "VersionId": vid})
        return {"Deleted": deleted, "Errors": errors}

    def delete_object(self, **kwargs: Dict[str, Any]) -> Dict[str, Any]:
        self.counts["delete_object"] += 1
        bucket, key, vid = kwargs["Bucket"], kwargs["Key"], kwargs["VersionId"]
        item = self._find(bucket, key, vid)
        if item is None:
            return {"DeleteMarker": False, "VersionId": vid}
        if item["delete_marker"]:
            # Markers cannot be retained/locked in S3; direct marker delete always succeeds.
            self.buckets[bucket][key] = [
                v for v in self.buckets[bucket][key] if v["version_id"] != vid
            ]
            if not self.buckets[bucket][key]:
                del self.buckets[bucket][key]
            return {"DeleteMarker": True, "VersionId": vid}
        # Non-marker direct delete would create a marker; unused by the cleaner.
        self.add_delete_marker(bucket, key)
        return {"DeleteMarker": True, "VersionId": str(uuid.uuid4())}

    def get_object_retention(self, **kwargs: Dict[str, Any]) -> Dict[str, Any]:
        self.counts["get_object_retention"] += 1
        item = self._find(kwargs["Bucket"], kwargs["Key"], kwargs["VersionId"])
        if item is None:
            raise _ce("NoSuchKey", status=404)
        lock = item.get("lock")
        if not lock:
            raise _ce("NoSuchObjectLockConfiguration", status=404)
        return {"RetentionMode": lock["mode"], "RetainUntilDate": lock["until"]}

    def get_object_legal_hold(self, **kwargs: Dict[str, Any]) -> Dict[str, Any]:
        self.counts["get_object_legal_hold"] += 1
        item = self._find(kwargs["Bucket"], kwargs["Key"], kwargs["VersionId"])
        if item is None:
            raise _ce("NoSuchKey", status=404)
        return {"LegalHold": {"Status": "ON" if item.get("hold") else "OFF"}}
