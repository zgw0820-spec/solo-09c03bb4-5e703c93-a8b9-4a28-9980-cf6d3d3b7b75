"""FastAPI application: single-key MinIO version cleanup API."""
from __future__ import annotations

from typing import Any, Dict, List

from fastapi import Depends, FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .cleanup import (
    CleanupError,
    STATUS_REJECTED,
    cleanup_key,
    list_versions,
)
from .config import get_settings
from .lock_cache import get_lock_cache
from .s3 import get_s3_client

app = FastAPI(
    title="MinIO Single-Key Version Cleanup API",
    version="1.0.0",
    description=(
        "Deletes old versions of one MinIO/S3 key after takedown. "
        "Only keys whose latest version is a delete marker are accepted; "
        "the delete marker is reclaimed only after all old content is "
        "confirmed gone."
    ),
)


class CleanupRequest(BaseModel):
    bucket: str = Field(min_length=1, description="Bucket name (versioning + object lock enabled)")
    key: str = Field(min_length=1, description="Object key to clean up")


class CleanupResponse(BaseModel):
    bucket: str
    key: str
    status: str
    message: str
    snapshot_version_count: int
    deleted_versions: List[Dict[str, Any]]
    retained_versions: List[Dict[str, Any]]
    delete_markers: List[Dict[str, Any]]


@app.exception_handler(CleanupError)
async def cleanup_error_handler(_request, exc: CleanupError):
    return JSONResponse(
        status_code=exc.http_status,
        content={
            "status": STATUS_REJECTED,
            "error": exc.code,
            "message": exc.message,
            "details": exc.details,
        },
    )


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/buckets/{bucket}/keys/{key:path}/versions")
def inspect_versions(bucket: str, key: str, s3=Depends(get_s3_client)):
    """Inspection helper used by the demo: list versions and delete markers."""
    entries = list_versions(s3, bucket, key)
    return {
        "bucket": bucket,
        "key": key,
        "count": len(entries),
        "latest_is_delete_marker": next((e.is_delete_marker for e in entries if e.is_latest), None),
        "versions": [
            {
                "version_id": e.version_id,
                "is_delete_marker": e.is_delete_marker,
                "is_latest": e.is_latest,
                "last_modified": e.last_modified,
                "size": e.size,
                "etag": e.etag,
            }
            for e in entries
        ],
    }


@app.post("/cleanup", response_model=CleanupResponse)
def cleanup(req: CleanupRequest, s3=Depends(get_s3_client)):
    settings = get_settings()
    result = cleanup_key(
        s3,
        req.bucket,
        req.key,
        max_versions_per_key=settings.max_versions_per_key,
        lock_cache=get_lock_cache(),
    )
    return CleanupResponse(
        bucket=result.bucket,
        key=result.key,
        status=result.status,
        message=result.message,
        snapshot_version_count=result.snapshot_version_count,
        deleted_versions=result.deleted_versions,
        retained_versions=result.retained_versions,
        delete_markers=result.delete_markers,
    )
