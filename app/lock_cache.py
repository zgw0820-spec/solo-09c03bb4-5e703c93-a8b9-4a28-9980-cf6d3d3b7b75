"""Bounded cache of MinIO-confirmed COMPLIANCE retention deadlines.

A cleanup run normally learns a version's object-lock state by attempting a
delete and then querying retention / legal hold.  COMPLIANCE retention cannot
be shortened, so once MinIO confirms "COMPLIANCE until T" for an exact
(bucket, key, content version ID), later cleanup rounds before T may skip both
the delete call and the lock lookups for that version.

Only MinIO-confirmed COMPLIANCE deadlines are cacheable.  GOVERNANCE-only
retention, Legal Hold ON, a ``null`` version ID (unversioned object), or any
failed lock lookup must use the original delete + query flow.
"""
from __future__ import annotations

import datetime as dt
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Optional, Tuple

# Hard cap required by the cleanup contract.
DEFAULT_MAX_ENTRIES = 1024


def _utc(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


def usable_version_id(version_id: Optional[str]) -> bool:
    """A cache key must identify one concrete content version."""
    return bool(version_id) and version_id != "null"


@dataclass(frozen=True)
class CachedRetention:
    retain_until: dt.datetime
    confirmed_at: dt.datetime


class ComplianceRetentionCache:
    """Thread-safe LRU cache keyed by (bucket, key, content version ID).

    Entries are only added for deadlines that MinIO confirmed while they were
    still in the future.  Looking up an entry whose deadline has passed
    removes it and returns ``None`` so the caller falls back to the normal
    delete + lock-query flow.
    """

    def __init__(
        self,
        max_entries: int = DEFAULT_MAX_ENTRIES,
        *,
        clock: Optional[Callable[[], dt.datetime]] = None,
    ) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self._max_entries = max_entries
        self._clock = clock or (lambda: dt.datetime.now(dt.timezone.utc))
        self._entries: "OrderedDict[Tuple[str, str, str], CachedRetention]" = OrderedDict()
        self._lock = threading.Lock()

    def _now(self) -> dt.datetime:
        return _utc(self._clock())

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def lookup(
        self, bucket: str, key: str, version_id: Optional[str]
    ) -> Optional[CachedRetention]:
        """Return the cached retention if it still covers *now*, else ``None``."""
        if not usable_version_id(version_id):
            return None
        cache_key = (bucket, key, str(version_id))
        now = self._now()
        with self._lock:
            entry = self._entries.get(cache_key)
            if entry is None:
                return None
            if now >= entry.retain_until:
                # The confirmed deadline has passed: retry the original flow.
                del self._entries[cache_key]
                return None
            self._entries.move_to_end(cache_key)
            return entry

    def record(
        self,
        bucket: str,
        key: str,
        version_id: Optional[str],
        retain_until: dt.datetime,
        *,
        confirmed_at: Optional[dt.datetime] = None,
    ) -> bool:
        """Remember a MinIO-confirmed future deadline.

        Returns ``True`` when the entry was stored.  If the same
        (bucket, key, version ID) already has a later confirmed deadline, that
        later deadline is kept (a confirmed retention is never shortened).
        """
        if not usable_version_id(version_id):
            return False
        until = _utc(retain_until)
        now = self._now()
        if until <= now:
            return False
        stamp = _utc(confirmed_at) if confirmed_at is not None else now
        cache_key = (bucket, key, str(version_id))
        with self._lock:
            existing = self._entries.get(cache_key)
            if existing is not None and existing.retain_until > until:
                until = existing.retain_until
                stamp = existing.confirmed_at
            self._entries[cache_key] = CachedRetention(until, stamp)
            self._entries.move_to_end(cache_key)
            while len(self._entries) > self._max_entries:
                self._entries.popitem(last=False)
            return True


_DEFAULT_CACHE = ComplianceRetentionCache()


def get_lock_cache() -> ComplianceRetentionCache:
    """Process-wide cache shared by all ``/cleanup`` requests."""
    return _DEFAULT_CACHE
