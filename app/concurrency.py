"""WP3 layered concurrency limiters shared across worker processes.

Provider/model/source ceilings are enforced with SQLite row leases in
concurrency_leases (one row per occupied slot, BEGIN IMMEDIATE claim,
expiry reclaim on crash). Waiting never holds a DB transaction. When the DB
is unavailable (missing file/table or read-only), we fall back to the
process-local semaphore instead of silently removing the limit. Tests can
reset local semaphores with reset().
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time
import uuid
from typing import Any

LOG = logging.getLogger("news_insight.concurrency")

_LOCK = threading.Lock()
_SEMAPHORES: dict[tuple[str, str, int], threading.BoundedSemaphore] = {}
_FALLBACK_LOCK = threading.Lock()
_FALLBACK: dict[str, Any] = {
    "fallback_count": 0,
    "release_failures": 0,
    "last_reason": "",
    "last_at": None,
}
_last_warning_at = 0.0


def get_semaphore(bucket: str, key: str, limit: int) -> threading.BoundedSemaphore | None:
    """Return a process-wide semaphore for (bucket, key, limit); None when limit <= 0."""
    try:
        value = int(limit)
    except (TypeError, ValueError):
        value = 0
    if value <= 0:
        return None
    cache_key = (str(bucket), str(key), value)
    with _LOCK:
        sem = _SEMAPHORES.get(cache_key)
        if sem is None:
            sem = threading.BoundedSemaphore(value)
            _SEMAPHORES[cache_key] = sem
        return sem


def reset() -> None:
    """Test helper: drop all cached process-local fallback semaphores."""
    with _LOCK:
        _SEMAPHORES.clear()
    global _last_warning_at
    with _FALLBACK_LOCK:
        _FALLBACK.update(
            {"fallback_count": 0, "release_failures": 0, "last_reason": "", "last_at": None}
        )
        _last_warning_at = 0.0


def fallback_stats() -> dict[str, Any]:
    """Observability for degraded process-local concurrency fallback."""
    with _FALLBACK_LOCK:
        return {
            **dict(_FALLBACK),
            "degraded": bool(_FALLBACK["fallback_count"] or _FALLBACK["release_failures"]),
        }


def _record_fallback(reason: str) -> None:
    global _last_warning_at
    now = time.time()
    with _FALLBACK_LOCK:
        _FALLBACK["fallback_count"] += 1
        _FALLBACK["last_reason"] = str(reason or "unavailable")[:80]
        _FALLBACK["last_at"] = now
        emit = (now - _last_warning_at) >= 60.0 or _last_warning_at == 0.0
        if emit:
            _last_warning_at = now
    if emit:
        LOG.warning(
            "共享并发租约不可用（%s），临时回退进程内 semaphore；跨进程上限暂不生效",
            str(reason or "unavailable"),
        )


def _record_release_failure() -> None:
    with _FALLBACK_LOCK:
        _FALLBACK["release_failures"] += 1


class SlotHandle:
    """One acquired concurrency slot (DB lease or local fallback)."""

    def __init__(
        self,
        *,
        kind: str,
        bucket: str = "",
        key: str = "",
        slot: int = -1,
        owner: str = "",
        db_path: str = "",
        semaphore: threading.BoundedSemaphore | None = None,
    ) -> None:
        self.kind = kind
        self.bucket = bucket
        self.key = key
        self.slot = slot
        self.owner = owner
        self._db_path = db_path
        self._semaphore = semaphore
        self._released = False
        self._lock = threading.Lock()

    def release(self) -> None:
        with self._lock:
            if self._released:
                return
            self._released = True
        if self.kind == "local":
            if self._semaphore is not None:
                try:
                    self._semaphore.release()
                except ValueError:  # pragma: no cover - defensive
                    pass
            return
        if self.kind != "db":
            return
        try:
            conn = sqlite3.connect(self._db_path, timeout=2.0)
            try:
                conn.execute("PRAGMA busy_timeout=2000")
                conn.execute(
                    "DELETE FROM concurrency_leases"
                    " WHERE bucket=? AND lease_key=? AND slot=? AND owner=?",
                    (self.bucket, self.key, self.slot, self.owner),
                )
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error as exc:
            LOG.debug("释放共享并发租约失败（等待 TTL 过期）：%s", type(exc).__name__)
            _record_release_failure()

    def __enter__(self) -> SlotHandle:
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.release()


def _db_path(settings: Any) -> str:
    path = getattr(settings, "db_path", None)
    return str(path) if path else ""


def _connect(path: str, busy_ms: int = 1000) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=max(0.2, busy_ms / 1000.0))
    conn.execute(f"PRAGMA busy_timeout={int(busy_ms)}")
    return conn


def _is_busy(exc: BaseException) -> bool:
    message = str(exc).lower()
    return "locked" in message or "busy" in message


def _try_db_acquire(
    path: str,
    bucket: str,
    key: str,
    limit: int,
    owner: str,
    now: float,
    expires_at: float,
) -> SlotHandle | None:
    conn = _connect(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("DELETE FROM concurrency_leases WHERE expires_at <= ?", (now,))
            rows = conn.execute(
                "SELECT slot FROM concurrency_leases WHERE bucket=? AND lease_key=? AND expires_at > ?",
                (bucket, key, now),
            ).fetchall()
            used = {int(r[0]) for r in rows}
            free = next((slot for slot in range(limit) if slot not in used), None)
            if free is None:
                conn.commit()
                return None
            conn.execute(
                "INSERT INTO concurrency_leases"
                " (bucket, lease_key, slot, owner, acquired_at, expires_at)"
                " VALUES (?,?,?,?,?,?)",
                (bucket, key, free, owner, now, expires_at),
            )
            conn.commit()
            return SlotHandle(
                kind="db", bucket=bucket, key=key, slot=free, owner=owner, db_path=path
            )
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
    finally:
        conn.close()


def acquire(
    settings: Any,
    bucket: str,
    key: str,
    limit: int,
    *,
    timeout: float | None = None,
    lease_seconds: float | None = None,
    now: float | None = None,
    sleep_fn: Any = time.sleep,
) -> SlotHandle | None:
    """Atomically acquire one shared slot; returns None on timeout.

    timeout=None blocks until a slot is free. limit <= 0 means unlimited
    and returns a no-op handle.
    """
    try:
        slot_limit = int(limit)
    except (TypeError, ValueError):
        slot_limit = 0
    if slot_limit <= 0:
        return SlotHandle(kind="noop")
    lease = float(
        lease_seconds
        if lease_seconds is not None
        else max(10, int(getattr(settings, "concurrency_lease_seconds", 300) or 300))
    )
    lease = max(1.0, lease)
    path = _db_path(settings)
    if not path:
        _record_fallback("no_db_path")
        return _acquire_local(bucket, key, slot_limit, timeout)
    try:
        import os

        if not os.path.exists(path):
            _record_fallback("db_missing")
            return _acquire_local(bucket, key, slot_limit, timeout)
    except OSError:
        _record_fallback("db_stat_failed")
        return _acquire_local(bucket, key, slot_limit, timeout)
    deadline = None if timeout is None else time.monotonic() + max(0.0, float(timeout))
    owner = uuid.uuid4().hex
    while True:
        current = float(now) if now is not None else time.time()
        try:
            handle = _try_db_acquire(
                path, str(bucket), str(key), slot_limit, owner, current, current + lease
            )
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if "no such table" in message or "readonly" in message or "read-only" in message:
                LOG.debug("共享并发表不可用，退回进程内限额：%s", type(exc).__name__)
                _record_fallback("schema_or_readonly")
                return _acquire_local(bucket, key, slot_limit, timeout)
            if not _is_busy(exc):
                LOG.debug("共享并发租约异常，退回进程内限额：%s", type(exc).__name__)
                _record_fallback("sqlite_error")
                return _acquire_local(bucket, key, slot_limit, timeout)
            if deadline is not None and time.monotonic() >= deadline:
                return None
            sleep_fn(0.02)
            continue
        except sqlite3.Error as exc:
            LOG.debug("共享并发租约异常，退回进程内限额：%s", type(exc).__name__)
            _record_fallback("sqlite_error")
            return _acquire_local(bucket, key, slot_limit, timeout)
        if handle is not None:
            return handle
        if deadline is not None and time.monotonic() >= deadline:
            return None
        sleep_fn(0.02)


def _acquire_local(
    bucket: str, key: str, limit: int, timeout: float | None
) -> SlotHandle | None:
    sem = get_semaphore(bucket, key, limit)
    if sem is None:
        return SlotHandle(kind="noop")
    acquired = sem.acquire(timeout=-1 if timeout is None else max(0.0, float(timeout)))
    if not acquired:
        return None
    return SlotHandle(kind="local", bucket=str(bucket), key=str(key), semaphore=sem)


def active_lease_count(settings: Any, *, now: float | None = None) -> int:
    """Diagnostics: active shared leases across buckets (no key/owner output)."""
    path = _db_path(settings)
    if not path:
        return 0
    try:
        import os

        if not os.path.exists(path):
            return 0
        conn = _connect(path)
        try:
            row = conn.execute(
                "SELECT COUNT(*) FROM concurrency_leases WHERE expires_at > ?",
                (float(now) if now is not None else time.time(),),
            ).fetchone()
            return int(row[0] or 0) if row else 0
        finally:
            conn.close()
    except sqlite3.Error:
        return 0
