"""WP7 short-TTL query embedding cache with per-key single-flight.

Keys include the model/version, preprocessing version and the normalized query
hash (raw query text/body is never written to any DB or metric).  The cache is
process-local and attached to a runtime instance (weakly) so separate runtimes
or model versions never share stale vectors; concurrent identical queries
perform one provider/model call and all waiters receive the same vector order.
Failures are never cached, so the next call retries the embedding.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import logging
import math
import os
import sqlite3
import struct
import threading
import time
import unicodedata
import weakref
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from app import analysis_contract

LOG = logging.getLogger("news_insight.query_cache")

QUERY_EMBED_PREPROCESS_VERSION = "wp7-query-v1"
DEFAULT_QUERY_CACHE_TTL_SECONDS = 300
DEFAULT_QUERY_CACHE_MAX_ENTRIES = 256
SHARED_EVENT_KIND = "query_embedding"
SHARED_LOOKUP_TIMEOUT_SECONDS = 0.05
SHARED_EVENT_FLUSH_THRESHOLD = 32
SHARED_EVENT_FLUSH_INTERVAL_SECONDS = 5.0
SHARED_WRITE_BACKOFF_SECONDS = 5.0


def normalize_query(text: Any) -> str:
    """Deterministic query preprocessing (NFKC + collapse whitespace)."""
    raw = unicodedata.normalize("NFKC", "" if text is None else str(text))
    return " ".join(raw.strip().split())


def query_embedding_cache_key(
    *,
    model: str,
    query: Any,
    preprocess_version: str = QUERY_EMBED_PREPROCESS_VERSION,
    embed_model: str = "",
    embed_text: Any = None,
    namespace: str = "news",
    hash_key: str = "",
) -> str:
    normalized = normalize_query(query)
    # Key includes both the normalized query hash and the hash of the exact
    # text actually sent to the embedder.  Same key => same embedded text.
    embedded = normalized if embed_text is None else str(embed_text)
    payload = {
        "v": 1,
        "ns": str(namespace or "news"),
        "model": str(model or ""),
        "embed_model": str(embed_model or ""),
        "preprocess_version": str(preprocess_version or ""),
        "query_hash": _query_text_hash(normalized, namespace=namespace, hash_key=hash_key),
        "embed_text_hash": _query_text_hash(embedded, namespace=namespace, hash_key=hash_key),
    }
    return analysis_contract.sha256_prefixed(analysis_contract.canonical_json(payload))


def _query_text_hash(text: Any, *, namespace: str = "news", hash_key: str = "") -> str:
    """Domain-separated / keyed query hash (never stored with raw query)."""
    material = str(text).encode("utf-8")
    key = str(hash_key or "")
    if key:
        return hmac.new(key.encode("utf-8"), material, hashlib.sha256).hexdigest()
    salted = b"news-insight-query-v1\x00" + str(namespace or "news").encode("utf-8") + b"\x00"
    return hashlib.sha256(salted + material).hexdigest()


def _valid_vector(vector: Any) -> tuple[float, ...] | None:
    try:
        values = tuple(float(v) for v in vector)
    except (TypeError, ValueError):
        return None
    if not values:
        return None
    if any(not math.isfinite(v) for v in values):
        return None
    return values


@dataclass
class _Entry:
    vector: tuple[float, ...]
    expires_at: float | None
    created_at: float
    hits: int = 0


@dataclass
class _Flight:
    done: threading.Event = field(default_factory=threading.Event)
    result: tuple[float, ...] | None = None
    error: BaseException | None = None


class QueryEmbeddingCache:
    """Thread-safe LRU+TTL cache; one compute per identical in-flight key."""

    def __init__(
        self,
        *,
        max_entries: int = DEFAULT_QUERY_CACHE_MAX_ENTRIES,
        ttl_seconds: float = DEFAULT_QUERY_CACHE_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        preprocess_version: str = QUERY_EMBED_PREPROCESS_VERSION,
    ) -> None:
        self.max_entries = max(1, int(max_entries or DEFAULT_QUERY_CACHE_MAX_ENTRIES))
        self.ttl_seconds = max(0.0, float(ttl_seconds))
        self.preprocess_version = str(preprocess_version or QUERY_EMBED_PREPROCESS_VERSION)
        self._clock = clock
        self._cond = threading.Condition(threading.Lock())
        self._entries: OrderedDict[str, _Entry] = OrderedDict()
        self._inflight: dict[str, _Flight] = {}
        self._stats: dict[str, Any] = {
            "hits": 0,
            "misses": 0,
            "coalesced": 0,
            "computes": 0,
            "compute_failures": 0,
            "evictions": 0,
            "expired": 0,
            "corrupt": 0,
            "hit_latency_ms": [],
        }

    # --- config/metrics helpers ---
    def configure(self, *, max_entries: int | None = None, ttl_seconds: float | None = None) -> None:
        with self._cond:
            if max_entries is not None:
                self.max_entries = max(1, int(max_entries))
            if ttl_seconds is not None:
                self.ttl_seconds = max(0.0, float(ttl_seconds))
            if self.ttl_seconds <= 0:
                # TTL=0 disables persistence (never "expire never").
                self._entries.clear()
            self._evict_locked(self._clock())

    def _purge_expired_locked(self, now: float) -> None:
        if not self._entries:
            return
        dead = [
            key for key, entry in self._entries.items()
            if entry.expires_at is not None and entry.expires_at <= now
        ]
        for key in dead:
            self._entries.pop(key, None)
            self._stats["expired"] += 1

    def _evict_locked(self, now: float) -> None:
        self._purge_expired_locked(now)
        while len(self._entries) > self.max_entries:
            _key, _entry = self._entries.popitem(last=False)
            self._stats["evictions"] += 1

    def _record_latency(self, started: float) -> None:
        samples = self._stats["hit_latency_ms"]
        samples.append(round(max(0.0, (self._clock() - started) * 1000.0), 3))
        if len(samples) > 1000:
            del samples[: len(samples) - 1000]

    def stats(self) -> dict[str, Any]:
        with self._cond:
            hits = int(self._stats["hits"])
            misses = int(self._stats["misses"])
            lookups = hits + misses
            samples = [float(x) for x in self._stats["hit_latency_ms"]]
            ordered = sorted(samples)

            def _pct(p: float) -> float | None:
                if not ordered:
                    return None
                pos = (len(ordered) - 1) * p
                lo = int(pos)
                hi = min(len(ordered) - 1, lo + 1)
                return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo), 3)

            return {
                "entries": len(self._entries),
                "max_entries": self.max_entries,
                "ttl_seconds": self.ttl_seconds,
                "preprocess_version": self.preprocess_version,
                "hits": hits,
                "misses": misses,
                "coalesced": int(self._stats["coalesced"]),
                "computes": int(self._stats["computes"]),
                "compute_failures": int(self._stats["compute_failures"]),
                "evictions": int(self._stats["evictions"]),
                "expired": int(self._stats["expired"]),
                "corrupt": int(self._stats["corrupt"]),
                "hit_rate": round(hits / lookups, 4) if lookups else 0.0,
                "hit_latency_ms": {
                    "count": len(samples),
                    "mean": round(sum(samples) / len(samples), 3) if samples else None,
                    "p50": _pct(0.50),
                    "p95": _pct(0.95),
                    "max": max(samples) if samples else None,
                },
            }

    def clear(self, *, reset_stats: bool = False) -> None:
        with self._cond:
            self._entries.clear()
            if reset_stats:
                self._stats = {
                    "hits": 0, "misses": 0, "coalesced": 0, "computes": 0,
                    "compute_failures": 0, "evictions": 0, "expired": 0,
                    "corrupt": 0, "hit_latency_ms": [],
                }

    # --- cache operations ---
    def put(
        self,
        *,
        model: str,
        query: Any,
        vector: Any,
        preprocess_version: str | None = None,
        embed_model: str = "",
        embed_text: Any = None,
        namespace: str = "news",
        hash_key: str = "",
        ttl_seconds: float | None = None,
        now: float | None = None,
    ) -> str | None:
        valid = _valid_vector(vector)
        if valid is None:
            return None
        version = preprocess_version or self.preprocess_version
        key = query_embedding_cache_key(
            model=model,
            query=query,
            preprocess_version=version,
            embed_model=embed_model,
            embed_text=query if embed_text is None else embed_text,
            namespace=namespace,
            hash_key=hash_key,
        )
        current = self._clock() if now is None else now
        ttl = self.ttl_seconds if ttl_seconds is None else max(0.0, float(ttl_seconds))
        if ttl <= 0:
            return None
        expires = current + ttl
        with self._cond:
            self._purge_expired_locked(current)
            self._entries[key] = _Entry(vector=valid, expires_at=expires, created_at=current)
            self._entries.move_to_end(key)
            self._evict_locked(current)
        return key

    def _lookup_locked(self, key: str, now: float) -> tuple[list[float] | None, bool]:
        entry = self._entries.get(key)
        if entry is None:
            return None, False
        if entry.expires_at is not None and entry.expires_at <= now:
            self._entries.pop(key, None)
            self._stats["expired"] += 1
            return None, False
        if _valid_vector(entry.vector) is None:
            self._entries.pop(key, None)
            self._stats["corrupt"] += 1
            return None, True
        entry.hits += 1
        self._entries.move_to_end(key)
        self._stats["hits"] += 1
        return list(entry.vector), False

    def get_or_compute(
        self,
        *,
        model: str,
        query: Any,
        compute: Callable[[str], Any],
        preprocess_version: str | None = None,
        embed_model: str = "",
        now: float | None = None,
        key_embed_text: Any = None,
        namespace: str = "news",
        hash_key: str = "",
    ) -> list[float]:
        normalized = normalize_query(query)
        version = preprocess_version or self.preprocess_version
        key = query_embedding_cache_key(
            model=model, query=normalized, preprocess_version=version,
            embed_model=embed_model,
            embed_text=normalized if key_embed_text is None else key_embed_text,
            namespace=namespace, hash_key=hash_key,
        )
        if self.ttl_seconds <= 0:
            # TTL=0 disables the cache including pre-existing entries.
            with self._cond:
                self._entries.clear()
                self._stats["misses"] += 1
                self._stats["computes"] += 1
            try:
                raw = compute(normalized)
                valid = _valid_vector(raw)
                if valid is None:
                    raise ValueError("query embedding invalid or empty")
                return list(valid)
            except BaseException:
                with self._cond:
                    self._stats["compute_failures"] += 1
                raise
        started = self._clock()
        waited_flight: _Flight | None = None
        is_owner = False
        with self._cond:
            current = self._clock() if now is None else now
            self._purge_expired_locked(current)
            cached, corrupt = self._lookup_locked(key, current)
            if cached is not None:
                self._record_latency(started)
                return cached
            if corrupt:
                pass  # recompute immediately below
            existing = self._inflight.get(key)
            if existing is not None:
                waited_flight = existing
                self._stats["coalesced"] += 1
            else:
                flight = _Flight()
                self._inflight[key] = flight
                waited_flight = flight
                is_owner = True
                self._stats["misses"] += 1
                self._stats["computes"] += 1
                self._stats["hit_latency_ms"] = self._stats["hit_latency_ms"]

        if not is_owner:
            assert waited_flight is not None
            waited_flight.done.wait()
            if waited_flight.error is not None:
                raise waited_flight.error
            if waited_flight.result is not None:
                return list(waited_flight.result)
            # Defensive: owner disappeared without result -> retry as new caller.
            return self.get_or_compute(
                model=model, query=normalized, compute=compute,
                preprocess_version=version, embed_model=embed_model, now=now,
                key_embed_text=key_embed_text, namespace=namespace, hash_key=hash_key,
            )

        flight = waited_flight
        assert flight is not None
        try:
            raw = compute(normalized)
            valid = _valid_vector(raw)
            if valid is None:
                raise ValueError("query embedding invalid or empty")
            with self._cond:
                flight.result = valid
                current = self._clock() if now is None else now
                ttl = self.ttl_seconds
                if ttl > 0:
                    self._entries[key] = _Entry(
                        vector=valid, expires_at=current + ttl, created_at=current
                    )
                    self._entries.move_to_end(key)
                    self._evict_locked(current)
                self._inflight.pop(key, None)
                flight.done.set()
                self._cond.notify_all()
            return list(valid)
        except BaseException as exc:
            with self._cond:
                self._stats["compute_failures"] += 1
                flight.error = exc
                self._inflight.pop(key, None)
                flight.done.set()
                self._cond.notify_all()
            raise

    def invalidate(
        self,
        *,
        model: str,
        query: Any,
        preprocess_version: str | None = None,
        embed_model: str = "",
        embed_text: Any = None,
        namespace: str = "news",
        hash_key: str = "",
    ) -> bool:
        version = preprocess_version or self.preprocess_version
        key = query_embedding_cache_key(
            model=model,
            query=query,
            preprocess_version=version,
            embed_model=embed_model,
            embed_text=query if embed_text is None else embed_text,
            namespace=namespace,
            hash_key=hash_key,
        )
        with self._cond:
            return self._entries.pop(key, None) is not None


_RUNTIME_CACHES: weakref.WeakKeyDictionary[Any, QueryEmbeddingCache] = weakref.WeakKeyDictionary()
_FALLBACK_CACHES: dict[int, QueryEmbeddingCache] = {}
_REGISTRY_LOCK = threading.Lock()


def get_query_cache(
    runtime: Any,
    *,
    max_entries: int | None = None,
    ttl_seconds: float | None = None,
    preprocess_version: str | None = None,
) -> QueryEmbeddingCache:
    """Return the per-runtime cache (created lazily; weakrefs avoid leaks)."""
    with _REGISTRY_LOCK:
        cache: QueryEmbeddingCache | None = None
        try:
            cache = _RUNTIME_CACHES.get(runtime)
        except TypeError:
            cache = _FALLBACK_CACHES.get(id(runtime))
        if cache is None:
            cache = QueryEmbeddingCache(
                max_entries=DEFAULT_QUERY_CACHE_MAX_ENTRIES if max_entries is None else max_entries,
                ttl_seconds=DEFAULT_QUERY_CACHE_TTL_SECONDS if ttl_seconds is None else ttl_seconds,
                preprocess_version=preprocess_version or QUERY_EMBED_PREPROCESS_VERSION,
            )
            try:
                _RUNTIME_CACHES[runtime] = cache
            except TypeError:
                _FALLBACK_CACHES[id(runtime)] = cache
        else:
            cache.configure(max_entries=max_entries, ttl_seconds=ttl_seconds)
            if preprocess_version:
                cache.preprocess_version = preprocess_version
        return cache


def clear_all_query_caches(*, reset_stats: bool = False) -> None:
    with _REGISTRY_LOCK:
        caches = list(_RUNTIME_CACHES.values()) + list(_FALLBACK_CACHES.values())
        _RUNTIME_CACHES.clear()
        _FALLBACK_CACHES.clear()
    for cache in caches:
        cache.clear(reset_stats=reset_stats)


def _local_query_cache_stats() -> dict[str, Any]:
    with _REGISTRY_LOCK:
        caches = list(_RUNTIME_CACHES.values()) + list(_FALLBACK_CACHES.values())
    if not caches:
        return {
            "caches": 0, "entries": 0, "hits": 0, "misses": 0, "coalesced": 0,
            "computes": 0, "compute_failures": 0, "evictions": 0, "expired": 0,
            "corrupt": 0, "hit_rate": 0.0, "hit_latency_ms": {"count": 0, "mean": None, "p50": None, "p95": None, "max": None},
        }
    totals: dict[str, Any] = {
        "caches": len(caches), "entries": 0, "hits": 0, "misses": 0,
        "coalesced": 0, "computes": 0, "compute_failures": 0, "evictions": 0,
        "expired": 0, "corrupt": 0,
    }
    samples: list[float] = []
    for cache in caches:
        st = cache.stats()
        for key in ("entries", "hits", "misses", "coalesced", "computes", "compute_failures", "evictions", "expired", "corrupt"):
            totals[key] += int(st.get(key, 0))
        # Aggregate latency from raw samples if available.
        with cache._cond:
            samples.extend(float(x) for x in cache._stats["hit_latency_ms"])
    lookups = totals["hits"] + totals["misses"]
    ordered = sorted(samples)

    def _pct(p: float) -> float | None:
        if not ordered:
            return None
        pos = (len(ordered) - 1) * p
        lo = int(pos)
        hi = min(len(ordered) - 1, lo + 1)
        return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo), 3)

    totals["hit_rate"] = round(totals["hits"] / lookups, 4) if lookups else 0.0
    totals["hit_latency_ms"] = {
        "count": len(samples),
        "mean": round(sum(samples) / len(samples), 3) if samples else None,
        "p50": _pct(0.50),
        "p95": _pct(0.95),
        "max": max(samples) if samples else None,
    }
    return totals


# --- WP5 cross-worker shared cache (SQLite, no Redis) ----------------------


def worker_label() -> str:
    """Stable per-process label for cross-worker hit-rate attribution."""
    explicit = str(os.environ.get("INSIGHT_WORKER_ID", "") or "").strip()
    return explicit[:64] if explicit else f"pid-{os.getpid()}"


def _utc_now(now: Any = None) -> dt.datetime:
    if isinstance(now, dt.datetime):
        if now.tzinfo is None:
            return now.replace(tzinfo=dt.timezone.utc)
        return now.astimezone(dt.timezone.utc)
    return dt.datetime.now(dt.timezone.utc)


def _iso(now: Any = None) -> str:
    return analysis_contract.format_utc(_utc_now(now))


def _shared_db_path(settings: Any) -> str:
    if settings is None:
        return ""
    if not bool(getattr(settings, "query_embed_cache_shared_enabled", True)):
        return ""
    path = getattr(settings, "db_path", None)
    return str(path) if path else ""


def _connect_shared(path: Any, *, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        resolved = str(path)
        conn = sqlite3.connect(
            f"file:{resolved}?mode=ro", uri=True, timeout=SHARED_LOOKUP_TIMEOUT_SECONDS
        )
    else:
        conn = sqlite3.connect(str(path), timeout=SHARED_LOOKUP_TIMEOUT_SECONDS)
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout={int(SHARED_LOOKUP_TIMEOUT_SECONDS * 1000)}")
    return conn


def _pack_vector(vector: Any) -> tuple[bytes, int] | None:
    valid = _valid_vector(vector)
    if valid is None:
        return None
    blob = struct.pack(f"<{len(valid)}f", *valid)
    return blob, len(valid)


def _unpack_vector(blob: Any, dim: Any = None) -> tuple[float, ...] | None:
    try:
        raw = bytes(blob)
    except (TypeError, ValueError):
        return None
    if not raw or len(raw) % 4 != 0:
        return None
    count = len(raw) // 4
    if dim is not None:
        try:
            if int(dim) != count:
                return None
        except (TypeError, ValueError):
            return None
    try:
        values = struct.unpack(f"<{count}f", raw)
    except struct.error:
        return None
    return _valid_vector(values)


def _shared_lookup(
    conn: sqlite3.Connection | None, cache_key: str, *, now: Any = None
) -> tuple[str, list[float] | None]:
    """Return (status, vector); status in hit/miss/expired/corrupt/unavailable."""
    if conn is None:
        return "unavailable", None
    try:
        row = conn.execute(
            "SELECT vector, dim, expires_at FROM query_embedding_cache WHERE cache_key = ?",
            (cache_key,),
        ).fetchone()
    except sqlite3.Error:
        return "unavailable", None
    if row is None:
        return "miss", None
    expires = analysis_contract.parse_utc(row["expires_at"])
    current = _utc_now(now)
    if expires is not None and expires <= current:
        return "expired", None
    vector = _unpack_vector(row["vector"], row["dim"])
    if vector is None:
        return "corrupt", None
    return "hit", list(vector)


def _short_key(cache_key: str) -> str:
    raw = str(cache_key or "")
    if ":" in raw:
        raw = raw.split(":", 1)[1]
    return raw[:16]


_EVENT_LOCK = threading.Lock()
_PENDING_EVENTS: dict[str, list[dict[str, Any]]] = {}
_LAST_FLUSH: dict[str, float] = {}
_WRITE_BACKOFF_UNTIL: dict[str, float] = {}


def _write_backoff(db_path: str) -> bool:
    with _EVENT_LOCK:
        return time.monotonic() < _WRITE_BACKOFF_UNTIL.get(db_path, 0.0)


def _mark_write_failure(db_path: str) -> None:
    with _EVENT_LOCK:
        _WRITE_BACKOFF_UNTIL[db_path] = time.monotonic() + SHARED_WRITE_BACKOFF_SECONDS


def _clear_write_backoff(db_path: str) -> None:
    with _EVENT_LOCK:
        _WRITE_BACKOFF_UNTIL.pop(db_path, None)


def _build_event_row(
    *,
    event: str,
    reason: str,
    cache_key: str,
    duration_ms: int,
    size_bytes: int,
    touch_hit_key: str,
    namespace: str,
    now: Any,
) -> dict[str, Any]:
    return {
        "created_at": _iso(now),
        "event": str(event or "unknown")[:32],
        "reason": str(reason or "")[:120],
        "cache_key_short": _short_key(cache_key),
        "duration_ms": max(0, int(duration_ms or 0)),
        "size_bytes": max(0, int(size_bytes or 0)),
        "touch_hit_key": str(touch_hit_key or ""),
        "namespace": str(namespace or "news")[:64],
        "worker_id": worker_label(),
    }


def _write_event_rows(db_path: str, rows: list[dict[str, Any]]) -> bool:
    if not rows:
        return True
    try:
        conn = _connect_shared(db_path)
    except sqlite3.Error:
        _mark_write_failure(db_path)
        return False
    try:
        for row in rows:
            if row.get("touch_hit_key"):
                conn.execute(
                    "UPDATE query_embedding_cache SET hit_count = hit_count + 1,"
                    " last_hit_at = ? WHERE cache_key = ?",
                    (row["created_at"], row["touch_hit_key"]),
                )
            conn.execute(
                "INSERT INTO stage_cache_events"
                " (created_at, kind, event, reason, stage, cache_key_short, duration_ms,"
                "  size_bytes, worker_id, avoided_attempts, avoided_tokens, namespace)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    row["created_at"],
                    SHARED_EVENT_KIND,
                    row["event"],
                    row["reason"],
                    SHARED_EVENT_KIND,
                    row["cache_key_short"],
                    row["duration_ms"],
                    row["size_bytes"],
                    row["worker_id"],
                    0,
                    0,
                    row["namespace"],
                ),
            )
        conn.commit()
        _clear_write_backoff(db_path)
        return True
    except sqlite3.Error:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        _mark_write_failure(db_path)
        return False
    finally:
        try:
            conn.close()
        except sqlite3.Error:
            pass


def _queue_shared_event(
    db_path: str,
    *,
    event: str,
    reason: str = "",
    cache_key: str = "",
    duration_ms: int = 0,
    size_bytes: int = 0,
    touch_hit_key: str = "",
    namespace: str = "news",
    now: Any = None,
    force_flush: bool = False,
) -> None:
    """Buffer query-cache metric events; flush in batches with a fail-fast write.

    Hot search requests (local hits, coalesced waiters, shared hits) never block
    on a synchronous metric write: rows stay in a per-process buffer and are
    flushed on a size/interval threshold or when stats are read.  A write
    failure (locked/read-only DB) backs off for a few seconds instead of
    stalling every request on SQLite busy timeouts.
    """
    if not db_path:
        return
    row = _build_event_row(
        event=event, reason=reason, cache_key=cache_key, duration_ms=duration_ms,
        size_bytes=size_bytes, touch_hit_key=touch_hit_key, namespace=namespace, now=now,
    )
    rows_to_write: list[dict[str, Any]] = []
    now_mono = time.monotonic()
    with _EVENT_LOCK:
        if now_mono < _WRITE_BACKOFF_UNTIL.get(db_path, 0.0):
            return
        buf = _PENDING_EVENTS.setdefault(db_path, [])
        buf.append(row)
        if len(buf) > 500:
            del buf[: len(buf) - 500]
        last = _LAST_FLUSH.get(db_path, 0.0)
        if force_flush or len(buf) >= SHARED_EVENT_FLUSH_THRESHOLD or (
            now_mono - last >= SHARED_EVENT_FLUSH_INTERVAL_SECONDS
        ):
            rows_to_write = buf[:]
            _PENDING_EVENTS[db_path] = []
            _LAST_FLUSH[db_path] = now_mono
    if rows_to_write:
        if not _write_event_rows(db_path, rows_to_write):
            with _EVENT_LOCK:
                pending = _PENDING_EVENTS.setdefault(db_path, [])
                pending[:0] = rows_to_write + pending
                del pending[500:]


def flush_query_cache_events(db_path: Any = None, *, force: bool = True) -> int:
    """Flush buffered query cache metric events; returns rows written."""
    written = 0
    if db_path:
        paths = [str(db_path)]
    else:
        with _EVENT_LOCK:
            paths = list(_PENDING_EVENTS.keys())
    for path in paths:
        if not force and _write_backoff(path):
            continue
        with _EVENT_LOCK:
            rows = _PENDING_EVENTS.get(path, [])
            if not rows:
                continue
            _PENDING_EVENTS[path] = []
            _LAST_FLUSH[path] = time.monotonic()
        if _write_event_rows(path, rows):
            written += len(rows)
        else:
            with _EVENT_LOCK:
                pending = _PENDING_EVENTS.setdefault(path, [])
                pending[:0] = rows + pending
                del pending[500:]
    return written


def _record_shared_event(
    db_path: str,
    *,
    event: str,
    reason: str = "",
    cache_key: str = "",
    duration_ms: int = 0,
    size_bytes: int = 0,
    touch_hit_key: str = "",
    namespace: str = "news",
    now: Any = None,
    force_flush: bool = False,
) -> None:
    _queue_shared_event(
        db_path,
        event=event,
        reason=reason,
        cache_key=cache_key,
        duration_ms=duration_ms,
        size_bytes=size_bytes,
        touch_hit_key=touch_hit_key,
        namespace=namespace,
        now=now,
        force_flush=force_flush,
    )


def purge_query_cache(
    conn: sqlite3.Connection | None = None,
    *,
    db_path: Any = None,
    namespace: str | None = None,
    reason: str = "privacy_purge",
    reset_process: bool = True,
) -> dict[str, int]:
    """Privacy/namespace cleanup hook for shared query vectors + events.

    Deletes only derived vectors and hashed metric rows; never touches articles,
    user tables or stage results.  Safe to call from a deletion/privacy flow.
    """
    owns = False
    target = conn
    if target is None:
        if not db_path:
            return {"entries_deleted": 0, "events_deleted": 0}
        try:
            target = _connect_shared(db_path)
            owns = True
        except sqlite3.Error:
            return {"entries_deleted": 0, "events_deleted": 0}
    out = {"entries_deleted": 0, "events_deleted": 0}
    try:
        if namespace is None:
            out["entries_deleted"] = int(
                target.execute("DELETE FROM query_embedding_cache").rowcount
            )
            out["events_deleted"] = int(
                target.execute(
                    "DELETE FROM stage_cache_events WHERE kind = ?", (SHARED_EVENT_KIND,)
                ).rowcount
            )
        else:
            ns = str(namespace)
            out["entries_deleted"] = int(
                target.execute(
                    "DELETE FROM query_embedding_cache WHERE namespace = ?", (ns,)
                ).rowcount
            )
            out["events_deleted"] = int(
                target.execute(
                    "DELETE FROM stage_cache_events WHERE kind = ? AND namespace = ?",
                    (SHARED_EVENT_KIND, ns),
                ).rowcount
            )
        target.commit()
    except sqlite3.Error:
        try:
            target.rollback()
        except sqlite3.Error:
            pass
    finally:
        if owns:
            try:
                target.close()
            except sqlite3.Error:
                pass
    if reset_process:
        with _EVENT_LOCK:
            if namespace is None:
                _PENDING_EVENTS.clear()
            else:
                # Buffered events do not carry a per-row namespace key beyond the
                # stored row; drop all pending query events on privacy purge.
                _PENDING_EVENTS.clear()
        clear_all_query_caches()
    _ = reason
    return out


def _shared_store(
    db_path: str,
    *,
    cache_key: str,
    namespace: str,
    embedding_model: str,
    embed_model: str,
    preprocess_version: str,
    query_hash: str,
    embed_text_hash: str,
    vector: Any,
    ttl_seconds: float,
    max_entries: int,
    event: str = "",
    reason: str = "",
    duration_ms: int = 0,
    now: Any = None,
) -> bool:
    if _write_backoff(db_path):
        return False
    packed = _pack_vector(vector)
    if packed is None or ttl_seconds <= 0:
        return False
    blob, dim = packed
    current = _utc_now(now)
    stamp = _iso(current)
    expires_at = _iso(current + dt.timedelta(seconds=float(ttl_seconds)))
    size_bytes = len(blob) + len(str(cache_key)) + len(str(preprocess_version))
    try:
        conn = _connect_shared(db_path)
    except sqlite3.Error:
        _mark_write_failure(db_path)
        return False
    try:
        conn.execute(
            "INSERT INTO query_embedding_cache"
            " (cache_key, namespace, embedding_model, embed_model, preprocess_version,"
            "  query_hash, embed_text_hash, vector, dim, created_at, updated_at,"
            "  expires_at, last_hit_at, hit_count, size_bytes)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,NULL,0,?)"
            " ON CONFLICT(cache_key) DO UPDATE SET"
            "  namespace=excluded.namespace, embedding_model=excluded.embedding_model,"
            "  embed_model=excluded.embed_model, preprocess_version=excluded.preprocess_version,"
            "  query_hash=excluded.query_hash, embed_text_hash=excluded.embed_text_hash,"
            "  vector=excluded.vector, dim=excluded.dim, updated_at=excluded.updated_at,"
            "  expires_at=excluded.expires_at, size_bytes=excluded.size_bytes, hit_count=0",
            (
                cache_key,
                str(namespace or "news"),
                str(embedding_model or ""),
                str(embed_model or ""),
                str(preprocess_version or ""),
                query_hash,
                embed_text_hash,
                blob,
                dim,
                stamp,
                stamp,
                expires_at,
                size_bytes,
            ),
        )
        # Bounded table: expired first, then LRU beyond max_entries.
        conn.execute(
            "DELETE FROM query_embedding_cache WHERE expires_at <= ?", (stamp,)
        )
        if max_entries > 0:
            total = int(conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0])
            if total > max_entries:
                conn.execute(
                    "DELETE FROM query_embedding_cache WHERE cache_key IN ("
                    " SELECT cache_key FROM query_embedding_cache"
                    " ORDER BY COALESCE(last_hit_at, created_at) ASC, created_at ASC, cache_key ASC"
                    " LIMIT ?)",
                    (total - max_entries,),
                )
        if event:
            conn.execute(
                "INSERT INTO stage_cache_events"
                " (created_at, kind, event, reason, stage, cache_key_short, duration_ms,"
                "  size_bytes, worker_id, avoided_attempts, avoided_tokens, namespace)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    stamp,
                    SHARED_EVENT_KIND,
                    str(event)[:32],
                    str(reason or "")[:120],
                    SHARED_EVENT_KIND,
                    _short_key(cache_key),
                    max(0, int(duration_ms or 0)),
                    size_bytes,
                    worker_label(),
                    0,
                    0,
                    str(namespace or "news")[:64],
                ),
            )
        conn.commit()
        _clear_write_backoff(db_path)
        return True
    except sqlite3.Error:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        _mark_write_failure(db_path)
        return False
    finally:
        try:
            conn.close()
        except sqlite3.Error:
            pass


def _safe_rows(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
    try:
        return list(conn.execute(sql, params).fetchall())
    except sqlite3.Error:
        return []


def _shared_stats(conn: sqlite3.Connection, *, hours: int = 24, now: Any = None) -> dict[str, Any]:
    current = _utc_now(now)
    since = _iso(current - dt.timedelta(hours=int(hours))) if hours and int(hours) > 0 else ""
    rows = _safe_rows(
        conn,
        "SELECT expires_at, hit_count, size_bytes FROM query_embedding_cache",
    )
    entries = len(rows)
    active = expired = total_size = hits_total = 0
    for row in rows:
        total_size += int(row["size_bytes"] or 0)
        hits_total += int(row["hit_count"] or 0)
        exp = analysis_contract.parse_utc(row["expires_at"])
        if exp is not None and exp <= current:
            expired += 1
        else:
            active += 1
    event_rows = _safe_rows(
        conn,
        "SELECT event, reason, worker_id, duration_ms FROM stage_cache_events"
        " WHERE kind = ?" + (" AND created_at >= ?" if since else ""),
        (SHARED_EVENT_KIND, *( [since] if since else [] )),
    )
    by_event: dict[str, int] = {}
    by_reason: dict[str, int] = {}
    workers: dict[str, dict[str, Any]] = {}
    latencies: list[int] = []
    shared_hits = shared_misses = local_hits = coalesced = computed = 0
    for row in event_rows:
        event = str(row["event"] or "")
        reason = str(row["reason"] or "")
        worker = str(row["worker_id"] or "unknown")
        by_event[event] = by_event.get(event, 0) + 1
        if reason:
            by_reason[reason] = by_reason.get(reason, 0) + 1
        bucket = workers.setdefault(
            worker,
            {
                "shared_hits": 0, "shared_misses": 0, "local_hits": 0,
                "coalesced": 0, "lookups": 0, "hit_rate": 0.0,
            },
        )
        if event == "hit" and reason == "shared_cache":
            shared_hits += 1
            bucket["shared_hits"] += 1
            latencies.append(int(row["duration_ms"] or 0))
        elif event == "miss":
            shared_misses += 1
            bucket["shared_misses"] += 1
            if reason in ("computed", "shared_expired", "shared_corrupt"):
                computed += 1
        elif event == "local_hit":
            local_hits += 1
            bucket["local_hits"] += 1
        elif event == "coalesced":
            coalesced += 1
            bucket["coalesced"] += 1
    for bucket in workers.values():
        bucket["lookups"] = bucket["shared_hits"] + bucket["shared_misses"]
        bucket["hit_rate"] = (
            round(bucket["shared_hits"] / bucket["lookups"], 4) if bucket["lookups"] else 0.0
        )
    shared_lookups = shared_hits + shared_misses
    logical_hits = shared_hits + local_hits
    logical_requests = logical_hits + shared_misses + coalesced
    ordered = sorted(float(v) for v in latencies)

    def _pct(p: float) -> float | None:
        if not ordered:
            return None
        pos = (len(ordered) - 1) * p
        lo = int(pos)
        hi = min(len(ordered) - 1, lo + 1)
        return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo), 3)

    return {
        "available": True,
        "entries": {
            "total": entries,
            "active": active,
            "expired": expired,
            "size_bytes": total_size,
            "hits_total": hits_total,
        },
        "lookups": shared_lookups,
        "hits": shared_hits,
        "misses": shared_misses,
        "hit_rate": round(shared_hits / shared_lookups, 4) if shared_lookups else 0.0,
        "shared_hits": shared_hits,
        "shared_misses": shared_misses,
        "shared_hit_rate": round(shared_hits / shared_lookups, 4) if shared_lookups else 0.0,
        "local_hits": local_hits,
        "coalesced": coalesced,
        "computed": computed,
        "logical_hits": logical_hits,
        "logical_requests": logical_requests,
        "logical_hit_rate": (
            round(logical_hits / logical_requests, 4) if logical_requests else 0.0
        ),
        "events": {
            "total": len(event_rows),
            "by_event": by_event,
            "by_reason": by_reason,
            "hit_latency_ms": {
                "count": len(latencies),
                "mean": round(sum(latencies) / len(latencies), 3) if latencies else None,
                "p50": _pct(0.50),
                "p95": _pct(0.95),
                "max": max(latencies) if latencies else None,
            },
        },
        "workers": workers,
        "worker_count": len(workers),
        "window": {"hours": hours, "since": since or None, "until": _iso(current)},
        "definitions": {
            "shared_hit_rate": "shared_cache hits / (shared hits + shared misses)",
            "logical_hit_rate": "(shared hits + process-local hits) / (shared hits + local hits + shared misses + coalesced)",
            "hit_latency_ms": "shared-layer lookup duration for true shared_cache hits only",
        },
    }


def _conn_main_path(conn: Any) -> str:
    try:
        rows = conn.execute("PRAGMA database_list").fetchall()
        for row in rows:
            try:
                name, path = row[1], row[2]
            except (IndexError, TypeError):
                name, path = row["name"], row["file"]
            if str(name) == "main" and path:
                return str(path)
    except Exception:
        pass
    return ""


def query_cache_stats(
    *,
    conn: Any = None,
    db_path: Any = None,
    hours: int = 24,
    now: Any = None,
    flush: bool = True,
) -> dict[str, Any]:
    out = _local_query_cache_stats()
    shared_conn = conn
    owns_conn = False
    target_path = str(db_path) if db_path else _conn_main_path(conn) if conn is not None else ""
    if flush and target_path:
        try:
            flush_query_cache_events(target_path, force=True)
        except Exception:
            pass
    if shared_conn is None and target_path:
        try:
            shared_conn = _connect_shared(target_path, readonly=True)
            owns_conn = True
        except sqlite3.Error:
            shared_conn = None
    if shared_conn is None:
        return out
    try:
        shared = _shared_stats(shared_conn, hours=hours, now=now)
    except sqlite3.Error:
        shared = {"available": False}
    finally:
        if owns_conn:
            try:
                shared_conn.close()
            except sqlite3.Error:
                pass
    out["shared"] = shared
    out["cross_worker"] = {
        "worker_count": shared.get("worker_count", 0),
        "shared_hits": shared.get("shared_hits", 0),
        "shared_misses": shared.get("shared_misses", 0),
        "shared_hit_rate": shared.get("shared_hit_rate", 0.0),
        "logical_hit_rate": shared.get("logical_hit_rate", 0.0),
        "local_hits": shared.get("local_hits", 0),
        "coalesced": shared.get("coalesced", 0),
        "hits": shared.get("shared_hits", 0),
        "misses": shared.get("shared_misses", 0),
        "hit_rate": shared.get("shared_hit_rate", 0.0),
        "workers": shared.get("workers", {}),
    }
    return out


def embed_query_vector(
    runtime: Any,
    *,
    embedding_model: str,
    raw_query: str,
    cache_enabled: bool = True,
    ttl_seconds: float | None = None,
    max_entries: int | None = None,
    preprocess_version: str | None = None,
    settings: Any = None,
    shared_conn: Any = None,
    namespace: str = "news",
) -> list[float]:
    """Embed one query through the per-runtime cache and optional shared SQLite cache.

    Metrics distinguish true shared hits, process-local hits, single-flight
    coalesced waiters and shared misses.  Hot-path metric writes are buffered;
    only a cache miss writes the shared vector row (fail-fast, bounded timeout).
    """
    if not cache_enabled or runtime is None:
        vector = runtime.embed_texts([raw_query])[0]
        return [float(v) for v in vector]
    if settings is not None:
        if ttl_seconds is None:
            ttl_seconds = float(
                getattr(settings, "query_embed_cache_ttl_seconds", DEFAULT_QUERY_CACHE_TTL_SECONDS)
            )
        if max_entries is None:
            max_entries = int(
                getattr(settings, "query_embed_cache_max_entries", DEFAULT_QUERY_CACHE_MAX_ENTRIES)
            )
        if preprocess_version is None:
            preprocess_version = str(
                getattr(settings, "query_embed_preprocess_version", "") or ""
            ) or None
    cache = get_query_cache(
        runtime,
        max_entries=max_entries,
        ttl_seconds=ttl_seconds,
        preprocess_version=preprocess_version,
    )
    embed_model = str(getattr(runtime, "embed_model", "") or "")
    version = preprocess_version or cache.preprocess_version
    ttl = cache.ttl_seconds
    max_entries_eff = cache.max_entries
    model_key = str(embedding_model or "")
    ns = str(namespace or "news")
    hash_key = str(getattr(settings, "query_embed_cache_hash_key", "") or "") if settings is not None else ""
    cache_key = query_embedding_cache_key(
        model=model_key,
        query=raw_query,
        preprocess_version=version,
        embed_model=embed_model,
        embed_text=raw_query,
        namespace=ns,
        hash_key=hash_key,
    )
    shared_db = _shared_db_path(settings) if cache_enabled else ""
    shared_enabled = bool(shared_db and ttl > 0)
    shared_now = _utc_now()
    started = time.monotonic()
    outcome: dict[str, Any] = {
        "shared_status": "",
        "shared_lookup_ms": 0,
        "computed": False,
        "ran": False,
        "stored_event": False,
    }

    def _shared_lookup_conn() -> tuple[str, list[float] | None]:
        if not shared_enabled:
            return "disabled", None
        started_lookup = time.monotonic()
        try:
            if shared_conn is not None:
                return _shared_lookup(shared_conn, cache_key, now=shared_now)
            try:
                ro = _connect_shared(shared_db, readonly=True)
            except sqlite3.Error:
                return "unavailable", None
            try:
                return _shared_lookup(ro, cache_key, now=shared_now)
            finally:
                try:
                    ro.close()
                except sqlite3.Error:
                    pass
        finally:
            outcome["shared_lookup_ms"] = int(
                max(0.0, (time.monotonic() - started_lookup) * 1000)
            )

    def _compute(_normalized_query: str) -> Any:
        outcome["ran"] = True
        status = "disabled"
        if shared_enabled:
            status, shared_vec = _shared_lookup_conn()
            outcome["shared_status"] = status
            if status == "hit" and shared_vec is not None:
                return shared_vec
        # Keep the actual embedding input identical to the legacy/raw query
        # (preprocessing only canonicalizes the cache key), so cache on/off and
        # full-width/whitespace queries preserve the old retrieval order.
        vectors = runtime.embed_texts([raw_query])
        if not vectors:
            raise ValueError("embedding runtime returned no query vector")
        vec = vectors[0]
        outcome["computed"] = True
        if shared_enabled and _valid_vector(vec) is not None:
            miss_reason = (
                f"shared_{status}"
                if status not in ("", "disabled", "miss", "unavailable")
                else "computed"
            )
            outcome["stored_event"] = _shared_store(
                shared_db,
                cache_key=cache_key,
                namespace=ns,
                embedding_model=model_key,
                embed_model=embed_model,
                preprocess_version=version,
                query_hash=_query_text_hash(
                    normalize_query(raw_query), namespace=ns, hash_key=hash_key
                ),
                embed_text_hash=_query_text_hash(
                    str(raw_query), namespace=ns, hash_key=hash_key
                ),
                vector=vec,
                ttl_seconds=ttl,
                max_entries=max_entries_eff,
                event="miss",
                reason=miss_reason,
                duration_ms=int(outcome["shared_lookup_ms"]),
                now=shared_now,
            )
        return vec

    with cache._cond:
        entry = cache._entries.get(cache_key)
        pre_hit = bool(
            entry is not None
            and (entry.expires_at is None or entry.expires_at > cache._clock())
        )
    try:
        result = cache.get_or_compute(
            model=model_key,
            query=raw_query,
            compute=_compute,
            preprocess_version=version,
            embed_model=embed_model,
            key_embed_text=raw_query,
            namespace=ns,
            hash_key=hash_key,
        )
    except BaseException:
        if shared_enabled and outcome.get("ran"):
            status = str(outcome.get("shared_status") or "")
            if status != "hit":
                if not outcome.get("stored_event"):
                    _queue_shared_event(
                        shared_db,
                        event="miss",
                        reason="compute_failed",
                        cache_key=cache_key,
                        duration_ms=int(outcome["shared_lookup_ms"]),
                        namespace=ns,
                        now=shared_now,
                    )
        raise
    if shared_enabled:
        if outcome["computed"]:
            if not outcome.get("stored_event"):
                status = str(outcome.get("shared_status") or "")
                reason = (
                    f"shared_{status}"
                    if status not in ("", "disabled", "miss", "unavailable")
                    else "computed"
                )
                _queue_shared_event(
                    shared_db,
                    event="miss",
                    reason=reason,
                    cache_key=cache_key,
                    duration_ms=int(outcome["shared_lookup_ms"]),
                    namespace=ns,
                    now=shared_now,
                )
        elif outcome.get("ran") and outcome["shared_status"] == "hit":
            _queue_shared_event(
                shared_db,
                event="hit",
                reason="shared_cache",
                cache_key=cache_key,
                duration_ms=int(outcome["shared_lookup_ms"]),
                touch_hit_key=cache_key,
                namespace=ns,
                now=shared_now,
            )
        elif pre_hit:
            _queue_shared_event(
                shared_db,
                event="local_hit",
                reason="process_cache",
                cache_key=cache_key,
                duration_ms=int(max(0.0, (time.monotonic() - started) * 1000)),
                namespace=ns,
                now=shared_now,
            )
        elif not outcome.get("ran"):
            _queue_shared_event(
                shared_db,
                event="coalesced",
                reason="single_flight",
                cache_key=cache_key,
                duration_ms=int(max(0.0, (time.monotonic() - started) * 1000)),
                namespace=ns,
                now=shared_now,
            )
    return result
