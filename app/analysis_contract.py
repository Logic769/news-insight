"""WP3 cross-service analysis input contract helpers (pure stdlib).

Mirrors `E:\\news\\analysis_contract.py` for `news-analysis-input-v1` without
importing the crawler repository. Used by ingest validation, stage key
construction, reconciliation and freshness reporting.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

HASH_VERSION = "news-analysis-input-v1"
PAYLOAD_VERSION = 1
DEFAULT_NAMESPACE = "news"
NAMESPACE_ENV = "NEWS_NAMESPACE"
_NAMESPACE_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def canonical_json(payload: Any) -> str:
    """Deterministic JSON used by the analysis hash and per-part hashes."""
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_prefixed(material: str) -> str:
    return "sha256:" + hashlib.sha256(material.encode("utf-8")).hexdigest()


def is_sha256_prefixed(value: Any) -> bool:
    return isinstance(value, str) and bool(_SHA256_RE.match(value))


def validate_namespace(value: str | None) -> str:
    raw = str(value or "").strip()
    if not raw:
        raw = DEFAULT_NAMESPACE
    if not _NAMESPACE_RE.match(raw):
        raise ValueError(
            "namespace 只能包含字母、数字、下划线、点与短横线，长度 1-64"
        )
    return raw


def configured_namespace() -> str:
    return validate_namespace(os.getenv(NAMESPACE_ENV, DEFAULT_NAMESPACE))


def format_utc(value: dt.datetime | None = None) -> str:
    """Format an aware datetime as RFC3339 UTC with millisecond precision."""
    current = value or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    current = current.astimezone(dt.timezone.utc)
    return current.strftime("%Y-%m-%dT%H:%M:%S.") + f"{current.microsecond // 1000:03d}Z"


def parse_utc(value: Any, *, naive_utc: bool = True) -> dt.datetime | None:
    """Parse RFC3339 / SQL wall-clock timestamps to aware UTC (None when invalid)."""
    raw = str(value or "").strip()
    if not raw:
        return None
    candidate = raw
    if candidate.endswith("Z"):
        candidate = candidate[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(candidate)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
            try:
                parsed = dt.datetime.strptime(raw, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if parsed.tzinfo is None:
        if not naive_utc:
            return None
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def resolve_timezone(name: str | None) -> dt.tzinfo | None:
    """Resolve an IANA/legacy timezone without requiring tzdata on Windows.

    UTC and common China/Asia zones have fixed-offset fallbacks; unknown names
    return None so callers can fail closed with a clear error or mark missing.
    """
    raw = str(name or "").strip()
    if raw.upper() in ("UTC", "Z", "GMT", "ETC/UTC"):
        return dt.timezone.utc
    try:
        return ZoneInfo(raw)
    except (ZoneInfoNotFoundError, ValueError):
        fixed = {
            "Asia/Shanghai": 8,
            "Asia/Chongqing": 8,
            "Asia/Hong_Kong": 8,
            "Asia/Taipei": 8,
            "Asia/Tokyo": 9,
            "Asia/Seoul": 9,
            "Asia/Singapore": 8,
        }
        if raw in fixed:
            return dt.timezone(dt.timedelta(hours=fixed[raw]), raw)
        return None


def parse_local_utc(value: Any, tz_name: str | None) -> dt.datetime | None:
    """Parse a crawler wall-clock timestamp in crawler timezone to aware UTC."""
    raw = str(value or "").strip()
    if not raw:
        return None
    tz = resolve_timezone(tz_name)
    if tz is None:
        return None
    candidate = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed = dt.datetime.fromisoformat(candidate)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
            try:
                parsed = dt.datetime.strptime(raw, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz)
    return parsed.astimezone(dt.timezone.utc)


def effective_title(title: Any, list_title: Any) -> str:
    return str(title or list_title or "")


def effective_body(content: Any, raw_content: Any) -> str:
    raw = "" if raw_content is None else str(raw_content)
    if raw != "":
        return raw
    return "" if content is None else str(content)


def analysis_input_parts(
    *,
    source: Any,
    title: Any,
    list_title: Any,
    content: Any,
    raw_content: Any,
    publish_time: Any,
    publish_time_utc: Any,
) -> dict[str, str]:
    """Return per-group input hashes (no plaintext title/body is stored)."""
    head = effective_title(title, list_title)
    body = effective_body(content, raw_content)
    published = str(publish_time or "")
    published_utc = str(publish_time_utc or "")
    return {
        "title": sha256_prefixed(canonical_json({"title": head})),
        "body": sha256_prefixed(canonical_json({"body": body})),
        "published_at": sha256_prefixed(
            canonical_json(
                {"published_at": published, "published_at_utc": published_utc}
            )
        ),
        "source": sha256_prefixed(canonical_json({"source": str(source or "")})),
    }


def compute_analysis_snapshot(
    *,
    namespace: str | None,
    source: Any,
    title: Any,
    list_title: Any,
    content: Any,
    raw_content: Any,
    publish_time: Any,
    publish_time_utc: Any,
) -> dict[str, Any]:
    """Compute the news-analysis-input-v1 hash and input parts."""
    ns = validate_namespace(namespace)
    head = effective_title(title, list_title)
    body = effective_body(content, raw_content)
    payload = {
        "v": 1,
        "namespace": ns,
        "source": str(source or ""),
        "title": head,
        "body": body,
        "published_at": str(publish_time or ""),
        "published_at_utc": str(publish_time_utc or ""),
    }
    content_hash = sha256_prefixed(canonical_json(payload))
    parts = analysis_input_parts(
        source=source,
        title=title,
        list_title=list_title,
        content=content,
        raw_content=raw_content,
        publish_time=publish_time,
        publish_time_utc=publish_time_utc,
    )
    return {
        "content_hash": content_hash,
        "hash_version": HASH_VERSION,
        "input_parts": parts,
    }


def stage_key_for(
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    stage: str,
    stage_version: str,
) -> str:
    material = "\x1f".join(
        ["v1", namespace, article_id, content_hash, hash_version, stage, stage_version]
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()
