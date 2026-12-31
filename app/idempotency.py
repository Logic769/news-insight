"""Idempotency-Key 支持：按 (actor, method, route, key_hash) 缓存成功响应。

设计要点（WP9 契约 v2）：
- 只存 key/请求体 hash 与可重放响应体，不存原始 key、请求体、临时密码明文；
- TTL 默认 24h（IDEMPOTENCY_TTL_SECONDS 可调），过期记录可被清理或按未命中处理；
- 查找/写入必须在业务同一事务内（调用方负责 BEGIN IMMEDIATE/commit/rollback），
  避免「业务已提交但幂等键没落库」导致重复执行；
- 同 key 不同请求体返回 409 idempotency_key_conflict，不执行第二次业务写；
- 跨用户/跨路由隔离由 actor_key + method + route 主键保证。
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from starlette.responses import JSONResponse

from app import analysis_contract, wire

_IDEMPOTENCY_KEY_RE = re.compile(r"^[\x21-\x7e]{8,128}$")


@dataclass(frozen=True)
class IdempotencyContext:
    actor_key: str
    method: str
    route: str
    key_hash: str
    request_hash: str
    ttl_seconds: int


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _now_iso(value: datetime | None = None) -> str:
    return analysis_contract.format_utc(value or _now())


def canonical_json(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def payload_hash(payload: Any) -> str:
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def key_hash(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def validate_key(raw: str | None) -> str | None:
    if raw is None:
        return None
    if not _IDEMPOTENCY_KEY_RE.match(raw):
        raise wire.http_error(
            400,
            "Idempotency-Key 必须是 8-128 位可见 ASCII 字符",
            code="bad_request",
            retryable=False,
        )
    return raw


def actor_key(request: Any, settings: Any) -> str:
    kind = getattr(getattr(request, "state", None), "auth_kind", "anonymous")
    if kind == "user":
        user = getattr(request.state, "user", None) or {}
        return f"u:{user.get('id')}"
    if kind == "api_key":
        api_key = getattr(settings, "api_key", "") or ""
        digest = hashlib.sha256(api_key.encode("utf-8")).hexdigest() if api_key else "service"
        return f"key:{digest}"
    return "anon"


def build_context(
    request: Any,
    settings: Any,
    *,
    route: str,
    payload: Any = None,
) -> IdempotencyContext | None:
    key = validate_key(request.headers.get("idempotency-key"))
    if key is None:
        return None
    return IdempotencyContext(
        actor_key=actor_key(request, settings),
        method=str(request.method).upper(),
        route=route,
        key_hash=key_hash(key),
        request_hash=payload_hash(payload if payload is not None else {}),
        ttl_seconds=max(1, int(getattr(settings, "idempotency_ttl_seconds", 86400))),
    )


def lookup(
    conn: sqlite3.Connection,
    ctx: IdempotencyContext,
    *,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """在同一事务内查幂等记录；过期视为未命中并删除旧行。"""
    current = now or _now()
    now_text = _now_iso(current)
    row = conn.execute(
        "SELECT request_hash, status_code, response_json, response_headers_json, expires_at"
        " FROM idempotency_keys"
        " WHERE actor_key = ? AND method = ? AND route = ? AND key_hash = ?",
        (ctx.actor_key, ctx.method, ctx.route, ctx.key_hash),
    ).fetchone()
    if row is None:
        return None
    if str(row["expires_at"]) <= now_text:
        conn.execute(
            "DELETE FROM idempotency_keys"
            " WHERE actor_key = ? AND method = ? AND route = ? AND key_hash = ?",
            (ctx.actor_key, ctx.method, ctx.route, ctx.key_hash),
        )
        return None
    if str(row["request_hash"]) != ctx.request_hash:
        raise wire.http_error(
            409,
            "幂等键已用于不同的请求",
            code="idempotency_key_conflict",
            retryable=False,
        )
    try:
        body = json.loads(row["response_json"])
        headers = json.loads(row["response_headers_json"]) if row["response_headers_json"] else {}
    except (TypeError, ValueError):
        body = None
        headers = {}
    if not isinstance(body, dict):
        # 损坏缓存按未命中处理，避免永久卡死同一 key。
        conn.execute(
            "DELETE FROM idempotency_keys"
            " WHERE actor_key = ? AND method = ? AND route = ? AND key_hash = ?",
            (ctx.actor_key, ctx.method, ctx.route, ctx.key_hash),
        )
        return None
    return {
        "status_code": int(row["status_code"]),
        "body": body,
        "headers": headers if isinstance(headers, dict) else {},
        "expires_at": str(row["expires_at"]),
    }


def store(
    conn: sqlite3.Connection,
    ctx: IdempotencyContext,
    *,
    status_code: int,
    body: dict[str, Any],
    headers: Mapping[str, str] | None = None,
    now: datetime | None = None,
) -> None:
    """在同一事务内写入成功响应（调用方负责 commit/rollback）。"""
    current = now or _now()
    created_at = _now_iso(current)
    expires_at = _now_iso(current + timedelta(seconds=ctx.ttl_seconds))
    header_whitelist = {
        str(k): str(v)
        for k, v in (headers or {}).items()
        if str(k).lower() in {"content-type"}
    }
    conn.execute(
        "INSERT INTO idempotency_keys"
        " (actor_key, method, route, key_hash, request_hash, status_code,"
        "  response_json, response_headers_json, created_at, expires_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)"
        " ON CONFLICT(actor_key, method, route, key_hash) DO UPDATE SET"
        "  request_hash = excluded.request_hash,"
        "  status_code = excluded.status_code,"
        "  response_json = excluded.response_json,"
        "  response_headers_json = excluded.response_headers_json,"
        "  created_at = excluded.created_at,"
        "  expires_at = excluded.expires_at",
        (
            ctx.actor_key,
            ctx.method,
            ctx.route,
            ctx.key_hash,
            ctx.request_hash,
            int(status_code),
            json.dumps(body, ensure_ascii=False, separators=(",", ":")),
            json.dumps(header_whitelist, ensure_ascii=False) if header_whitelist else None,
            created_at,
            expires_at,
        ),
    )


def replay_response(
    record: dict[str, Any],
    *,
    mark_replay_in_data: bool = False,
    extra_headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    body = copy.deepcopy(record.get("body") or {})
    if mark_replay_in_data and isinstance(body, dict) and isinstance(body.get("data"), dict):
        body["data"]["idempotent_replay"] = True
    headers = {"Idempotent-Replayed": "true"}
    stored_headers = record.get("headers")
    if isinstance(stored_headers, dict):
        for key, value in stored_headers.items():
            if str(key).lower() == "content-type":
                continue
            headers[str(key)] = str(value)
    if extra_headers:
        headers.update({str(k): str(v) for k, v in extra_headers.items()})
    return JSONResponse(
        status_code=int(record.get("status_code") or 200),
        content=body,
        headers=headers,
    )


def cleanup_expired(conn: sqlite3.Connection, *, now: datetime | None = None) -> int:
    current = now or _now()
    cur = conn.execute(
        "DELETE FROM idempotency_keys WHERE expires_at <= ?", (_now_iso(current),)
    )
    return int(cur.rowcount or 0)
