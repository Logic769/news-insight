"""HTTP surface for news-insight.

Kept deliberately small: trigger an analysis batch, read results back, and
query extracted facts (the "project application deadline" example).
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
import logging
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from app import (
    __version__,
    accounts,
    analysis_contract,
    auth,
    backfill_embeddings,
    batch_api,
    checklist_service,
    db,
    idempotency,
    namespace_guard,
    recommend,
    search_semantic,
    telemetry,
    wire,
)
from app import ingest as ingest_mod
from app import readiness as readiness_mod
from app.extraction import load_schemas
from app.jobs import (  # noqa: F401 - ANALYZE_LOCK re-exported for callers/tests
    ANALYZE_LOCK,
    JobManager,
    JobQueueFull,
    format_job_time,
    job_recovery_view,
    normalize_job_times,
)
from app.llm import LLMPauseError
from app.lockfile import ProcessFileLock
from app.model_runtime import build_model_runtime, set_active_runtime
from app.news_client import NewsClient, UpstreamError, sanitize_upstream_reason
from app.pipeline import analyze_batch, connect
from app.prune import prune
from app.settings import Settings, load_settings, validate_production_settings
from app.tagging import load_categories, load_industries, load_vocab

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
LOG = logging.getLogger("news_insight.main")

_OPEN_PATHS = ("/health", "/docs", "/redoc", "/openapi.json")
_MUST_CHANGE_ALLOWED = {"/v1/auth/me", "/v1/auth/password", "/v1/auth/logout"}
LOGIN_MAX_ATTEMPTS = 5
LOGIN_LOCK_MINUTES = 15
LOGIN_MAX_FAILURES_PER_IP = 30
LOGIN_MAX_FAILURES_PER_IP_TOTAL = 120
# 相关度排序要在 Python 里用用户画像算完再切页，因此只能对固定候选池排序。
# 超过这个窗口必须显式报错，不能像以前那样返回空页却仍报真实 total。
RELEVANCE_CANDIDATE_LIMIT = 2000
_VALUE_BANDS = ("high", "medium", "low")


@lru_cache(maxsize=16)
def _trusted_proxy_networks(
    entries: tuple[str, ...],
) -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
    """Parse explicit trusted proxy IP/CIDR entries; ignore malformed ones."""
    networks: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for raw in entries or ():
        text = str(raw).strip()
        if not text:
            continue
        try:
            networks.append(ipaddress.ip_network(text, strict=False))
        except ValueError:
            LOG.warning("忽略非法可信代理配置项（应为 IP 或 CIDR）")
    return tuple(networks)


def _normalize_client_ip(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.startswith("[") and "]" in text:
        text = text[1 : text.find("]")]
    elif text.count(":") == 1 and "." in text:
        host, port = text.rsplit(":", 1)
        if port.isdigit():
            text = host
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return None
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return str(address.ipv4_mapped)
    return address.compressed


def _ip_is_trusted(ip: str, networks: tuple[Any, ...]) -> bool:
    try:
        address = ipaddress.ip_address(ip)
    except ValueError:
        return False
    return any(address in network for network in networks)


def _parse_forwarded_ips(header: str) -> list[str] | None:
    """Parse an X-Forwarded-For chain; return None when any entry is malformed."""
    result: list[str] = []
    for raw in header.split(","):
        token = raw.strip()
        if not token:
            continue
        normalized = _normalize_client_ip(token)
        if normalized is None:
            return None
        result.append(normalized)
    return result


def _resolve_client_ip(peer: str, headers: Any, trusted_entries: tuple[str, ...]) -> str:
    """Resolve the real client IP only when the socket peer is a trusted proxy.

    Default (empty allow-list) trusts request.client.host only. For a trusted
    peer, X-Forwarded-For is walked right-to-left skipping trusted proxies so a
    client-supplied left-hand entry cannot spoof its address; X-Real-IP is a
    fallback when the forwarded chain is absent/malformed.
    """
    peer_norm = _normalize_client_ip(peer)
    peer_key = peer_norm or str(peer or "")
    networks = _trusted_proxy_networks(tuple(trusted_entries or ()))
    if not peer_norm or not networks or not _ip_is_trusted(peer_norm, networks):
        return peer_key
    try:
        forwarded = headers.get("x-forwarded-for") if headers is not None else None
    except Exception:
        forwarded = None
    if forwarded:
        chain = _parse_forwarded_ips(str(forwarded))
        if chain:
            for candidate in reversed(chain):
                if _ip_is_trusted(candidate, networks):
                    continue
                return candidate
            return chain[0]
    try:
        real_ip = headers.get("x-real-ip") if headers is not None else None
    except Exception:
        real_ip = None
    if real_ip:
        normalized = _normalize_client_ip(str(real_ip))
        if normalized:
            return normalized
    return peer_key


def _sanitize_validation_details(errors: Any) -> list[dict[str, Any]]:
    """Whitelist Pydantic errors to loc/type/msg and hide sensitive field values."""
    details: list[dict[str, Any]] = []
    for item in errors or ():
        if not isinstance(item, dict):
            continue
        raw_loc = item.get("loc") or ()
        loc_items = list(raw_loc) if isinstance(raw_loc, (list, tuple)) else [raw_loc]
        sensitive = False
        loc: list[str] = []
        for part in loc_items:
            name = str(part)
            if telemetry.is_sensitive_field_name(name):
                sensitive = True
                loc.append("<redacted>")
            else:
                loc.append(name)
        raw_type = telemetry.redact_text(item.get("type") or "value_error", max_chars=64)
        if sensitive:
            msg = "敏感字段校验失败"
        else:
            msg = telemetry.redact_text(item.get("msg") or "", max_chars=300)
            raw_input = item.get("input")
            if isinstance(raw_input, (str, int, float)) and not isinstance(raw_input, bool):
                token = str(raw_input)
                if len(token) >= 3 and token in msg:
                    msg = msg.replace(token, "<redacted>")
        details.append({"loc": loc, "type": raw_type, "msg": msg})
    return details

class _BodyLimitExceeded(Exception):
    pass


class _BodyLimitMiddleware:
    """ASGI 层请求体上限：解析前累计字节，超限直接回 413 统一错误体。

    同时检查 Content-Length（快速拒绝）与 chunked 流式 body。超限响应在
    ASGI 层直接发出并丢弃下游后续输出，避免 FastAPI body 解析把异常映射成
    400/500，也避免 ingest 异步流把异常包成 ExceptionGroup。
    """

    def __init__(self, app: Any, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = max_bytes

    @staticmethod
    async def _send_413(send: Any) -> None:
        body = json.dumps(
            {"error": {"code": 413, "message": "请求体过大"}}, ensure_ascii=False
        ).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 413,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        limit = self.max_bytes
        for key, value in scope.get("headers") or []:
            if key.lower() == b"content-length":
                try:
                    if int(value.decode("latin-1").strip()) > limit:
                        await self._send_413(send)
                        return
                except ValueError:
                    pass
                break
        rejected = False
        received = 0

        async def limited_receive() -> Any:
            nonlocal received, rejected
            message = await receive()
            if message.get("type") == "http.request":
                received += len(message.get("body") or b"")
                if received > limit and not rejected:
                    rejected = True
                    await self._send_413(send)
                    raise _BodyLimitExceeded()
            return message

        async def guarded_send(message: Any) -> None:
            # 已判定超限后，下游被中止前可能尝试写自己的错误/响应，全部丢弃。
            if rejected:
                return
            await send(message)

        try:
            await self.app(scope, limited_receive, guarded_send)
        except _BodyLimitExceeded:
            return
        except BaseException:
            if rejected:
                return
            raise




def _llm_pause_http(exc: LLMPauseError) -> HTTPException:
    reason = str(getattr(exc, "reason", "") or "")
    if not reason or not all(ch.isalnum() or ch == "_" for ch in reason):
        reason = ""
    if getattr(exc, "status", "") == "budget_rejected" or reason.startswith("budget_"):
        detail = "LLM 预算保护已阻止请求" + (f"（{reason}）" if reason else "")
    else:
        detail = "LLM 供应商熔断已开启，已阻止请求"
    return wire.http_error(
        503,
        detail,
        code="llm_paused",
        retryable=True,
        retry_after_seconds=60,
    )


def _safe_job(job: dict | None, settings: Settings) -> dict | None:
    if not isinstance(job, dict):
        return job
    job = normalize_job_times(job)
    recovery = job_recovery_view(job, settings)
    out = {**job, "recovery": recovery}
    if out.get("error"):
        out["error"] = telemetry.sanitize_stored_error(out["error"], settings)
    return out


def _validate_value_band(value: str | None) -> str | None:
    if value is None:
        return None
    band = value.strip().lower()
    if not band:
        return None
    if band not in _VALUE_BANDS:
        raise HTTPException(
            status_code=422, detail=f"未知价值档位: {value}（可选 high / medium / low）"
        )
    return band


def _shape_search_result(result: dict, *, value_active: bool) -> None:
    """搜索 groups[].items 按激活口径整形；不动 item.relevance（查询匹配分）。"""
    for group in result.get("groups") or []:
        if isinstance(group, dict):
            items = group.get("items")
            if isinstance(items, list):
                db.shape_value_rows(items, value_active=value_active)


def _split_multi(
    values: list[str] | None, *, empty_returns_none: bool = True
) -> list[str] | None:
    """把多值查询参数（?source=、?category=）归一成「去重、去空、支持逗号分隔」的列表。

    三类输入必须区分开，否则前端换个写法就静默查错：

    - ?source=a,b 原先整串被当成一个叫 "a,b" 的站点名，IN (...) 永不命中，
      静默返回 0 条。前端把多选值 join 起来传是很自然的写法，必须拆开。
    - ?source=（空串）是「清空多选」残留的空参数，一律当没传：否则用户清空筛选后
      看到的是「无结果」而不是全部数据。
    - 空片段（"a,,b"）同样忽略，与前者同一套规则：空值 = 不参与筛选。

    全部片段都为空时默认返回 None（不筛）。这与库层 sources=[]（筛完什么都不剩，
    返回空集）是两种语义：[] 只能由代码显式传入，HTTP 层永远不会产生它。

    /v1/articles 的 category/industry 需要保留「空串=筛一个不存在的值」的既有
    语义（见 test_empty_category_filter_returns_empty_not_everything），因此调用方
    传 empty_returns_none=False 时返回 []。

    source 与 category 共用本函数：两者都是前端的多选控件，用户看不出区别，
    只支持其中一种写法会让「站点多选生效、大类多选静默失效」。
    """
    if values is None:
        return None
    out: list[str] = []
    seen: set[str] = set()
    for raw in values:
        for piece in raw.split(","):
            name = piece.strip()
            if name and name not in seen:
                seen.add(name)
                out.append(name)
    return out or (None if empty_returns_none else [])


# 留痕写连接自己的锁等待上限（毫秒）。
#
# 检索路径上不允许排队：db.connect 的 busy_timeout 是 30000ms，8 worker 抢写锁时
# 一次检索最坏能挂 30 秒。留痕是可丢的附加信息，宁可快速失败也不要占住请求。
_RECORD_SEARCH_BUSY_TIMEOUT_MS = 200


def _record_search_quietly(
    settings: Settings, *, user_id: int, query: str, result_count: int
) -> int | None:
    """在独立连接上记录搜索留痕，任何失败都不影响已经算好的检索结果。

    三条硬要求：

    1. **检索不能因为留痕失败而失败**。留痕是附加信息，最坏情况是历史里少一条。
    2. **只读部署要能跑**。库文件只读挂载或 PRAGMA query_only 时，写操作必然报
       "attempt to write a readonly database"；这是部署形态的既定差异，不是错误，
       所以降级成 DEBUG 而不是 ERROR。
    3. **检索不能被留痕拖慢**。这点换了连接也解决不了：写仍然是写，排队等待的
       时间照样算在响应时间里（实测外部持写锁 2s 时，请求延迟就从 0.046s 变成
       2.10s）。所以这里把 busy_timeout 压到 200ms —— 抢不到锁就放弃这一次留痕，
       把「排队 30 秒」换成「最多多等 0.2 秒」。

       为什么不放到响应之后（BackgroundTasks）：meta.search_history_id 是这次留痕
       记录的 id，前端点结果时要用它回填 clicked_article_id 做归因。改成后台执行后
       响应里只能给 null，归因链路直接断掉。0.2s 的上界是这两者之间能接受的折中；
       真要彻底移出请求路径，得把契约改成「先返回 null，再由前端补一次
       POST /v1/me/search-history」，那是另一个决定，不在本次范围。

    其余异常是真问题（磁盘满、schema 缺列），保留 warning 并带异常类型。

    注意 fail-fast 的代价：高并发写锁争用下会丢部分留痕记录。这是刻意的取舍，
    历史列表少两条比检索 p99 涨 30 秒好。
    """
    conn: sqlite3.Connection | None = None
    try:
        # db.connect 也必须在 try 里：db.py:351 会 mkdir 父目录、:363 会
        # PRAGMA journal_mode=WAL（写操作）。库只读且原本不是 WAL 时，这两步都会抛
        # "attempt to write a readonly database" —— 放在 try 外面就等于只读部署下
        # 每次检索都 500，而「只读部署能跑」正是这个函数存在的理由之一。
        conn = db.connect(settings.db_path, busy_timeout_ms=_RECORD_SEARCH_BUSY_TIMEOUT_MS)
        return accounts.record_search(
            conn, user_id=user_id, query=query, result_count=result_count
        )
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if "readonly" in message or "read-only" in message:
            LOG.debug("只读数据库，跳过搜索留痕：%s", exc)
        elif "locked" in message or "busy" in message:
            # 拿不到写锁：这一次留痕直接放弃，不重试（重试会把延迟又还回去）。
            LOG.debug("写锁繁忙，跳过本次搜索留痕：%s", exc)
        else:
            LOG.warning("记录搜索历史失败（%s）：%s", type(exc).__name__, exc)
        return None
    except Exception as exc:  # noqa: BLE001 - 留痕失败绝不能冒泡成 500
        LOG.warning("记录搜索历史失败（%s）：%s", type(exc).__name__, exc)
        return None
    finally:
        if conn is not None:
            conn.close()


def _record_history_quietly(settings: Settings, *, user_id: int, article_id: str) -> None:
    """Record browse history without ever failing the article-detail read.

    Mirrors _record_search_quietly: separate connection, 200ms busy_timeout and
    all errors swallowed.  The old code wrote on the read connection, so a
    read-only deployment returned 503 and write-lock contention could block a
    GET for the full 30s busy_timeout.
    """
    conn: sqlite3.Connection | None = None
    try:
        conn = db.connect(settings.db_path, busy_timeout_ms=_RECORD_SEARCH_BUSY_TIMEOUT_MS)
        accounts.record_history(conn, user_id=user_id, article_id=article_id)
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if "readonly" in message or "read-only" in message or "locked" in message or "busy" in message:
            LOG.debug("只读/繁忙数据库，跳过浏览历史：%s", exc)
        else:
            LOG.warning("记录浏览历史失败（%s）：%s", type(exc).__name__, exc)
    except Exception as exc:  # noqa: BLE001 - 留痕失败绝不能冒泡成 500
        LOG.warning("记录浏览历史失败（%s）：%s", type(exc).__name__, exc)
    finally:
        if conn is not None:
            conn.close()


# 写端点的锁等待上限（毫秒）。理由同 _RECORD_SEARCH_BUSY_TIMEOUT_MS：8 个 worker
# 抢同一把 SQLite 写锁，默认 busy_timeout=30000 会让请求干等 30 秒再收到一个语义
# 错误的 500。写端点拿不到锁就该快速失败并明确告诉客户端「稍后重试」。
_WRITE_BUSY_TIMEOUT_MS = 3000


def _write_conn(settings: Settings) -> sqlite3.Connection:
    """写端点专用连接：把 busy_timeout 从 30s 压到 3s，失败快、语义清楚。"""
    return db.connect(settings.db_path, busy_timeout_ms=_WRITE_BUSY_TIMEOUT_MS)


def _write_failure(exc: sqlite3.OperationalError) -> HTTPException | None:
    """把写端点的 OperationalError 映射成有意义的 HTTP 状态。

    返回 None 表示「这不是可预期的部署/并发问题」，调用方应原样抛出（500）。
    只读部署返回 503 而不是 500：服务本身是健康的，是这个实例不接受写入。
    """
    message = str(exc).lower()
    if "readonly" in message or "read-only" in message:
        return wire.http_error(
            503,
            "当前实例以只读方式运行，暂不支持写入",
            code="db_readonly",
            retryable=False,
            retry_after_seconds=60,
        )
    if "locked" in message or "busy" in message:
        return wire.http_error(
            503,
            "数据库繁忙，请稍后重试",
            code="db_busy",
            retryable=True,
            retry_after_seconds=1,
        )
    return None


def _page_meta(
    *,
    total: int,
    count: int,
    limit: int,
    offset: int = 0,
    total_scope: str = "exact",
    has_more: bool | None = None,
    as_of: str | None = None,
    extra: dict[str, Any] | None = None,
    include_legacy_count_key: bool = False,
) -> dict[str, Any]:
    """WP9 分页 meta：total/count/limit/offset/has_more/total_scope(+as_of)。"""
    if has_more is None:
        has_more = (offset + count < total) if total_scope == "exact" else True
    meta: dict[str, Any] = {
        "total": int(total),
        "count": int(count),
        "limit": int(limit),
        "offset": int(offset),
        "has_more": bool(has_more),
        "total_scope": total_scope,
    }
    if include_legacy_count_key:
        # 旧客户端读取的 `returned` 字段继续保留，与新 `count` 同值。
        meta["returned"] = int(count)
    if as_of:
        meta["as_of"] = as_of
    if extra:
        meta.update(extra)
    return meta


class AnalyzeJobRequest(BaseModel):
    type: Literal["analyze"] = "analyze"
    limit: int = Field(default=100, ge=1, le=10000)
    force: bool = False
    concurrency: int | None = Field(default=None, ge=1, le=200)


def _checklist_data(row: dict, checklist: dict) -> dict:
    """The single wire shape shared by GET and POST /checklist."""
    return {
        "data": {
            "article_id": row["article_id"],
            "title": row["title"],
            "url": row["url"],
            "engine": checklist["engine"],
            "generated_at": checklist["generated_at"],
            "items": checklist["items"],
        }
    }


class ChecklistGenerateRequest(BaseModel):
    force: bool = False


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=200)


class PasswordChangeRequest(BaseModel):
    current_password: str = Field(min_length=1, max_length=200)
    new_password: str = Field(min_length=1, max_length=200)


class ProfileUpdateRequest(BaseModel):
    display_name: str | None = Field(default=None, max_length=64)
    department: str | None = Field(default=None, max_length=64)


class FavoriteRequest(BaseModel):
    article_id: str = Field(min_length=1, max_length=128)


class BatchDeleteRequest(BaseModel):
    article_ids: list[str]


class HistoryRequest(BaseModel):
    article_id: str = Field(min_length=1, max_length=128)


class SearchHistoryRequest(BaseModel):
    query: str = Field(min_length=1, max_length=100, pattern=r"\S")
    result_count: int = Field(default=0, ge=0, le=100000)


class SearchHistoryClickRequest(BaseModel):
    article_id: str = Field(min_length=1, max_length=128)


class PreferencesRequest(BaseModel):
    industries: list[str] = Field(default_factory=list, max_length=20)
    push_enabled: bool = True
    digest_time: str = Field(default="09:00", pattern=r"^\d{2}:\d{2}$")


class AdminUserCreate(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str | None = Field(default=None, max_length=200)
    display_name: str = Field(default="", max_length=64)
    department: str = Field(default="", max_length=64)
    role: Literal["admin", "user"] = "user"
    must_change_password: bool = True


class AdminUserUpdate(BaseModel):
    display_name: str | None = Field(default=None, max_length=64)
    department: str | None = Field(default=None, max_length=64)
    role: Literal["admin", "user"] | None = None
    status: Literal["active", "disabled"] | None = None


class AdminSiteCreate(BaseModel):
    # 与 news_api/models.py 的 SiteConfigCreate 保持同一组上限：本层先拒掉
    # 明显超长的输入，避免把 422 留到上游才暴露（两套上限不一致时前端很难判断
    # 究竟是哪一层拒绝的）。
    name: str = Field(min_length=1, max_length=100)
    list_url: str = Field(min_length=1, max_length=2048)
    category: str = Field(default="", max_length=50)
    region: str = Field(default="", max_length=100)
    timezone: str = Field(default="Asia/Shanghai", max_length=100)
    enabled: bool = True
    render: bool = False
    item_xpath: str = Field(default="//li", max_length=1000)
    title_xpath: str = Field(default=".//a", max_length=1000)
    url_xpath: str = Field(default=".//a/@href", max_length=1000)
    date_xpath: str = Field(default="", max_length=1000)


class AdminSiteUpdate(BaseModel):
    list_url: str | None = Field(default=None, min_length=1, max_length=2048)
    category: str | None = Field(default=None, max_length=50)
    region: str | None = Field(default=None, max_length=100)
    timezone: str | None = Field(default=None, max_length=100)
    enabled: bool | None = None
    render: bool | None = None
    item_xpath: str | None = Field(default=None, max_length=1000)
    title_xpath: str | None = Field(default=None, max_length=1000)
    url_xpath: str | None = Field(default=None, max_length=1000)
    date_xpath: str | None = Field(default=None, max_length=1000)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings: Settings = app.state.settings
    # production 缺配置必须最先失败：发生在 mkdir / DB 初始化之前。
    validate_production_settings(settings)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    db.init_db(settings.db_path)
    LOG.info("db ready at %s", settings.db_path)
    try:
        admin_user = auth.bootstrap_admin(settings)
        if admin_user:
            LOG.info("已创建初始管理员: %s", admin_user["username"])
    except Exception:
        LOG.exception("初始化管理员失败（不影响服务启动）")
    manager = JobManager(settings, lock=app.state.analyze_lock)
    manager.start()
    app.state.jobs = manager
    try:
        result = prune(settings)
        if not result.get("skipped"):
            LOG.info("启动清理: %s", result.get("deleted"))
    except Exception:
        LOG.exception("启动清理失败（不影响服务启动）")
    # 语义检索：本地嵌入/重排 runtime（进程内；加载失败不影响启动 → keyword 回退）
    try:
        runtime = app.state.model_runtime
        if runtime is None:
            runtime = build_model_runtime(settings)
            app.state.model_runtime = runtime
        set_active_runtime(runtime)
        if runtime is not None and not getattr(runtime, "available", False):
            loaded = await run_in_threadpool(runtime.load)
            if loaded:
                LOG.info(
                    "ModelRuntime loaded (embed=%s dim=%d, rerank=%s)",
                    settings.local_embed_model,
                    settings.embedding_dim,
                    settings.local_rerank_model if runtime.rerank_available else "unavailable",
                )
            else:
                LOG.warning("ModelRuntime unavailable（语义检索将回退 keyword）: %s", runtime.load_error)
    except Exception:
        LOG.exception("初始化本地模型运行时失败（语义检索将回退 keyword）")
        app.state.model_runtime = None
        set_active_runtime(None)
    worker_pool = None
    if settings.stage_queue_mode == "worker":
        try:
            from app.stage_worker import StageWorkerPool

            worker_pool = StageWorkerPool(settings)
            worker_pool.start()
            app.state.stage_worker = worker_pool
            LOG.info("阶段队列 worker 已启动（并发=%d）", settings.stage_worker_concurrency)
        except Exception:
            LOG.exception("启动阶段队列 worker 失败（不影响 API 启动）")
            worker_pool = None
            app.state.stage_worker = None
    yield
    if worker_pool is not None:
        try:
            worker_pool.stop()
        except Exception:
            LOG.exception("停止阶段队列 worker 失败")
    app.state.stage_worker = None
    set_active_runtime(None)
    manager.shutdown()


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(
        title="news-insight",
        version=__version__,
        description="闭集标签打标 + 关键线索抽取，数据源为 news-crawler /v1",
        lifespan=lifespan,
    )
    app.state.settings = settings or load_settings()
    # 每个 app 持有独立的锁实例，路径绑定本 app 的 Settings.data_dir：同一进程
    # 多次 create_app（嵌入式/测试）时不会因为全局 ANALYZE_LOCK 被后一次改写
    # 而让先创建的 app 锁到别的目录。同一 data_dir 的不同实例仍通过文件锁互斥。
    app.state.analyze_lock = ProcessFileLock(data_dir=app.state.settings.data_dir)
    app.state.model_runtime = None
    health_metrics_at = 0.0
    health_metrics_value: dict[str, Any] | None = None
    health_embedding_value: dict[str, Any] | None = None
    _health_metrics_ttl = 30.0

    @app.middleware("http")
    async def auth_middleware(request: Request, call_next):
        """入站鉴权：用户 Bearer 会话优先，其次服务级 API key。

        无任何凭据时，只有在既未配置 API key、也未显式要求鉴权时才放行
        （本地单机/测试兼容模式）。生产环境设置 INSIGHT_REQUIRE_AUTH=1 后，
        除 /health、文档与 /v1/auth/login 外都必须先登录。
        """
        s: Settings = app.state.settings
        path = request.url.path
        request.state.user = None
        request.state.token = ""
        request.state.auth_kind = "anonymous"
        if path in _OPEN_PATHS or path.startswith("/docs") or path.startswith("/redoc"):
            return await call_next(request)
        if path == "/v1/auth/login":
            return await call_next(request)
        # No-auth deployments still must reject cross-site state-changing
        # requests: a form POST has no custom header, so browsers cannot be
        # stopped by CORS alone (e.g. /v1/analyze?limit=50 burns LLM quota).
        if request.method in {"POST", "PUT", "PATCH", "DELETE"} and not (
            s.api_key or s.require_auth
        ):
            origin = request.headers.get("origin")
            cross_site = request.headers.get("sec-fetch-site") == "cross-site"
            if origin is not None:
                if origin == "null":
                    cross_site = True
                else:
                    try:
                        origin_host = urlsplit(origin).netloc.lower()
                    except ValueError:
                        origin_host = ""
                    cross_site = cross_site or origin_host != request.headers.get("host", "").lower()
            if cross_site:
                return JSONResponse(
                    status_code=403,
                    content={"error": {"code": "permission", "message": "不允许跨站请求"}},
                )
        def _api_key_ok(candidate: str) -> bool:
            expected = s.api_key or ""
            if not expected or not candidate:
                return False
            # compare_digest(str, str) raises TypeError for non-ASCII input;
            # compare UTF-8 bytes so an invalid header can never become a 500.
            return secrets.compare_digest(
                candidate.encode("utf-8", "surrogatepass"),
                expected.encode("utf-8", "surrogatepass"),
            )

        raw_authorization = request.headers.get("authorization") or ""
        bearer_present = raw_authorization.strip().lower().startswith("bearer")
        token = auth.token_from_headers(request.headers)
        if bearer_present:
            # 服务级 key 可以沿用 Bearer 写法（旧客户端兼容），其余 Bearer
            # 必须是有效用户会话；无效/过期 Bearer 直接 401，绝不回落到
            # X-API-Key 或匿名身份。
            if _api_key_ok(token):
                request.state.auth_kind = "api_key"
                return await call_next(request)
            user = None
            if token:
                try:
                    user = await run_in_threadpool(auth.resolve_session, s, token)
                except sqlite3.OperationalError as exc:
                    LOG.warning("会话查询失败：%s", exc)
                    return JSONResponse(
                        status_code=503,
                        content={
                            "error": {
                                "code": "db_busy",
                                "message": "数据库繁忙，请稍后重试",
                                "retryable": True,
                                "retry_after_seconds": 1,
                            }
                        },
                        headers={"Retry-After": "1"},
                    )
            if user is not None:
                request.state.user = user
                request.state.token = token
                request.state.auth_kind = "user"
                if user.get("must_change_password") and path not in _MUST_CHANGE_ALLOWED:
                    return JSONResponse(
                        status_code=403,
                        content={"error": {"code": "permission", "message": "请先修改初始密码"}},
                    )
                return await call_next(request)
            return JSONResponse(
                status_code=401,
                content={"error": {"code": "unauthorized", "message": "未登录或登录已过期"}},
                headers={"WWW-Authenticate": "Bearer"},
            )
        provided = request.headers.get("x-api-key") or ""
        if _api_key_ok(provided):
            request.state.auth_kind = "api_key"
            return await call_next(request)
        if not (s.api_key or s.require_auth):
            return await call_next(request)
        return JSONResponse(
            status_code=401,
            content={"error": {"code": "unauthorized", "message": "未登录或登录已过期"}},
            headers={"WWW-Authenticate": "Bearer"},
        )

    # 全局请求体上限（8MiB）：ASGI 层解析前累计字节，Content-Length 快拒 +
    # chunked 流式计数；超限统一 413（/v1/* 由 wire 中间件包成统一信封）。
    app.add_middleware(
        _BodyLimitMiddleware,
        max_bytes=ingest_mod.effective_max_body_bytes(app.state.settings),
    )

    def _health_ping(s: Settings) -> None:
        conn = connect(s)
        try:
            conn.execute("SELECT 1 FROM analyzed_articles LIMIT 1").fetchone()
        finally:
            conn.close()

    def _health_details(s: Settings) -> dict[str, Any]:
        nonlocal health_metrics_at, health_metrics_value, health_embedding_value
        now_mono = time.monotonic()
        if health_metrics_value is None or now_mono - health_metrics_at >= _health_metrics_ttl:
            conn = connect(s)
            try:
                conn.execute("SELECT 1 FROM analyzed_articles LIMIT 1").fetchone()
                metrics = telemetry.collect_llm_stats(conn, s, hours=24)
                embedding = backfill_embeddings.embedding_health(
                    s,
                    conn=conn,
                    runtime=getattr(app.state, "model_runtime", None),
                    lightweight=True,
                )
            finally:
                conn.close()
            health_metrics_at = now_mono
            health_metrics_value = metrics
            health_embedding_value = embedding
        else:
            # 即使命中聚合缓存也保留轻量存活探测，数据库不可达时仍如实报错。
            _health_ping(s)
            metrics = health_metrics_value
            embedding = health_embedding_value or {}
        return {
            "status": "ok",
            "version": __version__,
            "llm_enabled": s.llm_enabled and s.news_source_mode != "demo",
            "llm_kill_switch": s.llm_kill_switch,
            "news_source_mode": s.news_source_mode,
            "auth_enabled": bool(s.api_key or s.require_auth),
            "llm_metrics": metrics,
            "embedding": embedding,
            "stage_runtime": readiness_mod.operational_summary(s),
        }

    @app.get("/health")
    def health() -> dict:
        """Anonymous liveness: only minimal non-sensitive health fields.

        Detailed LLM/embedding/cost/provider metrics live behind the
        authenticated ``/v1/health/details`` endpoint (or /v1/stats/*).
        """
        s: Settings = app.state.settings
        _health_ping(s)
        return {
            "status": "ok",
            "version": __version__,
            "llm_enabled": s.llm_enabled and s.news_source_mode != "demo",
            "news_source_mode": s.news_source_mode,
            "auth_enabled": bool(s.api_key or s.require_auth),
        }


    def _current_user(request: Request) -> dict:
        user = getattr(request.state, "user", None)
        if user is None:
            raise wire.http_error(401, "请先登录", code="unauthorized", retryable=False)
        return user

    def _notification_reader(request: Request, *, write: bool = False) -> dict | None:
        """通知的用户上下文。

        已登录用户按 user_id 隔离；服务级 API key 视为受信系统调用，可读写全局。
        无鉴权部署下匿名 GET 保持只读兼容（没有副作用），但任何写操作都必须
        401——否则跨站页面可用无 body 的简单 POST 把所有人的通知标成已读。
        """
        user = getattr(request.state, "user", None)
        if user is not None:
            return user
        if getattr(request.state, "auth_kind", "") == "api_key":
            return None
        if write:
            raise wire.http_error(401, "请先登录", code="unauthorized", retryable=False)
        return None

    def _require_admin(request: Request) -> dict | None:
        """管理员接口：允许服务级 API key，或 role=admin 的登录用户。"""
        if getattr(request.state, "auth_kind", "") == "api_key":
            return None
        user = _current_user(request)
        if user.get("role") != "admin":
            raise wire.http_error(403, "需要管理员权限", code="permission", retryable=False)
        return user

    def _require_operator(request: Request) -> None:
        """触发分析/作业等写操作：API key 或管理员；本地无鉴权模式保持开放。"""
        if getattr(request.state, "auth_kind", "") == "api_key":
            return
        user = getattr(request.state, "user", None)
        if user is not None and user.get("role") == "admin":
            return
        s: Settings = app.state.settings
        if not (s.api_key or s.require_auth):
            return
        raise wire.http_error(
            401 if user is None else 403,
            "请先登录" if user is None else "需要管理员权限",
            code="unauthorized" if user is None else "permission",
            retryable=False,
        )

    def _require_service(request: Request) -> None:
        """服务级入口（incident ingest）：只接受服务 API key（无鉴权本地模式除外）。"""
        kind = getattr(request.state, "auth_kind", "")
        if kind == "api_key":
            return
        s: Settings = app.state.settings
        if not (s.api_key or s.require_auth):
            return
        raise wire.http_error(
            403 if kind == "user" else 401,
            "需要服务级 API Key",
            code="permission" if kind == "user" else "unauthorized",
            retryable=False,
        )

    @app.get("/v1/health/details")
    def health_details(request: Request) -> dict:
        """Authenticated operational health detail (same shape as legacy /health)."""
        _require_operator(request)
        return {"data": _health_details(app.state.settings)}

    def _client_ip(request: Request) -> str:
        s: Settings = app.state.settings
        peer = request.client.host if request.client is not None else ""
        return _resolve_client_ip(peer, request.headers, s.trusted_proxy_ips)

    def _upstream_status(exc: UpstreamError, *, default: int = 502) -> int:
        """把爬虫的 4xx 原样传回，只有网络/5xx 才折成 502。

        管理台需要看到「名字重复（409）/字段不合法（422）」这类可修正的错误；
        全部折成 502 会让前端只能提示「服务不可用」，用户不知道该改什么。
        """
        code = exc.status_code or 0
        if code in (400, 404, 409, 422):
            return code
        return default

    def _upstream_http_error(exc: UpstreamError, message: str) -> HTTPException:
        status = _upstream_status(exc)
        code = {
            400: "bad_request",
            404: "not_found",
            409: "conflict",
            422: "validation_error",
        }.get(status, "upstream_error")
        reason = ""
        if status in (400, 404, 409, 422):
            reason = sanitize_upstream_reason(getattr(exc, "upstream_message", ""))
        full_message = message
        details: dict[str, Any] | None = None
        if reason:
            if reason not in message:
                full_message = f"{message}：{reason}" if message else reason
            details = {"upstream_reason": reason}
        return wire.http_error(
            status,
            full_message,
            code=code,
            retryable=status >= 500,
            details=details,
        )

    def _audit(
        request: Request,
        conn,
        action: str,
        *,
        target: str = "",
        detail: str = "",
    ) -> None:
        user = getattr(request.state, "user", None) or {}
        kind = getattr(request.state, "auth_kind", "anonymous")
        accounts.log_operation(
            conn,
            user_id=user.get("id"),
            username=user.get("username") or ("service" if kind == "api_key" else "anonymous"),
            action=action,
            target=target,
            detail=detail,
            ip=_client_ip(request),
            commit=False,
        )

    # ------------------------------------------------------------------ auth
    @app.post("/v1/auth/login")
    def login(payload: LoginRequest, request: Request) -> dict:
        s: Settings = app.state.settings
        conn = _write_conn(s)
        try:
            username = payload.username.strip()
            ip = _client_ip(request)
            cutoff = (datetime.now(timezone.utc) - timedelta(minutes=15)).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            recent_failures = int(
                conn.execute(
                    "SELECT COUNT(*) FROM operation_logs"
                    " WHERE action = 'auth.login_failed' AND ip = ? AND username = ?"
                    " AND created_at >= ?",
                    (ip, username[:64], cutoff),
                ).fetchone()[0]
            )
            recent_total = int(
                conn.execute(
                    "SELECT COUNT(*) FROM operation_logs"
                    " WHERE action = 'auth.login_failed' AND ip = ? AND created_at >= ?",
                    (ip, cutoff),
                ).fetchone()[0]
            )
            if (
                recent_failures >= LOGIN_MAX_FAILURES_PER_IP
                or recent_total >= LOGIN_MAX_FAILURES_PER_IP_TOTAL
            ):
                raise wire.http_error(429, "登录尝试过于频繁，请稍后再试", code="rate_limited", retryable=False)
            user = accounts.get_user_by_username(conn, username)
            if user is None:
                # Run the same PBKDF2 work as a known username so response time
                # cannot be used to enumerate accounts.
                auth.verify_password(
                    payload.password,
                    salt="00" * 16,
                    expected_hash="00" * 32,
                    iterations=auth.PBKDF2_ITERATIONS,
                )
                accounts.log_operation(
                    conn,
                    user_id=None,
                    username=username[:64],
                    action="auth.login_failed",
                    detail="unknown username",
                    ip=ip,
                )
                raise wire.http_error(401, "用户名或密码错误", code="unauthorized", retryable=False)
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            locked_until = user.get("locked_until")
            is_locked = bool(locked_until and str(locked_until) > now)
            password_ok = auth.verify_password(
                payload.password,
                salt=str(user["password_salt"]),
                expected_hash=str(user["password_hash"]),
                iterations=int(user["password_iterations"]),
            )
            if not password_ok:
                if is_locked:
                    # Still count this failed attempt for the IP/username throttle
                    # (and avoid an unlogged PBKDF2 oracle); do not extend the lock.
                    accounts.log_operation(
                        conn,
                        user_id=int(user["id"]),
                        username=str(user["username"]),
                        action="auth.login_failed",
                        detail="locked account",
                        ip=ip,
                    )
                    raise wire.http_error(401, "用户名或密码错误", code="unauthorized", retryable=False)
                attempts, _locked = accounts.record_login_failure(
                    conn,
                    int(user["id"]),
                    max_attempts=LOGIN_MAX_ATTEMPTS,
                    lock_minutes=LOGIN_LOCK_MINUTES,
                )
                accounts.log_operation(
                    conn,
                    user_id=int(user["id"]),
                    username=str(user["username"]),
                    action="auth.login_failed",
                    detail=f"attempt={attempts}",
                    ip=ip,
                )
                # Wrong passwords and locked accounts both return the same
                # generic 401, so the response never reveals account state.
                raise wire.http_error(401, "用户名或密码错误", code="unauthorized", retryable=False)
            if is_locked:
                # Same generic response as wrong password/unknown user: do not
                # expose account status or whether the password matched.
                raise wire.http_error(401, "用户名或密码错误", code="unauthorized", retryable=False)
            if user.get("status") != "active":
                accounts.log_operation(
                    conn,
                    user_id=int(user["id"]),
                    username=str(user["username"]),
                    action="auth.login_failed",
                    detail="disabled account",
                    ip=ip,
                )
                raise wire.http_error(401, "用户名或密码错误", code="unauthorized", retryable=False)
            accounts.record_login_success(conn, int(user["id"]))
            token, expires_at = auth.issue_session(s, conn, int(user["id"]))
            accounts.log_operation(
                conn,
                user_id=int(user["id"]),
                username=str(user["username"]),
                action="auth.login",
                ip=ip,
            )
            return {
                "data": {
                    "token": token,
                    "expires_at": expires_at,
                    "user": accounts.public_user(user),
                }
            }
        finally:
            conn.close()

    @app.get("/v1/auth/me")
    def auth_me(request: Request) -> dict:
        return {"data": accounts.public_user(_current_user(request))}

    @app.post("/v1/auth/logout")
    def auth_logout(request: Request) -> dict:
        s: Settings = app.state.settings
        token = getattr(request.state, "token", "")
        if token:
            try:
                auth.revoke_token(s, token)
            except sqlite3.OperationalError as exc:
                mapped = _write_failure(exc)
                if mapped is None:
                    raise
                raise mapped from exc
        return {"data": {"logged_out": True}}

    @app.post("/v1/auth/password")
    def auth_change_password(payload: PasswordChangeRequest, request: Request):
        s: Settings = app.state.settings
        user = _current_user(request)
        ctx = idempotency.build_context(
            request,
            s,
            route="/v1/auth/password",
            payload=payload.model_dump(mode="json"),
        )
        conn = _write_conn(s)
        body: dict[str, Any] | None = None
        try:
            conn.execute("BEGIN IMMEDIATE")
            if ctx is not None:
                hit = idempotency.lookup(conn, ctx)
                if hit is not None:
                    conn.rollback()
                    return idempotency.replay_response(hit)
            if payload.current_password == payload.new_password:
                raise wire.http_error(
                    400, "新密码不能与原密码相同", code="bad_request", retryable=False
                )
            policy_error = auth.password_policy_error(payload.new_password)
            if policy_error:
                raise wire.http_error(400, policy_error, code="bad_request", retryable=False)
            fresh = accounts.get_user(conn, int(user["id"]), include_secret=True)
            if fresh is None:
                raise wire.http_error(404, "用户不存在", code="not_found", retryable=False)
            if not auth.verify_password(
                payload.current_password,
                salt=str(fresh["password_salt"]),
                expected_hash=str(fresh["password_hash"]),
                iterations=int(fresh["password_iterations"]),
            ):
                raise wire.http_error(400, "原密码不正确", code="bad_request", retryable=False)
            digest, salt, iterations = auth.hash_password(payload.new_password)
            accounts.update_user_password(
                conn,
                int(user["id"]),
                password_hash=digest,
                password_salt=salt,
                password_iterations=iterations,
                must_change_password=False,
                commit=False,
            )
            token = getattr(request.state, "token", "")
            if token:
                token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
                accounts.revoke_user_sessions(
                    conn, int(user["id"]), except_token_hash=token_hash, commit=False
                )
            _audit(request, conn, "auth.password_change", target=str(user["id"]))
            if ctx is not None:
                body = wire.success_body({"data": {"changed": True}})
                idempotency.store(conn, ctx, status_code=200, body=body)
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        if body is not None:
            return JSONResponse(status_code=200, content=body)
        return {"data": {"changed": True}}

    # ------------------------------------------------------------ personal
    @app.patch("/v1/me/profile")
    def update_profile(payload: ProfileUpdateRequest, request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            updated = accounts.update_user(
                conn,
                int(user["id"]),
                display_name=payload.display_name,
                department=payload.department,
                commit=False,
            )
            if updated is None:
                raise wire.http_error(404, "用户不存在", code="not_found", retryable=False)
            _audit(request, conn, "profile.update", target=str(user["id"]))
            conn.commit()
            return {"data": accounts.public_user(updated)}
        finally:
            conn.close()

    @app.get("/v1/me/favorites")
    def my_favorites(
        request: Request,
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = connect(s)
        try:
            items, total = accounts.list_favorites(
                conn, user_id=int(user["id"]), limit=limit, offset=offset
            )
        finally:
            conn.close()
        return {
            "data": items,
            "meta": _page_meta(
                total=total,
                count=len(items),
                limit=limit,
                offset=offset,
                as_of=analysis_contract.format_utc(),
                include_legacy_count_key=True,
            ),
        }

    @app.post("/v1/me/favorites")
    def add_my_favorite(payload: FavoriteRequest, request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            if db.get_article(conn, payload.article_id) is None:
                raise wire.http_error(
                    404, "未找到该文章", code="article_not_found", retryable=False
                )
            created = accounts.add_favorite(
                conn, user_id=int(user["id"]), article_id=payload.article_id
            )
            _audit(request, conn, "favorite.add", target=payload.article_id)
            conn.commit()
        finally:
            conn.close()
        return {"data": {"article_id": payload.article_id, "favorite": True, "created": created}}

    @app.delete("/v1/me/favorites/{article_id}")
    def delete_my_favorite(article_id: str, request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            removed = accounts.remove_favorite(
                conn, user_id=int(user["id"]), article_id=article_id
            )
            _audit(request, conn, "favorite.remove", target=article_id)
            conn.commit()
        finally:
            conn.close()
        return {"data": {"article_id": article_id, "favorite": False, "removed": removed}}

    @app.post("/v1/me/favorites/batch-delete")
    def batch_delete_favorites(payload: BatchDeleteRequest, request: Request):
        """WP9：单事务批量删除当前用户的收藏，支持 Idempotency-Key 重放。"""
        s: Settings = app.state.settings
        user = _current_user(request)
        user_id = int(user["id"])
        unique_ids = batch_api.normalize_article_ids(payload.article_ids)
        ctx = idempotency.build_context(
            request,
            s,
            route="/v1/me/favorites/batch-delete",
            payload=payload.model_dump(mode="json"),
        )
        valid_ids = [item for item in unique_ids if batch_api.is_valid_article_id(item)]
        conn = _write_conn(s)
        body: dict[str, Any] | None = None
        data: dict[str, Any] | None = None
        meta: dict[str, Any] | None = None
        try:
            conn.execute("BEGIN IMMEDIATE")
            if ctx is not None:
                hit = idempotency.lookup(conn, ctx)
                if hit is not None:
                    conn.rollback()
                    return idempotency.replay_response(hit, mark_replay_in_data=True)
            existing = accounts.existing_favorites(
                conn, user_id=user_id, article_ids=valid_ids
            )
            removed = accounts.delete_favorites(
                conn, user_id=user_id, article_ids=valid_ids
            )
            if removed != len(existing):
                raise RuntimeError("收藏批量删除计数不一致")
            favorite_total = accounts.count_favorites(conn, user_id=user_id)
            results = batch_api.build_results(unique_ids, existing)
            removed_count = sum(1 for item in results if item["removed"])
            if removed_count != removed:
                raise RuntimeError("收藏批量删除结果计数不一致")
            data = {
                "requested_count": len(payload.article_ids),
                "unique_count": len(unique_ids),
                "removed_count": removed_count,
                "not_removed_count": len(unique_ids) - removed_count,
                "failed_count": 0,
                "favorite_total": favorite_total,
                "idempotent_replay": False,
                "results": results,
            }
            meta = {"favorite_total": favorite_total, "count": len(results)}
            _audit(
                request,
                conn,
                "favorite.batch_remove",
                target=f"count={removed_count}",
                detail=(
                    f"requested={len(payload.article_ids)},"
                    f"unique={len(unique_ids)},removed={removed_count}"
                ),
            )
            body = wire.success_body({"data": data, "meta": meta})
            if ctx is not None:
                idempotency.store(conn, ctx, status_code=200, body=body)
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        if body is not None:
            return JSONResponse(status_code=200, content=body)
        return {"data": data, "meta": meta}

    @app.get("/v1/me/history")
    def my_history(
        request: Request,
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = connect(s)
        try:
            items, total = accounts.list_history(
                conn, user_id=int(user["id"]), limit=limit, offset=offset
            )
        finally:
            conn.close()
        return {
            "data": items,
            "meta": _page_meta(
                total=total,
                count=len(items),
                limit=limit,
                offset=offset,
                as_of=analysis_contract.format_utc(),
                include_legacy_count_key=True,
            ),
        }

    @app.post("/v1/me/history")
    def record_my_history(payload: HistoryRequest, request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            if db.get_article(conn, payload.article_id) is None:
                raise wire.http_error(
                    404, "未找到该文章", code="article_not_found", retryable=False
                )
            accounts.record_history(
                conn, user_id=int(user["id"]), article_id=payload.article_id
            )
        finally:
            conn.close()
        return {"data": {"article_id": payload.article_id, "recorded": True}}

    @app.delete("/v1/me/history")
    def clear_my_history(request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            cleared = accounts.clear_history(conn, user_id=int(user["id"]))
        finally:
            conn.close()
        return {"data": {"cleared": cleared}}

    @app.get("/v1/me/search-history")
    def my_search_history(
        request: Request,
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = connect(s)
        try:
            items, total = accounts.list_search_history(
                conn, user_id=int(user["id"]), limit=limit, offset=offset
            )
        finally:
            conn.close()
        return {
            "data": items,
            "meta": _page_meta(
                total=total,
                count=len(items),
                limit=limit,
                offset=offset,
                as_of=analysis_contract.format_utc(),
                include_legacy_count_key=True,
            ),
        }

    @app.post("/v1/me/search-history")
    def record_my_search(payload: SearchHistoryRequest, request: Request) -> dict:
        """显式记录一次搜索（前端离线/补录用）；/v1/search 也会自动记录。

        写锁/只读的错误映射统一由 create_app 里的 OperationalError 处理器负责
        （503 + Retry-After），这里不再逐个路由复制 try/except。连接自己把
        busy_timeout 压到 _WRITE_BUSY_TIMEOUT_MS，拿不到锁最多等 3 秒而不是 30 秒。
        """
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            history_id = accounts.record_search(
                conn,
                user_id=int(user["id"]),
                query=payload.query,
                result_count=payload.result_count,
            )
        finally:
            conn.close()
        return {"data": {"id": history_id, "recorded": True}}

    @app.post("/v1/me/search-history/{history_id}/click")
    def click_search_result(
        history_id: int, payload: SearchHistoryClickRequest, request: Request
    ) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            if db.get_article(conn, payload.article_id) is None:
                raise wire.http_error(
                    404, "未找到该文章", code="article_not_found", retryable=False
                )
            updated = accounts.mark_search_click(
                conn,
                user_id=int(user["id"]),
                history_id=history_id,
                article_id=payload.article_id,
            )
        finally:
            conn.close()
        if not updated:
            raise wire.http_error(404, "未找到该搜索记录", code="not_found", retryable=False)
        return {"data": {"id": history_id, "article_id": payload.article_id, "clicked": True}}

    @app.delete("/v1/me/search-history/{history_id}")
    def delete_my_search_history(history_id: int, request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            removed = accounts.delete_search_history(
                conn, user_id=int(user["id"]), history_id=history_id
            )
        finally:
            conn.close()
        return {"data": {"id": history_id, "removed": removed}}

    @app.delete("/v1/me/search-history")
    def clear_my_search_history(request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = _write_conn(s)
        try:
            cleared = accounts.clear_search_history(conn, user_id=int(user["id"]))
        finally:
            conn.close()
        return {"data": {"cleared": cleared}}

    @app.get("/v1/me/preferences")
    def my_preferences(request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        conn = connect(s)
        try:
            prefs = accounts.get_preferences(conn, int(user["id"]))
        finally:
            conn.close()
        return {"data": prefs}

    @app.put("/v1/me/preferences")
    def save_my_preferences(payload: PreferencesRequest, request: Request) -> dict:
        s: Settings = app.state.settings
        user = _current_user(request)
        if not (0 <= int(payload.digest_time[:2]) <= 23 and 0 <= int(payload.digest_time[3:]) <= 59):
            raise wire.http_error(400, "推送时间格式不正确", code="bad_request", retryable=False)
        conn = _write_conn(s)
        try:
            prefs = accounts.save_preferences(
                conn,
                int(user["id"]),
                industries=[x.strip() for x in payload.industries if x.strip()],
                push_enabled=payload.push_enabled,
                digest_time=payload.digest_time,
            )
            _audit(request, conn, "preferences.update", target=str(user["id"]))
            conn.commit()
        finally:
            conn.close()
        return {"data": prefs}

    # --------------------------------------------------------------- admin
    @app.get("/v1/admin/users")
    def admin_users(
        request: Request,
        q: str = Query(default="", max_length=64),
        role: str = Query(default="", max_length=16),
        status: str = Query(default="", max_length=16),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            items, total = accounts.list_users(
                conn, q=q, role=role, status=status, limit=limit, offset=offset
            )
        finally:
            conn.close()
        return {
            "data": items,
            "meta": _page_meta(
                total=total,
                count=len(items),
                limit=limit,
                offset=offset,
                as_of=analysis_contract.format_utc(),
                include_legacy_count_key=True,
            ),
        }

    @app.post("/v1/admin/users")
    def admin_create_user(payload: AdminUserCreate, request: Request):
        _require_admin(request)
        s: Settings = app.state.settings
        username = payload.username.strip()
        ctx = idempotency.build_context(
            request,
            s,
            route="/v1/admin/users",
            payload=payload.model_dump(mode="json"),
        )
        temporary_password: str | None = None
        conn = _write_conn(s)
        try:
            conn.execute("BEGIN IMMEDIATE")
            if ctx is not None:
                hit = idempotency.lookup(conn, ctx)
                if hit is not None:
                    conn.rollback()
                    return idempotency.replay_response(hit)
            password = payload.password
            if not password:
                temporary_password = auth.generate_temp_password()
                password = temporary_password
            else:
                policy_error = auth.password_policy_error(password)
                if policy_error:
                    raise wire.http_error(400, policy_error, code="bad_request", retryable=False)
            try:
                user = auth.create_user(
                    conn,
                    username=username,
                    password=password,
                    display_name=payload.display_name,
                    department=payload.department,
                    role=payload.role,
                    must_change_password=(
                        payload.must_change_password if not temporary_password else True
                    ),
                    commit=False,
                )
            except sqlite3.IntegrityError:
                raise wire.http_error(
                    409, "用户名已存在", code="conflict", retryable=False
                ) from None
            _audit(request, conn, "admin.user_create", target=username, detail=f"role={payload.role}")
            data = dict(user)
            if temporary_password:
                data["temporary_password"] = temporary_password
            if ctx is not None:
                stored = dict(user)
                if temporary_password:
                    stored["temporary_password"] = None
                    stored["temporary_password_redacted"] = True
                    stored["temporary_password_only_once"] = True
                stored["replayed"] = True
                body = wire.success_body({"data": stored})
                idempotency.store(conn, ctx, status_code=200, body=body)
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        if ctx is not None:
            return JSONResponse(status_code=200, content=wire.success_body({"data": data}))
        return {"data": data}

    @app.patch("/v1/admin/users/{user_id}")
    def admin_update_user(user_id: int, payload: AdminUserUpdate, request: Request) -> dict:
        admin = _require_admin(request)
        s: Settings = app.state.settings
        if admin is not None and int(admin["id"]) == user_id:
            if payload.status == "disabled" or payload.role == "user":
                raise wire.http_error(
                    400,
                    "不能禁用或降级当前登录的管理员",
                    code="bad_request",
                    retryable=False,
                )
        conn = _write_conn(s)
        try:
            updated = accounts.update_user(
                conn,
                user_id,
                display_name=payload.display_name,
                department=payload.department,
                role=payload.role,
                status=payload.status,
                commit=False,
            )
            if updated is None:
                raise wire.http_error(404, "用户不存在", code="not_found", retryable=False)
            if payload.status == "disabled":
                accounts.revoke_user_sessions(conn, user_id, commit=False)
            _audit(request, conn, "admin.user_update", target=str(user_id))
            conn.commit()
        finally:
            conn.close()
        return {"data": updated}

    @app.post("/v1/admin/users/{user_id}/reset-password")
    def admin_reset_password(user_id: int, request: Request):
        _require_admin(request)
        s: Settings = app.state.settings
        ctx = idempotency.build_context(
            request,
            s,
            route="/v1/admin/users/{user_id}/reset-password",
            payload={"user_id": user_id},
        )
        conn = _write_conn(s)
        temp: str | None = None
        try:
            conn.execute("BEGIN IMMEDIATE")
            if ctx is not None:
                hit = idempotency.lookup(conn, ctx)
                if hit is not None:
                    conn.rollback()
                    return idempotency.replay_response(hit)
            user = accounts.get_user(conn, user_id)
            if user is None:
                raise wire.http_error(404, "用户不存在", code="not_found", retryable=False)
            temp = auth.generate_temp_password()
            digest, salt, iterations = auth.hash_password(temp)
            accounts.update_user_password(
                conn,
                user_id,
                password_hash=digest,
                password_salt=salt,
                password_iterations=iterations,
                must_change_password=True,
                commit=False,
            )
            accounts.revoke_user_sessions(conn, user_id, commit=False)
            _audit(request, conn, "admin.user_reset_password", target=str(user_id))
            if ctx is not None:
                stored = {
                    "user_id": user_id,
                    "reset": True,
                    "temporary_password": None,
                    "temporary_password_redacted": True,
                    "replayed": True,
                }
                body = wire.success_body({"data": stored})
                idempotency.store(conn, ctx, status_code=200, body=body)
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        if ctx is not None:
            return JSONResponse(
                status_code=200,
                content=wire.success_body(
                    {"data": {"user_id": user_id, "temporary_password": temp}}
                ),
            )
        return {"data": {"user_id": user_id, "temporary_password": temp}}

    # 站点配置的唯一真相是 crawler 的 sources.local.json。管理台不再维护一份
    # 只有六个字段的本地 sites 表（那份表既不参与抓取，也无法表达 XPath），
    # 而是通过新闻 API 的 /v1/admin/sites 代理读写。
    @app.get("/v1/admin/sites")
    def admin_sites(request: Request) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        client = NewsClient(s)
        try:
            items = client.list_sites()
        except UpstreamError as exc:
            raise _upstream_http_error(exc, "读取爬虫站点配置失败") from exc
        finally:
            client.close()
        return {"data": items, "meta": {"total": len(items), "source": "crawler"}}

    @app.post("/v1/admin/sites", status_code=201)
    def admin_create_site(payload: AdminSiteCreate, request: Request) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        values = payload.model_dump()
        client = NewsClient(s)
        try:
            site = client.create_site(values)
        except UpstreamError as exc:
            raise _upstream_http_error(exc, "创建站点配置失败") from exc
        finally:
            client.close()
        conn = _write_conn(s)
        try:
            _audit(request, conn, "admin.site_create", target=payload.name)
            conn.commit()
        finally:
            conn.close()
        return {"data": site}

    @app.patch("/v1/admin/sites/{name}")
    def admin_update_site(name: str, payload: AdminSiteUpdate, request: Request) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        values = payload.model_dump(exclude_none=True)
        client = NewsClient(s)
        try:
            site = client.update_site(name, values)
        except UpstreamError as exc:
            raise _upstream_http_error(exc, "更新站点配置失败") from exc
        finally:
            client.close()
        conn = _write_conn(s)
        try:
            _audit(request, conn, "admin.site_update", target=name)
            conn.commit()
        finally:
            conn.close()
        return {"data": site}

    @app.delete("/v1/admin/sites/{name}")
    def admin_delete_site(name: str, request: Request) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        client = NewsClient(s)
        try:
            client.delete_site(name)
        except UpstreamError as exc:
            raise _upstream_http_error(exc, "删除站点配置失败") from exc
        finally:
            client.close()
        conn = _write_conn(s)
        try:
            _audit(request, conn, "admin.site_delete", target=name)
            conn.commit()
        finally:
            conn.close()
        return {"data": {"name": name, "deleted": True}}

    @app.get("/v1/admin/stats")
    def admin_stats(
        request: Request, days: int = Query(default=7, ge=1, le=90)
    ) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            summary = accounts.admin_summary(conn, days=days)
        finally:
            conn.close()
        return {"data": summary}

    @app.get("/v1/admin/operation-logs")
    def admin_operation_logs(
        request: Request,
        action: str = Query(default="", max_length=64),
        username: str = Query(default="", max_length=64),
        date_from: str = Query(default="", max_length=10),
        date_to: str = Query(default="", max_length=10),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> dict:
        _require_admin(request)
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            items, total = accounts.list_operation_logs(
                conn,
                action=action,
                username=username,
                date_from=date_from,
                date_to=date_to,
                limit=limit,
                offset=offset,
            )
        finally:
            conn.close()
        return {
            "data": items,
            "meta": _page_meta(
                total=total,
                count=len(items),
                limit=limit,
                offset=offset,
                as_of=analysis_contract.format_utc(),
                include_legacy_count_key=True,
            ),
        }

    @app.get("/v1/categories")
    def categories() -> dict:
        s: Settings = app.state.settings
        payload, cats = load_categories(s.vocab_dir)
        conn = connect(s)
        try:
            stats = {r["category"]: r for r in db.category_stats(conn)}
        finally:
            conn.close()
        data = [
            {
                "id": c.id,
                "name": c.name,
                "description": c.description,
                "keywords": list(c.keywords),
                "tags": list(c.tags),
                "article_count": stats.get(c.id, {}).get("count", 0),
            }
            for c in cats
        ]
        return {"data": data, "meta": {"total": len(data), "vocab_version": payload.get("version")}}

    @app.get("/v1/categories/stats")
    def categories_stats() -> dict:
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            return {"data": db.category_stats(conn)}
        finally:
            conn.close()

    @app.get("/v1/industries")
    def industries() -> dict:
        s: Settings = app.state.settings
        payload, items = load_industries(s.vocab_dir)
        conn = connect(s)
        try:
            stats = {row["industry"]: row for row in db.industry_stats(conn)}
        finally:
            conn.close()
        data = [
            {
                "id": item.id,
                "name": item.name,
                "description": item.description,
                "keywords": list(item.keywords),
                "article_count": stats.get(item.id, {}).get("count", 0),
            }
            for item in items
        ]
        return {"data": data, "meta": {"total": len(data), "vocab_version": payload.get("version")}}

    # 路径与上游 news-crawler 的 GET /v1/sources（来源统计）保持一致，
    # 前端两个服务共用一个 api 层时不必记两套命名。
    # 不叫 /v1/sources/stats：categories/tags 之所以有「定义 + 统计」两级，
    # 是因为它们的候选集合写在词汇表文件里；来源没有静态定义，统计就是全部信息。
    @app.get("/v1/sources")
    def sources_stats() -> dict:
        """按抓取站点聚合：条数、平均分类置信度、最新发布时间。

        前端「发布单位」筛选下拉直接吃这个列表，管理端统计看板也用它，
        所以不额外做分页——站点数量是几十的量级。
        """
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            rows = db.source_stats(conn)
        finally:
            conn.close()
        return {"data": rows}

    @app.get("/v1/tags")
    def tags(category: str | None = Query(default=None)) -> dict:
        s: Settings = app.state.settings
        payload, defs = load_vocab(s.vocab_dir)
        conn = connect(s)
        try:
            stats = {r["tag"]: r for r in db.tag_stats(conn, category=category)}
        finally:
            conn.close()
        data = [
            {
                "id": t.id,
                "name": t.name,
                "group": t.group,
                "keywords": list(t.keywords),
                "article_count": stats.get(t.id, {}).get("count", 0),
            }
            for t in defs
        ]
        return {"data": data, "meta": {"total": len(data), "vocab_version": payload.get("version")}}

    @app.get("/v1/tags/stats")
    def tags_stats() -> dict:
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            return {"data": db.tag_stats(conn)}
        finally:
            conn.close()

    @app.post("/v1/analyze")
    def analyze(
        request: Request,
        limit: int = Query(default=10, ge=1, le=50),
        force: bool = Query(default=False),
    ) -> dict:
        _require_operator(request)
        s: Settings = app.state.settings
        lock = app.state.analyze_lock
        if not lock.acquire(blocking=False):
            raise wire.http_error(
                409,
                "已有分析或清单生成任务在运行，请稍后再试",
                code="conflict",
                retryable=False,
            )
        try:
            result = analyze_batch(s, limit=limit, force=force)
        except LLMPauseError as exc:
            LOG.warning("分析被 LLM 预算/熔断保护阻止: %s", getattr(exc, "reason", ""))
            raise _llm_pause_http(exc) from exc
        except sqlite3.OperationalError as exc:
            # 只读/繁忙是部署与并发语义，不是「分析失败」：502 会让客户端以为上游
            # 挂了并重试整批。放在通用分支之前，才能被映射成 503 + Retry-After。
            mapped = _write_failure(exc)
            if mapped is None:
                LOG.error("分析失败: %s", type(exc).__name__)
                raise wire.http_error(
                    502,
                    "分析失败，请稍后再试",
                    code="upstream_error",
                    retryable=True,
                ) from exc
            LOG.warning(
                "分析因数据库状态失败：%s",
                telemetry.redact_text(f"{type(exc).__name__}: {exc}", s),
            )
            raise mapped from exc
        except Exception as exc:
            # 不要把上游/LLM 响应体回传给调用方（可能含内部地址与提示词）
            LOG.error("分析失败: %s", type(exc).__name__)
            raise wire.http_error(
                502,
                "分析失败，请稍后再试",
                code="upstream_error",
                retryable=True,
            ) from exc
        finally:
            lock.release()
        # 清理是维护动作：失败只记日志，不能把已成功的分析结果改写成 502。
        try:
            prune(s)
        except Exception:
            LOG.exception("清理过期数据失败（不影响本次分析结果）")
        return {"data": result}

    @app.post("/v1/ingest/articles")
    async def ingest_articles(request: Request):
        """WP3: 服务级幂等事件入站；只入队、不调用 LLM。"""
        _require_service(request)
        s: Settings = app.state.settings
        # WP3: worker 模式下 worker 未健康（未启动/心跳过期/reaper 过期）时
        # 拒绝入站，避免 drain 把未被消费的事件当成成功。读接口可继续降级服务。
        if s.stage_queue_mode == "worker":
            runtime = readiness_mod.operational_summary(s)
            if not runtime.get("healthy"):
                raise wire.http_error(
                    503,
                    "阶段 worker 未就绪，事件未接收",
                    code="service_unavailable",
                    retryable=True,
                    retry_after_seconds=2,
                )
        body_limit = ingest_mod.effective_max_body_bytes(s)
        raw_length = request.headers.get("content-length")
        if raw_length:
            try:
                if int(raw_length) > body_limit:
                    raise wire.http_error(
                        413, "请求体过大", code="payload_too_large", retryable=False
                    )
            except ValueError:
                pass
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > body_limit:
                raise wire.http_error(
                    413, "请求体过大", code="payload_too_large", retryable=False
                )
        try:
            payload = json.loads(bytes(body).decode("utf-8")) if body else None
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise wire.http_error(
                422, "请求体不是合法 JSON", code="validation_error", retryable=False
            ) from exc

        def _run_ingest():
            conn = db.connect(s.db_path, busy_timeout_ms=3000)
            try:
                return ingest_mod.ingest_batch(conn, s, payload)
            finally:
                conn.close()

        try:
            result = await run_in_threadpool(_run_ingest)
        except ingest_mod.IngestRequestError as exc:
            raise wire.http_error(
                exc.status_code, exc.message, code=exc.reason, retryable=False
            ) from exc
        public = ingest_mod.public_ingest_response(result)
        status_code = int(result.get("http_status") or 200)
        if status_code == 200:
            return public
        return JSONResponse(
            status_code=422,
            content={
                "code": wire.error_code(422, "unsupported_hash_version"),
                "msg": "不支持的 hash/payload 版本",
                "data": public["data"],
            },
        )

    @app.get("/v1/ingest/capabilities")
    def ingest_capabilities(request: Request):
        """WP2: 版本协商能力声明（与 ingest 相同服务鉴权）。"""
        _require_service(request)
        s: Settings = app.state.settings
        return {"data": readiness_mod.capabilities(s)}

    @app.get("/v1/ingest/readiness")
    def ingest_readiness(request: Request):
        """WP2: 只读 readiness 门禁（未就绪返回 503 + 统一信封 data）。"""
        _require_service(request)
        s: Settings = app.state.settings
        status_code, data = readiness_mod.collect_readiness(s)
        if status_code == 200:
            return {"data": data}
        return JSONResponse(
            status_code=503,
            content={"code": 50301, "msg": "ingest 未就绪", "data": data},
        )

    @app.get("/v1/articles")
    def articles(
        request: Request,
        tag: str | None = Query(default=None),
        category: Annotated[
            list[str] | None, Query(description="只在这些大类里筛选，可重复或逗号分隔")
        ] = None,
        industry: Annotated[
            list[str] | None, Query(description="只在这些行业里筛选，可重复或逗号分隔")
        ] = None,
        source: Annotated[list[str] | None, Query(description="只在这些站点里筛选")] = None,
        published_from: str | None = Query(default=None, description="发布日期下限 YYYY-MM-DD"),
        published_to: str | None = Query(default=None, description="发布日期上限 YYYY-MM-DD（含当天）"),
        min_relevance: float | None = Query(default=None, ge=0, le=1, description="最低文章价值分 0-1（旧参数，v2 激活时按 value_score 过滤）"),
        value_band: str | None = Query(default=None, description="按服务端价值档位筛选：high / medium / low"),
        sort: str = Query(default="published_desc", description="排序键：published_desc/asc、value_score_desc/asc（价值）、relevance_desc/asc（旧个性化）"),
        limit: int = Query(default=20, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
        include_highlights: bool = Query(
            default=False, description="高价值文章附带要素摘要（value_band=high 才返回）"
        ),
    ) -> dict:
        s: Settings = app.state.settings
        band = _validate_value_band(value_band)
        value_active = s.value_v2_active
        try:
            since = db.normalize_day(published_from)
            until = db.normalize_day_end(published_to)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if sort not in db.LIST_SORTS:
            raise HTTPException(status_code=422, detail=f"未知排序: {sort}")
        conn = connect(s)
        try:
            user = getattr(request.state, "user", None)
            profile = recommend.build_profile(conn, int(user["id"])) if user else None
            # 相关度排序必须在 Python 侧用用户画像算完：分页之前就要全量排序，
            # 否则只能对当前页排序，翻页会看到乱序。当前库 480 篇，用 2000 的
            # 候选上限足够；达到上限时 total 仍来自 SQL，界面会显示真实总数。
            if sort in ("relevance_desc", "relevance_asc"):
                if offset + limit > RELEVANCE_CANDIDATE_LIMIT:
                    raise HTTPException(
                        status_code=422,
                        detail=(
                            f"相关度排序最多支持前 {RELEVANCE_CANDIDATE_LIMIT} 条，"
                            "请缩小筛选范围或改用发布时间排序"
                        ),
                    )
                rows, total, undated = db.list_analyzed(
                    conn,
                    tag=tag,
                    category=_split_multi(category, empty_returns_none=False),
                    industry=_split_multi(industry, empty_returns_none=False),
                    sources=_split_multi(source),
                    published_from=since,
                    published_to=until,
                    min_relevance=min_relevance,
                    value_band=band,
                    value_active=value_active,
                    sort="published_desc",
                    limit=RELEVANCE_CANDIDATE_LIMIT,
                    offset=0,
                )
                recommend.annotate_rows(rows, profile)
                rows.sort(
                    key=lambda item: (
                        float(item.get("relevance") or 0.0),
                        item.get("article_id", ""),
                    ),
                    reverse=(sort == "relevance_desc"),
                )
                rows = rows[offset : offset + limit]
            else:
                rows, total, undated = db.list_analyzed(
                    conn,
                    tag=tag,
                    # 列表端点保留「空串=筛一个不存在的类」的既有语义；非空值统一
                    # 支持重复参数与逗号分隔，和 /v1/search 的多选控件行为对齐。
                    category=_split_multi(category, empty_returns_none=False),
                    industry=_split_multi(industry, empty_returns_none=False),
                    sources=_split_multi(source),
                    published_from=since,
                    published_to=until,
                    min_relevance=min_relevance,
                    value_band=band,
                    value_active=value_active,
                    sort=sort,
                    limit=limit,
                    offset=offset,
                )
                recommend.annotate_rows(rows, profile)
            if include_highlights:
                db.attach_highlights(conn, rows, value_active=value_active)
            db.shape_value_rows(rows, value_active=value_active)
            latest_analyzed_row = conn.execute(
                "SELECT MAX(analyzed_at) FROM analyzed_articles"
            ).fetchone()
            latest_analyzed_at = str(latest_analyzed_row[0]) if latest_analyzed_row and latest_analyzed_row[0] else None
        finally:
            conn.close()
        return {
            "data": rows,
            "meta": {
                "total": total,
                "count": len(rows),
                "limit": limit,
                "offset": offset,
                "has_more": offset + len(rows) < total,
                "total_scope": "exact",
                "sort": sort,
                # 两个时间列都为空的行无法判断是否落在区间内，会被排除；条数单独
                # 报出来，前端才能解释「为什么 total 比预期少」而不是当成丢数据。
                "undated_excluded": undated,
                "as_of": analysis_contract.format_utc(),
                "latest_analyzed_at": latest_analyzed_at,
            },
        }

    @app.get("/v1/recommendations")
    def recommendations(
        request: Request,
        limit: int = Query(default=10, ge=1, le=50),
    ) -> dict:
        """首页推荐：登录用户按画像排序，匿名用户按内容质量排序。"""
        s: Settings = app.state.settings
        user = getattr(request.state, "user", None)
        conn = connect(s)
        try:
            items = recommend.recommendations(
                conn, user_id=int(user["id"]) if user else None, limit=limit
            )
        finally:
            conn.close()
        db.shape_value_rows(items, value_active=s.value_v2_active)
        return {
            "data": items,
            "meta": {
                "total": len(items),
                "limit": limit,
                "personalized": bool(user),
            },
        }

    @app.get("/v1/todos")
    def todos(limit: int = Query(default=5, ge=1, le=50)) -> dict:
        """首页待办：项目申报类公告中尚未到期的截止日期，按日期升序。"""
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            items, total = recommend.upcoming_deadlines_with_total(conn, limit=limit)
        finally:
            conn.close()
        return {"data": items, "meta": {"total": total, "limit": limit}}

    @app.get("/v1/search")
    def search_articles(
        request: Request,
        # pattern 要求至少一个非空白字符：q="" 会因 min_length 变成 422，但 q=" "
        # 能绕过它，进 resolve_query 后被 strip 成空、返回 200 空 groups —— 同一件事
        # 两种响应码，前端得写两条分支。这里让纯空白也在参数校验阶段被拒。
        q: str = Query(min_length=1, max_length=100, pattern=r"\S", description="用户关键词"),
        # 这里用 Annotated 而不是 Query(...) 作默认值：注解是可变容器（list），
        # ruff 的 B008 会判定"默认值里调用函数 + 可变类型"有问题；同文件其余
        # 参数都是 str/int/bool，不受该规则影响。
        category: Annotated[
            list[str] | None, Query(description="只在这些大类里检索")
        ] = None,
        industry: Annotated[
            list[str] | None, Query(description="只在这些行业里检索")
        ] = None,
        source: Annotated[list[str] | None, Query(description="只在这些站点里检索")] = None,
        published_from: str | None = Query(default=None, description="发布日期下限 YYYY-MM-DD"),
        published_to: str | None = Query(default=None, description="发布日期上限 YYYY-MM-DD（含当天）"),
        min_relevance: float | None = Query(default=None, ge=0, le=1, description="最低文章价值分 0-1（旧参数，v2 激活时按 value_score 过滤）"),
        value_band: str | None = Query(default=None, description="按服务端价值档位筛选：high / medium / low"),
        sort: str = Query(default="relevance", description="类内排序：relevance（查询相关度）/published_desc/published_asc"),
        per_category: int = Query(default=20, ge=1, le=100, description="每个大类返回多少条"),
        include_body: bool = Query(default=False, description="是否返回正文（默认不返回，节省带宽）"),
        mode: str | None = Query(default=None, description="检索模式：semantic / keyword / hybrid（默认取 SEARCH_MODE；semantic 下文号/数字类自动 hybrid）"),
    ) -> dict:
        """按关键词检索，结果按 6 大类分组、类内按相关度排序。

        排序相关的计算全在这里完成，前端只负责渲染。前端虽然能从 item 里读到标签
        置信度，但拿不到查询覆盖度（那要复算词表匹配），默认也拿不到正文，无法复
        算出同一个分数，所以 `groups[].items[]` 的顺序就是最终顺序。
        """
        s: Settings = app.state.settings
        band = _validate_value_band(value_band)
        value_active = s.value_v2_active
        if sort not in db.SEARCH_SORTS:
            raise HTTPException(status_code=422, detail=f"未知排序: {sort}")
        try:
            since = db.normalize_day(published_from)
            until = db.normalize_day_end(published_to)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        sources = _split_multi(source)
        _, tags = load_vocab(s.vocab_dir)
        _, categories = load_categories(s.vocab_dir)
        requested_mode = (mode or s.search_mode or "semantic").strip().lower()
        if requested_mode not in ("semantic", "keyword", "hybrid"):
            raise HTTPException(status_code=422, detail=f"未知检索模式: {mode}")
        # 文号/数字类查询自动 hybrid；自然语言查询保持纯 semantic。
        use_hybrid = requested_mode == "hybrid" or (
            requested_mode == "semantic" and search_semantic.is_doc_number_query(q)
        )
        conn = connect(s)
        history_id: int | None = None
        try:
            semantic_result: dict | None = None
            runtime = getattr(app.state, "model_runtime", None)
            runtime_available = bool(
                runtime is not None and getattr(runtime, "available", False)
            )
            fallback_code = ""
            fallback_message = ""
            if requested_mode in ("semantic", "hybrid"):
                if not runtime_available:
                    if s.embedding_backend == "none":
                        fallback_code = "embedding_backend_disabled"
                        fallback_message = "语义检索未启用，已使用关键词检索"
                    else:
                        fallback_code = "local_model_unavailable"
                        fallback_message = "本地语义模型不可用，已使用关键词检索"
                else:
                    try:
                        semantic_result = search_semantic.search_semantic(
                            conn,
                            raw_query=q,
                            tags=tags,
                            runtime=runtime,
                            embedding_model=s.local_embed_model,
                            rerank_model=s.local_rerank_model,
                            category_order=tuple(c.id for c in categories),
                            categories=_split_multi(category),
                            industries=_split_multi(industry),
                            sources=sources,
                            published_from=since,
                            published_to=until,
                            min_relevance=min_relevance,
                            value_band=band,
                            value_active=value_active,
                            per_category=per_category,
                            include_body=include_body,
                            sort=sort,
                            embed_max_chars=s.embed_max_chars,
                            rerank_max_per_category=s.rerank_max_per_category,
                            rerank_doc_chars=s.rerank_doc_chars,
                            rerank_min_score=s.rerank_min_score,
                            rerank_enabled=s.rerank_enabled,
                            candidate_k=s.search_candidate_k,
                            rerank_k=s.search_rerank_k,
                            rerank_timeout_seconds=s.rerank_timeout_seconds,
                            hybrid=use_hybrid,
                            keyword_top=s.hybrid_keyword_top,
                            query_cache_enabled=s.query_embed_cache_enabled,
                            query_cache_ttl_seconds=s.query_embed_cache_ttl_seconds,
                            query_cache_max_entries=s.query_embed_cache_max_entries,
                            query_preprocess_version=s.query_embed_preprocess_version,
                            settings=s,
                        )
                    except search_semantic.SemanticSearchUnavailable as exc:
                        LOG.warning("语义检索不可用，回退关键词路径（%s）", type(exc).__name__)
                        detail = str(exc)
                        if "重排" in detail:
                            fallback_code = "hybrid_rerank_unavailable"
                            fallback_message = "重排模型不可用，已使用关键词检索"
                        elif "嵌入向量" in detail or "还没有" in detail:
                            fallback_code = "embeddings_missing"
                            fallback_message = "语义索引尚未建立，已使用关键词检索"
                        else:
                            fallback_code = "semantic_unavailable"
                            fallback_message = "语义检索暂不可用，已使用关键词检索"
                    except Exception:  # runtime 抛错也必须回退，不能把检索打成 500
                        LOG.exception("语义检索失败，回退关键词路径")
                        fallback_code = "semantic_error"
                        fallback_message = "语义检索暂时不可用，已使用关键词检索"
            if semantic_result is not None:
                result = semantic_result
                result["semantic_status"] = "ok"
                result["fallback_reason"] = ""
                result["fallback_message"] = ""
            else:
                result = db.search_grouped(
                    conn,
                    raw_query=q,
                    tags=tags,
                    category_order=tuple(c.id for c in categories),
                    # 与 source 共用 _split_multi：?category= 传空串时 FastAPI 给出 [""]，
                    # 直接透传会让 SQL 变成 COALESCE(category,'') IN ('')，只命中「分类上线
                    # 前的历史 NULL 行」，静默返回一堆与用户意图无关的结果。空串一律当「没传」
                    # ——注意过滤后可能变成空列表，而 search_candidates 把空列表当作「筛选后
                    # 无结果」，所以 _split_multi 收尾返回 None（不传），否则 ?category= 反而
                    # 返回空集。逗号写法（?category=a,b）同样拆开，理由见 _split_multi。
                    categories=_split_multi(category),
                    industries=_split_multi(industry),
                    sources=sources,
                    published_from=since,
                    published_to=until,
                    min_relevance=min_relevance,
                    value_band=band,
                    value_active=value_active,
                    per_category=per_category,
                    include_body=include_body,
                    sort=sort,
                )
                result["mode"] = "keyword"
                if requested_mode in ("semantic", "hybrid"):
                    code = fallback_code or "semantic_error"
                    message = fallback_message or "语义检索暂时不可用，已使用关键词检索"
                    result["semantic_status"] = "fallback"
                    result["fallback_reason"] = code
                    result["fallback_message"] = message
                    result["semantic"] = {
                        "fallback_reason": message,
                        "fallback_code": code,
                        "fallback_message": message,
                    }
                else:
                    result["semantic_status"] = "not_requested"
                    result["fallback_reason"] = ""
                    result["fallback_message"] = ""
            result["semantic_candidates_truncated"] = bool(
                result.get("semantic_candidates_truncated", False)
            )
            existing_cov = result.get("embedding_coverage")
            if (
                isinstance(existing_cov, dict)
                and existing_cov.get("model") == s.local_embed_model
            ):
                coverage = {
                    **existing_cov,
                    "runtime_available": runtime_available,
                }
            else:
                coverage = db.embedding_coverage_summary(conn, model=s.local_embed_model)
                coverage["runtime_available"] = runtime_available
            result["embedding_coverage"] = coverage
        finally:
            conn.close()
        groups = result.get("groups") or []
        rendered_count = sum(
            len(group.get("items") or [])
            for group in groups
            if isinstance(group, dict)
        )
        truncated = bool(result.get("truncated"))
        group_truncated = any(
            isinstance(group, dict)
            and len(group.get("items") or []) < int(group.get("count") or 0)
            for group in groups
        )
        result["count"] = rendered_count
        result["total_scope"] = "lower_bound" if truncated else "exact"
        result["has_more"] = bool(
            truncated
            or group_truncated
            or rendered_count < int(result.get("total") or 0)
        )
        result["offset"] = 0
        _shape_search_result(result, value_active=value_active)
        # 登录用户的检索自动留痕：前端不用额外发一次请求，点击归因
        # 只需拿返回的 search_history_id 回填 clicked_article_id。
        #
        # 留痕必须换一条独立连接，不能接着用上面那条。原来的写法在检索连接上
        # 直接写：一次 GET 会从「读」升级成「读+写事务」，8 个 worker 抢同一把
        # SQLite 写锁时最坏排到 busy_timeout（30s）；只读部署（库文件只读挂载）
        # 更是每次都抛 "attempt to write a readonly database"，被日志吞掉后
        # 变成一条没人看的 ERROR 噪声。
        user = getattr(request.state, "user", None)
        if user is not None:
            history_id = _record_search_quietly(
                s, user_id=int(user["id"]), query=q, result_count=int(result.get("total") or 0)
            )
        return {"data": result, "meta": {"search_history_id": history_id}}

    @app.get("/v1/articles/{article_id}")
    def article_detail(
        article_id: str,
        request: Request,
        record_history: bool = Query(
            default=True,
            description="已登录用户打开详情时是否自动记录浏览历史（默认 true；预取/后台请求可传 false）",
        ),
    ):
        s: Settings = app.state.settings
        user = getattr(request.state, "user", None)
        conn = connect(s)
        try:
            row = db.get_article(conn, article_id)
            if row is not None:
                row["is_favorite"] = (
                    accounts.is_favorite(conn, user_id=int(user["id"]), article_id=article_id)
                    if user is not None
                    else False
                )
                # WP9 契约 v2 article-detail additive 对齐：旧客户端/客户端 fixture
                # 读取 content/raw_content/images；保留后端既有 body/body_html。
                if "content" not in row:
                    row["content"] = row.get("body")
                if "raw_content" not in row:
                    row["raw_content"] = row.get("body")
                if "images" not in row:
                    row["images"] = []
                db.shape_value_row(row, value_active=s.value_v2_active)
                if s.value_v2_active:
                    vs = db.get_value_score(conn, article_id)
                    row["value_dimensions"] = vs["dimensions"] if vs else None
                    row["value_evidence"] = vs["evidence"] if vs else None
                else:
                    row["value_dimensions"] = None
                    row["value_evidence"] = None
        finally:
            conn.close()
        if row is None:
            return JSONResponse(
                status_code=404,
                content={
                    "error": {
                        "code": "article_not_found",
                        "message": f"未找到已分析文章: {article_id}",
                    }
                },
            )
        if user is not None and record_history:
            _record_history_quietly(s, user_id=int(user["id"]), article_id=article_id)
        return {"data": row}

    @app.get("/v1/articles/{article_id}/checklist")
    def article_checklist(article_id: str):
        """申报准备清单：由已抽取事实派生，按执行顺序排列。"""
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            row = db.get_article(conn, article_id)
            checklist = db.get_checklist(conn, article_id)
        finally:
            conn.close()
        if row is None:
            return JSONResponse(
                status_code=404,
                content={
                    "error": {
                        "code": "article_not_found",
                        "status": 404,
                        "message": f"未找到已分析文章: {article_id}",
                    }
                },
            )
        if (
            checklist is None
            or checklist_service.checklist_input_from_detail(row) is None
        ):
            return JSONResponse(
                status_code=404,
                content={
                    "error": {
                        "code": "checklist_not_found",
                        "status": 404,
                        "message": "该文章没有申报准备清单（未命中申报标签或生成失败）",
                    }
                },
            )
        return _checklist_data(row, checklist)

    @app.post("/v1/articles/{article_id}/checklist")
    def generate_article_checklist(
        article_id: str, request: Request, payload: ChecklistGenerateRequest | None = None
    ):
        """按需生成或重新生成申报准备清单。

        默认复用已有清单（幂等）；只有 force=true 才重新调用生成器。生成失败或
        文章不适用时返回可解释错误，不把「没有清单」伪装成 404 空结果。
        复用已有清单不写库也不调用 LLM，不要求操作员权限；只有真正要生成
        （无可用清单或 force=true）时才校验操作员权限，保留普通登录用户原有
        的只读复用流程。
        """
        s: Settings = app.state.settings
        force = bool(payload and payload.force)
        ctx = (
            idempotency.build_context(
                request,
                s,
                route="/v1/articles/{article_id}/checklist",
                payload={"article_id": article_id, "force": force},
            )
            if force
            else None
        )
        conn = _write_conn(s)
        try:
            if ctx is not None:
                conn.execute("BEGIN IMMEDIATE")
                hit = idempotency.lookup(conn, ctx)
                if hit is not None:
                    conn.rollback()
                    return idempotency.replay_response(hit)
                conn.rollback()
            row = db.get_article(conn, article_id)
            existing = None if force else db.get_checklist(conn, article_id)
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        if row is None:
            return JSONResponse(
                status_code=404,
                content={
                    "error": {
                        "code": "article_not_found",
                        "status": 404,
                        "message": f"未找到已分析文章: {article_id}",
                    }
                },
            )
        source = checklist_service.checklist_input_from_detail(row)
        if source is None:
            return JSONResponse(
                status_code=409,
                content={
                    "error": {
                        "code": "checklist_not_applicable",
                        "status": 409,
                        "message": "该文章不是项目申报类，或缺少可用的申报要素/正文，无法生成清单",
                    }
                },
            )
        if existing is not None:
            return _checklist_data(row, existing)
        _require_operator(request)
        # 清单生成会调用 LLM，和批量分析共用同一把非阻塞锁：既防重复烧 token，
        # 也避免多个并发 force 请求把上游打满。拿不到锁时明确返回 409。
        lock = app.state.analyze_lock
        if not lock.acquire(blocking=False):
            raise wire.http_error(
                409,
                "已有分析或清单生成任务在运行，请稍后再试",
                code="checklist_locked",
                retryable=False,
            )
        try:
            # 拿到全局锁后、调用 LLM/生成器前必须再次检查幂等键：并发同 key
            # 请求可能在初始（锁外）lookup 时尚未看到对方提交的记录；旧实现
            # 只在生成完成后才复查，会重复生成/重复计费。force=true 同样必须复查。
            if ctx is not None:
                conn = _write_conn(s)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    hit = idempotency.lookup(conn, ctx)
                    if hit is not None:
                        conn.rollback()
                        return idempotency.replay_response(hit)
                    conn.rollback()
                except BaseException:
                    if conn.in_transaction:
                        conn.rollback()
                    raise
                finally:
                    conn.close()
            # 等锁期间可能已有别的请求生成完成，或批处理完成重分类并删除了旧清单：
            # 非 force 必须在持锁后复查，并且按最新的文章行重新判断资格，
            # 避免按锁前的旧类别/旧正文重新写入已失效的清单。
            if not force:
                conn = _write_conn(s)
                try:
                    fresh_row = db.get_article(conn, article_id)
                    existing = db.get_checklist(conn, article_id)
                finally:
                    conn.close()
                if fresh_row is None:
                    return JSONResponse(
                        status_code=404,
                        content={
                            "error": {
                                "code": "article_not_found",
                                "status": 404,
                                "message": f"未找到已分析文章: {article_id}",
                            }
                        },
                    )
                row = fresh_row
                source = checklist_service.checklist_input_from_detail(row)
                if source is None:
                    return JSONResponse(
                        status_code=409,
                        content={
                            "error": {
                                "code": "checklist_not_applicable",
                                "status": 409,
                                "message": "该文章不是项目申报类，或缺少可用的申报要素/正文，无法生成清单",
                            }
                        },
                    )
                if existing is not None:
                    return _checklist_data(row, existing)
            try:
                result = checklist_service.build_for_input(s, source)
            except LLMPauseError as exc:
                raise _llm_pause_http(exc) from exc
            items = checklist_service.items_payload(result)
            conn = _write_conn(s)
            try:
                conn.execute("BEGIN IMMEDIATE")
                if ctx is not None:
                    hit = idempotency.lookup(conn, ctx)
                    if hit is not None:
                        conn.rollback()
                        return idempotency.replay_response(hit)
                db.save_checklist(
                    conn,
                    article_id=article_id,
                    engine=result.engine,
                    items=items,
                    commit=False,
                )
                checklist = db.get_checklist(conn, article_id)
                if checklist is None:  # pragma: no cover - save_checklist 成功时不会发生
                    raise wire.http_error(
                        500,
                        "清单已生成但读取失败",
                        code="internal_error",
                        retryable=True,
                    )
                payload_dict = _checklist_data(row, checklist)
                body = wire.success_body(payload_dict)
                if ctx is not None:
                    idempotency.store(conn, ctx, status_code=200, body=body)
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()
        finally:
            lock.release()
        if ctx is not None:
            return JSONResponse(status_code=200, content=body)
        return payload_dict

    @app.get("/v1/notifications")
    def notifications(
        request: Request,
        limit: int = Query(default=20, ge=1, le=100),
        unread_only: bool = Query(default=False),
    ) -> dict:
        """站内消息提醒：新分析出的项目申报类公告。

        unread 是「当前用户未读数」：登录用户按 notification_reads 统计，未登录只读模式
        回退为全库未读数；它不受 unread_only 影响——铃铛角标要的是它，下拉列表才需要只看未读。
        列表带文章跳转所需的 article_id/url。
        """
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            user = _notification_reader(request)
            items, total, unread = db.list_notifications(
                conn,
                user_id=int(user["id"]) if user is not None else None,
                limit=limit,
                unread_only=unread_only,
            )
        finally:
            conn.close()
        return {
            "data": items,
            "meta": _page_meta(
                total=total,
                count=len(items),
                limit=limit,
                offset=0,
                as_of=analysis_contract.format_utc(),
                extra={"unread": unread},
                include_legacy_count_key=True,
            ),
        }

    @app.post("/v1/notifications/read-all")
    def notifications_read_all(request: Request) -> dict:
        s: Settings = app.state.settings
        conn = _write_conn(s)
        try:
            user = _notification_reader(request, write=True)
            updated = db.mark_all_notifications_read(
                conn, user_id=int(user["id"]) if user is not None else None
            )
        finally:
            conn.close()
        return {"data": {"updated": updated, "unread": 0}}

    @app.post("/v1/notifications/{notification_id}/read")
    def notification_read(notification_id: int, request: Request) -> dict:
        s: Settings = app.state.settings
        conn = _write_conn(s)
        try:
            user = _notification_reader(request, write=True)
            item = db.mark_notification_read(
                conn,
                notification_id,
                user_id=int(user["id"]) if user is not None else None,
            )
        finally:
            conn.close()
        if item is None:
            raise wire.http_error(
                404, f"未找到通知: {notification_id}", code="not_found", retryable=False
            )
        return {"data": item}

    @app.get("/v1/schemas")
    def schemas() -> dict:
        s: Settings = app.state.settings
        data = [
            {
                "schema_id": sc.schema_id,
                "name": sc.name,
                "category": sc.category,
                "trigger_tags": list(sc.trigger_tags),
                "fields": [f["name"] for f in sc.fields],
            }
            for sc in load_schemas(s.vocab_dir / "schemas")
        ]
        return {"data": data}

    @app.get("/v1/extractions")
    def extractions(
        schema: str = Query(default="project_application"),
        field: str | None = Query(default=None),
        due_before: str | None = Query(
            default=None, description="仅返回截止日期不晚于该值的记录 (YYYY-MM-DD)"
        ),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict:
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            rows = db.list_extractions(conn, schema_id=schema, field=field, due_before=due_before, limit=limit)
        finally:
            conn.close()
        return {"data": rows, "meta": {"returned": len(rows), "limit": limit, "schema": schema}}

    @app.get("/v1/runs")
    def runs(limit: int = Query(default=20, ge=1, le=100)) -> dict:
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            rows = db.list_runs(conn, limit)
        finally:
            conn.close()
        for row in rows:
            if isinstance(row, dict) and row.get("detail"):
                row["detail"] = telemetry.sanitize_stored_detail(row["detail"], s)
        return {"data": rows}

    @app.get("/v1/stats/llm")
    def llm_stats(hours: int = Query(default=24, ge=1, le=720)) -> dict:
        """阶段耗时/attempt/token/fallback/队列/缓存/provider 聚合（无高基数 article_id）。"""
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            data = telemetry.collect_llm_stats(conn, s, hours=hours)
        finally:
            conn.close()
        return {"data": data}

    @app.get("/v1/stats/embeddings")
    def embedding_stats() -> dict:
        """只读 embedding backlog/coverage health（无 article_id/正文）。"""
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            data = backfill_embeddings.embedding_health(
                s, conn=conn, runtime=getattr(app.state, "model_runtime", None)
            )
        finally:
            conn.close()
        return {"data": data}

    @app.post("/v1/jobs")
    def create_job(body: AnalyzeJobRequest, request: Request):
        """Submit an async analysis batch. Same payload while queued/running reuses the job."""
        _require_operator(request)
        s: Settings = app.state.settings
        jobs: JobManager = app.state.jobs
        ctx = idempotency.build_context(
            request,
            s,
            route="/v1/jobs",
            payload=body.model_dump(mode="json"),
        )

        def _build_response(job: dict[str, Any]) -> dict[str, Any]:
            safe = _safe_job(job, s) or {}
            return wire.success_body({"data": {**safe, "idempotent_replay": False}})

        try:
            if ctx is None:
                job = jobs.submit(
                    limit=body.limit, force=body.force, concurrency=body.concurrency
                )
                return JSONResponse(status_code=202, content=_build_response(job))
            job, hit = jobs.submit(
                limit=body.limit,
                force=body.force,
                concurrency=body.concurrency,
                idempotency_ctx=ctx,
                response_builder=_build_response,
            )
            if hit is not None:
                return idempotency.replay_response(hit, mark_replay_in_data=True)
            return JSONResponse(status_code=202, content=_build_response(job))
        except JobQueueFull as exc:
            raise wire.http_error(
                429,
                "待处理作业过多，请稍后再试",
                code="too_many_jobs",
                retryable=True,
                retry_after_seconds=2,
            ) from exc

    @app.get("/v1/jobs")
    def list_jobs(
        request: Request,
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        status: str | None = Query(default=None),
    ) -> dict:
        _require_operator(request)
        s: Settings = app.state.settings
        status_value = (status or "").strip().lower() or None
        if status_value is not None and status_value not in db.JOB_STATUSES:
            raise wire.http_error(
                422,
                f"未知作业状态: {status}",
                code="validation_error",
                details=[
                    {
                        "loc": ["query", "status"],
                        "msg": f"可选值: {', '.join(db.JOB_STATUSES)}",
                        "type": "value_error",
                    }
                ],
                retryable=False,
            )
        conn = connect(s)
        try:
            rows, total = db.list_analysis_jobs_page(
                conn,
                limit,
                offset=offset,
                status=status_value,
                max_attempts=s.stage_max_attempts,
            )
        finally:
            conn.close()
        return {
            "data": [_safe_job(row, s) for row in rows],
            "meta": _page_meta(
                total=total,
                count=len(rows),
                limit=limit,
                offset=offset,
                as_of=analysis_contract.format_utc(),
            ),
        }

    @app.get("/v1/jobs/{job_id}")
    def get_job(job_id: str, request: Request) -> dict:
        _require_operator(request)
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            job = db.get_analysis_job(conn, job_id, max_attempts=s.stage_max_attempts)
        finally:
            conn.close()
        if job is None:
            raise wire.http_error(
                404, "未找到分析任务", code="job_not_found", retryable=False
            )
        return {"data": _safe_job(job, s)}

    @app.get("/v1/jobs/{job_id}/stages")
    def get_job_stages(
        job_id: str,
        request: Request,
        status: str | None = Query(default=None),
        stage: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict:
        """WP3: queryable durable stage state model for a job's analysis run."""
        _require_operator(request)
        s: Settings = app.state.settings
        conn = connect(s)
        try:
            row = conn.execute(
                "SELECT id, analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
            ).fetchone()
            if row is None:
                raise wire.http_error(
                    404, "未找到分析任务", code="job_not_found", retryable=False
                )
            from app import stage_queue

            if status is not None and str(status).strip().lower() not in stage_queue.STAGE_STATES:
                raise wire.http_error(
                    422,
                    f"unknown stage status: {status}",
                    code="validation_error",
                    retryable=False,
                )
            run_id = row["analysis_run_id"]
            if run_id is None:
                return {
                    "data": [],
                    "meta": {
                        "job_id": job_id,
                        "analysis_run_id": None,
                        "count": 0,
                        "limit": limit,
                        "offset": offset,
                        "status": status,
                        "stage": stage,
                    },
                }
            try:
                rows = stage_queue.load_stage_state(
                    conn,
                    run_id=int(run_id),
                    status=str(status).strip().lower() if status is not None else None,
                    stage=stage,
                    limit=limit,
                    offset=offset,
                )
            except ValueError as exc:
                raise wire.http_error(
                    422, str(exc), code="validation_error", retryable=False
                ) from exc
        finally:
            conn.close()
        sanitized: list[dict] = []
        for item in rows:
            out = dict(item)
            for key in (
                "created_at", "queued_at", "started_at", "finished_at", "updated_at",
                "lease_until", "next_attempt_at", "retry_after_at", "retry_at",
            ):
                if out.get(key) is not None:
                    out[key] = format_job_time(out[key])
            out["article_id"] = telemetry.pseudonym(out.pop("article_id", ""))
            out["article_ref"] = out["article_id"]
            out.pop("article_id", None)
            if out.get("error_summary"):
                out["error_summary"] = telemetry.sanitize_stored_error(
                    out["error_summary"], s
                )
            sanitized.append(out)
        return {
            "data": sanitized,
            "meta": {
                "job_id": job_id,
                "analysis_run_id": int(run_id),
                "count": len(sanitized),
                "limit": limit,
                "offset": offset,
                "status": status,
                "stage": stage,
            },
        }

    @app.post("/v1/jobs/{job_id}/resume")
    def resume_job(job_id: str, request: Request):
        _require_operator(request)
        jobs: JobManager = app.state.jobs
        try:
            job = jobs.resume(job_id)
        except LookupError as exc:
            raise wire.http_error(
                404, "未找到分析任务", code="job_not_found", retryable=False
            ) from exc
        except ValueError as exc:
            raise wire.http_error(
                409, str(exc), code="job_not_resumable", retryable=False
            ) from exc
        except (JobQueueFull, RuntimeError) as exc:
            raise wire.http_error(
                409,
                "当前无法恢复作业，请稍后再试",
                code="job_not_resumable",
                retryable=False,
            ) from exc
        return JSONResponse(
            status_code=202,
            content={"data": _safe_job(job, app.state.settings)},
        )

    @app.post("/v1/jobs/{job_id}/cancel")
    def cancel_job(job_id: str, request: Request):
        _require_operator(request)
        jobs: JobManager = app.state.jobs
        try:
            job = jobs.cancel(job_id)
        except LookupError as exc:
            raise wire.http_error(
                404, "未找到分析任务", code="job_not_found", retryable=False
            ) from exc
        except ValueError as exc:
            raise wire.http_error(
                409, str(exc), code="job_not_cancellable", retryable=False
            ) from exc
        return JSONResponse(
            status_code=200,
            content={"data": _safe_job(job, app.state.settings)},
        )

    @app.exception_handler(RequestValidationError)
    async def validation_handler(request: Request, exc: RequestValidationError):
        details = _sanitize_validation_details(exc.errors())
        return JSONResponse(
            status_code=422,
            content={
                "error": {
                    "code": "validation_error",
                    "status": 422,
                    "message": "请求参数校验失败",
                    "details": details,
                    "retryable": False,
                },
            },
        )

    @app.exception_handler(sqlite3.OperationalError)
    async def sqlite_op_error_handler(request: Request, exc: sqlite3.OperationalError):
        """兜底映射：任何漏掉显式处理的写端点也不该把「库忙/库只读」变成 500。

        逐路由复制 try/except 一定会漏（新增端点、被 accounts/db 内部再次抛出的
        路径）。这里按错误性质统一给 503 + Retry-After：客户端能区分「等一会儿
        重试」和「服务挂了」，日志里也留了完整类型与消息。
        """
        mapped = _write_failure(exc)
        if mapped is None:
            LOG.error("数据库操作失败：%s", exc, exc_info=True)
            return JSONResponse(
                status_code=500,
                content={
                    "error": {
                        "code": "internal_error",
                        "status": 500,
                        "message": "数据库操作失败",
                        "retryable": True,
                    }
                },
            )
        error: dict[str, Any] = {
            "status": mapped.status_code,
            "message": str(mapped.detail),
        }
        code = getattr(mapped, "error_code", None)
        if code:
            error["code"] = code
        retryable = getattr(mapped, "error_retryable", None)
        if retryable is not None:
            error["retryable"] = retryable
        retry_after = getattr(mapped, "error_retry_after_seconds", None)
        if retry_after is not None:
            error["retry_after_seconds"] = retry_after
        return JSONResponse(
            status_code=mapped.status_code,
            content={"error": error},
            headers=getattr(mapped, "headers", None),
        )

    @app.exception_handler(namespace_guard.NamespaceBindingError)
    async def namespace_binding_error_handler(
        request: Request, exc: namespace_guard.NamespaceBindingError
    ):
        status_code = (
            409 if exc.reason == namespace_guard.REASON_CONFLICT else 503
        )
        return JSONResponse(
            status_code=status_code,
            content={
                "error": {
                    "code": exc.reason,
                    "status": status_code,
                    "message": str(exc),
                    "retryable": False,
                }
            },
        )

    @app.exception_handler(HTTPException)
    async def http_exc_handler(request, exc: HTTPException):
        # headers 必须透传：503 + Retry-After 里，Retry-After 只存在于 exc.headers，
        # 不带给客户端的话「稍后重试」这个语义就丢了，客户端只能硬撞。
        error: dict[str, Any] = {
            "status": exc.status_code,
            "message": str(exc.detail),
        }
        code = getattr(exc, "error_code", None)
        if code:
            error["code"] = code
        details = getattr(exc, "error_details", None)
        if details is not None:
            error["details"] = details
        retryable = getattr(exc, "error_retryable", None)
        if retryable is not None:
            error["retryable"] = retryable
        retry_after = getattr(exc, "error_retry_after_seconds", None)
        if retry_after is not None:
            error["retry_after_seconds"] = retry_after
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": error},
            headers=getattr(exc, "headers", None),
        )

    # 最后注册：Starlette 后注册的中间件位于外层，才能把鉴权中间件直接返回的 401
    # 也包进统一信封。
    wire.install(app)
    return app


app = create_app()
