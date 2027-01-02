"""Read-only client for the upstream news-crawler `/v1` API.

The upstream contract (verified against news_api/models.py) is:

    GET /v1/articles?status=&page=&page_size=&order=&published_from=&published_to=
    -> {"data": [ArticleOut...], "meta": {page, page_size, total, total_pages, has_next}}

ArticleOut fields used here: id, source, url, title, published_at,
published_at_utc, timezone, content, raw_content, content_length, updated_at.

`raw_content` is only populated on the detail endpoint, so the list call is
cheap: we pull metadata first and fetch bodies for the articles we actually
analyse.
"""

from __future__ import annotations

import json
import logging
import re
import unicodedata
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import httpx

from app import concurrency as concurrency_mod
from app import telemetry
from app.settings import Settings

LOG = logging.getLogger("news_insight.news_client")

# 上游 /v1/articles 的 page_size 上限是 100（news_api/app.py: Query(20, ge=1, le=100)）。
# 这里不能跟随 limit 放大，否则 limit>100 会被上游 422 拒绝并静默回退演示数据。
_MAX_PAGE_SIZE = 100

_MAX_UPSTREAM_REASON_CHARS = 300
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]+")


class UpstreamError(RuntimeError):
    """Raised when the news-crawler API is unreachable or returns an error."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        fallbackable: bool = True,
        upstream_message: str = "",
    ):
        super().__init__(message)
        self.status_code = status_code
        # 4xx 是本端参数/鉴权问题，回退演示数据只会掩盖错误；只有网络/5xx 才允许 auto 回退。
        self.fallbackable = fallbackable
        # 上游可读原因（单行、去控制字符、限长）；无原因时为空串。
        self.upstream_message = upstream_message


def sanitize_upstream_reason(
    value: Any, *, max_chars: int = _MAX_UPSTREAM_REASON_CHARS
) -> str:
    """把上游错误压成单行、去控制字符并限长，不携带堆栈或大响应体。"""
    if value is None:
        return ""
    text = value if isinstance(value, str) else str(value)
    # 去掉孤立代理项等无法按 UTF-8 编码的字符，避免后续 JSON/HTTP 编码 500。
    text = text.encode("utf-8", "ignore").decode("utf-8", "ignore")
    # 先截断再做正则/空白归一，避免对超大响应体做全量处理。
    text = text[: max_chars * 4]
    text = _CONTROL_CHARS_RE.sub(" ", text)
    # 剥离 Unicode Cf 格式字符（双向控制符、零宽字符等）。
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Cf")
    text = " ".join(text.split())
    if len(text) > max_chars:
        text = text[:max_chars].rstrip()
    return text


def _reason_text(value: Any) -> str:
    if isinstance(value, str):
        return sanitize_upstream_reason(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return sanitize_upstream_reason(str(value))
    return ""


def _upstream_reason_from_body(body: Any) -> str:
    """按 error.message / error.detail / detail(str) / message 顺序取可读原因。"""
    if not isinstance(body, dict):
        return ""
    error = body.get("error")
    if isinstance(error, dict):
        for key in ("message", "detail"):
            reason = _reason_text(error.get(key))
            if reason:
                return reason
    for key in ("detail", "message", "msg"):
        reason = _reason_text(body.get(key))
        if reason:
            return reason
    return ""


def _header_value(headers: Any, name: str) -> str:
    if headers is None:
        return ""
    try:
        value = headers.get(name)
    except (AttributeError, TypeError):
        value = None
    if value is not None:
        return str(value)
    try:
        for key, candidate in headers.items():
            if str(key).lower() == name.lower():
                return str(candidate)
    except (AttributeError, TypeError):
        return ""
    return ""


def _looks_like_html_response(resp: Any) -> bool:
    """上游/网关 HTML 错误页（Nginx 404 等）不能作为业务可读原因透传。"""
    content_type = _header_value(getattr(resp, "headers", None), "content-type").lower()
    if "text/html" in content_type or "application/xhtml" in content_type:
        return True
    text = getattr(resp, "text", "")
    if not isinstance(text, str):
        text = str(text or "")
    return text.lstrip().startswith("<")


def _response_text_fallback(resp: Any) -> str:
    if _looks_like_html_response(resp):
        return ""
    return sanitize_upstream_reason(getattr(resp, "text", ""))


def _upstream_reason_from_response(resp: Any) -> str:
    # HTML 错误页（Content-Type 为 HTML 或文本以 < 开头）一律不透传，
    # 即使网关误把 HTML 标成 JSON 也不把原始页面带进业务错误消息。
    if _looks_like_html_response(resp):
        return ""
    try:
        body = resp.json()
    except ValueError:
        return _response_text_fallback(resp)
    return _upstream_reason_from_body(body) or _response_text_fallback(resp)


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


@dataclass
class NewsArticle:
    id: str
    source: str
    url: str
    title: str
    published_at: str | None
    published_at_utc: str | None
    timezone: str
    content: str | None
    raw_content: str | None
    content_length: int
    updated_at: str | None
    body_html: str | None = None
    # False = 详情接口没拿到（正文为空不代表文章没正文），调用方不应据此定档
    body_ok: bool = True
    # 库中已保存的大类（categories.json 缺失的降级重跑时沿用，不来自上游）
    stored_category: str = ""

    @property
    def body(self) -> str:
        """Best available body text, preferring the paragraph-preserving one."""
        return (self.raw_content or self.content or "").strip()

    @classmethod
    def from_payload(cls, row: dict[str, Any]) -> NewsArticle:
        return cls(
            id=str(row.get("id") or ""),
            source=str(row.get("source") or ""),
            url=str(row.get("url") or ""),
            title=str(row.get("title") or row.get("list_title") or ""),
            published_at=row.get("published_at"),
            published_at_utc=row.get("published_at_utc"),
            timezone=str(row.get("timezone") or "Asia/Shanghai"),
            content=row.get("content"),
            raw_content=row.get("raw_content"),
            body_html=row.get("body_html"),
            content_length=_to_int(row.get("content_length")),
            updated_at=row.get("updated_at"),
        )


class NewsClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        # auto 模式回退到演示数据时记录原因，供 pipeline 写进 runs.detail
        self.fallback_reason = ""
        # 懒创建：测试会替换 httpx.Client，构造时不要提前实例化。
        self._http: httpx.Client | None = None

    def _client(self) -> httpx.Client:
        if self._http is None:
            self._http = httpx.Client(timeout=self.settings.news_timeout)
        return self._http

    def close(self) -> None:
        if self._http is not None:
            self._http.close()
            self._http = None

    # ------------------------------------------------------------------ live
    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.settings.news_api_key:
            headers["X-API-Key"] = self.settings.news_api_key
        return headers

    def _live_list(self, page: int, page_size: int, order: str) -> dict[str, Any]:
        url = f"{self.settings.news_base_url}/v1/articles"
        params: dict[str, str | int] = {
            "status": "ok",
            "page": page,
            "page_size": page_size,
            "order": order,
        }
        try:
            resp = self._client().get(url, params=params, headers=self._headers())
        except httpx.HTTPError as exc:  # network/DNS/timeout
            raise UpstreamError(f"无法连接新闻 API {url}: {exc}") from exc
        if resp.status_code == 401:
            raise UpstreamError(
                "新闻 API 拒绝访问：NEWS_API_KEY 缺失或无效（需 X-API-Key）",
                status_code=401,
                fallbackable=False,
            )
        if resp.status_code >= 400:
            raise UpstreamError(
                f"新闻 API 返回 {resp.status_code}: {resp.text[:200]}",
                status_code=resp.status_code,
                fallbackable=resp.status_code >= 500,
            )
        try:
            return resp.json()
        except ValueError as exc:
            raise UpstreamError(f"新闻 API 返回非 JSON: {exc}") from exc

    def _live_detail(self, article_id: str) -> dict[str, Any]:
        url = f"{self.settings.news_base_url}/v1/articles/{quote(str(article_id), safe='')}"
        try:
            resp = self._client().get(url, headers=self._headers())
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            raise UpstreamError(f"获取文章详情失败 {article_id}: {exc}") from exc
        if resp.status_code >= 400:
            raise UpstreamError(
                f"文章详情 {article_id} 返回 {resp.status_code}",
                status_code=resp.status_code,
                fallbackable=resp.status_code >= 500,
            )
        try:
            payload = resp.json()
        except ValueError as exc:
            raise UpstreamError(f"文章详情 {article_id} 返回非 JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise UpstreamError(f"文章详情 {article_id} 返回格式不正确")
        return payload

    # ------------------------------------------------------------------ demo
    def _demo_rows(self) -> list[dict[str, Any]]:
        path = self.settings.fixtures_dir / "articles.json"
        if not path.exists():
            raise UpstreamError(f"演示数据缺失: {path}")
        payload = json.loads(path.read_text(encoding="utf-8"))
        rows = payload.get("data") if isinstance(payload, dict) else payload
        if not isinstance(rows, list):
            raise UpstreamError(f"演示数据格式不正确: {path}")
        return rows

    # --------------------------------------------------------------- public
    def list_articles(self, limit: int, offset: int = 0) -> tuple[list[NewsArticle], str]:
        """Return up to limit articles and the mode actually used.

        Live mode pages through /v1/articles until enough rows are collected.
        A single request would silently cap a 10k-article batch at one page.
        """
        if self.settings.news_source_mode == "demo":
            rows = self._demo_rows()
            return [NewsArticle.from_payload(r) for r in rows[offset : offset + limit]], "demo"

        try:
            page_size = max(1, min(max(limit, self.settings.news_page_size), _MAX_PAGE_SIZE))
            rows = []
            page = 1
            while len(rows) < offset + limit:
                payload = self._live_list(page=page, page_size=page_size, order="published_desc")
                batch = payload.get("data") or []
                if not batch:
                    break
                rows.extend(batch)
                meta = payload.get("meta") or {}
                total_pages = _to_int(meta.get("total_pages")) or 0
                if not meta.get("has_next") or (total_pages and page >= total_pages):
                    break
                page += 1
            return [NewsArticle.from_payload(r) for r in rows][offset : offset + limit], "live"
        except UpstreamError as exc:
            if self.settings.news_source_mode == "live" or not exc.fallbackable:
                raise
            LOG.warning(
                "上游不可用，回退到内置演示数据: %s",
                telemetry.sanitize_upstream_text(exc, self.settings),
            )
            self.fallback_reason = str(exc)
            rows = self._demo_rows()
            return [NewsArticle.from_payload(r) for r in rows][offset : offset + limit], "demo"

    def get_article(self, article_id: str) -> dict[str, Any]:
        """Fetch one article's detail payload, normalized to the inner `data` object.

        Public single-article access exists for the body backfill: walking the
        paginated list to find one id would re-download the whole catalogue.
        """
        detail = self._live_detail(article_id)
        if isinstance(detail, dict) and isinstance(detail.get("data"), dict):
            detail = detail["data"]
        if not isinstance(detail, dict):
            raise UpstreamError(f"文章详情 {article_id} 返回格式不正确")
        return detail

    # ---------------------------------------------------------- admin sites
    def _admin_call(
        self, method: str, path: str, payload: dict[str, Any] | None = None
    ) -> Any:
        if self.settings.news_source_mode == "demo":
            raise UpstreamError("NEWS_SOURCE_MODE=demo 不访问网络", fallbackable=False)
        url = f"{self.settings.news_base_url}{path}"
        try:
            resp = self._client().request(
                method, url, headers=self._headers(), json=payload
            )
        except httpx.HTTPError as exc:
            raise UpstreamError(f"无法连接新闻 API {url}: {exc}") from exc
        if resp.status_code == 404:
            raise UpstreamError(
                "站点不存在",
                status_code=404,
                fallbackable=False,
                upstream_message=_upstream_reason_from_response(resp),
            )
        if resp.status_code >= 400:
            reason = _upstream_reason_from_response(resp)
            detail = reason or _response_text_fallback(resp)
            suffix = f": {detail}" if detail else ""
            raise UpstreamError(
                f"新闻 API 返回 {resp.status_code}{suffix}",
                status_code=resp.status_code,
                fallbackable=False,
                upstream_message=reason,
            )
        if resp.status_code == 204 or not resp.content:
            return None
        try:
            body = resp.json()
        except ValueError as exc:
            raise UpstreamError(f"新闻 API 返回非 JSON: {exc}") from exc
        if isinstance(body, dict) and "data" in body:
            return body["data"]
        return body

    def list_sites(self) -> list[dict[str, Any]]:
        data = self._admin_call("GET", "/v1/admin/sites")
        return data if isinstance(data, list) else []

    def create_site(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._admin_call("POST", "/v1/admin/sites", payload) or {}

    def update_site(self, name: str, payload: dict[str, Any]) -> dict[str, Any]:
        # 站点名允许中文；不编码时 httpx 虽能兜底，但路径里的 ?/# 会被当成
        # 查询串/片段，导致更新到错误的站点。
        return self._admin_call("PUT", f"/v1/admin/sites/{quote(name, safe='')}", payload) or {}

    def delete_site(self, name: str) -> None:
        self._admin_call("DELETE", f"/v1/admin/sites/{quote(name, safe='')}")

    def hydrate_bodies(self, articles: Iterable[NewsArticle], mode: str) -> list[NewsArticle]:
        """Fill in body text. Demo rows already carry it; live rows need the detail call."""
        items = list(articles)
        if mode != "live":
            return items
        # 同一个 article_id 不应因上游分页抖动被分析两次（也会重复烧 LLM 额度）。
        seen: set[str] = set()
        unique: list[NewsArticle] = []
        for art in items:
            if art.id and art.id in seen:
                continue
            seen.add(art.id)
            unique.append(art)
        items = unique
        pending = [art for art in items if not art.body]
        if not pending:
            return items

        def _fill(art: NewsArticle) -> None:
            try:
                detail = self.get_article(art.id)
            except (UpstreamError, ValueError, KeyError, TypeError) as exc:
                LOG.warning(
                    "详情获取失败，标记待重试 %s: %s",
                    telemetry.pseudonym(art.id),
                    telemetry.sanitize_upstream_text(exc, self.settings),
                )
                art.body_ok = False
                return
            merged = NewsArticle.from_payload({**detail, "id": art.id})
            # keep list-level fields if the detail payload omits them
            art.title = merged.title or art.title
            art.published_at_utc = merged.published_at_utc or art.published_at_utc
            art.published_at = merged.published_at or art.published_at
            art.content = merged.content
            art.raw_content = merged.raw_content
            art.body_html = merged.body_html
            art.content_length = merged.content_length or art.content_length

        def fill(art: NewsArticle) -> None:
            # WP4: per-source fetch ceiling (shared across instances); waits hold no DB tx.
            # WP3: DB lease makes the per-source ceiling shared across worker processes.
            handle = concurrency_mod.acquire(
                self.settings,
                "news_source",
                art.source or "unknown",
                self.settings.news_source_max_concurrency,
                timeout=None,
                lease_seconds=max(
                    float(getattr(self.settings, "concurrency_lease_seconds", 300) or 300),
                    float(getattr(self.settings, "news_timeout", 15.0) or 15.0) * 2.0 + 30.0,
                ),
            )
            if handle is None:
                _fill(art)
                return
            try:
                _fill(art)
            finally:
                handle.release()

        concurrency = max(1, min(self.settings.news_detail_concurrency, len(pending)))
        if concurrency == 1:
            for art in pending:
                fill(art)
        else:
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                list(pool.map(fill, pending))
        return items
