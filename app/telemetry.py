"""WP2 LLM 成本/延迟遥测、预算保护、熔断与脱敏辅助。

设计约束：
- 物理 attempt 与逻辑 stage 分开持久化到 SQLite（llm_attempts / llm_stage_events）；
- 任何遥测写入/读取失败只累计 dropped 计数，绝不向业务抛错；
- 持久化字段不包含 prompt、正文、API key、Cookie 或请求头，article_ref 为不可逆短哈希；
- 价格表来自版本化本地 JSON 或环境变量，缺失价格时 cost 为 NULL 并在报表标注缺失比例；
- 预算 hard limit 在物理请求前检查，soft limit 只告警标记，不阻断。
"""

from __future__ import annotations

import contextlib
import contextvars
import datetime as dt
import hashlib
import json
import logging
import math
import re
import sqlite3
import threading
import time
import uuid
from collections import Counter, defaultdict, deque
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from app import analysis_contract

LOG = logging.getLogger("news_insight.telemetry")

_KEY_NAME = (
    r"authorization|proxy-authorization|cookie|set-cookie|x-api-key|api[_-]?key|"
    r"access[_-]?token|refresh[_-]?token|id[_-]?token|password|passwd|secret|token|"
    r"session[_-]?(?:id|key)?"
)
# Bare Authorization headers may carry parameter lists (Digest/Basic/Negotiate,
# quoted username, response=..., etc.). The text has already been collapsed to
# one line, so consume the remainder of that line: over-redacting is safe.
_AUTH_HEADER_RE = re.compile(
    r"(?i)\b(authorization|proxy-authorization)\s*[:=]\s*[^\n]*"
)
# Sensitive keys in both JSON (double quotes) and Python dict repr (single
# quotes), with unquoted/bare keys still supported.
_SECRET_PAIR_RE = re.compile(
    r'(?i)(?<![A-Za-z0-9_-])(["\']?(?:' + _KEY_NAME + r')["\']?\s*[:=]\s*)'
    r'("[^"]*"?|\'[^\']*\'?|[^\s,;}\]]+)'
)
_BEARER_RE = re.compile(r"(?i)bearer\s+[A-Za-z0-9._~+/=-]+")
_KEYLIKE_RE = re.compile(r"\bsk-[A-Za-z0-9_-]{6,}\b")
_URL_CRED_RE = re.compile(r"(https?://)[^/\s:@]+:[^/\s@]+@")

_SENSITIVE_FIELD_PARTS = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "secrets",
        "token",
        "tokens",
        "apikey",
        "accesskey",
        "credential",
        "credentials",
        "authorization",
        "cookie",
        "cookies",
    }
)
_SENSITIVE_FIELD_SUFFIXES = (
    "password",
    "passwords",
    "passwd",
    "secret",
    "secrets",
    "token",
    "tokens",
    "apikey",
    "apikeys",
    "accesskey",
    "accesskeys",
    "credential",
    "credentials",
)


def is_sensitive_field_name(name: Any) -> bool:
    """Return True for secret-like field/header names without matching ordinary words."""
    raw = str(name or "")
    if not raw:
        return False
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", raw)
    parts = [part for part in re.split(r"[^a-z0-9]+", spaced.lower()) if part]
    if not parts:
        return False
    if any(part in _SENSITIVE_FIELD_PARTS for part in parts):
        return True
    normalized = "_".join(parts)
    if re.search(r"(?:^|_)(?:api|access)_?key(?:$|_)", normalized):
        return True
    compact = normalized.replace("_", "")
    return any(compact.endswith(suffix) for suffix in _SENSITIVE_FIELD_SUFFIXES)


def redact_text(value: Any, settings: Any = None, *, max_chars: int = 400) -> str:
    """把任意异常/日志文本压缩并屏蔽已知凭证形态；不用于记录提示词/正文。"""
    text = "" if value is None else str(value)
    text = " ".join(text.split())
    text = _URL_CRED_RE.sub(r"\1[REDACTED]@", text)
    # Authorization/Proxy-Authorization headers must be handled before the
    # generic key/value rule: otherwise "Bearer" is consumed as the value and
    # the token that follows is left in the log.
    text = _AUTH_HEADER_RE.sub(lambda m: f"{m.group(1)}: [REDACTED]", text)
    text = _BEARER_RE.sub("Bearer [REDACTED]", text)
    text = _SECRET_PAIR_RE.sub(
        lambda m: f"{m.group(1)}[REDACTED]", text
    )
    text = _KEYLIKE_RE.sub("[REDACTED]", text)
    if settings is not None:
        for attr in (
            "llm_api_key",
            "api_key",
            "news_api_key",
            "admin_password",
            "llm_base_url",
        ):
            secret = str(getattr(settings, attr, "") or "")
            if secret and len(secret) >= 3:
                text = text.replace(secret, "[REDACTED]")
    return text[:max_chars]


def safe_error_summary(exc: BaseException, settings: Any = None, *, keep_message: bool = False) -> str:
    """对外/日志错误摘要：默认只保留异常类别，避免不可信异常文本夹带正文或密钥。"""
    name = type(exc).__name__
    if name == "UpstreamError":
        return f"UpstreamError: {sanitize_upstream_text(str(exc), settings)}"
    if keep_message:
        return redact_text(f"{name}: {exc}", settings)
    return name


def sanitize_upstream_text(value: Any, settings: Any = None) -> str:
    """把上游/新闻客户端异常或回退原因映射为受控短语，丢弃响应体与任意标记文本。"""
    text = redact_text(value, settings, max_chars=4000)
    if not text:
        return ""
    lowered = text.lower()
    if "连接超时" in text or "timed out" in lowered or "timeout" in lowered:
        return "连接超时"
    if "无法连接新闻 API" in text or "连接失败" in text:
        return "连接失败"
    match = re.search(r"新闻 API 返回\s*(\d{3})", text)
    if match:
        return f"新闻 API 返回 {match.group(1)}"
    match = re.search(r"文章详情.*?返回\s*(\d{3})", text)
    if match:
        return f"文章详情返回 {match.group(1)}"
    if "新闻 API 拒绝访问" in text:
        return "新闻 API 拒绝访问"
    if "返回非 JSON" in text:
        return "上游返回非 JSON"
    if "演示数据缺失" in text:
        return "演示数据缺失"
    if "演示数据格式不正确" in text:
        return "演示数据格式不正确"
    if "返回格式不正确" in text:
        return "上游返回格式不正确"
    if "NEWS_SOURCE_MODE=demo" in text:
        return "demo 模式不访问网络"
    if "站点不存在" in text:
        return "站点不存在"
    return "上游错误"


_SAFE_LLM_EXACT = {
    "LLM 请求超时",
    "LLM 网络请求失败",
    "LLM 响应解析失败",
    "LLM 响应中没有可解析的 JSON",
    "未配置 LLM_API_KEY",
    "LLM 已被 kill switch 禁用",
}


def sanitize_llm_message(message: Any, settings: Any = None) -> str:
    text = redact_text(message, settings, max_chars=240)
    if text in _SAFE_LLM_EXACT:
        return text
    if text.startswith("LLM 预算") or text.startswith("LLM 供应商"):
        return text[:200]
    if re.fullmatch(r"LLM 返回 \d{3}", text):
        return text
    return "LLM 调用失败"


def sanitize_stored_error(value: Any, settings: Any = None) -> str:
    """对已落库/将输出的错误字段做防御性脱敏，只保留受控类别与受控消息。"""
    raw = "" if value is None else str(value)
    if not raw.strip():
        return ""
    if "Traceback (most recent call last)" in raw or "\n  File " in raw:
        return "错误详情已脱敏"
    text = redact_text(raw, settings, max_chars=2000)
    head, sep, rest = text.partition(":")
    head = head.strip()
    if sep:
        if head == "UpstreamError":
            return "UpstreamError: " + sanitize_upstream_text(rest.strip(), settings)
        if head in ("LLMError", "LLMBudgetExceeded", "LLMCircuitOpen"):
            return f"{head}: {sanitize_llm_message(rest.strip(), settings)}"
        if head == "JobQueueFull":
            return "JobQueueFull: " + redact_text(rest.strip(), settings, max_chars=160)
        if head in {
            "RuntimeError",
            "ValueError",
            "TypeError",
            "KeyError",
            "IndexError",
            "OperationalError",
            "sqlite3.OperationalError",
        }:
            return head
    return "错误详情已脱敏"


def sanitize_stored_detail(value: Any, settings: Any = None) -> str:
    """对 runs.detail 等历史/新写入详情做输出前脱敏，丢弃堆栈、响应标记与任意异常原文。"""
    raw = "" if value is None else str(value)
    if not raw.strip():
        return ""
    if "Traceback (most recent call last)" in raw or "\n  File " in raw:
        return "错误详情已脱敏"
    text = redact_text(raw, settings, max_chars=2000)
    prefix = "上游不可用，已回退演示数据:"
    if text.startswith(prefix):
        return prefix + " " + sanitize_upstream_text(text[len(prefix):].strip(), settings)
    head, sep, _rest = text.partition(":")
    if sep and head.strip() in {
        "UpstreamError",
        "LLMError",
        "LLMBudgetExceeded",
        "LLMCircuitOpen",
        "JobQueueFull",
        "RuntimeError",
        "ValueError",
        "TypeError",
        "KeyError",
    }:
        return sanitize_stored_error(text, settings)
    parts: list[str] = []
    for part in re.split(r";\s*", text):
        part = part.strip()
        if not part:
            continue
        if part.startswith(prefix):
            parts.append(
                prefix + " " + sanitize_upstream_text(part[len(prefix):].strip(), settings)
            )
            continue
        match = re.fullmatch(
            r"([A-Za-z0-9_-]{1,64}):\s*(正文缺失，待重试|落库失败|分析失败)", part
        )
        if match:
            parts.append(f"{match.group(1)}: {match.group(2)}")
            continue
        match = re.match(r"^([A-Za-z0-9_-]{1,64}):\s*(.+)$", part)
        if match:
            inner = match.group(2)
            safe = sanitize_stored_error(inner, settings)
            parts.append(f"{match.group(1)}: {safe}")
            continue
        if part in {"正文缺失，待重试", "分析失败", "落库失败"}:
            parts.append(part)
        else:
            parts.append("错误详情已脱敏")
    return "; ".join(parts) if parts else "错误详情已脱敏"


def budget_block_message(reason: str) -> str:
    reason = (reason or "budget_hard_limit").strip()
    labels = {
        "budget_pricing_missing": "LLM 预算已配置但缺少有效价格配置，无法计价，已阻止新请求",
        "budget_unpriced_attempts": "LLM 预算存在未定价请求，无法确认花费，已阻止新请求",
        "budget_currency_mismatch": "LLM 预算存在多币种/币种不一致，无法安全合计，已阻止新请求",
        "budget_attempts_limit": "LLM 请求次数已达硬上限，已阻止新请求",
        "budget_hard_limit": "LLM 预算已达硬上限，已阻止新请求",
    }
    base = labels.get(reason, "LLM 预算保护已阻止新请求")
    return f"{base}（{reason}）"


def prompt_version(prefix: str, prompt_text: str) -> str:
    """由提示词原文派生稳定短版本号，提示词改动会自动改变版本标识。"""
    digest = hashlib.sha256(prompt_text.encode("utf-8")).hexdigest()[:8]
    return f"{prefix}-{digest}"


def new_trace_id() -> str:
    return uuid.uuid4().hex[:16]


def pseudonym(article_id: Any) -> str:
    """article_id 的不可逆短伪名；不把原始 article_id 写进遥测指标 label。"""
    raw = str(article_id or "")
    if not raw:
        return ""
    return hashlib.sha256(f"article:{raw}".encode()).hexdigest()[:16]


_ctx_trace_id: contextvars.ContextVar[str] = contextvars.ContextVar("llm_trace_id", default="")
_ctx_job_id: contextvars.ContextVar[str] = contextvars.ContextVar("llm_job_id", default="")
_ctx_article_ref: contextvars.ContextVar[str] = contextvars.ContextVar("llm_article_ref", default="")
_ctx_stage_name: contextvars.ContextVar[str] = contextvars.ContextVar("llm_stage_name", default="")
_ctx_prompt_version: contextvars.ContextVar[str] = contextvars.ContextVar("llm_prompt_version", default="")


def current_ids() -> dict[str, str]:
    return {
        "trace_id": _ctx_trace_id.get(),
        "job_id": _ctx_job_id.get(),
        "article_ref": _ctx_article_ref.get(),
    }


def current_context() -> dict[str, str]:
    ctx = current_ids()
    ctx["stage"] = _ctx_stage_name.get()
    ctx["prompt_version"] = _ctx_prompt_version.get()
    return ctx


@contextlib.contextmanager
def run_scope(
    *,
    trace_id: str | None = None,
    job_id: str | None = None,
    article_ref: str | None = None,
) -> Iterator[dict[str, str]]:
    """绑定 trace/job/article 伪名上下文；线程池 worker 需在 worker 内显式进入。"""
    tokens: list[tuple[contextvars.ContextVar[str], contextvars.Token[str]]] = []
    if trace_id is not None:
        tokens.append((_ctx_trace_id, _ctx_trace_id.set(str(trace_id))))
    if job_id is not None:
        tokens.append((_ctx_job_id, _ctx_job_id.set(str(job_id))))
    if article_ref is not None:
        tokens.append((_ctx_article_ref, _ctx_article_ref.set(str(article_ref))))
    try:
        yield current_ids()
    finally:
        for var, token in reversed(tokens):
            var.reset(token)


@dataclass
class StageState:
    stage: str
    prompt_version: str
    settings: Any = None
    trace_id: str = ""
    job_id: str = ""
    article_ref: str = ""
    attempts: int = 0
    input_chars: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_hit: bool = False
    estimated: bool = False
    blocked_status: str = ""
    blocked_reason: str = ""
    last_status: str = ""
    last_http_status: int | None = None
    retry_after: float | None = None
    engine: str = ""
    status: str = ""
    fallback_reason: str = ""
    error_type: str = ""
    duration_ms: int = 0
    finished: bool = False

    def finish(
        self,
        engine: str,
        *,
        status: str | None = None,
        fallback_reason: str | None = None,
    ) -> None:
        engine = (engine or "").strip()
        self.engine = engine
        if status is None:
            if self.blocked_status:
                status = self.blocked_status
            elif engine == "llm":
                status = "success"
            elif engine == "cache":
                status = "success"
                self.cache_hit = True
            elif engine in ("rules", "deterministic", "local"):
                if self.settings is not None and getattr(self.settings, "llm_kill_switch", False):
                    status = "kill_switch"
                else:
                    status = "local_inference"
            elif engine in ("", "none"):
                status = "skipped"
            else:
                status = "local_inference"
        self.status = status
        if fallback_reason is not None:
            self.fallback_reason = fallback_reason
        if not self.fallback_reason:
            if self.blocked_status:
                self.fallback_reason = self.blocked_reason or self.blocked_status
            elif engine not in ("llm", "cache", ""):
                if self.attempts > 0 and self.last_status and self.last_status != "success":
                    self.fallback_reason = self.last_status
                elif self.settings is not None:
                    if getattr(self.settings, "llm_kill_switch", False):
                        self.fallback_reason = "kill_switch"
                    elif getattr(self.settings, "news_source_mode", "") == "demo":
                        self.fallback_reason = "demo_mode"
                    elif not getattr(self.settings, "llm_enabled", False):
                        self.fallback_reason = "llm_unavailable"
                    else:
                        self.fallback_reason = "rules"
        if engine == "deterministic" and status == "local_inference" and not self.fallback_reason:
            self.fallback_reason = "deterministic_short_circuit"
        self.finished = True


_ctx_stage_state: contextvars.ContextVar[StageState | None] = contextvars.ContextVar(
    "llm_stage_state", default=None
)


@contextlib.contextmanager
def stage_scope(
    stage: str,
    *,
    prompt_version: str = "",
    settings: Any = None,
) -> Iterator[StageState]:
    """记录一个逻辑阶段的耗时/引擎/状态；内部嵌套的物理 attempt 会归入该阶段。"""
    ids = current_ids()
    state = StageState(
        stage=stage or "unknown",
        prompt_version=prompt_version or "",
        settings=settings,
        trace_id=ids["trace_id"],
        job_id=ids["job_id"],
        article_ref=ids["article_ref"],
    )
    prev_state = _ctx_stage_state.get()
    tok_state = _ctx_stage_state.set(state)
    tok_stage = _ctx_stage_name.set(state.stage)
    tok_pv = _ctx_prompt_version.set(state.prompt_version)
    started = time.monotonic()
    try:
        yield state
    except BaseException as exc:
        state.error_type = type(exc).__name__
        if not state.finished:
            if state.blocked_status:
                state.status = state.blocked_status
                state.fallback_reason = (
                    state.blocked_reason or state.fallback_reason or state.blocked_status
                )
            else:
                state.status = "error"
                state.fallback_reason = state.fallback_reason or state.error_type
            state.finished = True
        raise
    finally:
        state.duration_ms = max(0, int(round((time.monotonic() - started) * 1000)))
        if not state.finished:
            state.finish("")
        _write_stage_event(settings, state)
        _ctx_prompt_version.reset(tok_pv)
        _ctx_stage_name.reset(tok_stage)
        _ctx_stage_state.reset(tok_state)
        if prev_state is not None:
            # contextvars reset 已完成栈式恢复；这里无需额外写入。
            pass


_write_failures = 0
_write_failures_lock = threading.Lock()


def write_failures() -> int:
    with _write_failures_lock:
        return _write_failures


def _bump_write_failure() -> None:
    global _write_failures
    with _write_failures_lock:
        _write_failures += 1


def _now_str(now: dt.datetime | None = None) -> str:
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is not None:
        current = current.astimezone(dt.timezone.utc)
    return current.strftime("%Y-%m-%d %H:%M:%S")


def _connect(db_path: Any) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=1.0)
    conn.execute("PRAGMA busy_timeout=1000")
    return conn


def _insert_row(db_path: Any, table: str, row: dict[str, Any]) -> None:
    columns = list(row.keys())
    placeholders = ", ".join("?" for _ in columns)
    sql = f"INSERT INTO {table} (" + ", ".join(columns) + f") VALUES ({placeholders})"
    with closing(_connect(db_path)) as conn:
        conn.execute(sql, [row[c] for c in columns])
        conn.commit()


def _safe_insert(db_path: Any, table: str, row: dict[str, Any]) -> None:
    try:
        _insert_row(db_path, table, row)
    except Exception as exc:  # 遥测失败绝不阻断业务
        _bump_write_failure()
        LOG.debug("遥测写入失败（%s）: %s", table, type(exc).__name__)


def estimate_tokens(chars: int) -> int:
    """无 provider usage 时的保守字符估算；调用方必须标 estimated=true。"""
    if chars <= 0:
        return 0
    return max(1, math.ceil(chars / 2.0))


# --- pricing ---------------------------------------------------------------
_PRICING_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_PRICING_LOCK = threading.Lock()


def load_pricing(settings: Any) -> dict[str, Any]:
    """读取版本化价格表；环境变量单价优先。非法/缺失配置返回空表（cost=NULL）。"""
    env_in = float(getattr(settings, "llm_price_input_per_mtok", 0.0) or 0.0)
    env_out = float(getattr(settings, "llm_price_output_per_mtok", 0.0) or 0.0)
    env_cache = float(getattr(settings, "llm_price_cache_input_per_mtok", 0.0) or 0.0)
    env_used = any(v > 0 for v in (env_in, env_out, env_cache))
    path = Path(getattr(settings, "llm_pricing_path", ""))
    try:
        mtime = path.stat().st_mtime_ns if path.exists() else 0
    except OSError:
        mtime = 0
    key = (str(path), mtime, env_used, env_in, env_out, env_cache, getattr(settings, "llm_price_currency", "USD"))
    with _PRICING_LOCK:
        cached = _PRICING_CACHE.get(key)
    if cached is not None:
        return cached
    currency = str(getattr(settings, "llm_price_currency", "USD") or "USD").upper()
    payload: dict[str, Any] = {"version": "", "currency": currency, "models": {}, "valid": False}
    if env_used:
        payload = {
            "version": "env",
            "currency": currency,
            "models": {
                str(getattr(settings, "llm_model", "") or ""): {
                    "input_per_mtok": env_in,
                    "output_per_mtok": env_out,
                    "cache_input_per_mtok": env_cache or env_in,
                }
            },
            "valid": True,
        }
    else:
        try:
            raw = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
        except (OSError, ValueError, TypeError):
            raw = None
        if isinstance(raw, dict):
            version = str(raw.get("version") or "")
            currency_raw = str(raw.get("currency") or currency).upper()
            models_raw = raw.get("models")
            models: dict[str, dict[str, float]] = {}
            if isinstance(models_raw, dict):
                for model_name, rates in models_raw.items():
                    if not isinstance(rates, dict):
                        continue
                    raw_in = rates.get("input_per_mtok")
                    raw_out = rates.get("output_per_mtok")
                    if raw_in is None or raw_out is None:
                        continue
                    try:
                        inp = float(raw_in)
                        out = float(raw_out)
                        raw_cache = rates.get("cache_input_per_mtok", inp)
                        cache_in = float(raw_cache) if raw_cache is not None else inp
                    except (TypeError, ValueError):
                        continue
                    if any(not math.isfinite(v) or v < 0 for v in (inp, out, cache_in)):
                        continue
                    models[str(model_name)] = {
                        "input_per_mtok": inp,
                        "output_per_mtok": out,
                        "cache_input_per_mtok": cache_in,
                    }
            payload = {
                "version": version,
                "currency": currency_raw or currency,
                "models": models,
                "valid": bool(version and models),
            }
    with _PRICING_LOCK:
        if len(_PRICING_CACHE) > 64:
            _PRICING_CACHE.clear()
        _PRICING_CACHE[key] = payload
    return payload


def price_attempt(
    settings: Any,
    *,
    model_version: str,
    input_tokens: int,
    output_tokens: int,
    cache_tokens: int,
    estimated: bool,
) -> tuple[float | None, str, str, int]:
    pricing = load_pricing(settings)
    currency = str(pricing.get("currency") or "")
    version = str(pricing.get("version") or "")
    if not pricing.get("valid") or not version:
        return None, "", "", 0
    rates = (pricing.get("models") or {}).get(model_version)
    if not isinstance(rates, dict):
        return None, "", "", 0
    try:
        inp = float(rates["input_per_mtok"])
        out = float(rates["output_per_mtok"])
        cache_in = float(rates.get("cache_input_per_mtok", inp))
    except (KeyError, TypeError, ValueError):
        return None, "", "", 0
    cached = max(0, min(int(cache_tokens or 0), int(input_tokens or 0)))
    uncached = max(0, int(input_tokens or 0) - cached)
    cost = (uncached * inp + cached * cache_in + int(output_tokens or 0) * out) / 1_000_000.0
    return round(cost, 10), currency, version, 1 if estimated else 0


# --- attempt / stage recording --------------------------------------------
def provider_label(settings: Any) -> str:
    """Short provider tag for cost ledger: explicit label or base_url host only.

    Never stores API keys, paths, query strings or the full private URL.
    """
    explicit = str(getattr(settings, "llm_provider", "") or "").strip()
    if explicit:
        clean = explicit.lower()
        if (
            1 <= len(clean) <= 64
            and re.fullmatch(r"[a-z0-9][a-z0-9._-]*", clean)
            and not clean.startswith(("sk-", "ak-", "ghp_", "xoxb-"))
            and not any(tok in clean for tok in ("bearer", "token", "secret", "password"))
        ):
            return clean
        # Invalid / secret-looking explicit labels are ignored without logging the value.
        LOG.warning("LLM_PROVIDER 标签格式不安全，忽略并回退 base_url host")
    raw = str(getattr(settings, "llm_base_url", "") or "").strip()
    if not raw:
        return "unknown"
    try:
        parsed = urlsplit(raw if "://" in raw else "//" + raw)
        host = (parsed.hostname or "").strip().lower()
    except Exception:
        host = ""
    if not host:
        return "unknown"
    cleaned = "".join(ch for ch in host if ch.isalnum() or ch in ".-_: ")[:120].strip()
    return cleaned or "unknown"


def record_attempt(
    settings: Any,
    *,
    stage: str,
    prompt_version: str = "",
    engine: str = "llm",
    model_version: str | None = None,
    provider: str = "",
    operation: str = "",
    attempt: int = 1,
    duration_ms: int = 0,
    status: str,
    http_status: int | None = None,
    input_chars: int = 0,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_hit: bool = False,
    cache_tokens: int = 0,
    estimated: bool = False,
    usage_missing: bool = False,
    fallback_reason: str = "",
    error_type: str = "",
    retry_after: float | None = None,
    trace_id: str | None = None,
    job_id: str | None = None,
    article_ref: str | None = None,
    reservation_id: str = "",
) -> dict[str, Any]:
    model = str(model_version if model_version is not None else getattr(settings, "llm_model", "") or "")
    cost, currency, pricing_version, cost_estimated = price_attempt(
        settings,
        model_version=model,
        input_tokens=int(input_tokens or 0),
        output_tokens=int(output_tokens or 0),
        cache_tokens=int(cache_tokens or 0),
        estimated=bool(estimated),
    )
    ids = current_ids()
    row: dict[str, Any] = {
        "created_at": _now_str(),
        "trace_id": ids["trace_id"] if trace_id is None else str(trace_id),
        "job_id": ids["job_id"] if job_id is None else str(job_id),
        "article_ref": ids["article_ref"] if article_ref is None else str(article_ref),
        "stage": redact_text(stage or "unknown", settings, max_chars=64),
        "engine": redact_text(engine or "llm", settings, max_chars=32),
        "model_version": redact_text(model, settings, max_chars=120),
        "provider": redact_text(provider or provider_label(settings), settings, max_chars=120),
        "operation": redact_text(operation or "", settings, max_chars=64),
        "prompt_version": redact_text(prompt_version or "", settings, max_chars=120),
        "attempt": max(1, int(attempt or 1)),
        "duration_ms": max(0, int(duration_ms or 0)),
        "status": redact_text(status or "error", settings, max_chars=64),
        "http_status": http_status,
        "input_chars": max(0, int(input_chars or 0)),
        "input_tokens": max(0, int(input_tokens or 0)),
        "output_tokens": max(0, int(output_tokens or 0)),
        "cache_hit": 1 if cache_hit else 0,
        "cache_tokens": max(0, int(cache_tokens or 0)),
        "estimated": 1 if estimated else 0,
        "usage_missing": 1 if usage_missing else 0,
        "cost": cost,
        "currency": currency,
        "cost_estimated": cost_estimated,
        "pricing_version": pricing_version,
        "reservation_id": str(reservation_id or ""),
        "fallback_reason": redact_text(fallback_reason or "", settings, max_chars=120),
    }
    state = _ctx_stage_state.get()
    if state is not None:
        state.attempts += 1
        state.input_chars += row["input_chars"]
        state.input_tokens += row["input_tokens"]
        state.output_tokens += row["output_tokens"]
        state.cache_hit = state.cache_hit or bool(cache_hit)
        state.estimated = state.estimated or bool(estimated)
        state.last_status = row["status"]
        state.last_http_status = http_status
        state.retry_after = retry_after
    _safe_insert(settings.db_path, "llm_attempts", row)
    return row


def mark_blocked(status: str, reason: str = "", *, settings: Any = None) -> None:
    """LLM 请求在发出前被 kill switch/预算/熔断拒绝时调用；不产生物理 attempt。"""
    state = _ctx_stage_state.get()
    status = status or "blocked"
    reason = reason or status
    if state is not None:
        state.blocked_status = status
        state.blocked_reason = reason
        state.last_status = status
        return
    ctx = current_context()
    row: dict[str, Any] = {
        "created_at": _now_str(),
        "trace_id": ctx["trace_id"],
        "job_id": ctx["job_id"],
        "article_ref": ctx["article_ref"],
        "stage": ctx["stage"] or "unknown",
        "engine": "none",
        "model_version": "",
        "prompt_version": ctx["prompt_version"],
        "duration_ms": 0,
        "status": status,
        "attempts": 0,
        "input_chars": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_hit": 0,
        "fallback_reason": reason,
        "error_type": "",
    }
    # 无 stage scope（例如直接调用 LLMClient.chat_json）时也保留一条被拒绝事件。
    if settings is not None and getattr(settings, "db_path", None) is not None:
        row["stage"] = redact_text(row["stage"], settings, max_chars=64)
        row["fallback_reason"] = redact_text(row["fallback_reason"], settings, max_chars=120)
        _safe_insert(settings.db_path, "llm_stage_events", row)


def note_stage_status(
    status: str,
    *,
    retry_after: float | None = None,
    http_status: int | None = None,
) -> None:
    """Record a stage-level failure signal that did not produce a physical HTTP attempt."""
    state = _ctx_stage_state.get()
    if state is None:
        return
    state.last_status = str(status or "")
    state.retry_after = retry_after
    state.last_http_status = http_status


def _write_stage_event(settings: Any, state: StageState) -> None:
    if settings is None:
        return
    db_path = getattr(settings, "db_path", None)
    if db_path is None:
        return
    row: dict[str, Any] = {
        "created_at": _now_str(),
        "trace_id": state.trace_id,
        "job_id": state.job_id,
        "article_ref": state.article_ref,
        "stage": redact_text(state.stage or "unknown", settings, max_chars=64),
        "engine": redact_text(state.engine or "", settings, max_chars=32),
        "model_version": redact_text(str(getattr(settings, "llm_model", "") or ""), settings, max_chars=120),
        "prompt_version": redact_text(state.prompt_version or "", settings, max_chars=120),
        "duration_ms": max(0, int(state.duration_ms or 0)),
        "status": redact_text(state.status or "", settings, max_chars=64),
        "attempts": max(0, int(state.attempts or 0)),
        "input_chars": max(0, int(state.input_chars or 0)),
        "input_tokens": max(0, int(state.input_tokens or 0)),
        "output_tokens": max(0, int(state.output_tokens or 0)),
        "cache_hit": 1 if state.cache_hit else 0,
        "fallback_reason": redact_text(state.fallback_reason or "", settings, max_chars=120),
        "error_type": redact_text(state.error_type or "", settings, max_chars=64),
    }
    _safe_insert(db_path, "llm_stage_events", row)


# --- budget ----------------------------------------------------------------
def _threshold(value: Any) -> float:
    try:
        num = float(value)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(num) or num <= 0:
        return 0.0
    return num


def budget_usage(db_path: Any, *, job_id: str = "", now: dt.datetime | None = None) -> dict[str, Any]:
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    day_start = current.astimezone(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    result: dict[str, Any] = {
        "available": False,
        "global": 0.0,
        "daily": 0.0,
        "job": 0.0,
        "unpriced_attempts": 0,
        "global_unpriced_attempts": 0,
        "daily_unpriced_attempts": 0,
        "job_unpriced_attempts": 0,
        "global_attempts": 0,
        "daily_attempts": 0,
        "job_attempts": 0,
        "currencies": [],
    }
    try:
        with closing(_connect(db_path)) as conn:
            usage = _usage_on_conn(conn, job_id=job_id, day_start_str=_now_str(day_start))
            usage["available"] = True
            result.update(usage)
    except Exception:
        # 遥测库不可用时 fail-open：不因预算读失败阻断业务；状态标 available=False。
        return result
    return result


_soft_warned: dict[tuple[str, str], float] = {}
_soft_warn_lock = threading.Lock()


def evaluate_budget(
    settings: Any,
    *,
    job_id: str | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    if job_id is None:
        job_id = current_ids()["job_id"]
    usage = budget_usage(settings.db_path, job_id=job_id or "", now=now)
    pricing = load_pricing(settings)
    model = str(getattr(settings, "llm_model", "") or "")
    pricing_valid = bool(
        pricing.get("valid")
        and str(pricing.get("version") or "")
        and model in (pricing.get("models") or {})
    )
    pricing_currency = str(pricing.get("currency") or "") if pricing_valid else ""
    currencies = list(usage.get("currencies") or [])
    currency_mismatch = bool(
        pricing_valid
        and currencies
        and (
            len(currencies) > 1
            or any(currency != pricing_currency for currency in currencies)
        )
    )
    cfg = {
        "global": (
            _threshold(getattr(settings, "llm_budget_global_soft", 0.0)),
            _threshold(getattr(settings, "llm_budget_global_hard", 0.0)),
            _threshold(getattr(settings, "llm_budget_global_max_attempts", 0.0)),
        ),
        "daily": (
            _threshold(getattr(settings, "llm_budget_daily_soft", 0.0)),
            _threshold(getattr(settings, "llm_budget_daily_hard", 0.0)),
            _threshold(getattr(settings, "llm_budget_daily_max_attempts", 0.0)),
        ),
        "job": (
            _threshold(getattr(settings, "llm_budget_job_soft", 0.0)),
            _threshold(getattr(settings, "llm_budget_job_hard", 0.0)),
            _threshold(getattr(settings, "llm_budget_job_max_attempts", 0.0)),
        ),
    }
    hard_cost_configured = any(hard > 0 for _soft, hard, _ha in cfg.values())
    pricing_missing_block = bool(hard_cost_configured and not pricing_valid)
    currency_block = bool(hard_cost_configured and currency_mismatch)
    reasons: list[str] = []
    if pricing_missing_block:
        reasons.append("budget_pricing_missing")
    if currency_block:
        reasons.append("budget_currency_mismatch")
    scopes: dict[str, dict[str, Any]] = {}
    any_soft = False
    any_hard = bool(pricing_missing_block or currency_block)
    for scope, (soft, hard, hard_attempts) in cfg.items():
        spent = float(usage.get(scope, 0.0) or 0.0)
        attempts = int(usage.get(f"{scope}_attempts", 0) or 0)
        unpriced_in_scope = int(usage.get(f"{scope}_unpriced_attempts", 0) or 0)
        soft_exceeded = bool(soft > 0 and spent >= soft)
        hard_cost_exceeded = bool(hard > 0 and spent >= hard)
        hard_unpriced = bool(hard > 0 and unpriced_in_scope > 0)
        attempts_exceeded = bool(hard_attempts > 0 and attempts >= hard_attempts)
        scope_pricing_block = bool(pricing_missing_block and hard > 0)
        scope_currency_block = bool(currency_block and hard > 0)
        hard_exceeded = bool(
            hard_cost_exceeded
            or hard_unpriced
            or attempts_exceeded
            or scope_pricing_block
            or scope_currency_block
        )
        if hard_cost_exceeded:
            reasons.append("budget_hard_limit")
        if hard_unpriced:
            reasons.append("budget_unpriced_attempts")
        if attempts_exceeded:
            reasons.append("budget_attempts_limit")
        any_soft = any_soft or soft_exceeded
        any_hard = any_hard or hard_exceeded
        scopes[scope] = {
            "spent": round(spent, 8),
            "soft": soft,
            "hard": hard,
            "attempts": attempts,
            "hard_attempts": int(hard_attempts),
            "attempts_exceeded": attempts_exceeded,
            "unpriced_attempts": unpriced_in_scope,
            "soft_exceeded": soft_exceeded,
            "hard_exceeded": hard_exceeded,
        }
    priority = (
        "budget_pricing_missing",
        "budget_currency_mismatch",
        "budget_unpriced_attempts",
        "budget_hard_limit",
        "budget_attempts_limit",
    )
    reason = next((item for item in priority if item in reasons), "")
    if any_hard and not reason:
        reason = "budget_hard_limit"
    state = "hard" if any_hard else ("soft" if any_soft else "ok")
    if any_soft and not any_hard:
        key = (str(settings.db_path), str(job_id or ""))
        now_mono = time.monotonic()
        with _soft_warn_lock:
            last = _soft_warned.get(key, 0.0)
            emit = (now_mono - last) >= 60.0
            if emit:
                _soft_warned[key] = now_mono
        if emit:
            LOG.warning("LLM 预算 soft limit 已达到，请求继续放行并计入遥测")
    return {
        "state": state,
        "reason": reason or "ok",
        "soft_exceeded": any_soft,
        "hard_exceeded": any_hard,
        "available": bool(usage.get("available")),
        "unpriced_attempts": int(usage.get("unpriced_attempts") or 0),
        "pricing_ready": pricing_valid,
        "pricing_currency": pricing_currency,
        "currencies": currencies,
        "currency_mismatch": currency_mismatch,
        "scopes": scopes,
    }


# --- provider circuit breaker --------------------------------------------
_breakers: dict[str, dict[str, Any]] = {}
_breaker_lock = threading.Lock()
_probe_tokens = threading.local()


def _reservation_ttl(settings: Any) -> float:
    try:
        value = float(getattr(settings, "llm_budget_reservation_ttl_seconds", 300) or 300)
    except (TypeError, ValueError):
        value = 300.0
    try:
        timeout = float(getattr(settings, "llm_timeout", 60.0) or 60.0)
    except (TypeError, ValueError):
        timeout = 60.0
    # WP3 fix S3: an in-flight reservation must outlive a full request timeout.
    bound = max(0.1, timeout) * 2.0 + 30.0
    return max(10.0, value, bound)


def _budget_limits(settings: Any) -> dict[str, tuple[float, float, float]]:
    return {
        "global": (
            _threshold(getattr(settings, "llm_budget_global_soft", 0.0)),
            _threshold(getattr(settings, "llm_budget_global_hard", 0.0)),
            _threshold(getattr(settings, "llm_budget_global_max_attempts", 0.0)),
        ),
        "daily": (
            _threshold(getattr(settings, "llm_budget_daily_soft", 0.0)),
            _threshold(getattr(settings, "llm_budget_daily_hard", 0.0)),
            _threshold(getattr(settings, "llm_budget_daily_max_attempts", 0.0)),
        ),
        "job": (
            _threshold(getattr(settings, "llm_budget_job_soft", 0.0)),
            _threshold(getattr(settings, "llm_budget_job_hard", 0.0)),
            _threshold(getattr(settings, "llm_budget_job_max_attempts", 0.0)),
        ),
    }


def _usage_on_conn(
    conn: sqlite3.Connection, *, job_id: str = "", day_start_str: str = ""
) -> dict[str, Any]:
    def _agg(where: str, args: tuple[Any, ...]) -> tuple[int, float, int]:
        row = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(cost), 0),"
            " COALESCE(SUM(CASE WHEN cost IS NULL THEN 1 ELSE 0 END), 0)"
            " FROM llm_attempts" + where,
            args,
        ).fetchone()
        return (
            int(row[0] or 0) if row else 0,
            float(row[1] or 0.0) if row else 0.0,
            int(row[2] or 0) if row else 0,
        )

    ga, gc, gu = _agg("", ())
    da, dc, du = _agg(" WHERE created_at >= ?", (day_start_str,))
    if job_id:
        ja, jc, ju = _agg(" WHERE job_id = ?", (job_id,))
    else:
        ja, jc, ju = 0, 0.0, 0
    currencies: list[str] = []
    try:
        rows = conn.execute(
            "SELECT DISTINCT currency FROM llm_attempts"
            " WHERE cost IS NOT NULL AND currency <> ''"
        ).fetchall()
        currencies = sorted({str(r[0]) for r in rows if r and r[0]})
    except sqlite3.Error:
        currencies = []
    # WP3 fix S4: settled reservations whose llm_attempts row failed to persist
    # still count toward spent cost / unpriced attempts (no double counting when
    # the attempt row with the same reservation_id exists).
    day_key = day_start_str[:10]

    def _settled_extra(
        scope_sql: str, scope_args: tuple[Any, ...]
    ) -> tuple[float, int, list[str], int]:
        try:
            row = conn.execute(
                "SELECT COALESCE(SUM(r.settled_cost), 0),"
                " COALESCE(SUM(CASE WHEN r.settled_cost IS NULL THEN 1 ELSE 0 END), 0),"
                " COUNT(*)"
                " FROM llm_budget_reservations r"
                " WHERE r.status='settled' AND r.reservation_id <> ''"
                " AND NOT EXISTS (SELECT 1 FROM llm_attempts a"
                "  WHERE a.reservation_id = r.reservation_id)" + scope_sql,
                scope_args,
            ).fetchone()
            cur_rows = conn.execute(
                "SELECT DISTINCT r.currency FROM llm_budget_reservations r"
                " WHERE r.status='settled' AND r.reservation_id <> ''"
                " AND r.settled_cost IS NOT NULL AND r.currency <> ''"
                " AND NOT EXISTS (SELECT 1 FROM llm_attempts a"
                "  WHERE a.reservation_id = r.reservation_id)" + scope_sql,
                scope_args,
            ).fetchall()
            return (
                float(row[0] or 0.0) if row else 0.0,
                int(row[1] or 0) if row else 0,
                [str(r[0]) for r in cur_rows if r and r[0]],
                int(row[2] or 0) if row else 0,
            )
        except sqlite3.Error:
            return 0.0, 0, [], 0

    eg, egu, cg, ega = _settled_extra("", ())
    ed, edu, cd, eda = _settled_extra(" AND r.day_key = ?", (day_key,))
    if job_id:
        ej, eju, cj, eja = _settled_extra(" AND r.job_id = ?", (job_id,))
    else:
        ej, eju, cj, eja = 0.0, 0, [], 0
    gc += eg
    dc += ed
    jc += ej
    ga += ega
    da += eda
    ja += eja
    gu += egu
    du += edu
    ju += eju
    currencies = sorted(set(currencies) | set(cg) | set(cd) | set(cj))
    return {
        "available": True,
        "global": gc,
        "daily": dc,
        "job": jc,
        "global_attempts": ga,
        "daily_attempts": da,
        "job_attempts": ja,
        "global_unpriced_attempts": gu,
        "daily_unpriced_attempts": du,
        "job_unpriced_attempts": ju,
        "unpriced_attempts": gu,
        "currencies": currencies,
    }


def reserve_budget(
    settings: Any,
    *,
    estimated_cost: float = 0.0,
    stage: str = "",
    job_id: str | None = None,
    now: dt.datetime | None = None,
    wall_now: float | None = None,
) -> dict[str, Any]:
    """Atomically reserve budget/attempt quota before a physical LLM attempt.

    Hard cost scopes reserve the remaining headroom for the in-flight attempt
    (safe margin: unknown output length cannot overshoot the hard cap across
    concurrent workers). Hard attempt scopes reserve one attempt slot. When no
    hard cost/attempt limit is configured this is a no-op fast path (default).
    """
    if job_id is None:
        job_id = current_ids()["job_id"]
    cfg = _budget_limits(settings)
    hard_cost_configured = any(hard > 0 for _soft, hard, _a in cfg.values())
    attempts_configured = any(a > 0 for _soft, _h, a in cfg.values())
    if not hard_cost_configured and not attempts_configured:
        return {"allowed": True, "reserved": False, "reason": "ok"}
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    current = current.astimezone(dt.timezone.utc)
    day_start = current.replace(hour=0, minute=0, second=0, microsecond=0)
    day_key = day_start.strftime("%Y-%m-%d")
    day_start_str = _now_str(day_start)
    wall = float(wall_now) if wall_now is not None else time.time()
    ttl = _reservation_ttl(settings)
    pricing = load_pricing(settings)
    model = str(getattr(settings, "llm_model", "") or "")
    pricing_valid = bool(
        pricing.get("valid")
        and str(pricing.get("version") or "")
        and model in (pricing.get("models") or {})
    )
    pricing_currency = str(pricing.get("currency") or "") if pricing_valid else ""
    pricing_version = str(pricing.get("version") or "") if pricing_valid else ""
    db_path = getattr(settings, "db_path", None)
    if db_path is None:
        return {"allowed": False, "reserved": False, "reason": "budget_ledger_unavailable"}
    last_exc: BaseException | None = None
    for attempt in range(4):
        try:
            with closing(sqlite3.connect(str(db_path), timeout=5.0)) as conn:
                conn.execute("PRAGMA busy_timeout=5000")
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        "UPDATE llm_budget_reservations SET status='expired', settled_at=?"
                        " WHERE status='reserved' AND expires_at <= ?",
                        (_now_str(), wall),
                    )
                    usage = _usage_on_conn(conn, job_id=str(job_id or ""), day_start_str=day_start_str)
                    active = {
                        "global": conn.execute(
                            "SELECT COALESCE(SUM(reserved_global), 0), COUNT(*)"
                            " FROM llm_budget_reservations"
                            " WHERE status='reserved' AND day_key <> '__none__'",
                        ).fetchone(),
                        "daily": conn.execute(
                            "SELECT COALESCE(SUM(reserved_daily), 0), COUNT(*)"
                            " FROM llm_budget_reservations"
                            " WHERE status='reserved' AND day_key = ?",
                            (day_key,),
                        ).fetchone(),
                        "job": conn.execute(
                            "SELECT COALESCE(SUM(reserved_job), 0), COUNT(*)"
                            " FROM llm_budget_reservations"
                            " WHERE status='reserved' AND job_id = ?",
                            (str(job_id or ""),),
                        ).fetchone(),
                    }
                    currencies = list(usage.get("currencies") or [])
                    currency_mismatch = bool(
                        pricing_valid
                        and currencies
                        and (
                            len(currencies) > 1
                            or any(currency != pricing_currency for currency in currencies)
                        )
                    )
                    pricing_missing_block = bool(hard_cost_configured and not pricing_valid)
                    currency_block = bool(hard_cost_configured and currency_mismatch)
                    reasons: list[str] = []
                    if pricing_missing_block:
                        reasons.append("budget_pricing_missing")
                    if currency_block:
                        reasons.append("budget_currency_mismatch")
                    reserved_amounts = {"global": 0.0, "daily": 0.0, "job": 0.0}
                    for scope, (_soft, hard, hard_attempts) in cfg.items():
                        spent = float(usage.get(scope, 0.0) or 0.0)
                        attempts = int(usage.get(f"{scope}_attempts", 0) or 0)
                        unpriced = int(usage.get(f"{scope}_unpriced_attempts", 0) or 0)
                        active_row = active.get(scope)
                        reserved_scope = float(active_row[0] or 0.0) if active_row else 0.0
                        reserved_attempts = int(active_row[1] or 0) if active_row else 0
                        if hard > 0:
                            if spent >= hard:
                                reasons.append("budget_hard_limit")
                            if unpriced > 0:
                                reasons.append("budget_unpriced_attempts")
                            if pricing_missing_block:
                                reasons.append("budget_pricing_missing")
                            if currency_block:
                                reasons.append("budget_currency_mismatch")
                            effective = spent + reserved_scope
                            if effective >= hard:
                                reasons.append("budget_hard_limit")
                            else:
                                reserved_amounts[scope] = max(0.0, hard - effective)
                        if hard_attempts > 0:
                            if attempts >= hard_attempts:
                                reasons.append("budget_attempts_limit")
                            elif attempts + reserved_attempts >= hard_attempts:
                                reasons.append("budget_attempts_limit")
                    priority = (
                        "budget_pricing_missing",
                        "budget_currency_mismatch",
                        "budget_unpriced_attempts",
                        "budget_hard_limit",
                        "budget_attempts_limit",
                    )
                    reason = next((item for item in priority if item in reasons), "")
                    if reason:
                        conn.rollback()
                        return {
                            "allowed": False,
                            "reserved": False,
                            "reason": reason,
                            "pricing_ready": pricing_valid,
                            "pricing_currency": pricing_currency,
                            "currencies": currencies,
                            "currency_mismatch": currency_mismatch,
                        }
                    reservation_id = uuid.uuid4().hex
                    conn.execute(
                        "INSERT INTO llm_budget_reservations"
                        " (reservation_id, job_id, day_key, stage, reserved_global,"
                        "  reserved_daily, reserved_job, reserved_attempt, estimated_cost,"
                        "  currency, pricing_version, status, created_at, expires_at)"
                        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            reservation_id,
                            str(job_id or ""),
                            day_key,
                            redact_text(stage or "", settings, max_chars=64),
                            reserved_amounts["global"],
                            reserved_amounts["daily"],
                            reserved_amounts["job"],
                            1,
                            max(0.0, float(estimated_cost or 0.0)),
                            pricing_currency,
                            pricing_version,
                            "reserved",
                            _now_str(),
                            wall + ttl,
                        ),
                    )
                    conn.commit()
                    return {
                        "allowed": True,
                        "reserved": True,
                        "reservation_id": reservation_id,
                        "reason": "ok",
                        "reserved_cost": reserved_amounts,
                        "expires_at": wall + ttl,
                        "estimated_cost": max(0.0, float(estimated_cost or 0.0)),
                    }
                except BaseException:
                    if conn.in_transaction:
                        conn.rollback()
                    raise
        except sqlite3.OperationalError as exc:
            last_exc = exc
            message = str(exc).lower()
            if "locked" in message or "busy" in message:
                time.sleep(0.05 * (attempt + 1))
                continue
            break
        except sqlite3.Error as exc:
            last_exc = exc
            break
    LOG.warning("预算预留账本不可用，hard 限制按 fail-closed 处理：%s", type(last_exc).__name__)
    return {"allowed": False, "reserved": False, "reason": "budget_ledger_unavailable"}


def settle_budget(
    settings: Any,
    reservation_id: str | None,
    *,
    cost: float | None = None,
) -> None:
    if not reservation_id:
        return
    db_path = getattr(settings, "db_path", None)
    if db_path is None:
        return
    try:
        with closing(sqlite3.connect(str(db_path), timeout=1.0)) as conn:
            conn.execute("PRAGMA busy_timeout=1000")
            conn.execute(
                "UPDATE llm_budget_reservations SET status='settled', settled_cost=?,"
                " settled_at=? WHERE reservation_id=? AND status='reserved'",
                (cost, _now_str(), reservation_id),
            )
            conn.commit()
    except sqlite3.Error:
        LOG.debug("预算预留结算写入失败（不影响业务）", exc_info=False)


def release_budget(settings: Any, reservation_id: str | None) -> None:
    if not reservation_id:
        return
    db_path = getattr(settings, "db_path", None)
    if db_path is None:
        return
    try:
        with closing(sqlite3.connect(str(db_path), timeout=1.0)) as conn:
            conn.execute("PRAGMA busy_timeout=1000")
            conn.execute(
                "UPDATE llm_budget_reservations SET status='released', settled_at=?"
                " WHERE reservation_id=? AND status='reserved'",
                (_now_str(), reservation_id),
            )
            conn.commit()
    except sqlite3.Error:
        LOG.debug("预算预留释放写入失败（等待 TTL 过期）", exc_info=False)


def _breaker_key(settings: Any) -> str:
    return (
        f"{getattr(settings, 'data_dir', '')}|"
        f"{getattr(settings, 'llm_base_url', '')}|{getattr(settings, 'llm_model', '')}"
    )


def _breaker_cfg(settings: Any) -> dict[str, Any]:
    min_req = getattr(settings, "llm_circuit_min_requests", 5)
    try:
        min_req = max(1, int(min_req))
    except (TypeError, ValueError):
        min_req = 5
    rate = getattr(settings, "llm_circuit_error_rate", 0.6)
    try:
        rate = max(0.0, min(1.0, float(rate)))
    except (TypeError, ValueError):
        rate = 0.6
    window = getattr(settings, "llm_circuit_window_seconds", 60.0)
    try:
        window = max(1.0, float(window))
    except (TypeError, ValueError):
        window = 60.0
    cooldown = getattr(settings, "llm_circuit_cooldown_seconds", 30.0)
    try:
        cooldown = max(1.0, float(cooldown))
    except (TypeError, ValueError):
        cooldown = 30.0
    try:
        llm_timeout = max(0.1, float(getattr(settings, "llm_timeout", 60.0) or 60.0))
    except (TypeError, ValueError):
        llm_timeout = 60.0
    try:
        probe_conf = float(getattr(settings, "llm_circuit_probe_ttl_seconds", 0) or 0)
    except (TypeError, ValueError):
        probe_conf = 0.0
    # WP3 fix M1: probe lease must cover one full request (+ retry wait budget),
    # never expire mid-flight and let a second probe in.
    probe_ttl = max(cooldown, llm_timeout * 2.0 + 30.0, probe_conf)
    return {
        "enabled": bool(getattr(settings, "llm_circuit_breaker_enabled", True)),
        "min_requests": min_req,
        "error_rate": rate,
        "window_seconds": window,
        "cooldown_seconds": cooldown,
        "probe_ttl_seconds": probe_ttl,
    }


def _probe_token_map() -> dict[str, str]:
    tokens = getattr(_probe_tokens, "by_key", None)
    if tokens is None:
        tokens = {}
        _probe_tokens.by_key = tokens
    return tokens


def _set_probe_token(key: str, token: str) -> None:
    _probe_token_map()[key] = token


def _pop_probe_token(key: str) -> str:
    tokens = _probe_token_map()
    return str(tokens.pop(key, "") or "")


def _mem_allow(key: str, cfg: dict[str, Any], current: float) -> tuple[bool, dict[str, Any]]:
    with _breaker_lock:
        br = _breakers.setdefault(key, {"outcomes": deque(), "opened_at": None, "probe": False})
        opened = br["opened_at"]
        if opened is not None:
            elapsed = current - float(opened)
            if elapsed < cfg["cooldown_seconds"]:
                return False, {
                    "state": "open",
                    "cooldown_remaining_seconds": round(cfg["cooldown_seconds"] - elapsed, 3),
                }
            if br.get("probe"):
                until = float(br.get("probe_until") or 0.0)
                if current < until:
                    return False, {"state": "half_open", "cooldown_remaining_seconds": 0.0}
                br["probe"] = False
            br["probe"] = True
            br["probe_until"] = current + float(cfg.get("probe_ttl_seconds") or 0.0)
            return True, {"state": "half_open"}
        return True, {"state": "closed"}


def _mem_record(key: str, cfg: dict[str, Any], current: float, status: str) -> bool | None:
    if status == "success":
        success: bool | None = True
    elif status in {"timeout", "429", "5xx", "parse_failed", "network_error"}:
        success = False
    else:
        success = None
    with _breaker_lock:
        br = _breakers.setdefault(key, {"outcomes": deque(), "opened_at": None, "probe": False})
        if br.get("probe"):
            br["probe"] = False
            br["probe_until"] = None
            if status in {"success", "client_error"}:
                br["opened_at"] = None
                br["outcomes"].clear()
                return False
            br["opened_at"] = current
            return True
        if success is None:
            return br["opened_at"] is not None
        outcomes: deque[tuple[float, bool]] = br["outcomes"]
        cutoff = current - cfg["window_seconds"]
        while outcomes and outcomes[0][0] < cutoff:
            outcomes.popleft()
        outcomes.append((current, success))
        total = len(outcomes)
        failures = sum(1 for _, ok in outcomes if not ok)
        if (
            not success
            and total >= cfg["min_requests"]
            and failures / total >= cfg["error_rate"]
        ):
            br["opened_at"] = current
        return br["opened_at"] is not None


def _mem_status(key: str, cfg: dict[str, Any], current: float) -> dict[str, Any]:
    state = "closed"
    failures = total = 0
    error_rate = 0.0
    cooldown_remaining = 0.0
    half_open_probe = False
    with _breaker_lock:
        br = _breakers.get(key)
        if br is not None:
            outcomes: deque[tuple[float, bool]] = br["outcomes"]
            cutoff = current - cfg["window_seconds"]
            while outcomes and outcomes[0][0] < cutoff:
                outcomes.popleft()
            total = len(outcomes)
            failures = sum(1 for _, ok in outcomes if not ok)
            error_rate = (failures / total) if total else 0.0
            opened = br["opened_at"]
            half_open_probe = bool(br.get("probe"))
            if opened is not None:
                elapsed = current - float(opened)
                if elapsed < cfg["cooldown_seconds"]:
                    state = "open"
                    cooldown_remaining = round(cfg["cooldown_seconds"] - elapsed, 3)
                else:
                    state = "half_open"
            else:
                state = "closed"
    return {
        "state": state,
        "error_rate": round(error_rate, 4),
        "window_requests": total,
        "window_failures": failures,
        "cooldown_remaining_seconds": cooldown_remaining,
        "half_open_probe": half_open_probe,
    }


def _mem_set_opened(key: str, opened: bool, *, opened_mono: float | None = None) -> None:
    with _breaker_lock:
        br = _breakers.setdefault(key, {"outcomes": deque(), "opened_at": None, "probe": False})
        br["probe"] = False
        br["probe_until"] = None
        if opened:
            br["opened_at"] = time.monotonic() if opened_mono is None else opened_mono
        else:
            br["opened_at"] = None
            br["outcomes"].clear()


def _circuit_db_path(settings: Any) -> str | None:
    path = getattr(settings, "db_path", None)
    if not path:
        return None
    try:
        import os

        if not os.path.exists(str(path)):
            return None
    except OSError:
        return None
    return str(path)


def _circuit_conn(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=3.0)
    conn.execute("PRAGMA busy_timeout=3000")
    return conn


def _circuit_ensure_row(conn: sqlite3.Connection, key: str, wall: float) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO llm_circuit_breakers"
        " (breaker_key, opened_at, probe_owner, probe_until, updated_at)"
        " VALUES (?, NULL, '', NULL, ?)",
        (key, wall),
    )


def _db_allow(
    path: str, key: str, cfg: dict[str, Any], wall: float
) -> tuple[bool, dict[str, Any]]:
    conn = _circuit_conn(path)
    try:
        # Fast read-only path: closed breakers never write.
        row = conn.execute(
            "SELECT opened_at, probe_owner, probe_until FROM llm_circuit_breakers"
            " WHERE breaker_key=?",
            (key,),
        ).fetchone()
        if row is None or row[0] is None:
            return True, {"state": "closed"}
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT opened_at, probe_owner, probe_until FROM llm_circuit_breakers"
                " WHERE breaker_key=?",
                (key,),
            ).fetchone()
            opened = row[0] if row is not None else None
            probe_owner = str(row[1] or "") if row is not None else ""
            probe_until = row[2] if row is not None else None
            if opened is None:
                conn.commit()
                return True, {"state": "closed"}
            elapsed = wall - float(opened)
            if elapsed < cfg["cooldown_seconds"]:
                conn.commit()
                return False, {
                    "state": "open",
                    "cooldown_remaining_seconds": round(cfg["cooldown_seconds"] - elapsed, 3),
                }
            if probe_owner and probe_until is not None and float(probe_until) > wall:
                conn.commit()
                return False, {"state": "half_open", "cooldown_remaining_seconds": 0.0}
            _circuit_ensure_row(conn, key, wall)
            token = uuid.uuid4().hex
            probe_seconds = float(cfg.get("probe_ttl_seconds") or 0.0)
            conn.execute(
                "UPDATE llm_circuit_breakers SET probe_owner=?, probe_until=?, updated_at=?"
                " WHERE breaker_key=?",
                (token, wall + probe_seconds, wall, key),
            )
            conn.commit()
            _set_probe_token(key, token)
            return True, {"state": "half_open"}
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
    finally:
        conn.close()


def _db_record(
    path: str, key: str, cfg: dict[str, Any], wall: float, status: str
) -> bool | None:
    if status == "success":
        success: bool | None = True
    elif status in {"timeout", "429", "5xx", "parse_failed", "network_error"}:
        success = False
    else:
        success = None
    conn = _circuit_conn(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            _circuit_ensure_row(conn, key, wall)
            row = conn.execute(
                "SELECT opened_at, probe_owner, probe_until FROM llm_circuit_breakers"
                " WHERE breaker_key=?",
                (key,),
            ).fetchone()
            opened = row[0] if row is not None else None
            probe_owner = str(row[1] or "") if row is not None else ""
            probe_until = row[2] if row is not None else None
            token = _pop_probe_token(key)
            if probe_owner and token and probe_owner == token:
                if status in {"success", "client_error"}:
                    conn.execute(
                        "UPDATE llm_circuit_breakers SET opened_at=NULL, probe_owner='',"
                        " probe_until=NULL, updated_at=? WHERE breaker_key=?",
                        (wall, key),
                    )
                    conn.execute(
                        "DELETE FROM llm_circuit_outcomes WHERE breaker_key=?", (key,)
                    )
                    conn.commit()
                    return False
                conn.execute(
                    "UPDATE llm_circuit_breakers SET opened_at=?, probe_owner='',"
                    " probe_until=NULL, updated_at=? WHERE breaker_key=?",
                    (wall, wall, key),
                )
                conn.commit()
                return True
            if probe_owner and not token and probe_until is not None and float(probe_until) <= wall:
                conn.execute(
                    "UPDATE llm_circuit_breakers SET probe_owner='', probe_until=NULL,"
                    " updated_at=? WHERE breaker_key=?",
                    (wall, key),
                )
                probe_owner = ""
            if success is None:
                conn.commit()
                return opened is not None
            conn.execute(
                "DELETE FROM llm_circuit_outcomes WHERE breaker_key=? AND ts < ?",
                (key, wall - cfg["window_seconds"]),
            )
            conn.execute(
                "INSERT INTO llm_circuit_outcomes (breaker_key, ts, ok) VALUES (?,?,?)",
                (key, wall, 1 if success else 0),
            )
            window_row = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END), 0)"
                " FROM llm_circuit_outcomes WHERE breaker_key=? AND ts >= ?",
                (key, wall - cfg["window_seconds"]),
            ).fetchone()
            total = int(window_row[0] or 0) if window_row else 0
            failures = int(window_row[1] or 0) if window_row else 0
            opened_now = opened is not None
            if (
                not success
                and total >= cfg["min_requests"]
                and total > 0
                and failures / total >= cfg["error_rate"]
            ):
                conn.execute(
                    "UPDATE llm_circuit_breakers SET opened_at=?, probe_owner='',"
                    " probe_until=NULL, updated_at=? WHERE breaker_key=?",
                    (wall, wall, key),
                )
                opened_now = True
            else:
                conn.execute(
                    "UPDATE llm_circuit_breakers SET updated_at=? WHERE breaker_key=?",
                    (wall, key),
                )
            conn.commit()
            return opened_now
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
    finally:
        conn.close()


def _db_status(path: str, key: str, cfg: dict[str, Any], wall: float) -> dict[str, Any]:
    # Read-only: status polling must work on read-only deployments and not
    # compete for the single SQLite writer.
    conn = _circuit_conn(path)
    try:
        row = conn.execute(
            "SELECT opened_at, probe_owner, probe_until FROM llm_circuit_breakers"
            " WHERE breaker_key=?",
            (key,),
        ).fetchone()
        window_row = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END), 0)"
            " FROM llm_circuit_outcomes WHERE breaker_key=? AND ts >= ?",
            (key, wall - cfg["window_seconds"]),
        ).fetchone()
        total = int(window_row[0] or 0) if window_row else 0
        failures = int(window_row[1] or 0) if window_row else 0
        state = "closed"
        cooldown_remaining = 0.0
        half_open_probe = False
        if row is not None:
            opened = row[0]
            probe_owner = str(row[1] or "")
            probe_until = row[2]
            half_open_probe = bool(
                probe_owner and probe_until is not None and float(probe_until) > wall
            )
            if opened is not None:
                elapsed = wall - float(opened)
                if elapsed < cfg["cooldown_seconds"]:
                    state = "open"
                    cooldown_remaining = round(cfg["cooldown_seconds"] - elapsed, 3)
                else:
                    state = "half_open"
        return {
            "state": state,
            "error_rate": round(failures / total, 4) if total else 0.0,
            "window_requests": total,
            "window_failures": failures,
            "cooldown_remaining_seconds": cooldown_remaining,
            "half_open_probe": half_open_probe,
        }
    finally:
        conn.close()


def _is_logical_clock(now: float | None) -> bool:
    """Small/monotonic test clocks stay in-process; wall clocks use DB state."""
    return now is not None and float(now) < 1e8


def reset_circuit_breakers(settings: Any = None) -> None:
    with _breaker_lock:
        _breakers.clear()
    _probe_tokens.by_key = {}
    if settings is None:
        return
    path = _circuit_db_path(settings)
    if not path:
        return
    try:
        conn = _circuit_conn(path)
        try:
            conn.execute("DELETE FROM llm_circuit_outcomes")
            conn.execute("DELETE FROM llm_circuit_breakers")
            conn.commit()
        finally:
            conn.close()
    except sqlite3.Error:
        LOG.debug("清空持久熔断状态失败（忽略）", exc_info=False)


def circuit_allow(settings: Any, *, now: float | None = None) -> tuple[bool, dict[str, Any]]:
    cfg = _breaker_cfg(settings)
    if not cfg["enabled"]:
        return True, {"state": "disabled"}
    key = _breaker_key(settings)
    if _is_logical_clock(now):
        return _mem_allow(key, cfg, float(now if now is not None else 0.0))
    wall = float(now) if now is not None else time.time()
    path = _circuit_db_path(settings)
    if path:
        try:
            return _db_allow(path, key, cfg, wall)
        except sqlite3.Error as exc:
            LOG.debug("持久熔断读取失败，回退进程内状态：%s", type(exc).__name__)
    mono = time.monotonic()
    return _mem_allow(key, cfg, mono)


def circuit_record(settings: Any, *, status: str, now: float | None = None) -> None:
    cfg = _breaker_cfg(settings)
    if not cfg["enabled"]:
        return
    key = _breaker_key(settings)
    if _is_logical_clock(now):
        _mem_record(key, cfg, float(now if now is not None else 0.0), status)
        return
    wall = float(now) if now is not None else time.time()
    path = _circuit_db_path(settings)
    if path:
        try:
            opened_now = _db_record(path, key, cfg, wall, status)
            if now is None and opened_now is not None:
                _mem_set_opened(key, bool(opened_now))
            return
        except sqlite3.Error as exc:
            LOG.debug("持久熔断写入失败，回退进程内状态：%s", type(exc).__name__)
    _mem_record(key, cfg, time.monotonic(), status)


def circuit_probe_release(settings: Any, *, now: float | None = None) -> bool:
    """Release an unused half-open probe lease (early exit/exception path)."""
    cfg = _breaker_cfg(settings)
    if not cfg["enabled"]:
        return False
    key = _breaker_key(settings)
    if _is_logical_clock(now):
        with _breaker_lock:
            br = _breakers.get(key)
            if br is not None and br.get("probe"):
                br["probe"] = False
                br["probe_until"] = None
                _pop_probe_token(key)
                return True
        return False
    wall = float(now) if now is not None else time.time()
    token = _pop_probe_token(key)
    if not token:
        return False
    path = _circuit_db_path(settings)
    if not path:
        return False
    try:
        conn = _circuit_conn(path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE llm_circuit_breakers SET probe_owner='', probe_until=NULL,"
                " updated_at=? WHERE breaker_key=? AND probe_owner=?",
                (wall, key, token),
            )
            conn.commit()
            return cur.rowcount == 1
        finally:
            conn.close()
    except sqlite3.Error as exc:
        LOG.debug("释放熔断探针租约失败（等待 probe TTL）：%s", type(exc).__name__)
        return False


def provider_status(settings: Any, *, now: float | None = None) -> dict[str, Any]:
    cfg = _breaker_cfg(settings)
    key = _breaker_key(settings)
    base_fields: dict[str, Any] = {
        "model": str(getattr(settings, "llm_model", "") or ""),
        "state": "disabled",
        "error_rate": 0.0,
        "window_requests": 0,
        "window_failures": 0,
        "min_requests": cfg["min_requests"],
        "error_rate_threshold": cfg["error_rate"],
        "cooldown_remaining_seconds": 0.0,
        "half_open_probe": False,
        "kill_switch": bool(getattr(settings, "llm_kill_switch", False)),
        "available": bool(getattr(settings, "llm_enabled", False))
        and getattr(settings, "news_source_mode", "") != "demo",
        "state_store": "memory",
    }
    if not cfg["enabled"]:
        return base_fields
    if _is_logical_clock(now):
        info = _mem_status(key, cfg, float(now if now is not None else 0.0))
        return {**base_fields, **info}
    wall = float(now) if now is not None else time.time()
    path = _circuit_db_path(settings)
    if path:
        try:
            info = _db_status(path, key, cfg, wall)
            return {**base_fields, **info, "state_store": "sqlite"}
        except sqlite3.Error as exc:
            LOG.debug("持久熔断状态读取失败，回退进程内状态：%s", type(exc).__name__)
    info = _mem_status(key, cfg, time.monotonic())
    return {**base_fields, **info}


# --- stats -----------------------------------------------------------------
def _percentile(sorted_values: list[int | float], pct: float) -> float | None:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    low = int(math.floor(rank))
    high = int(math.ceil(rank))
    if low == high:
        return float(sorted_values[low])
    frac = rank - low
    return float(sorted_values[low]) * (1.0 - frac) + float(sorted_values[high]) * frac


def _latency_summary(values: list[int | float]) -> dict[str, Any]:
    if not values:
        return {
            "count": 0,
            "mean_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
        }
    ordered = sorted(float(v) for v in values)
    mean = sum(ordered) / len(ordered)
    def rounded(value: float | None) -> float | None:
        return None if value is None else round(value, 2)
    return {
        "count": len(ordered),
        "mean_ms": rounded(mean),
        "p50_ms": rounded(_percentile(ordered, 50)),
        "p95_ms": rounded(_percentile(ordered, 95)),
        "p99_ms": rounded(_percentile(ordered, 99)),
        "max_ms": rounded(max(ordered)),
    }


def _stage_latency_bucket(row: dict[str, Any], bucket: dict[str, list[int | float]]) -> None:
    stage = str(row.get("stage") or "unknown")
    bucket.setdefault(stage, []).append(int(row.get("duration_ms") or 0))


def collect_llm_stats(
    conn: sqlite3.Connection,
    settings: Any,
    *,
    hours: int | None = 24,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """聚合可公开的阶段耗时/attempt/token/fallback/队列/provider 状态（无高基数 id）。"""
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    else:
        current = current.astimezone(dt.timezone.utc)
    since = current - dt.timedelta(hours=hours) if hours and hours > 0 else None
    since_str = _now_str(since) if since else ""
    window = {
        "hours": hours,
        "since": since_str or None,
        "until": _now_str(current),
    }
    base: dict[str, Any] = {
        "window": window,
        "available": True,
        "write_failures": write_failures(),
        "attempts": {
            "total": 0,
            "by_status": {},
            "success_rate": 0.0,
            "latency_ms": _latency_summary([]),
        },
        "stages": {
            "total": 0,
            "by_status": {},
            "by_engine": {},
            "by_stage": {},
            "latency_ms": _latency_summary([]),
            "fallback": {"total": 0, "by_reason": {}},
        },
        "tokens": {
            "input": 0,
            "output": 0,
            "estimated_attempts": 0,
            "usage_missing_attempts": 0,
            "estimated_ratio": 0.0,
        },
        "cost": {
            "total": 0.0,
            "currency": "",
            "priced_attempts": 0,
            "missing_cost_attempts": 0,
            "estimated_cost_attempts": 0,
            "cost_complete": True,
        },
        "cache_hit": {"attempts": 0, "rate": 0.0, "stage_events": 0},
        "queue": {"queued": 0, "running": 0, "pending": 0, "oldest_queued_wait_seconds": None},
        "provider": provider_status(settings),
        "budget": evaluate_budget(settings, now=current),
    }
    try:
        attempt_sql = (
            "SELECT * FROM llm_attempts"
            + (" WHERE created_at >= ?" if since_str else "")
            + " ORDER BY id"
        )
        attempt_rows = [dict(r) for r in conn.execute(attempt_sql, ((since_str,) if since_str else ())).fetchall()]
        stage_sql = (
            "SELECT * FROM llm_stage_events"
            + (" WHERE created_at >= ?" if since_str else "")
            + " ORDER BY id"
        )
        stage_rows = [dict(r) for r in conn.execute(stage_sql, ((since_str,) if since_str else ())).fetchall()]
    except sqlite3.Error:
        base["available"] = False
        # 旧库/只读缺表时仍返回队列和 provider 基本信息（若可读）。
        _attach_queue_stats(conn, base, current, settings)
        return base
    attempt_statuses: Counter[str] = Counter()
    attempt_latencies: list[int | float] = []
    stage_latencies: list[int | float] = []
    stage_latency_by_stage: dict[str, list[int | float]] = {}
    stage_statuses: Counter[str] = Counter()
    stage_engines: Counter[str] = Counter()
    fallback_reasons: Counter[str] = Counter()
    token_in = token_out = estimated = usage_missing = 0
    provider_token_in = provider_token_out = 0
    estimated_token_in = estimated_token_out = 0
    cache_tokens_total = failed_attempts = 0
    pricing_versions: Counter[str] = Counter()
    cost_by_currency: dict[str, float] = {}
    cache_attempts = cache_stages = 0
    cost_total = 0.0
    priced = missing_cost = cost_estimated = 0
    currencies: set[str] = set()
    for row in attempt_rows:
        status = str(row.get("status") or "unknown")
        attempt_statuses[status] += 1
        attempt_latencies.append(int(row.get("duration_ms") or 0))
        token_in += int(row.get("input_tokens") or 0)
        token_out += int(row.get("output_tokens") or 0)
        if int(row.get("estimated") or 0):
            estimated_token_in += int(row.get("input_tokens") or 0)
            estimated_token_out += int(row.get("output_tokens") or 0)
        else:
            provider_token_in += int(row.get("input_tokens") or 0)
            provider_token_out += int(row.get("output_tokens") or 0)
        cache_tokens_total += int(row.get("cache_tokens") or 0)
        if status != "success":
            failed_attempts += 1
        estimated += int(row.get("estimated") or 0)
        usage_missing += int(row.get("usage_missing") or 0)
        cache_attempts += int(row.get("cache_hit") or 0)
        if row.get("cost") is None:
            missing_cost += 1
        else:
            priced += 1
            cost_total += float(row["cost"])
            cost_estimated += int(row.get("cost_estimated") or 0)
            if row.get("currency"):
                currencies.add(str(row["currency"]))
                cur = str(row["currency"])
                cost_by_currency[cur] = round(
                    cost_by_currency.get(cur, 0.0) + float(row["cost"]), 8
                )
        if row.get("pricing_version"):
            pricing_versions[str(row["pricing_version"])] += 1
    for row in stage_rows:
        status = str(row.get("status") or "unknown")
        stage_statuses[status] += 1
        stage_engines[str(row.get("engine") or "")] += 1
        duration = int(row.get("duration_ms") or 0)
        stage_latencies.append(duration)
        _stage_latency_bucket(row, stage_latency_by_stage)
        cache_stages += int(row.get("cache_hit") or 0)
        reason = str(row.get("fallback_reason") or "")
        if reason:
            fallback_reasons[reason] += 1
    attempt_total = len(attempt_rows)
    stage_total = len(stage_rows)
    success_attempts = attempt_statuses.get("success", 0)
    base["attempts"] = {
        "total": attempt_total,
        "by_status": dict(attempt_statuses),
        "failed": failed_attempts,
        "success_rate": round(success_attempts / attempt_total, 4) if attempt_total else 0.0,
        "latency_ms": _latency_summary(attempt_latencies),
    }
    base["stages"] = {
        "total": stage_total,
        "by_status": dict(stage_statuses),
        "by_engine": dict(stage_engines),
        "by_stage": {
            stage: {
                "count": len(values),
                **{k: v for k, v in _latency_summary(values).items() if k != "count"},
            }
            for stage, values in sorted(stage_latency_by_stage.items())
        },
        "latency_ms": _latency_summary(stage_latencies),
        "fallback": {"total": sum(fallback_reasons.values()), "by_reason": dict(fallback_reasons)},
    }
    base["tokens"] = {
        "input": token_in,
        "output": token_out,
        "provider_input": provider_token_in,
        "provider_output": provider_token_out,
        "estimated_input": estimated_token_in,
        "estimated_output": estimated_token_out,
        "provider_usage_attempts": max(0, attempt_total - estimated),
        "estimated_attempts": estimated,
        "usage_missing_attempts": usage_missing,
        "estimated_ratio": round(estimated / attempt_total, 4) if attempt_total else 0.0,
    }
    base["cost"] = {
        "total": round(cost_total, 8),
        "currency": ",".join(sorted(currencies)) if currencies else "",
        "currencies": sorted(currencies),
        "cost_by_currency": cost_by_currency,
        "pricing_versions": dict(pricing_versions),
        "priced_attempts": priced,
        "missing_cost_attempts": missing_cost,
        "estimated_cost_attempts": cost_estimated,
        "cost_complete": missing_cost == 0 and attempt_total > 0,
    }
    base["cache_hit"] = {
        "attempts": cache_attempts,
        "rate": round(cache_attempts / attempt_total, 4) if attempt_total else 0.0,
        "stage_events": cache_stages,
        "cache_tokens": cache_tokens_total,
    }
    try:
        row = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(estimated_cost), 0)"
            " FROM llm_budget_reservations"
            " WHERE status='reserved' AND expires_at > ?",
            (time.time(),),
        ).fetchone()
        base["budget"]["reservations"] = {
            "active": int(row[0] or 0) if row else 0,
            "reserved_estimated_cost": round(float(row[1] or 0.0), 8) if row else 0.0,
        }
    except sqlite3.Error:
        base["budget"]["reservations"] = {"active": 0, "reserved_estimated_cost": 0.0}
    _attach_queue_stats(conn, base, current, settings)
    return base


def _attach_queue_stats(
    conn: sqlite3.Connection,
    payload: dict[str, Any],
    current: dt.datetime,
    settings: Any = None,
) -> None:
    queued = running = 0
    oldest: str | None = None
    try:
        rows = conn.execute(
            "SELECT status, COUNT(*) AS n FROM analysis_jobs"
            " WHERE status IN ('queued', 'running') GROUP BY status"
        ).fetchall()
        for row in rows:
            if str(row["status"]) == "queued":
                queued = int(row["n"])
            elif str(row["status"]) == "running":
                running = int(row["n"])
        row = conn.execute(
            "SELECT MIN(created_at) FROM analysis_jobs WHERE status = 'queued'"
        ).fetchone()
        oldest = row[0] if row and row[0] else None
    except sqlite3.Error:
        pass
    wait_seconds: float | None = None
    if oldest:
        try:
            created = dt.datetime.strptime(str(oldest), "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
            wait_seconds = round(max(0.0, (current - created).total_seconds()), 2)
        except ValueError:
            wait_seconds = None
    payload["queue"] = {
        "queued": queued,
        "running": running,
        "pending": queued + running,
        "oldest_queued_wait_seconds": wait_seconds,
    }
    if settings is not None and bool(getattr(settings, "stage_queue_stats_enabled", True)):
        try:
            from app import stage_queue

            payload["stage_queue"] = stage_queue.load_queue_stats(
                conn, now=current, mode=str(getattr(settings, "stage_queue_mode", "off"))
            )
        except sqlite3.Error:
            payload["stage_queue"] = {
                "mode": str(getattr(settings, "stage_queue_mode", "off")),
                "counts": {
                    "queued": 0, "running": 0, "retryable": 0,
                    "succeeded": 0, "failed": 0, "skipped": 0,
                },
                "pending": 0,
                "by_stage": {},
                "oldest_queued_wait_seconds": None,
                "next_retry_at": None,
                "active_leases": 0,
                "runs": {},
            }
    if settings is not None and bool(getattr(settings, "stage_cache_stats_enabled", True)):
        try:
            from app import query_cache, stage_cache

            payload["stage_cache"] = stage_cache.cache_stats(
                conn,
                settings=settings,
                now=current,
                hours=24,
                query_cache_stats=query_cache.query_cache_stats(
                    conn=conn, hours=24, now=current
                ),
            )
        except Exception:
            payload["stage_cache"] = {
                "entries": {"total": 0, "active": 0, "expired": 0},
                "events": {"total": 0, "hit_rate": 0.0},
                "query_embedding": None,
            }


# --- cost report -----------------------------------------------------------
GROUP_FIELDS = ("date", "job", "stage", "engine", "model", "provider", "operation")


def _row_group_values(row: dict[str, Any], group_by: list[str], *, is_event: bool) -> tuple[str, ...]:
    values: list[str] = []
    for field_name in group_by:
        if field_name == "date":
            values.append(str(row.get("created_at") or "")[:10])
        elif field_name == "job":
            values.append(str(row.get("job_id") or ""))
        elif field_name == "stage":
            values.append(str(row.get("stage") or ""))
        elif field_name == "engine":
            values.append(str(row.get("engine") or ""))
        elif field_name == "model":
            values.append(str(row.get("model_version") or ""))
        elif field_name == "provider":
            values.append(str(row.get("provider") or ""))
        elif field_name == "operation":
            values.append(str(row.get("operation") or ""))
    _ = is_event
    return tuple(values)


def build_cost_report(
    conn: sqlite3.Connection,
    settings: Any,
    *,
    days: int = 7,
    since: str | None = None,
    group_by: list[str] | tuple[str, ...] | None = None,
    job: str | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """按日期/job/stage/engine/model 聚合成本与每成功条成本，标注估算/缺失。"""
    fields = list(group_by) if group_by else ["date", "stage", "engine", "model"]
    if not fields:
        fields = ["date"]
    unknown = [f for f in fields if f not in GROUP_FIELDS]
    if unknown:
        raise ValueError(f"未知分组字段: {', '.join(unknown)}（可选 { ', '.join(GROUP_FIELDS) }）")
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    else:
        current = current.astimezone(dt.timezone.utc)
    if since:
        try:
            start = dt.datetime.strptime(since, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
        except ValueError as exc:
            raise ValueError(f"since 日期格式应为 YYYY-MM-DD（收到 {since!r}）") from exc
    else:
        if days <= 0:
            raise ValueError(f"days 必须为正整数（收到 {days}）")
        start = current - dt.timedelta(days=days)
    since_str = _now_str(start)
    report: dict[str, Any] = {
        "available": True,
        "window": {"since": since_str, "until": _now_str(current), "days": days, "since_arg": since},
        "group_by": fields,
        "job": job or "",
        "currency": str(load_pricing(settings).get("currency") or ""),
        "totals": {
            "attempts": 0,
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_hit_attempts": 0,
            "estimated_attempts": 0,
            "estimated_ratio": 0.0,
            "usage_missing_attempts": 0,
            "failed_attempts": 0,
            "cache_tokens": 0,
            "priced_attempts": 0,
            "missing_cost_attempts": 0,
            "missing_cost_ratio": 0.0,
            "estimated_cost_attempts": 0,
            "cost": None,
            "cost_complete": False,
            "success_items": 0,
            "cost_per_success_item": None,
        },
        "groups": [],
        "pricing_versions": {},
        "currencies": [],
        "notes": [],
        "billing_reconciliation": {
            "status": "unreconciled",
            "provider_bill_available": False,
            "provider_bill_amount": None,
            "currency": str(load_pricing(settings).get("currency") or ""),
            "note": "未提供 provider 账单，本报表为内部遥测/估算口径，不能视为已完成账单对账",
        },
        "stage_cache": None,
    }
    where = " WHERE created_at >= ?"
    args: list[Any] = [since_str]
    if job:
        where += " AND job_id = ?"
        args.append(job)
    try:
        attempt_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM llm_attempts" + where + " ORDER BY id", tuple(args)
            ).fetchall()
        ]
        stage_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM llm_stage_events" + where + " ORDER BY id", tuple(args)
            ).fetchall()
        ]
    except sqlite3.Error as exc:
        report["available"] = False
        report["notes"].append(f"遥测表不可读或未迁移: {type(exc).__name__}")
        return report
    if "provider" in fields or "operation" in fields:
        # Stage events do not carry provider/operation; attribute them from the
        # attempts of the same execution. (trace_id, job_id, article_ref, stage)
        # keeps repeated analyses of the same article in different jobs/runs
        # separate, instead of letting another job's provider mix labels.
        def _exec_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
            return (
                str(row.get("trace_id") or ""),
                str(row.get("job_id") or ""),
                str(row.get("article_ref") or ""),
                str(row.get("stage") or ""),
            )

        provider_map: dict[tuple[str, str, str, str], set[str]] = defaultdict(set)
        operation_map: dict[tuple[str, str, str, str], set[str]] = defaultdict(set)
        legacy_provider: dict[tuple[str, str], set[str]] = defaultdict(set)
        legacy_operation: dict[tuple[str, str], set[str]] = defaultdict(set)
        for arow in attempt_rows:
            ap = _exec_key(arow)
            lp = (str(arow.get("article_ref") or ""), str(arow.get("stage") or ""))
            if arow.get("provider"):
                provider_map[ap].add(str(arow["provider"]))
                legacy_provider[lp].add(str(arow["provider"]))
            if arow.get("operation"):
                operation_map[ap].add(str(arow["operation"]))
                legacy_operation[lp].add(str(arow["operation"]))
        for srow in stage_rows:
            sp = _exec_key(srow)
            if sp not in provider_map and sp not in operation_map:
                # Backward compatibility for rows missing execution ids: fall
                # back to the legacy article/stage key only when unambiguous.
                lp = (str(srow.get("article_ref") or ""), str(srow.get("stage") or ""))
                pvals = legacy_provider.get(lp, set())
                ovals = legacy_operation.get(lp, set())
            else:
                pvals = provider_map.get(sp, set())
                ovals = operation_map.get(sp, set())
            srow["provider"] = next(iter(pvals)) if len(pvals) == 1 else ""
            srow["operation"] = next(iter(ovals)) if len(ovals) == 1 else ""
    try:
        cache_where = " WHERE kind = 'stage' AND created_at >= ?"
        # stage_cache_events stores RFC3339 UTC timestamps ("T" separator).
        # Compare against the same format; the wall-clock since_str with a space
        # would lexically include boundary-day events before the lower bound.
        cache_args: list[Any] = [analysis_contract.format_utc(start)]
        cache_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT event, COUNT(*) AS n, COALESCE(SUM(avoided_attempts),0) AS avoided_attempts,"
                " COALESCE(SUM(avoided_tokens),0) AS avoided_tokens"
                " FROM stage_cache_events" + cache_where + " GROUP BY event",
                tuple(cache_args),
            ).fetchall()
        ]
        by_event = {str(r["event"]): int(r["n"] or 0) for r in cache_rows}
        hits = by_event.get("hit", 0)
        miss = by_event.get("miss", 0)
        report["stage_cache"] = {
            "hits": hits,
            "misses": miss,
            "hit_rate": round(hits / (hits + miss), 4) if (hits + miss) else 0.0,
            "avoided_provider_attempts_estimate": int(
                sum(int(r["avoided_attempts"] or 0) for r in cache_rows)
            ),
            "avoided_tokens_estimate": int(
                sum(int(r["avoided_tokens"] or 0) for r in cache_rows)
            ),
            "by_event": by_event,
            "job_filtered": False if job else None,
        }
        if job:
            report["stage_cache"]["note"] = "stage_cache_events 无 job_id，缓存命中为全窗口口径"
    except sqlite3.Error:
        report["stage_cache"] = None
    analyzed_success_articles: int | None = None
    analyzed_success_basis = "analyzed_articles.analyzed_at window (analysis_state not pending/refreshing)"
    if job:
        analyzed_success_basis = "job filter cannot reliably map analyzed_articles"
    else:
        try:
            count_row = conn.execute(
                "SELECT COUNT(*) FROM analyzed_articles WHERE analyzed_at >= ?"
                " AND analysis_state NOT IN ('pending','refreshing')",
                (since_str,),
            ).fetchone()
            analyzed_success_articles = int(count_row[0] or 0) if count_row is not None else 0
        except sqlite3.Error:
            analyzed_success_articles = None
    def _new_bucket() -> dict[str, Any]:
        return {
            "attempts": 0,
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_hit_attempts": 0,
            "estimated_attempts": 0,
            "usage_missing_attempts": 0,
            "priced_attempts": 0,
            "missing_cost_attempts": 0,
            "estimated_cost_attempts": 0,
            "cost_sum": 0.0,
            "costs_by_currency": defaultdict(float),
            "pricing_versions": Counter(),
            "failed_attempts": 0,
            "cache_tokens": 0,
            "provider_usage_attempts": 0,
            "failed_cost_sum": 0.0,
            "failed_priced_attempts": 0,
            "failed_missing_cost_attempts": 0,
            "retry_attempts": 0,
            "retry_cost_sum": 0.0,
            "retry_priced_attempts": 0,
            "retry_missing_cost_attempts": 0,
            "latencies_ms": [],
            "success_latencies_ms": [],
            "article_refs": set(),
        }

    buckets: dict[tuple[str, ...], dict[str, Any]] = {}
    for row in attempt_rows:
        key = _row_group_values(row, fields, is_event=False)
        bucket = buckets.setdefault(key, _new_bucket())
        bucket["attempts"] += 1
        bucket["input_tokens"] += int(row.get("input_tokens") or 0)
        bucket["output_tokens"] += int(row.get("output_tokens") or 0)
        bucket["cache_hit_attempts"] += int(row.get("cache_hit") or 0)
        bucket["estimated_attempts"] += int(row.get("estimated") or 0)
        bucket["usage_missing_attempts"] += int(row.get("usage_missing") or 0)
        bucket["cache_tokens"] += int(row.get("cache_tokens") or 0)
        status_s = str(row.get("status") or "")
        ref_s = str(row.get("article_ref") or "")
        if ref_s:
            bucket["article_refs"].add(ref_s)
        duration = int(row.get("duration_ms") or 0)
        bucket["latencies_ms"].append(duration)
        if status_s == "success":
            bucket["success_latencies_ms"].append(duration)
        else:
            bucket["failed_attempts"] += 1
            if row.get("cost") is None:
                bucket["failed_missing_cost_attempts"] += 1
            else:
                bucket["failed_priced_attempts"] += 1
                bucket["failed_cost_sum"] += float(row["cost"])
        try:
            attempt_no = int(row.get("attempt") or 1)
        except (TypeError, ValueError):
            attempt_no = 1
        if attempt_no > 1:
            bucket["retry_attempts"] += 1
            if row.get("cost") is None:
                bucket["retry_missing_cost_attempts"] += 1
            else:
                bucket["retry_priced_attempts"] += 1
                bucket["retry_cost_sum"] += float(row["cost"])
        if not int(row.get("estimated") or 0):
            bucket["provider_usage_attempts"] += 1
        if row.get("cost") is None:
            bucket["missing_cost_attempts"] += 1
        else:
            bucket["priced_attempts"] += 1
            bucket["cost_sum"] += float(row["cost"])
            bucket["estimated_cost_attempts"] += int(row.get("cost_estimated") or 0)
            bucket["costs_by_currency"][str(row.get("currency") or "")] += float(row["cost"])
        if row.get("pricing_version"):
            version = str(row["pricing_version"])
            bucket["pricing_versions"][version] += 1
            report["pricing_versions"][version] = int(report["pricing_versions"].get(version, 0)) + 1
        if row.get("currency") and str(row["currency"]) not in report["currencies"]:
            report["currencies"].append(str(row["currency"]))
    # 成功条数：按分组字段匹配 stage 事件，取非空 article_ref 的去重数。
    group_success: dict[tuple[str, ...], set[str]] = defaultdict(set)
    group_stage_success: Counter[tuple[str, ...]] = Counter()
    group_llm_stage_success: Counter[tuple[str, ...]] = Counter()
    group_cache_stage_success: Counter[tuple[str, ...]] = Counter()
    total_success: set[str] = set()
    total_stage_success = total_llm_stage_success = total_cache_stage_success = 0
    all_article_refs: set[str] = set()
    for row in attempt_rows:
        ref = str(row.get("article_ref") or "")
        if ref:
            all_article_refs.add(ref)
    success_statuses = {"success", "local_inference"}
    for row in stage_rows:
        status = str(row.get("status") or "")
        engine = str(row.get("engine") or "")
        ref = str(row.get("article_ref") or "")
        if ref:
            all_article_refs.add(ref)
        if status not in success_statuses or not engine or engine == "none" or not ref:
            continue
        total_success.add(ref)
        key = _row_group_values(row, fields, is_event=True)
        group_success[key].add(ref)
        group_stage_success[key] += 1
        total_stage_success += 1
        if engine == "llm":
            group_llm_stage_success[key] += 1
            total_llm_stage_success += 1
        if engine == "cache":
            group_cache_stage_success[key] += 1
            total_cache_stage_success += 1
    # Cache-hit stage events have no physical attempt, so their group keys do
    # not exist in buckets yet. Emit report rows with zeroed attempt/cost counts
    # so cache_hit_stages is visible under default engine-including grouping.
    for key in group_cache_stage_success:
        if key not in buckets:
            buckets[key] = _new_bucket()
    groups: list[dict[str, Any]] = []
    totals_attempts = totals_in = totals_out = 0
    totals_cache = totals_est = totals_missing_usage = 0
    totals_failed = totals_cache_tokens = totals_provider_usage = 0
    totals_priced = totals_missing_cost = totals_est_cost = 0
    totals_cost = 0.0
    totals_cost_by_currency: defaultdict[str, float] = defaultdict(float)
    totals_failed_cost = 0.0
    totals_failed_priced = totals_failed_missing_cost = 0
    totals_retry_attempts = 0
    totals_retry_cost = 0.0
    totals_retry_priced = totals_retry_missing_cost = 0
    totals_latencies: list[int | float] = []
    totals_success_latencies: list[int | float] = []

    def _cost_for(sum_value: float, priced: int, total: int) -> float | None:
        if priced:
            return round(sum_value, 8)
        return 0.0 if total == 0 else None

    def _per_1000(value: int | float, denominator: int) -> float | None:
        return round(float(value) / denominator * 1000.0, 2) if denominator else None

    # Attempt-bearing groups keep their historical order first; cache-only
    # (zero-attempt) groups are appended in deterministic key order.
    ordered_keys = sorted(buckets, key=lambda k: (buckets[k]["attempts"] == 0, k))
    for key in ordered_keys:
        bucket = buckets[key]
        attempts = int(bucket["attempts"])
        cost = round(bucket["cost_sum"], 8) if bucket["priced_attempts"] else None
        success_items = len(group_success.get(key, set()))
        per_item = round(cost / success_items, 8) if cost is not None and success_items else None
        unique_articles = len(set(bucket["article_refs"]) | set(group_success.get(key, set())))
        stage_success = int(group_stage_success.get(key, 0))
        stage_llm_success = int(group_llm_stage_success.get(key, 0))
        stage_cache_success = int(group_cache_stage_success.get(key, 0))
        group_failed_cost = _cost_for(
            bucket["failed_cost_sum"], bucket["failed_priced_attempts"], bucket["failed_attempts"]
        )
        group_retry_cost = _cost_for(
            bucket["retry_cost_sum"], bucket["retry_priced_attempts"], bucket["retry_attempts"]
        )
        row = dict(zip(fields, key, strict=False))
        row.update(
            {
                "attempts": attempts,
                "input_tokens": bucket["input_tokens"],
                "output_tokens": bucket["output_tokens"],
                "cache_hit_attempts": bucket["cache_hit_attempts"],
                "estimated_attempts": bucket["estimated_attempts"],
                "estimated_ratio": round(bucket["estimated_attempts"] / attempts, 4) if attempts else 0.0,
                "usage_missing_attempts": bucket["usage_missing_attempts"],
                "failed_attempts": bucket["failed_attempts"],
                "failed_cost": group_failed_cost,
                "failed_cost_complete": bucket["failed_missing_cost_attempts"] == 0,
                "retry_attempts": bucket["retry_attempts"],
                "retry_cost": group_retry_cost,
                "retry_cost_complete": bucket["retry_missing_cost_attempts"] == 0,
                "cache_tokens": bucket["cache_tokens"],
                "provider_usage_attempts": bucket["provider_usage_attempts"],
                "priced_attempts": bucket["priced_attempts"],
                "missing_cost_attempts": bucket["missing_cost_attempts"],
                "missing_cost_ratio": round(bucket["missing_cost_attempts"] / attempts, 4) if attempts else 0.0,
                "estimated_cost_attempts": bucket["estimated_cost_attempts"],
                "cost": cost,
                "cost_complete": bucket["missing_cost_attempts"] == 0 and attempts > 0,
                "success_items": success_items,
                "success_articles": success_items,
                "stage_success_articles": success_items,
                "unique_articles": unique_articles,
                "successful_stages": stage_success,
                "successful_llm_stages": stage_llm_success,
                "cache_hit_stages": stage_cache_success,
                "attempts_per_1000_articles": _per_1000(attempts, unique_articles),
                "successful_stages_per_1000_articles": _per_1000(stage_success, unique_articles),
                "input_tokens_per_article": round(bucket["input_tokens"] / unique_articles, 2) if unique_articles else None,
                "output_tokens_per_article": round(bucket["output_tokens"] / unique_articles, 2) if unique_articles else None,
                "tokens_per_article": round((bucket["input_tokens"] + bucket["output_tokens"]) / unique_articles, 2) if unique_articles else None,
                "latency_ms": _latency_summary(bucket["latencies_ms"]),
                "success_latency_ms": _latency_summary(bucket["success_latencies_ms"]),
                "cost_per_success_item": per_item,
                "cost_per_stage_success_article": per_item,
                "pricing_versions": dict(bucket["pricing_versions"]),
                "cost_by_currency": {
                    cur: round(amount, 8)
                    for cur, amount in sorted(bucket["costs_by_currency"].items())
                },
            }
        )
        groups.append(row)
        totals_attempts += attempts
        totals_in += bucket["input_tokens"]
        totals_out += bucket["output_tokens"]
        totals_cache += bucket["cache_hit_attempts"]
        totals_est += bucket["estimated_attempts"]
        totals_missing_usage += bucket["usage_missing_attempts"]
        totals_priced += bucket["priced_attempts"]
        totals_missing_cost += bucket["missing_cost_attempts"]
        totals_est_cost += bucket["estimated_cost_attempts"]
        totals_failed += bucket["failed_attempts"]
        totals_cache_tokens += bucket["cache_tokens"]
        totals_provider_usage += bucket["provider_usage_attempts"]
        totals_cost += bucket["cost_sum"]
        totals_failed_cost += bucket["failed_cost_sum"]
        totals_failed_priced += bucket["failed_priced_attempts"]
        totals_failed_missing_cost += bucket["failed_missing_cost_attempts"]
        totals_retry_attempts += bucket["retry_attempts"]
        totals_retry_cost += bucket["retry_cost_sum"]
        totals_retry_priced += bucket["retry_priced_attempts"]
        totals_retry_missing_cost += bucket["retry_missing_cost_attempts"]
        totals_latencies.extend(bucket["latencies_ms"])
        totals_success_latencies.extend(bucket["success_latencies_ms"])
        for cur, amount in bucket["costs_by_currency"].items():
            totals_cost_by_currency[cur] += amount
    total_cost = round(totals_cost, 8) if totals_priced else None
    total_success_items = len(total_success)
    total_unique_articles = len(all_article_refs)
    totals_failed_cost_value = _cost_for(totals_failed_cost, totals_failed_priced, totals_failed)
    totals_retry_cost_value = _cost_for(totals_retry_cost, totals_retry_priced, totals_retry_attempts)
    total_tokens = totals_in + totals_out
    cache_stats_payload: dict[str, Any] = {}
    raw_cache_stats = report.get("stage_cache")
    if isinstance(raw_cache_stats, dict):
        cache_stats_payload = raw_cache_stats
    report["groups"] = groups
    report["totals"] = {
        "attempts": totals_attempts,
        "input_tokens": totals_in,
        "output_tokens": totals_out,
        "cache_hit_attempts": totals_cache,
        "cache_tokens": totals_cache_tokens,
        "estimated_attempts": totals_est,
        "estimated_ratio": round(totals_est / totals_attempts, 4) if totals_attempts else 0.0,
        "usage_missing_attempts": totals_missing_usage,
        "provider_usage_attempts": totals_provider_usage,
        "failed_attempts": totals_failed,
        "failed_cost": totals_failed_cost_value,
        "failed_cost_complete": totals_failed_missing_cost == 0,
        "retry_attempts": totals_retry_attempts,
        "retry_cost": totals_retry_cost_value,
        "retry_cost_complete": totals_retry_missing_cost == 0,
        "priced_attempts": totals_priced,
        "missing_cost_attempts": totals_missing_cost,
        "missing_cost_ratio": round(totals_missing_cost / totals_attempts, 4) if totals_attempts else 0.0,
        "estimated_cost_attempts": totals_est_cost,
        "cost": total_cost,
        "cost_by_currency": {
            cur: round(amount, 8) for cur, amount in sorted(totals_cost_by_currency.items())
        },
        "currencies": sorted(report["currencies"]),
        "pricing_versions": dict(report["pricing_versions"]),
        "cost_complete": totals_attempts > 0 and totals_missing_cost == 0,
        "success_items": total_success_items,
        "success_articles": total_success_items,
        "stage_success_articles": total_success_items,
        "analyzed_success_articles": analyzed_success_articles,
        "analyzed_success_articles_basis": analyzed_success_basis,
        "unique_articles": total_unique_articles,
        "successful_stages": total_stage_success,
        "successful_llm_stages": total_llm_stage_success,
        "cache_hit_stages": total_cache_stage_success,
        "attempts_per_1000_articles": _per_1000(totals_attempts, total_unique_articles),
        "successful_stages_per_1000_articles": _per_1000(total_stage_success, total_unique_articles),
        "input_tokens_per_article": round(totals_in / total_unique_articles, 2) if total_unique_articles else None,
        "output_tokens_per_article": round(totals_out / total_unique_articles, 2) if total_unique_articles else None,
        "tokens_per_article": round(total_tokens / total_unique_articles, 2) if total_unique_articles else None,
        "tokens_per_success_article": round(total_tokens / total_success_items, 2) if total_success_items else None,
        "latency_ms": _latency_summary(totals_latencies),
        "success_latency_ms": _latency_summary(totals_success_latencies),
        "failed_cost_per_1000_articles": (
            round(totals_failed_cost_value / total_unique_articles * 1000.0, 8)
            if totals_failed_cost_value is not None and total_unique_articles
            else None
        ),
        "retry_cost_per_1000_articles": (
            round(totals_retry_cost_value / total_unique_articles * 1000.0, 8)
            if totals_retry_cost_value is not None and total_unique_articles
            else None
        ),
        "stage_cache_hits": int(cache_stats_payload.get("hits") or 0),
        "stage_cache_hit_rate": cache_stats_payload.get("hit_rate"),
        "stage_cache_avoided_provider_attempts": int(
            cache_stats_payload.get("avoided_provider_attempts_estimate") or 0
        ),
        "stage_cache_avoided_tokens_estimate": int(
            cache_stats_payload.get("avoided_tokens_estimate") or 0
        ),
        "cost_per_success_item": round(total_cost / total_success_items, 8) if total_cost is not None and total_success_items else None,
        "cost_per_stage_success_article": round(total_cost / total_success_items, 8) if total_cost is not None and total_success_items else None,
        "cost_per_success_article": (
            round(total_cost / analyzed_success_articles, 8)
            if total_cost is not None and analyzed_success_articles
            else None
        ),
        "usage_quality": {
            "provider_usage_attempts": totals_provider_usage,
            "estimated_attempts": totals_est,
            "usage_missing_attempts": totals_missing_usage,
            "failed_attempts": totals_failed,
            "failed_priced_attempts": totals_failed_priced,
            "failed_missing_cost_attempts": totals_failed_missing_cost,
            "retry_attempts": totals_retry_attempts,
            "retry_priced_attempts": totals_retry_priced,
            "retry_missing_cost_attempts": totals_retry_missing_cost,
            "cache_hit_attempts": totals_cache,
            "cache_tokens": totals_cache_tokens,
        },
    }
    if len(totals_cost_by_currency) > 1:
        report["notes"].append("存在多种计价币种，总额为不同币种直接相加，请按分组或配置统一币种后核对")
    if totals_missing_cost:
        report["notes"].append(
            f"{totals_missing_cost} 次 attempt 缺少价格配置（cost 为空），总额与每成功条成本仅基于已知计价 attempt"
        )
    if totals_est:
        report["notes"].append(
            f"{totals_est} 次 attempt 缺少 provider usage，tokens/cost 为字符估算值（estimated=true）"
        )
    if totals_attempts == 0:
        report["notes"].append("时间窗内没有 LLM 物理 attempt 记录")
    if totals_failed:
        report["notes"].append(
            f"{totals_failed} 次物理 attempt 失败（status != success），已计入 tokens/cost（含估算）"
        )
    report["notes"].append(
        "success_items/stage_success_articles（兼容别名 success_articles）口径：逻辑 stage 事件 status=success/local_inference 且非空 article_ref 去重数，是 stage 级成功文章而非落库完成分析文章"
    )
    report["notes"].append(
        "analyzed_success_articles 口径：analyzed_articles 中 analyzed_at 在时间窗内且 analysis_state 非 pending/refreshing 的文章数（job 过滤时无法可靠映射则为 null）；cost_per_success_article 使用该分母"
    )
    report["notes"].append("unique_articles 口径：时间窗内 llm_attempts 与 llm_stage_events 中非空 article_ref 去重数；per-1000 与 per-article 指标以此为分母")
    report["notes"].append("billing_reconciliation.status=unreconciled：未提供 provider 真实账单，费用为内部遥测/价格表/字符估算口径，仅供对账准备，不代表账单已核验")
    return report


def run_cost_report(
    settings: Any,
    *,
    days: int = 7,
    since: str | None = None,
    group_by: str | list[str] | tuple[str, ...] | None = None,
    job: str | None = None,
) -> dict[str, Any]:
    fields = [f.strip() for f in group_by.split(",") if f.strip()] if isinstance(group_by, str) else list(group_by or [])
    from app import db  # local import avoids settings -> db -> tagging -> llm -> telemetry cycle

    path = Path(settings.db_path)
    if not path.exists():
        return {
            "available": False,
            "error": "数据库不存在",
            "window": {"days": days, "since": since},
            "notes": ["尚未初始化数据库或 DATA_DIR 指向错误"],
        }
    conn = db.connect(path, busy_timeout_ms=2000)
    try:
        return build_cost_report(
            conn, settings, days=days, since=since, group_by=fields or None, job=job
        )
    finally:
        conn.close()
