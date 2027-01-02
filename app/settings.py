"""Runtime settings, loaded from environment variables only.

Secrets never live in the image: every LLM/news credential is injected at
`docker compose` time through the whitelisted environment block.
"""

from __future__ import annotations

import logging
import math
import os
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from app import search_config


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    raw = _env(name).lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return default


def _env_float_nonneg(name: str, default: float = 0.0) -> float:
    """Non-negative finite float; malformed / negative values fall back safely."""
    raw = _env(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not math.isfinite(value) or value < 0:
        return default
    return value


def _env_trusted_proxies() -> tuple[str, ...]:
    """Explicit trusted reverse-proxy peers (IP/CIDR). Default: trust none."""
    raw = _env("INSIGHT_TRUSTED_PROXY_IPS") or _env("TRUSTED_PROXY_IPS")
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _use_container_app_data() -> bool:
    """POSIX 容器兼容：仅当 /app 存在且可写时才回落到 /app/data。"""
    if os.name != "posix":
        return False
    app_root = Path("/app")
    try:
        return app_root.is_dir() and os.access(app_root, os.W_OK)
    except OSError:
        return False


def resolve_storage_paths() -> tuple[Path, Path | None]:
    """解析 (data_dir, db_path 覆盖值)。

    优先级：DATA_DIR 显式设置 > INSIGHT_DB 显式设置（data_dir=父目录、db=该文件）
    > POSIX 且 /app 可写时 /app/data（容器兼容）> 当前目录 ./data。
    """
    raw_data_dir = _env("DATA_DIR")
    raw_insight_db = _env("INSIGHT_DB")
    if raw_data_dir:
        if raw_insight_db:
            logging.getLogger("news_insight.settings").warning(
                "DATA_DIR 与 INSIGHT_DB 同时设置：以 DATA_DIR 为准，数据库为 <DATA_DIR>/insight.db"
            )
        return Path(raw_data_dir), None
    if raw_insight_db:
        db_path = Path(raw_insight_db)
        return db_path.parent, db_path
    if _use_container_app_data():
        return Path("/app/data"), None
    return Path("data"), None


_UNSET_DATA_DIR: Any = object()


def _env_float_unit(name: str, default: float) -> float:
    raw = _env(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not math.isfinite(value):
        return default
    return max(0.0, min(1.0, value))


def _env_float_range(name: str, default: float, minimum: float, maximum: float) -> float:
    value = _env_float(name, default)
    if not math.isfinite(value):
        return default
    return max(minimum, min(maximum, value))


def _env_int_range(name: str, default: int, minimum: int, maximum: int) -> int:
    return max(minimum, min(maximum, _env_int(name, default)))


def _env_choice(name: str, default: str, allowed: tuple[str, ...]) -> str:
    raw = _env(name).lower()
    if not raw:
        return default
    if raw in allowed:
        return raw
    logging.getLogger("news_insight.settings").warning(
        "%s=%r 非法（可选 %s），回退默认 %r", name, raw, "/".join(allowed), default
    )
    return default


def _env_choice_alias(
    primary: str, alias: str, default: str, allowed: tuple[str, ...]
) -> str:
    """Choice env with a legacy/alias name; invalid values warn and fall back."""
    raw = (_env(primary) or _env(alias)).lower()
    if not raw:
        return default
    if raw in allowed:
        return raw
    logging.getLogger("news_insight.settings").warning(
        "%s/%s=%r 非法（可选 %s），回退默认 %r",
        primary, alias, raw, "/".join(allowed), default,
    )
    return default


def _env_choice_plan(primary: str, alias: str, default: str, allowed: tuple[str, ...]) -> str:
    """Plan-name alias (LLM_ROUTE_<stage>) wins only when explicitly set.

    Compose always injects the legacy primary default, so an explicitly set
    plan alias must take precedence; invalid explicit values fail safe to
    default (never escalate rules/shadow/hybrid implicitly).
    """
    raw_alias = _env(alias).lower()
    raw_primary = _env(primary).lower()
    if raw_alias:
        name, raw = alias, raw_alias
    else:
        name, raw = primary, raw_primary
    if not raw:
        return default
    if raw in allowed:
        return raw
    logging.getLogger("news_insight.settings").warning(
        "%s=%r 非法（可选 %s），回退默认 %r", name, raw, "/".join(allowed), default
    )
    return default


_INVALID_CANARY_SOURCE = "\x00invalid-canary-source"


def _env_canary_sources(name: str) -> tuple[str, ...]:
    """Parse a comma-separated canary source allowlist.

    Empty env = not configured. A non-empty env that yields no valid token is
    fail-closed (returns a sentinel tuple) instead of degenerating into an empty
    allowlist, which would otherwise select every source.
    """
    raw = _env(name)
    if not raw:
        return ()
    out: list[str] = []
    for part in raw.split(","):
        token = part.strip()
        if not token:
            continue
        if len(token) > 128 or any(ord(ch) < 32 for ch in token):
            logging.getLogger("news_insight.settings").warning(
                "%s 含非法来源项，已忽略", name
            )
            continue
        if token not in out:
            out.append(token)
    if not out:
        logging.getLogger("news_insight.settings").warning(
            "%s 已配置但无有效来源项，canary 按 fail-closed 禁用", name
        )
        return (_INVALID_CANARY_SOURCE,)
    return tuple(out)


def _env_canary_percent(name: str) -> float | None:
    """Parse a canary percentage in [0, 100]; invalid values disable canary (0) + warn."""
    raw = _env(name)
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        logging.getLogger("news_insight.settings").warning(
            "%s=%r 不是数字，canary 回退为 0", name, raw
        )
        return 0.0
    if not math.isfinite(value) or value < 0 or value > 100:
        logging.getLogger("news_insight.settings").warning(
            "%s=%s 超出范围 0-100，canary 回退为 0", name, raw
        )
        return 0.0
    return value


def _env_int_alias(primary: str, alias: str, default: int, minimum: int, maximum: int) -> int:
    raw = _env(primary) or _env(alias)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logging.getLogger("news_insight.settings").warning(
            "%s/%s=%r 不是整数，回退默认 %s", primary, alias, raw, default
        )
        return default
    if value < minimum or value > maximum:
        logging.getLogger("news_insight.settings").warning(
            "%s/%s=%s 超出范围 %s-%s，回退默认 %s",
            primary, alias, value, minimum, maximum, default,
        )
        return default
    return value


def _env_int_valid(name: str, default: int, minimum: int, maximum: int) -> int:
    """Parse an int in [minimum, maximum]; invalid/out-of-range falls back + warns (no clamp)."""
    raw = _env(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logging.getLogger("news_insight.settings").warning(
            "%s=%r 不是整数，回退默认 %s", name, raw, default
        )
        return default
    if value < minimum or value > maximum:
        logging.getLogger("news_insight.settings").warning(
            "%s=%s 超出范围 %s-%s，回退默认 %s", name, value, minimum, maximum, default
        )
        return default
    return value


def _env_float_valid(
    name: str, default: float, minimum: float, maximum: float
) -> float:
    """Parse a finite float in [minimum, maximum]; invalid falls back + warns (no clamp)."""
    raw = _env(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        logging.getLogger("news_insight.settings").warning(
            "%s=%r 不是数字，回退默认 %s", name, raw, default
        )
        return default
    if not math.isfinite(value) or value < minimum or value > maximum:
        logging.getLogger("news_insight.settings").warning(
            "%s=%s 超出范围 %s-%s，回退默认 %s", name, raw, minimum, maximum, default
        )
        return default
    return value


@dataclass(frozen=True)
class Settings:
    # --- 运行环境（APP_ENV=production 时启动 fail-closed，见 validate_production_settings）---
    app_env: str = field(default_factory=lambda: _env("APP_ENV", "development").lower())
    # --- upstream news-crawler /v1 -------------------------------------
    news_base_url: str = field(default_factory=lambda: _env("NEWS_BASE_URL", "http://host.docker.internal:8000").rstrip("/"))
    news_api_key: str = field(default_factory=lambda: _env("NEWS_API_KEY"))
    # auto: try the live API, fall back to bundled fixtures when unreachable.
    # live: fail loudly. demo: never touch the network.
    news_source_mode: str = field(default_factory=lambda: _env("NEWS_SOURCE_MODE", "auto").lower())
    news_page_size: int = field(default_factory=lambda: _env_int("NEWS_PAGE_SIZE", 20))
    news_timeout: float = field(default_factory=lambda: _env_float("NEWS_TIMEOUT", 15.0))

    # --- LLM ------------------------------------------------------------
    llm_base_url: str = field(default_factory=lambda: _env("LLM_BASE_URL", "https://api.deepseek.com").rstrip("/"))
    llm_api_key: str = field(default_factory=lambda: _env("LLM_API_KEY"))
    llm_model: str = field(default_factory=lambda: _env("LLM_MODEL", "deepseek-chat"))
    llm_timeout: float = field(default_factory=lambda: _env_float("LLM_TIMEOUT", 60.0))
    llm_temperature: float = field(default_factory=lambda: _env_float("LLM_TEMPERATURE", 0.0))
    # 供应商侧同时请求上限：分析并发高于它时，多出的线程在本地排队，避免瞬时打爆网关。
    llm_max_concurrency: int = field(default_factory=lambda: _env_int_valid("LLM_MAX_CONCURRENCY", 100, 1, 200))
    # WP4: 每模型并发上限（0 = 不额外限制，继承 provider 上限）；按 base_url|model 分桶。
    llm_model_max_concurrency: int = field(default_factory=lambda: _env_int_valid("LLM_MODEL_MAX_CONCURRENCY", 0, 0, 200))
    # WP2: 全局 kill switch。关闭后 LLMClient.available=False，各阶段退回既有规则/降级路径；
    # 未配置 key、demo 模式同样不发起任何供应商请求，且不把降级结果伪装成 llm 成功。
    llm_kill_switch: bool = field(default_factory=lambda: _env_bool("LLM_KILL_SWITCH", False))
    # WP3 T4b: 单阶段 kill switch，与全局并存；只阻止该阶段的新 LLM 调用。
    llm_kill_switch_classify: bool = field(default_factory=lambda: _env_bool("LLM_KILL_SWITCH_CLASSIFY", False))
    llm_kill_switch_relevance: bool = field(default_factory=lambda: _env_bool("LLM_KILL_SWITCH_RELEVANCE", False))
    llm_kill_switch_tags: bool = field(default_factory=lambda: _env_bool("LLM_KILL_SWITCH_TAGS", False))
    llm_kill_switch_extract: bool = field(default_factory=lambda: _env_bool("LLM_KILL_SWITCH_EXTRACT", False))
    llm_kill_switch_value: bool = field(default_factory=lambda: _env_bool("LLM_KILL_SWITCH_VALUE", False))
    # WP3 T4a: 429 Retry-After 的允许最大等待；超过则不提前重试（按失败结束）。
    llm_retry_after_max_seconds: float = field(
        default_factory=lambda: _env_float_valid("LLM_RETRY_AFTER_MAX_SECONDS", 30.0, 1.0, 86400.0)
    )
    # 成本账本 provider 标签；留空时由 base_url 的 host 派生（不记录完整 URL/密钥）。
    llm_provider: str = field(default_factory=lambda: _env("LLM_PROVIDER"))
    # 价格表由版本化本地 JSON 或环境变量提供，不在业务函数里硬编码商业单价。
    llm_pricing_file: str = field(default_factory=lambda: _env("LLM_PRICING_FILE"))
    llm_price_currency: str = field(default_factory=lambda: _env("LLM_PRICE_CURRENCY", "USD").upper() or "USD")
    llm_price_input_per_mtok: float = field(default_factory=lambda: _env_float_nonneg("LLM_PRICE_INPUT_PER_MTOK", 0.0))
    llm_price_output_per_mtok: float = field(default_factory=lambda: _env_float_nonneg("LLM_PRICE_OUTPUT_PER_MTOK", 0.0))
    llm_price_cache_input_per_mtok: float = field(default_factory=lambda: _env_float_nonneg("LLM_PRICE_CACHE_INPUT_PER_MTOK", 0.0))
    # 预算阈值（0 = 关闭该阈值）。soft 只告警并标记，hard 阻止新的 LLM HTTP 请求。
    llm_budget_global_soft: float = field(default_factory=lambda: _env_float_nonneg("LLM_BUDGET_GLOBAL_SOFT", 0.0))
    llm_budget_global_hard: float = field(default_factory=lambda: _env_float_nonneg("LLM_BUDGET_GLOBAL_HARD", 0.0))
    llm_budget_daily_soft: float = field(default_factory=lambda: _env_float_nonneg("LLM_BUDGET_DAILY_SOFT", 0.0))
    llm_budget_daily_hard: float = field(default_factory=lambda: _env_float_nonneg("LLM_BUDGET_DAILY_HARD", 0.0))
    llm_budget_job_soft: float = field(default_factory=lambda: _env_float_nonneg("LLM_BUDGET_JOB_SOFT", 0.0))
    llm_budget_job_hard: float = field(default_factory=lambda: _env_float_nonneg("LLM_BUDGET_JOB_HARD", 0.0))
    # 不依赖价格的硬上限：按物理 attempt 次数计（0 = 关闭）。
    llm_budget_global_max_attempts: int = field(default_factory=lambda: max(0, _env_int("LLM_BUDGET_GLOBAL_MAX_ATTEMPTS", 0)))
    llm_budget_daily_max_attempts: int = field(default_factory=lambda: max(0, _env_int("LLM_BUDGET_DAILY_MAX_ATTEMPTS", 0)))
    llm_budget_job_max_attempts: int = field(default_factory=lambda: max(0, _env_int("LLM_BUDGET_JOB_MAX_ATTEMPTS", 0)))
    # 供应商错误率熔断（按进程观察窗口统计 timeout/429/5xx/解析失败）。
    llm_circuit_breaker_enabled: bool = field(default_factory=lambda: _env_bool("LLM_CIRCUIT_BREAKER_ENABLED", True))
    llm_circuit_min_requests: int = field(default_factory=lambda: _env_int_range("LLM_CIRCUIT_MIN_REQUESTS", 5, 1, 10000))
    llm_circuit_error_rate: float = field(default_factory=lambda: _env_float_unit("LLM_CIRCUIT_ERROR_RATE", 0.6))
    llm_circuit_window_seconds: float = field(default_factory=lambda: _env_float_range("LLM_CIRCUIT_WINDOW_SECONDS", 60.0, 1.0, 3600.0))
    llm_circuit_cooldown_seconds: float = field(default_factory=lambda: _env_float_range("LLM_CIRCUIT_COOLDOWN_SECONDS", 30.0, 1.0, 3600.0))
    # WP3: half-open 探针租约 TTL；0 表示自动取 max(cooldown, LLM_TIMEOUT*2+30)。
    llm_circuit_probe_ttl_seconds: int = field(
        default_factory=lambda: _env_int_valid("LLM_CIRCUIT_PROBE_TTL_SECONDS", 0, 0, 7200)
    )
    # WP3: 预算预留记录在进程崩溃后的回收 TTL（秒）；只影响预留占用，不改变阈值。
    llm_budget_reservation_ttl_seconds: int = field(
        default_factory=lambda: _env_int_valid("LLM_BUDGET_RESERVATION_TTL_SECONDS", 300, 10, 7200)
    )
    # WP3: 跨 worker/跨进程共享并发租约的 TTL（秒）。实际取 max(该值, 请求超时*2+30)。
    concurrency_lease_seconds: int = field(
        default_factory=lambda: _env_int_valid("CONCURRENCY_LEASE_SECONDS", 300, 10, 7200)
    )

    # --- inbound API auth ------------------------------------------------
    api_key: str = field(default_factory=lambda: _env("INSIGHT_API_KEY"))
    require_auth: bool = field(default_factory=lambda: _env("INSIGHT_REQUIRE_AUTH", "0") == "1")
    # Explicit allow-list of reverse-proxy peers whose X-Forwarded-For/X-Real-IP
    # headers may be trusted for login rate limiting and audit logs. Empty means
    # forwarding headers are ignored (default: trust request.client only).
    trusted_proxy_ips: tuple[str, ...] = field(default_factory=_env_trusted_proxies)

    # --- local accounts --------------------------------------------------
    # 首次启动、users 表为空时创建的唯一管理员；密码只从环境变量读取。
    admin_username: str = field(default_factory=lambda: _env("INSIGHT_ADMIN_USERNAME", "admin"))
    admin_password: str = field(default_factory=lambda: _env("INSIGHT_ADMIN_PASSWORD"))
    session_ttl_days: int = field(default_factory=lambda: _env_int_range("INSIGHT_SESSION_TTL_DAYS", 7, 1, 365))

    # --- analysis behaviour ---------------------------------------------
    max_tags_per_article: int = field(default_factory=lambda: _env_int("MAX_TAGS_PER_ARTICLE", 5))
    tag_body_chars: int = field(default_factory=lambda: _env_int("TAG_BODY_CHARS", 1200))
    extract_body_chars: int = field(default_factory=lambda: _env_int("EXTRACT_BODY_CHARS", 6000))
    # --- WP5 字段路由器（默认 legacy 保持现状）---
    extraction_engine_mode: str = field(
        default_factory=lambda: _env_choice_plan(
            "EXTRACTION_ENGINE_MODE", "LLM_ROUTE_EXTRACT", "legacy", ("legacy", "shadow", "hybrid")
        )
    )
    extraction_rule_min_confidence: float = field(
        default_factory=lambda: _env_float_valid("EXTRACTION_RULE_MIN_CONFIDENCE", 0.75, 0.0, 1.0)
    )
    extraction_local_min_confidence: float = field(
        default_factory=lambda: _env_float_valid("EXTRACTION_LOCAL_MIN_CONFIDENCE", 0.80, 0.0, 1.0)
    )
    extraction_local_model_backend: str = field(
        default_factory=lambda: _env("EXTRACTION_LOCAL_MODEL_BACKEND").lower()
    )
    extraction_local_model_path: str = field(
        default_factory=lambda: _env("EXTRACTION_LOCAL_MODEL_PATH")
    )
    extraction_shadow_dir: str = field(default_factory=lambda: _env("EXTRACTION_SHADOW_DIR"))
    extraction_shadow_retention_days: int = field(
        default_factory=lambda: _env_int_valid("EXTRACTION_SHADOW_RETENTION_DAYS", 7, 0, 3650)
    )
    # 语义相关性评分送给 LLM 的正文上限；独立于抽取/打标的截断长度。
    relevance_body_chars: int = field(default_factory=lambda: _env_int("RELEVANCE_BODY_CHARS", 4000))
    # 文章价值分 v2（value-*）正文截取上限与回填默认并发；与旧 relevance 评分分离。
    value_body_chars: int = field(default_factory=lambda: _env_int("VALUE_BODY_CHARS", 4000))
    value_backfill_workers: int = field(default_factory=lambda: _env_int_range("VALUE_BACKFILL_WORKERS", 4, 1, 32))
    # --- WP6 stage-level engine routing / canary / shadow (default legacy) ---
    # 每阶段独立开关：legacy=保持现有行为（默认）；shadow=主路径不变并记录规则候选；
    # rules=显式启用现有确定性规则作为主引擎。非法值由 _env_choice 告警并回退 legacy。
    classify_engine_mode: str = field(
        default_factory=lambda: _env_choice_plan(
            "CLASSIFY_ENGINE_MODE", "LLM_ROUTE_CLASSIFY", "legacy", ("legacy", "shadow", "rules")
        )
    )
    relevance_engine_mode: str = field(
        default_factory=lambda: _env_choice_plan(
            "RELEVANCE_ENGINE_MODE", "LLM_ROUTE_RELEVANCE", "legacy", ("legacy", "shadow", "rules")
        )
    )
    tags_engine_mode: str = field(
        default_factory=lambda: _env_choice_plan(
            "TAGS_ENGINE_MODE", "LLM_ROUTE_TAGS", "legacy", ("legacy", "shadow", "rules")
        )
    )
    value_engine_mode: str = field(
        default_factory=lambda: _env_choice_plan(
            "VALUE_ENGINE_MODE", "LLM_ROUTE_VALUE", "legacy", ("legacy", "shadow", "rules")
        )
    )
    # 统一 canary 默认值（未配置时 percent=None 表示 100%，sources=() 表示全部来源）；
    # 阶段级 *_CANARY_* 非空时覆盖统一配置。percent 非法/越界回退 0 = 不选中任何文章。
    stage_engine_canary_sources: tuple[str, ...] = field(
        default_factory=lambda: _env_canary_sources("STAGE_ENGINE_CANARY_SOURCES")
    )
    stage_engine_canary_percent: float | None = field(
        default_factory=lambda: _env_canary_percent("STAGE_ENGINE_CANARY_PERCENT")
    )
    classify_canary_sources: tuple[str, ...] = field(
        default_factory=lambda: _env_canary_sources("CLASSIFY_CANARY_SOURCES")
    )
    classify_canary_percent: float | None = field(
        default_factory=lambda: _env_canary_percent("CLASSIFY_CANARY_PERCENT")
    )
    relevance_canary_sources: tuple[str, ...] = field(
        default_factory=lambda: _env_canary_sources("RELEVANCE_CANARY_SOURCES")
    )
    relevance_canary_percent: float | None = field(
        default_factory=lambda: _env_canary_percent("RELEVANCE_CANARY_PERCENT")
    )
    tags_canary_sources: tuple[str, ...] = field(
        default_factory=lambda: _env_canary_sources("TAGS_CANARY_SOURCES")
    )
    tags_canary_percent: float | None = field(
        default_factory=lambda: _env_canary_percent("TAGS_CANARY_PERCENT")
    )
    value_canary_sources: tuple[str, ...] = field(
        default_factory=lambda: _env_canary_sources("VALUE_CANARY_SOURCES")
    )
    value_canary_percent: float | None = field(
        default_factory=lambda: _env_canary_percent("VALUE_CANARY_PERCENT")
    )
    # 影子结果（analysis_shadow_results）保留天数，纳入 prune_old_data 清理。
    analysis_shadow_retention_days: int = field(
        default_factory=lambda: _env_int_valid("ANALYSIS_SHADOW_RETENTION_DAYS", 7, 1, 3650)
    )
    # Optional server-side secret for shadow article_ref HMAC-SHA256 (empty =
    # longer 128-bit unsalted SHA-256 pseudonym; never logged/exported).
    analysis_shadow_ref_key: str = field(
        default_factory=lambda: _env("ANALYSIS_SHADOW_REF_KEY")
    )
    # 单进程内并发分析的文章数；每篇内部串行调用最多 6 次 LLM。
    analyze_concurrency: int = field(default_factory=lambda: _env_int_range("ANALYZE_CONCURRENCY", 100, 1, 200))
    # 结果按批提交（主线程唯一写者），减少 SQLite 事务次数。
    analyze_write_batch: int = field(default_factory=lambda: _env_int_range("ANALYZE_WRITE_BATCH", 50, 1, 500))
    # 上游详情页并发拉取数（1 万篇时串行拉正文会成为瓶颈）。
    news_detail_concurrency: int = field(default_factory=lambda: _env_int_range("NEWS_DETAIL_CONCURRENCY", 16, 1, 64))
    # WP4: 每个来源的抓取并发上限；与 NEWS_DETAIL_CONCURRENCY 共同生效（有效并发取 min）。
    news_source_max_concurrency: int = field(default_factory=lambda: _env_int_valid("NEWS_SOURCE_MAX_CONCURRENCY", 2, 1, 32))
    # 分析结果保留天数；0 表示不自动清理。
    retention_days: int = field(default_factory=lambda: _env_int_range("RETENTION_DAYS", 90, 0, 3650))
    # WP10: 独立保留窗口（默认保守值）。seq 水位至少保留 RETENTION_DAYS 与
    # INGEST_SEQ_STATE_RETENTION_DAYS 的较大值；搜索历史全局 180 天。
    ingest_seq_state_retention_days: int = field(
        default_factory=lambda: _env_int_valid("INGEST_SEQ_STATE_RETENTION_DAYS", 180, 1, 3650)
    )
    user_search_history_retention_days: int = field(
        default_factory=lambda: _env_int_valid("USER_SEARCH_HISTORY_RETENTION_DAYS", 180, 1, 3650)
    )
    # 异步作业排队上限（queued + running）：超过后 POST /v1/jobs 返回 429。
    max_pending_jobs: int = field(default_factory=lambda: _env_int_range("ANALYZE_MAX_PENDING_JOBS", 50, 1, 1000))
    # WP9: Idempotency-Key 缓存 TTL（秒）；默认 24h，过期后同 key 可重新执行。
    idempotency_ttl_seconds: int = field(
        default_factory=lambda: _env_int_range("IDEMPOTENCY_TTL_SECONDS", 86400, 1, 604800)
    )

    # --- semantic search（语义检索，V3 新增）-----------------------------
    # 检索模式：semantic（默认，向量召回 + 重排）/ keyword（旧关键词打分）
    search_mode: str = field(default_factory=lambda: _env("SEARCH_MODE", "semantic").lower())
    # local = 进程内 fastembed；none = 强制走关键词路径
    embedding_backend: str = field(default_factory=lambda: _env("EMBEDDING_BACKEND", "local").lower())
    local_embed_model: str = field(default_factory=lambda: _env("LOCAL_EMBED_MODEL", "BAAI/bge-small-zh-v1.5"))
    local_rerank_model: str = field(default_factory=lambda: _env("LOCAL_RERANK_MODEL", "BAAI/bge-reranker-base"))
    # 模型供应链可复现性：建议在构建期固定上游 revision 与权重校验和
    # （LOCAL_*_REVISION / LOCAL_*_SHA256）；留空保持旧行为，不触发外网下载。
    local_embed_revision: str = field(default_factory=lambda: _env("LOCAL_EMBED_REVISION", ""))
    local_rerank_revision: str = field(default_factory=lambda: _env("LOCAL_RERANK_REVISION", ""))
    local_embed_sha256: str = field(default_factory=lambda: _env("LOCAL_EMBED_SHA256", ""))
    local_rerank_sha256: str = field(default_factory=lambda: _env("LOCAL_RERANK_SHA256", ""))
    # 模型清单路径；空 = <LOCAL_MODEL_CACHE>/MODEL_MANIFEST.json。
    # 清单存在即强制逐文件 size+sha256 校验并 fail-closed（见 model_runtime）。
    model_manifest_path: str = field(default_factory=lambda: _env("MODEL_MANIFEST_PATH", ""))
    local_model_cache: str = field(default_factory=lambda: _env("LOCAL_MODEL_CACHE", "/app/models"))
    local_model_threads: int = field(default_factory=lambda: _env_int_range("LOCAL_MODEL_THREADS", 4, 1, 64))
    embedding_dim: int = field(default_factory=lambda: _env_int("EMBEDDING_DIM", 512))
    embed_max_chars: int = field(default_factory=lambda: _env_int_range("EMBED_MAX_CHARS", 500, 1, 100000))
    rerank_max_per_category: int = field(default_factory=lambda: _env_int_range("RERANK_MAX_PER_CATEGORY", 3, 0, 100))
    rerank_doc_chars: int = field(default_factory=lambda: _env_int_range("RERANK_DOC_CHARS", 300, 1, 100000))
    rerank_min_score: float = field(default_factory=lambda: _env_float("RERANK_MIN_SCORE", 0.2))
    rerank_enabled: bool = field(default_factory=lambda: _env("RERANK_ENABLED", "1").lower() not in ("0", "false", "no"))
    # WP4: candidate_k（cosine 每类候选池）与 rerank_k（送入重排的每类候选数）解耦；
    # 0/unset 均回退旧行为 min(per_category, rerank_max_per_category)，不改变默认召回。
    search_candidate_k: int = field(
        default_factory=lambda: _env_int_valid(
            "SEARCH_CANDIDATE_K",
            search_config.DEFAULT_CANDIDATE_K,
            0,
            search_config.MAX_CANDIDATE_K,
        )
    )
    search_rerank_k: int = field(
        default_factory=lambda: _env_int_valid(
            "SEARCH_RERANK_K", search_config.DEFAULT_RERANK_K, 0, search_config.MAX_RERANK_K
        )
    )
    rerank_timeout_seconds: float = field(
        default_factory=lambda: _env_float_valid(
            "RERANK_TIMEOUT_SECONDS",
            search_config.DEFAULT_RERANK_TIMEOUT_SECONDS,
            search_config.MIN_RERANK_TIMEOUT_SECONDS,
            search_config.MAX_RERANK_TIMEOUT_SECONDS,
        )
    )
    # 文号/数字类查询自动 hybrid：关键词侧并入的候选上限（全局 top-N）
    hybrid_keyword_top: int = field(default_factory=lambda: _env_int_range("HYBRID_KEYWORD_TOP", 10, 1, 100))

    # --- WP1 embedding backlog 补偿（本地模型，不触发 LLM）---
    # 分析收尾 best-effort 补嵌入的有界条数；0 关闭收尾补嵌入（仍可用 CLI 补偿）。
    embedding_tail_limit: int = field(
        default_factory=lambda: _env_int_valid("EMBEDDING_TAIL_LIMIT", 64, 0, 10000)
    )
    embedding_retry_max_attempts: int = field(
        default_factory=lambda: _env_int_valid("EMBEDDING_RETRY_MAX_ATTEMPTS", 3, 1, 100)
    )
    embedding_retry_base_seconds: float = field(
        default_factory=lambda: _env_float_valid("EMBEDDING_RETRY_BASE_SECONDS", 300.0, 1.0, 86400.0)
    )
    embedding_retry_max_seconds: float = field(
        default_factory=lambda: _env_float_valid("EMBEDDING_RETRY_MAX_SECONDS", 3600.0, 1.0, 604800.0)
    )

    # --- WP1 paused-job recovery protocol（默认关闭自动恢复，仅显式管理员 resume）---
    job_auto_recovery_enabled: bool = field(
        default_factory=lambda: _env_bool("JOB_AUTO_RECOVERY_ENABLED", False)
    )
    job_recovery_interval_seconds: float = field(
        default_factory=lambda: _env_float_valid("JOB_RECOVERY_INTERVAL_SECONDS", 15.0, 1.0, 3600.0)
    )
    job_recovery_max_attempts: int = field(
        default_factory=lambda: _env_int_valid("JOB_RECOVERY_MAX_ATTEMPTS", 3, 1, 20)
    )

    # --- 文章价值分 v2（无用户行为；独立版本表 article_value_scores）---
    # legacy = 保持旧 relevance_score 口径；v2 = 列表/搜索/详情激活 value-v2（旧字段在响应中兼容映射）。
    value_score_active: str = field(default_factory=lambda: _env("VALUE_SCORE_ACTIVE", "legacy").lower())

    # --- storage --------------------------------------------------------
    # 默认在 __post_init__ 中按 DATA_DIR / INSIGHT_DB / 容器 / ./data 解析。
    data_dir: Path = field(default_factory=lambda: _UNSET_DATA_DIR)
    # INSIGHT_DB 的精确文件路径（仅当 data_dir 未显式指定或与其父目录一致时生效）。
    _db_path_override: Path | None = field(default=None, repr=False)

    # --- WP4 durable stage queue / worker (默认 off，不改变现有分析路径) ---
    stage_queue_mode: str = field(
        default_factory=lambda: _env_choice(
            "STAGE_QUEUE_MODE", "off", ("off", "enqueue_only", "worker")
        )
    )
    stage_lease_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_LEASE_SECONDS", 60, 10, 3600)
    )
    stage_heartbeat_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_HEARTBEAT_SECONDS", 20, 1, 1800)
    )
    stage_reaper_interval_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_REAPER_INTERVAL_SECONDS", 30, 5, 3600)
    )
    stage_claim_batch: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CLAIM_BATCH", 4, 1, 100)
    )
    stage_claim_busy_timeout_ms: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CLAIM_BUSY_TIMEOUT_MS", 3000, 100, 30000)
    )
    stage_claim_max_busy_retries: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CLAIM_MAX_BUSY_RETRIES", 10, 0, 100)
    )
    stage_heartbeat_busy_timeout_ms: int = field(
        default_factory=lambda: _env_int_valid("STAGE_HEARTBEAT_BUSY_TIMEOUT_MS", 1000, 100, 10000)
    )
    stage_persist_busy_timeout_ms: int = field(
        default_factory=lambda: _env_int_valid("STAGE_PERSIST_BUSY_TIMEOUT_MS", 5000, 100, 30000)
    )
    stage_persist_max_retries: int = field(
        default_factory=lambda: _env_int_valid("STAGE_PERSIST_MAX_RETRIES", 5, 0, 20)
    )
    stage_max_attempts: int = field(
        default_factory=lambda: _env_int_valid("STAGE_MAX_ATTEMPTS", 3, 1, 10)
    )
    stage_retry_base_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_RETRY_BASE_SECONDS", 2.0, 0.1, 600.0)
    )
    stage_retry_max_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_RETRY_MAX_SECONDS", 300.0, 1.0, 86400.0)
    )
    stage_retry_jitter: float = field(
        default_factory=lambda: _env_float_valid("STAGE_RETRY_JITTER", 0.2, 0.0, 1.0)
    )
    stage_retry_after_max_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_RETRY_AFTER_MAX_SECONDS", 600.0, 0.0, 86400.0)
    )
    stage_budget_defer_base_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_BUDGET_DEFER_BASE_SECONDS", 30.0, 1.0, 3600.0)
    )
    stage_budget_defer_max_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_BUDGET_DEFER_MAX_SECONDS", 900.0, 1.0, 86400.0)
    )
    stage_budget_max_deferrals: int = field(
        default_factory=lambda: _env_int_valid("STAGE_BUDGET_MAX_DEFERRALS", 0, 0, 1000)
    )
    stage_shutdown_grace_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_SHUTDOWN_GRACE_SECONDS", 20.0, 0.0, 300.0)
    )
    stage_worker_poll_seconds: float = field(
        default_factory=lambda: _env_float_valid("STAGE_WORKER_POLL_SECONDS", 2.0, 0.1, 60.0)
    )
    # WP3: worker/reaper 心跳与队列 lag 暴露；默认值保持现有 readiness 契约。
    stage_worker_reaper_stale_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_WORKER_REAPER_STALE_SECONDS", 120, 5, 7200)
    )
    # WP3: 已停止/过期 worker 心跳历史行保留天数（prune 清理）。
    stage_worker_heartbeat_retention_days: int = field(
        default_factory=lambda: _env_int_valid("STAGE_WORKER_HEARTBEAT_RETENTION_DAYS", 7, 1, 3650)
    )
    # --- WP2 insight receive contract: body limit / readiness thresholds ---
    insight_max_body_bytes: int = field(
        default_factory=lambda: _env_int_valid(
            "INSIGHT_MAX_BODY_BYTES", 8 * 1024 * 1024, 65536, 33554432
        )
    )
    stage_worker_stale_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_WORKER_STALE_SECONDS", 60, 5, 3600)
    )
    readiness_queue_max_oldest_seconds: int = field(
        default_factory=lambda: _env_int_valid(
            "READINESS_QUEUE_MAX_OLDEST_SECONDS", 300, 1, 86400
        )
    )
    readiness_queue_stall_seconds: int = field(
        default_factory=lambda: _env_int_valid(
            "READINESS_QUEUE_STALL_SECONDS", 120, 10, 86400
        )
    )
    readiness_projection_stall_seconds: int = field(
        default_factory=lambda: _env_int_valid(
            "READINESS_PROJECTION_STALL_SECONDS", 180, 10, 86400
        )
    )
    readiness_failed_stages_window_seconds: int = field(
        default_factory=lambda: _env_int_valid(
            "READINESS_FAILED_STAGES_WINDOW_SECONDS", 300, 0, 86400
        )
    )
    readiness_max_failed_stages: int = field(
        default_factory=lambda: _env_int_valid(
            "READINESS_MAX_FAILED_STAGES", 10, 0, 100000
        )
    )
    readiness_max_active_legacy_jobs: int = field(
        default_factory=lambda: _env_int_valid(
            "READINESS_MAX_ACTIVE_LEGACY_JOBS", 0, 0, 1000
        )
    )
    stage_worker_concurrency: int = field(
        default_factory=lambda: _env_int_valid("STAGE_WORKER_CONCURRENCY", 1, 1, 64)
    )
    stage_result_max_bytes: int = field(
        default_factory=lambda: _env_int_valid("STAGE_RESULT_MAX_BYTES", 65536, 1024, 1048576)
    )
    stage_queue_stats_enabled: bool = field(
        default_factory=lambda: _env_bool("STAGE_QUEUE_STATS_ENABLED", True)
    )
    # --- WP7 persistent stage cache / input budget / embedding reuse ---
    # 持久阶段缓存默认开启（只缓存 schema 校验通过的主引擎非降级结果，TTL+容量淘汰，
    # 可随时关闭）。TTL=0 表示禁用持久化（绝不等于永不过期）；0 以外为秒数。
    stage_cache_enabled: bool = field(default_factory=lambda: _env_bool("STAGE_CACHE_ENABLED", True))
    stage_cache_ttl_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CACHE_TTL_SECONDS", 7 * 24 * 3600, 0, 365 * 24 * 3600)
    )
    stage_cache_max_entries: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CACHE_MAX_ENTRIES", 10000, 1, 10_000_000)
    )
    stage_cache_max_bytes: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CACHE_MAX_BYTES", 64 * 1024 * 1024, 1024, 10 * 1024 * 1024 * 1024)
    )
    stage_cache_stats_enabled: bool = field(
        default_factory=lambda: _env_bool("STAGE_CACHE_STATS_ENABLED", True)
    )
    # 0 = 不自动清理事件表（默认 30 天有界清理，prune/worker 维护时执行）。
    stage_cache_event_retention_days: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CACHE_EVENT_RETENTION_DAYS", 30, 0, 3650)
    )
    # Worker run_once maintenance is throttled (seconds; 0/negative falls back to 60).
    stage_cache_prune_interval_seconds: int = field(
        default_factory=lambda: _env_int_valid("STAGE_CACHE_PRUNE_INTERVAL_SECONDS", 60, 1, 86400)
    )
    query_embed_cache_hash_key: str = field(
        default_factory=lambda: _env("QUERY_EMBED_CACHE_HASH_KEY", "") or ""
    )
    # Query embedding short-TTL cache (in-process, per runtime; single-flight).
    # TTL=0 表示禁用缓存（每次重新计算），不会永不过期。
    query_embed_cache_enabled: bool = field(
        default_factory=lambda: _env_bool(
            "QUERY_EMBED_CACHE_ENABLED", _env_bool("QUERY_EMBED_CACHE", True)
        )
    )
    query_embed_cache_ttl_seconds: int = field(
        default_factory=lambda: _env_int_valid("QUERY_EMBED_CACHE_TTL_SECONDS", 300, 0, 86400)
    )
    query_embed_cache_max_entries: int = field(
        default_factory=lambda: _env_int_valid("QUERY_EMBED_CACHE_MAX_ENTRIES", 256, 1, 100000)
    )
    # Cross-worker SQLite shared query-vector cache (no Redis); keyed by model +
    # preprocess version + normalized/embedded query hashes, stores only vectors.
    # Falls back to the process-local cache if the DB is locked/read-only.
    query_embed_cache_shared_enabled: bool = field(
        default_factory=lambda: _env_bool("QUERY_EMBED_CACHE_SHARED_ENABLED", True)
    )
    query_embed_preprocess_version: str = field(
        default_factory=lambda: _env("QUERY_EMBED_PREPROCESS_VERSION", "wp7-query-v1") or "wp7-query-v1"
    )
    # Article embedding preprocess version (part of reuse signature).
    embedding_preprocess_version: str = field(
        default_factory=lambda: _env("EMBEDDING_PREPROCESS_VERSION", "article-embed-v1") or "article-embed-v1"
    )
    # Input normalization (off default: never mutates stored content/raw_content).
    # STAGE_INPUT_NORMALIZE_MODE=text|html|auto 独立生效（legacy 预算下也会先规范化，
    # off 默认逐字节保持旧行为）。per-stage budgets: override 0 = inherit existing
    # limits; explicit tokens cap applies to both prompts and embedding input
    # (effective = min(chars, tokens*2)).
    input_budget_mode: str = field(
        default_factory=lambda: _env_choice_alias(
            "STAGE_INPUT_BUDGET_MODE", "INPUT_BUDGET_MODE", "legacy", ("legacy", "segmented")
        )
    )
    input_normalize_mode: str = field(
        default_factory=lambda: _env_choice_alias(
            "STAGE_INPUT_NORMALIZE_MODE", "INPUT_NORMALIZE_MODE", "off", ("off", "text", "html", "auto")
        )
    )
    stage_budget_tag_chars: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_TAG_CHARS", "TAG_INPUT_BUDGET_CHARS", 0, 0, 1_000_000)
    )
    stage_budget_tag_tokens: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_TAG_TOKENS", "TAG_INPUT_BUDGET_TOKENS", 0, 0, 1_000_000)
    )
    stage_budget_relevance_chars: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_RELEVANCE_CHARS", "RELEVANCE_INPUT_BUDGET_CHARS", 0, 0, 1_000_000)
    )
    stage_budget_relevance_tokens: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_RELEVANCE_TOKENS", "RELEVANCE_INPUT_BUDGET_TOKENS", 0, 0, 1_000_000)
    )
    stage_budget_extract_chars: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_EXTRACT_CHARS", "EXTRACT_INPUT_BUDGET_CHARS", 0, 0, 1_000_000)
    )
    stage_budget_extract_tokens: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_EXTRACT_TOKENS", "EXTRACT_INPUT_BUDGET_TOKENS", 0, 0, 1_000_000)
    )
    stage_budget_value_chars: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_VALUE_CHARS", "VALUE_INPUT_BUDGET_CHARS", 0, 0, 1_000_000)
    )
    stage_budget_value_tokens: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_VALUE_TOKENS", "VALUE_INPUT_BUDGET_TOKENS", 0, 0, 1_000_000)
    )
    stage_budget_embedding_chars: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_EMBEDDING_CHARS", "EMBEDDING_INPUT_BUDGET_CHARS", 0, 0, 1_000_000)
    )
    stage_budget_embedding_tokens: int = field(
        default_factory=lambda: _env_int_alias("STAGE_BUDGET_EMBEDDING_TOKENS", "EMBEDDING_INPUT_BUDGET_TOKENS", 0, 0, 1_000_000)
    )
    # Near-duplicate hints are metrics only (never auto-merge announcements);
    # wired to analyze_batch/stage-worker projection + report tool scan.
    near_duplicate_hints_enabled: bool = field(
        default_factory=lambda: _env_bool("NEAR_DUPLICATE_HINTS_ENABLED", True)
    )
    near_duplicate_simhash_threshold: int = field(
        default_factory=lambda: _env_int_valid("NEAR_DUPLICATE_SIMHASH_THRESHOLD", 8, 0, 64)
    )
    fixtures_dir: Path = field(default_factory=lambda: Path(_env("FIXTURES_DIR", "")) if _env("FIXTURES_DIR") else Path(__file__).resolve().parent.parent / "fixtures")
    vocab_dir: Path = field(default_factory=lambda: Path(__file__).resolve().parent / "vocab")

    def __post_init__(self) -> None:
        raw_data_dir = self.data_dir
        override = self._db_path_override
        if raw_data_dir is _UNSET_DATA_DIR:
            data_dir, env_override = resolve_storage_paths()
            if override is None:
                override = env_override
        else:
            data_dir = Path(raw_data_dir)
            # 显式 data_dir 优先；replace 携带的旧 db 覆盖只在同一目录下保留。
            if override is not None and override.parent != data_dir:
                override = None
        object.__setattr__(self, "data_dir", data_dir)
        object.__setattr__(self, "_db_path_override", override)

    @property
    def db_path(self) -> Path:
        if self._db_path_override is not None:
            return self._db_path_override
        return self.data_dir / "insight.db"

    @property
    def llm_enabled(self) -> bool:
        return bool(self.llm_api_key) and not self.llm_kill_switch

    def llm_stage_kill_switch(self, stage: str) -> bool:
        """Global or per-stage LLM kill switch (unknown stages follow global only)."""
        name = (stage or "").strip().lower()
        if name in ("classify", "relevance", "tags", "extract", "value"):
            if bool(getattr(self, f"llm_kill_switch_{name}", False)):
                return True
        return bool(self.llm_kill_switch)

    @property
    def llm_pricing_path(self) -> Path:
        if self.llm_pricing_file:
            return Path(self.llm_pricing_file)
        return self.vocab_dir / "llm_pricing.json"

    @property
    def value_v2_active(self) -> bool:
        return self.value_score_active == "v2"


def validate_production_settings(settings: Settings) -> None:
    """APP_ENV=production 时强制 fail-closed：三项部署前提缺一即拒绝启动。"""
    # 直接构造 Settings 可能绕过 _env 的 strip；这里统一归一化后再比较。
    app_env = str(settings.app_env or "").strip().lower()
    if app_env not in ("development", "production", "test"):
        logging.getLogger("news_insight.settings").warning(
            "APP_ENV=%r 未知（可选 development/production/test），按非 production 处理",
            app_env,
        )
    if app_env != "production":
        return
    missing: list[str] = []
    if settings.require_auth is not True:
        missing.append("INSIGHT_REQUIRE_AUTH=1")
    if str(settings.news_source_mode or "").strip().lower() != "live":
        missing.append("NEWS_SOURCE_MODE=live")
    if not str(settings.news_api_key or "").strip():
        missing.append("NEWS_API_KEY")
    if missing:
        raise RuntimeError(
            "APP_ENV=production 配置不完整，拒绝启动；缺少或不符合: " + ", ".join(missing)
        )


def load_settings() -> Settings:
    settings = normalize_stage_settings(Settings())
    validate_production_settings(settings)
    if not (settings.api_key or settings.require_auth):
        logging.getLogger("news_insight.settings").warning(
            "未配置 INSIGHT_API_KEY：/v1 端点对所有能访问本端口的人开放（POST /v1/analyze 会消耗 LLM 额度）"
        )
    return settings


def normalize_stage_settings(settings: Settings) -> Settings:
    """Apply cross-field WP4 validation (safe fallbacks, never raises)."""
    log = logging.getLogger("news_insight.settings")
    lease = int(settings.stage_lease_seconds)
    if lease < 10 or lease > 3600:
        log.warning("STAGE_LEASE_SECONDS=%s 超出范围，回退 60", lease)
        lease = 60
    heartbeat = int(settings.stage_heartbeat_seconds)
    max_heartbeat = max(1, lease // 2)
    if heartbeat < 1 or heartbeat >= max_heartbeat:
        fallback = max(1, lease // 3)
        log.warning(
            "STAGE_HEARTBEAT_SECONDS=%s 必须小于 lease/2（当前 lease=%s），回退 %s",
            heartbeat, lease, fallback,
        )
        heartbeat = fallback
    base = float(settings.stage_retry_base_seconds)
    retry_max = float(settings.stage_retry_max_seconds)
    if retry_max < base:
        log.warning(
            "STAGE_RETRY_MAX_SECONDS=%s 小于 base=%s，回退为 base", retry_max, base
        )
        retry_max = base
    defer_base = float(settings.stage_budget_defer_base_seconds)
    defer_max = float(settings.stage_budget_defer_max_seconds)
    if defer_max < defer_base:
        log.warning(
            "STAGE_BUDGET_DEFER_MAX_SECONDS=%s 小于 base=%s，回退为 base",
            defer_max, defer_base,
        )
        defer_max = defer_base
    grace = float(settings.stage_shutdown_grace_seconds)
    if grace < 0 or grace > lease:
        grace_fallback = min(20.0, float(lease))
        log.warning(
            "STAGE_SHUTDOWN_GRACE_SECONDS=%s 必须在 0-%s，回退 %s", grace, lease, grace_fallback
        )
        grace = grace_fallback
    stale = int(settings.stage_worker_stale_seconds)
    min_stale = max(5, 2 * heartbeat)
    if stale < min_stale:
        log.warning(
            "STAGE_WORKER_STALE_SECONDS=%s 小于 2*STAGE_HEARTBEAT_SECONDS=%s，上调为 %s",
            stale,
            min_stale,
            min_stale,
        )
        stale = min_stale
    return replace(
        settings,
        stage_lease_seconds=lease,
        stage_heartbeat_seconds=heartbeat,
        stage_worker_stale_seconds=stale,
        stage_retry_max_seconds=retry_max,
        stage_budget_defer_max_seconds=defer_max,
        stage_shutdown_grace_seconds=grace,
    )
