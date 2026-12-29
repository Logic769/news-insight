"""Runtime settings, loaded from environment variables only.

Secrets never live in the image: every LLM/news credential is injected at
`docker compose` time through the whitelisted environment block.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from pathlib import Path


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


def _env_int_range(name: str, default: int, minimum: int, maximum: int) -> int:
    return max(minimum, min(maximum, _env_int(name, default)))


@dataclass(frozen=True)
class Settings:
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
    llm_max_concurrency: int = field(default_factory=lambda: _env_int_range("LLM_MAX_CONCURRENCY", 100, 1, 200))

    # --- inbound API auth ------------------------------------------------
    api_key: str = field(default_factory=lambda: _env("INSIGHT_API_KEY"))
    require_auth: bool = field(default_factory=lambda: _env("INSIGHT_REQUIRE_AUTH", "0") == "1")

    # --- local accounts --------------------------------------------------
    # 首次启动、users 表为空时创建的唯一管理员；密码只从环境变量读取。
    admin_username: str = field(default_factory=lambda: _env("INSIGHT_ADMIN_USERNAME", "admin"))
    admin_password: str = field(default_factory=lambda: _env("INSIGHT_ADMIN_PASSWORD"))
    session_ttl_days: int = field(default_factory=lambda: _env_int_range("INSIGHT_SESSION_TTL_DAYS", 7, 1, 365))

    # --- analysis behaviour ---------------------------------------------
    max_tags_per_article: int = field(default_factory=lambda: _env_int("MAX_TAGS_PER_ARTICLE", 5))
    tag_body_chars: int = field(default_factory=lambda: _env_int("TAG_BODY_CHARS", 1200))
    extract_body_chars: int = field(default_factory=lambda: _env_int("EXTRACT_BODY_CHARS", 6000))
    # 语义相关性评分送给 LLM 的正文上限；独立于抽取/打标的截断长度。
    relevance_body_chars: int = field(default_factory=lambda: _env_int("RELEVANCE_BODY_CHARS", 4000))
    # 单进程内并发分析的文章数；每篇内部串行调用最多 6 次 LLM。
    analyze_concurrency: int = field(default_factory=lambda: _env_int_range("ANALYZE_CONCURRENCY", 100, 1, 200))
    # 结果按批提交（主线程唯一写者），减少 SQLite 事务次数。
    analyze_write_batch: int = field(default_factory=lambda: _env_int_range("ANALYZE_WRITE_BATCH", 50, 1, 500))
    # 上游详情页并发拉取数（1 万篇时串行拉正文会成为瓶颈）。
    news_detail_concurrency: int = field(default_factory=lambda: _env_int_range("NEWS_DETAIL_CONCURRENCY", 16, 1, 64))
    # 分析结果保留天数；0 表示不自动清理。
    retention_days: int = field(default_factory=lambda: _env_int_range("RETENTION_DAYS", 90, 0, 3650))
    # 异步作业排队上限（queued + running）：超过后 POST /v1/jobs 返回 429。
    max_pending_jobs: int = field(default_factory=lambda: _env_int_range("ANALYZE_MAX_PENDING_JOBS", 50, 1, 1000))

    # --- semantic search（语义检索，V3 新增）-----------------------------
    # 检索模式：semantic（默认，向量召回 + 重排）/ keyword（旧关键词打分）
    search_mode: str = field(default_factory=lambda: _env("SEARCH_MODE", "semantic").lower())
    # local = 进程内 fastembed；none = 强制走关键词路径
    embedding_backend: str = field(default_factory=lambda: _env("EMBEDDING_BACKEND", "local").lower())
    local_embed_model: str = field(default_factory=lambda: _env("LOCAL_EMBED_MODEL", "BAAI/bge-small-zh-v1.5"))
    local_rerank_model: str = field(default_factory=lambda: _env("LOCAL_RERANK_MODEL", "BAAI/bge-reranker-base"))
    local_model_cache: str = field(default_factory=lambda: _env("LOCAL_MODEL_CACHE", "/app/models"))
    local_model_threads: int = field(default_factory=lambda: _env_int_range("LOCAL_MODEL_THREADS", 4, 1, 64))
    embedding_dim: int = field(default_factory=lambda: _env_int("EMBEDDING_DIM", 512))
    embed_max_chars: int = field(default_factory=lambda: _env_int_range("EMBED_MAX_CHARS", 500, 1, 100000))
    rerank_max_per_category: int = field(default_factory=lambda: _env_int_range("RERANK_MAX_PER_CATEGORY", 3, 0, 100))
    rerank_doc_chars: int = field(default_factory=lambda: _env_int_range("RERANK_DOC_CHARS", 300, 1, 100000))
    rerank_min_score: float = field(default_factory=lambda: _env_float("RERANK_MIN_SCORE", 0.2))
    rerank_enabled: bool = field(default_factory=lambda: _env("RERANK_ENABLED", "1").lower() not in ("0", "false", "no"))
    # 文号/数字类查询自动 hybrid：关键词侧并入的候选上限（全局 top-N）
    hybrid_keyword_top: int = field(default_factory=lambda: _env_int_range("HYBRID_KEYWORD_TOP", 10, 1, 100))

    # --- storage --------------------------------------------------------
    data_dir: Path = field(default_factory=lambda: Path(_env("DATA_DIR", "/app/data")))
    fixtures_dir: Path = field(default_factory=lambda: Path(_env("FIXTURES_DIR", "")) if _env("FIXTURES_DIR") else Path(__file__).resolve().parent.parent / "fixtures")
    vocab_dir: Path = field(default_factory=lambda: Path(__file__).resolve().parent / "vocab")

    @property
    def db_path(self) -> Path:
        return self.data_dir / "insight.db"

    @property
    def llm_enabled(self) -> bool:
        return bool(self.llm_api_key)


def load_settings() -> Settings:
    settings = Settings()
    if not (settings.api_key or settings.require_auth):
        logging.getLogger("news_insight.settings").warning(
            "未配置 INSIGHT_API_KEY：/v1 端点对所有能访问本端口的人开放（POST /v1/analyze 会消耗 LLM 额度）"
        )
    return settings
