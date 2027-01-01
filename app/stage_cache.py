"""WP7 persistent versioned stage cache.

Key = (content_hash, stage, stage_version, schema_version, prompt_version,
model_version, config_hash) plus the WP3 hash_version; it is derived from the
same analysis contract / stage versions used by WP3 ingest and WP4 stage
reuse, so prompt/schema/model/config/content changes naturally miss.

The table stores only schema-validated derived stage results + engine metadata
(no prompt, no secret, no full body).  Cache writes are idempotent and can be
performed inside the same transaction as analysis_stage_results; lookup/store
never raise into business paths (corruption/full/locked fall back to normal
execution).  Article associations allow per-article revocation and privacy
deletion; TTL + LRU capacity enforcement keep the persistent table bounded.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
import sqlite3
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from app import analysis_contract
from app.input_budget import stage_budget

LOG = logging.getLogger("news_insight.stage_cache")

CACHE_VERSION = "wp7-stage-cache-v3"
CACHEABLE_STAGES = ("normalize", "classify", "relevance", "tags", "extract", "value")
CACHE_DEFAULT_TTL_SECONDS = 7 * 24 * 3600
CACHE_DEFAULT_MAX_ENTRIES = 10000
CACHE_DEFAULT_MAX_BYTES = 64 * 1024 * 1024
CACHE_EVENT_KINDS = ("stage", "query_embedding", "similarity")
LLM_CACHE_STAGES = ("classify", "relevance", "tags", "extract", "value")

_FORBIDDEN_META_KEYS = frozenset({
    "body", "body_html", "raw_content", "content", "prompt", "system_prompt",
    "user_prompt", "secret", "api_key", "authorization", "password", "token",
    "headers", "cookie", "messages",
})


@dataclass(frozen=True)
class StageCacheKey:
    cache_key: str
    namespace: str
    content_hash: str
    hash_version: str
    stage: str
    stage_version: str
    schema_version: str
    prompt_version: str
    model_version: str
    config_hash: str
    stage_input_hash: str = ""
    stage_key_ref: str = ""
    article_id: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "cache_key": self.cache_key,
            "namespace": self.namespace,
            "article_id": self.article_id,
            "content_hash": self.content_hash,
            "hash_version": self.hash_version,
            "stage": self.stage,
            "stage_version": self.stage_version,
            "schema_version": self.schema_version,
            "prompt_version": self.prompt_version,
            "model_version": self.model_version,
            "config_hash": self.config_hash,
            "stage_input_hash": self.stage_input_hash,
            "input_hash": self.stage_input_hash,
            "stage_key_ref": self.stage_key_ref,
        }


@dataclass
class StageCacheEntry:
    cache_key: str
    result: dict[str, Any]
    engine: str = ""
    model: str = ""
    prompt_version: str = ""
    degraded: bool = False
    fallback_reason: str = ""
    meta: dict[str, Any] = field(default_factory=dict)
    content_hash: str = ""
    hash_version: str = ""
    stage: str = ""
    stage_version: str = ""
    schema_version: str = ""
    model_version: str = ""
    config_hash: str = ""
    created_at: str = ""
    expires_at: str | None = None
    hit_count: int = 0
    size_bytes: int = 0
    avoided_tokens_est: int = 0


def _now_dt(now: Any = None) -> dt.datetime:
    if isinstance(now, dt.datetime):
        if now.tzinfo is None:
            return now.replace(tzinfo=dt.timezone.utc)
        return now.astimezone(dt.timezone.utc)
    if isinstance(now, str) and now.strip():
        parsed = analysis_contract.parse_utc(now)
        if parsed is not None:
            return parsed
    return dt.datetime.now(dt.timezone.utc)


def _iso(now: Any = None) -> str:
    return analysis_contract.format_utc(_now_dt(now))


def _parse_iso(value: Any) -> dt.datetime | None:
    return analysis_contract.parse_utc(value)


def _settings_int(settings: Any, attr: str, default: int) -> int:
    raw = getattr(settings, attr, default) if settings is not None else default
    if isinstance(raw, bool):
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return default
    return value if value >= 0 else default


def _settings_bool(settings: Any, attr: str, default: bool) -> bool:
    raw = getattr(settings, attr, default) if settings is not None else default
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        return raw.strip().lower() in ("1", "true", "yes", "on")
    return bool(raw)


# --- deterministic key components


def build_stage_cache_key(
    content_hash: str = "",
    stage: str = "",
    stage_version: str = "",
    schema_version: str = "",
    prompt_version: str = "",
    model_version: str = "",
    config_hash: str = "",
    hash_version: str = "",
    namespace: str = "news",
    article_id: str = "",
    stage_input_hash: str = "",
    input_hash: str = "",
) -> str:
    """Deterministic cache key over the WP7 key tuple (plus WP3 hash_version)."""
    payload = {
        "v": CACHE_VERSION,
        "namespace": str(namespace or "news"),
        "article_id": str(article_id or ""),
        "content_hash": str(content_hash or ""),
        "input_hash": str(stage_input_hash or input_hash or ""),
        "hash_version": str(hash_version or ""),
        "stage": str(stage or ""),
        "stage_version": str(stage_version or ""),
        "schema_version": str(schema_version or ""),
        "prompt_version": str(prompt_version or ""),
        "model_version": str(model_version or ""),
        "config_hash": str(config_hash or ""),
    }
    return analysis_contract.sha256_prefixed(analysis_contract.canonical_json(payload))


def _file_digest(path: Path) -> str:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return "missing"


def _schemas_digest(vocab_dir: Path) -> str:
    root = vocab_dir / "schemas"
    digest = hashlib.sha256()
    if not root.is_dir():
        digest.update(b"missing")
        return digest.hexdigest()
    for path in sorted(root.glob("*.json")):
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(_file_digest(path).encode("ascii"))
        digest.update(b"\0")
    return digest.hexdigest()


def stage_schema_version(stage: str, settings: Any) -> str:
    """Digest of the vocab/schema files a stage's output depends on."""
    vocab_dir = Path(getattr(settings, "vocab_dir", Path(__file__).resolve().parent / "vocab"))
    s = (stage or "").strip().lower()
    digests: dict[str, str] = {}
    if s in ("classify", "relevance"):
        digests = {
            "categories": _file_digest(vocab_dir / "categories.json"),
            "industries": _file_digest(vocab_dir / "industries.json"),
        }
    elif s == "tags":
        digests = {
            "categories": _file_digest(vocab_dir / "categories.json"),
            "tags": _file_digest(vocab_dir / "tags.json"),
        }
    elif s == "extract":
        digests = {
            "categories": _file_digest(vocab_dir / "categories.json"),
            "tags": _file_digest(vocab_dir / "tags.json"),
            "schemas": _schemas_digest(vocab_dir),
        }
    elif s == "value":
        digests = {
            "categories": _file_digest(vocab_dir / "categories.json"),
            "industries": _file_digest(vocab_dir / "industries.json"),
            "tags": _file_digest(vocab_dir / "tags.json"),
            "schemas": _schemas_digest(vocab_dir),
            "rubric": _file_digest(vocab_dir / "value_rubrics.json"),
        }
    elif s == "normalize":
        digests = {"input_budget": str(CACHE_VERSION)}
    elif s == "embedding":
        digests = {"embedding_preprocess": str(getattr(settings, "embedding_preprocess_version", "article-embed-v1"))}
    else:
        digests = {}
    if not digests:
        return "none"
    return analysis_contract.sha256_prefixed(analysis_contract.canonical_json(digests))


def stage_prompt_version(stage: str, settings: Any) -> str:
    s = (stage or "").strip().lower()
    try:
        if s == "normalize":
            return "normalize-v1"
        if s == "classify":
            from app import tagging

            vocab_dir = Path(getattr(settings, "vocab_dir", Path(__file__).resolve().parent / "vocab"))
            has_cats = (vocab_dir / "categories.json").exists()
            has_inds = (vocab_dir / "industries.json").exists()
            if has_cats and has_inds:
                return str(tagging.CLASSIFY_PROMPT_VERSION)
            if has_cats:
                return str(tagging.CATEGORY_PROMPT_VERSION)
            if has_inds:
                return str(tagging.INDUSTRY_PROMPT_VERSION)
            return ""
        if s == "relevance":
            from app import relevance

            return str(relevance.RELEVANCE_PROMPT_VERSION)
        if s == "tags":
            from app import tagging

            return str(tagging.TAGGING_PROMPT_VERSION)
        if s == "extract":
            from app import extraction

            return str(extraction.EXTRACTION_PROMPT_VERSION)
        if s == "value":
            from app import valuation

            return str(valuation.PROMPT_VERSION)
        if s == "embedding":
            return str(getattr(settings, "embedding_preprocess_version", "article-embed-v1"))
    except Exception:
        LOG.debug("stage_prompt_version 读取失败: stage=%s", s, exc_info=False)
    return ""


def stage_model_version(stage: str, settings: Any) -> str:
    s = (stage or "").strip().lower()
    if s == "embedding":
        return str(getattr(settings, "local_embed_model", "") or "")
    if s in ("classify", "relevance", "tags", "extract", "value"):
        return str(getattr(settings, "llm_model", "") or "")
    return ""


_ROUTING_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    "classify": ("classify",),
    "relevance": ("classify", "relevance"),
    "tags": ("classify", "tags"),
    "extract": ("classify", "tags"),
    "value": ("classify", "tags", "value"),
}


def _routing_config_fingerprint(stage: str, settings: Any) -> dict[str, Any]:
    """Output-affecting routing/canary settings for this stage and its upstream stages."""
    deps = _ROUTING_DEPENDENCIES.get((stage or "").strip().lower(), ())
    if not deps:
        return {}
    out: dict[str, Any] = {
        "global_canary_percent": getattr(settings, "stage_engine_canary_percent", None),
        "global_canary_sources": list(
            getattr(settings, "stage_engine_canary_sources", ()) or ()
        ),
        "stages": {},
    }
    for dep in deps:
        out["stages"][dep] = {
            "engine_mode": str(getattr(settings, f"{dep}_engine_mode", "legacy") or "legacy"),
            "canary_percent": getattr(settings, f"{dep}_canary_percent", None),
            "canary_sources": list(getattr(settings, f"{dep}_canary_sources", ()) or ()),
            "prompt_version": stage_prompt_version(dep, settings),
            "schema_version": stage_schema_version(dep, settings),
            "model_version": stage_model_version(dep, settings),
        }
    return out


def route_decisions_for_stage(
    stage: str, settings: Any, *, article_id: str = "", source: str = ""
) -> dict[str, dict[str, Any]]:
    """Effective per-article route decisions for this stage and its upstream deps."""
    s = (stage or "").strip().lower()
    deps = _ROUTING_DEPENDENCIES.get(s, ())
    if not deps:
        return {}
    try:
        from app import stage_routing

        out: dict[str, dict[str, Any]] = {}
        for dep in deps:
            route = stage_routing.resolve_stage_route(
                settings, dep, source=str(source or ""), article_id=str(article_id or "")
            )
            out[dep] = {
                "mode": route.mode,
                "primary": route.primary,
                "shadow": bool(route.shadow),
                "canary_applied": bool(route.canary_applied),
            }
        return out
    except Exception:
        return {
            dep: {"mode": "legacy", "primary": "legacy", "shadow": False, "canary_applied": False}
            for dep in deps
        }


def stage_config_hash(
    stage: str,
    settings: Any,
    *,
    article_id: str = "",
    source: str = "",
) -> str:
    """Config fingerprint containing only output-affecting, non-secret fields.

    Includes the effective routing/canary configuration for this stage and its
    upstream dependencies plus the per-article deterministic route decision, so
    canary changes and upstream engine-mode changes cannot serve stale or
    cross-route cached results.
    """
    s = (stage or "").strip().lower()
    base: dict[str, Any] = {
        "cache_version": CACHE_VERSION,
        "input_budget_mode": str(getattr(settings, "input_budget_mode", "legacy") or "legacy"),
        "input_normalize_mode": str(getattr(settings, "input_normalize_mode", "off") or "off"),
        "llm_temperature": getattr(settings, "llm_temperature", None),
        "llm_configured": bool(getattr(settings, "llm_enabled", bool(getattr(settings, "llm_api_key", "")))),
        "llm_kill_switch": bool(getattr(settings, "llm_kill_switch", False)),
        "llm_endpoint_fingerprint": _llm_endpoint_fingerprint(settings),
    }
    if s in ("classify", "relevance", "tags", "value"):
        # WP6 routing mode affects which engine produces the primary result:
        # legacy/shadow cache can only be reused within that mode, never by rules.
        base["stage_engine_mode"] = str(
            getattr(settings, f"{s}_engine_mode", "legacy") or "legacy"
        )
    for alias in ("tag", "relevance", "extract", "value", "embedding"):
        base[f"stage_budget_{alias}_chars"] = getattr(settings, f"stage_budget_{alias}_chars", 0)
        base[f"stage_budget_{alias}_tokens"] = getattr(settings, f"stage_budget_{alias}_tokens", 0)
    if s in ("classify", "tags"):
        base["max_tags_per_article"] = getattr(settings, "max_tags_per_article", None)
        base["tag_body_chars"] = getattr(settings, "tag_body_chars", None)
    if s == "relevance":
        base["relevance_body_chars"] = getattr(settings, "relevance_body_chars", None)
    if s in ("extract", "value"):
        base["extract_body_chars"] = getattr(settings, "extract_body_chars", None)
        base["extraction_engine_mode"] = getattr(settings, "extraction_engine_mode", "legacy")
        base["extraction_rule_min_confidence"] = getattr(settings, "extraction_rule_min_confidence", 0.75)
        base["extraction_local_min_confidence"] = getattr(settings, "extraction_local_min_confidence", 0.80)
        base["extraction_local_model_backend"] = getattr(settings, "extraction_local_model_backend", "")
        base["extraction_local_model_path"] = getattr(settings, "extraction_local_model_path", "")
    if s == "value":
        base["value_body_chars"] = getattr(settings, "value_body_chars", None)
        base["value_score_active"] = getattr(settings, "value_score_active", "legacy")
        base["value_backfill_workers"] = getattr(settings, "value_backfill_workers", None)
    if s == "embedding":
        base["local_embed_model"] = getattr(settings, "local_embed_model", "")
        base["embedding_dim"] = getattr(settings, "embedding_dim", None)
        base["embedding_backend"] = getattr(settings, "embedding_backend", None)
        base["embed_max_chars"] = getattr(settings, "embed_max_chars", None)
        base["embedding_preprocess_version"] = getattr(settings, "embedding_preprocess_version", "article-embed-v1")
    if s == "normalize":
        base["budget"] = stage_budget("normalize", settings)
    routing_cfg = _routing_config_fingerprint(s, settings)
    if routing_cfg:
        base["routing"] = routing_cfg
        base["route_decisions"] = route_decisions_for_stage(
            s, settings, article_id=article_id, source=source
        )
    return analysis_contract.sha256_prefixed(analysis_contract.canonical_json(base))


def _llm_endpoint_fingerprint(settings: Any) -> str:
    """Stable digest of the configured LLM endpoint without credentials.

    Only scheme/host/port/path participate; userinfo, query, fragment and API
    keys are never included or persisted. Switching LLM_BASE_URL therefore
    changes the cache config hash and invalidates results produced by the old
    endpoint.
    """
    raw = str(getattr(settings, "llm_base_url", "") or "").strip()
    if not raw:
        return ""
    try:
        parts = urlsplit(raw)
    except ValueError:
        return ""
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    if not scheme or not host:
        return ""
    try:
        port = parts.port
    except ValueError:
        port = None
    if (scheme == "http" and port == 80) or (scheme == "https" and port == 443):
        port = None
    host_part = f"[{host}]" if ":" in host else host
    authority = host_part + (f":{port}" if port else "")
    path = (parts.path or "").rstrip("/")
    canonical = f"{scheme}://{authority}{path}"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def build_cache_key_for_stage(
    *,
    settings: Any,
    stage: str,
    content_hash: str,
    hash_version: str = "",
    stage_version: str = "",
    schema_version: str | None = None,
    prompt_version: str | None = None,
    model_version: str | None = None,
    config_hash: str | None = None,
    namespace: str = "news",
    stage_input_hash: str = "",
    stage_key_ref: str = "",
    input_hash: str = "",
    article_id: str = "",
    source: str = "",
) -> StageCacheKey:
    s = (stage or "").strip().lower()
    schema_v = stage_schema_version(s, settings) if schema_version is None else str(schema_version)
    prompt_v = stage_prompt_version(s, settings) if prompt_version is None else str(prompt_version)
    model_v = stage_model_version(s, settings) if model_version is None else str(model_version)
    config_v = (
        stage_config_hash(s, settings, article_id=article_id, source=source)
        if config_hash is None
        else str(config_hash)
    )
    key = build_stage_cache_key(
        content_hash=str(content_hash or ""),
        stage=s,
        stage_version=str(stage_version or ""),
        schema_version=schema_v,
        prompt_version=prompt_v,
        model_version=model_v,
        config_hash=config_v,
        hash_version=str(hash_version or ""),
        namespace=str(namespace or "news"),
        article_id=str(article_id or ""),
        stage_input_hash=str(stage_input_hash or input_hash or ""),
    )
    return StageCacheKey(
        cache_key=key,
        namespace=str(namespace or "news"),
        content_hash=str(content_hash or ""),
        hash_version=str(hash_version or ""),
        stage=s,
        stage_version=str(stage_version or ""),
        schema_version=schema_v,
        prompt_version=prompt_v,
        model_version=model_v,
        config_hash=config_v,
        stage_input_hash=str(stage_input_hash or input_hash or ""),
        stage_key_ref=str(stage_key_ref or ""),
        article_id=str(article_id or ""),
    )


def cache_key_for_stage_row(
    settings: Any,
    row: Mapping[str, Any],
    *,
    source: str = "",
    schema_version: str | None = None,
    prompt_version: str | None = None,
    model_version: str | None = None,
    config_hash: str | None = None,
) -> StageCacheKey:
    """Derive the cache key for a claimed analysis_stage_runs row."""
    return build_cache_key_for_stage(
        settings=settings,
        stage=str(row.get("stage") or ""),
        content_hash=str(row.get("content_hash") or ""),
        hash_version=str(row.get("hash_version") or ""),
        stage_version=str(row.get("stage_version") or ""),
        schema_version=schema_version,
        prompt_version=prompt_version,
        model_version=model_version,
        config_hash=config_hash,
        namespace=str(row.get("namespace") or "news"),
        stage_input_hash=str(row.get("stage_input_hash") or ""),
        stage_key_ref=str(row.get("stage_key") or ""),
        article_id=str(row.get("article_id") or ""),
        source=str(source or ""),
    )


def cache_hit_route_compatible(
    stage: str,
    settings: Any,
    *,
    article_id: str = "",
    source: str = "",
    cached_engine: str = "",
) -> bool:
    """Defense-in-depth check that a hit's engine matches the current route."""
    s = (stage or "").strip().lower()
    if s not in _ROUTING_DEPENDENCIES:
        return True
    decisions = route_decisions_for_stage(
        s, settings, article_id=article_id, source=source
    )
    own = decisions.get(s) or {}
    primary = str(own.get("primary") or "legacy")
    engine = str(cached_engine or "")
    if primary == "rules":
        return engine == "rules"
    # legacy primary caches only validated primary LLM results (normalize is
    # deterministic); rules/deterministic/degraded rows are never cached.
    return engine in ("llm", "deterministic") if s in LLM_CACHE_STAGES else True


# --- schema validation }


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_unit_number(value: Any) -> bool:
    return _is_number(value) and 0.0 <= float(value) <= 1.0


def is_cacheable_execution(stage: str, engine: str, degraded: bool) -> tuple[bool, str]:
    """Only primary, non-degraded stage results may enter the persistent cache.

    Rule/deterministic/local fallbacks are transient quality degradations: if
    the provider recovers, same-content articles must call the LLM again
    instead of serving a 7-day stale fallback.  normalize is pure deterministic
    and allowed; all LLM stages require engine='llm' and degraded=False.
    """
    s = (stage or "").strip().lower()
    if s not in CACHEABLE_STAGES:
        return False, "stage_not_cacheable"
    if degraded:
        return False, "degraded"
    if s == "normalize":
        return True, "ok"
    if str(engine or "") != "llm":
        return False, f"non_primary_engine:{engine or 'none'}"
    return True, "ok"


def validate_stage_result(stage: str, result: Any) -> tuple[bool, str]:
    """Validate the result shape for a stage before it may be cached."""
    s = (stage or "").strip().lower()
    if not isinstance(result, dict):
        return False, "result_not_object"
    try:
        analysis_contract.canonical_json(result)
    except (TypeError, ValueError):
        return False, "result_not_json"
    if s == "normalize":
        if not isinstance(result.get("title_hash"), str) or not isinstance(result.get("body_hash"), str):
            return False, "normalize_hashes_missing"
        body_length = result.get("body_length")
        if not isinstance(body_length, int) or isinstance(body_length, bool) or body_length < 0:
            return False, "normalize_body_length_invalid"
        return True, "ok"
    if s == "classify":
        required_str = ("category", "category_engine", "industry", "industry_engine")
        for key in required_str:
            if not isinstance(result.get(key), str):
                return False, f"classify_{key}_invalid"
        for key in ("category_confidence", "industry_confidence"):
            val = result.get(key)
            if val is not None and not _is_unit_number(val):
                return False, f"classify_{key}_invalid"
        return True, "ok"
    if s == "relevance":
        score = result.get("relevance_score")
        if not _is_unit_number(score):
            return False, "relevance_score_invalid"
        if not isinstance(result.get("relevance_engine"), str):
            return False, "relevance_engine_invalid"
        if not isinstance(result.get("relevance_reason"), str):
            return False, "relevance_reason_invalid"
        return True, "ok"
    if s == "tags":
        hits = result.get("hits")
        if not isinstance(hits, list):
            return False, "tags_hits_invalid"
        if not isinstance(result.get("tag_engine"), str):
            return False, "tags_engine_invalid"
        for hit in hits:
            if not isinstance(hit, dict):
                return False, "tags_hit_not_object"
            if not isinstance(hit.get("tag"), str) or not hit.get("tag"):
                return False, "tags_tag_invalid"
            conf = hit.get("confidence")
            if not _is_unit_number(conf):
                return False, "tags_confidence_invalid"
            if not isinstance(hit.get("engine"), str):
                return False, "tags_hit_engine_invalid"
        return True, "ok"
    if s == "extract":
        results = result.get("results")
        if not isinstance(results, list):
            return False, "extract_results_invalid"
        if not isinstance(result.get("extract_engine"), str):
            return False, "extract_engine_invalid"
        for item in results:
            if not isinstance(item, dict):
                return False, "extract_result_not_object"
            if not isinstance(item.get("schema_id"), str) or not item.get("schema_id"):
                return False, "extract_schema_id_invalid"
            if not isinstance(item.get("engine"), str):
                return False, "extract_item_engine_invalid"
            fields = item.get("fields")
            if not isinstance(fields, list):
                return False, "extract_fields_invalid"
            for fld in fields:
                if not isinstance(fld, dict):
                    return False, "extract_field_not_object"
                if not isinstance(fld.get("name"), str) or not fld.get("name"):
                    return False, "extract_field_name_invalid"
                if not _is_number(fld.get("confidence")):
                    return False, "extract_field_confidence_invalid"
                if not isinstance(fld.get("raw_text"), str):
                    return False, "extract_field_raw_text_invalid"
                if not isinstance(fld.get("verified"), (bool, int)):
                    return False, "extract_field_verified_invalid"
        return True, "ok"
    if s == "value":
        score = result.get("value_score")
        fit = result.get("category_fit")
        if not _is_unit_number(score):
            return False, "value_score_invalid"
        if not _is_unit_number(fit):
            return False, "value_category_fit_invalid"
        if not isinstance(result.get("value_band"), str):
            return False, "value_band_invalid"
        if not isinstance(result.get("engine"), str):
            return False, "value_engine_invalid"
        if not isinstance(result.get("status"), str):
            return False, "value_status_invalid"
        return True, "ok"
    return False, "unknown_stage"


# --- events / meta }----------


def sanitize_cache_meta(meta: Any) -> dict[str, Any]:
    """Strip body/prompt/secret-looking keys; keep only small safe metadata."""
    def _clean(value: Any) -> Any:
        if isinstance(value, dict):
            out: dict[str, Any] = {}
            for key, item in value.items():
                key_s = str(key)
                if key_s.lower() in _FORBIDDEN_META_KEYS:
                    continue
                out[key_s] = _clean(item)
            return out
        if isinstance(value, list):
            return [_clean(v) for v in value[:100]]
        if isinstance(value, (str, int, float, bool)) or value is None:
            return value
        return str(value)

    cleaned = _clean(meta if isinstance(meta, dict) else {})
    try:
        encoded = analysis_contract.canonical_json(cleaned)
    except (TypeError, ValueError):
        return {}
    if len(encoded.encode("utf-8")) > 4096:
        return {"meta_truncated": True}
    return cleaned


def _short_key(cache_key: str) -> str:
    raw = str(cache_key or "")
    if ":" in raw:
        raw = raw.split(":", 1)[1]
    return raw[:16]


def record_cache_event(
    conn: sqlite3.Connection,
    *,
    event: str,
    kind: str = "stage",
    reason: str = "",
    stage: str = "",
    cache_key: str = "",
    duration_ms: int = 0,
    size_bytes: int = 0,
    now: Any = None,
    commit: bool = False,
    settings: Any = None,
    worker_id: str = "",
    avoided_attempts: int = 0,
    avoided_tokens: int = 0,
) -> None:
    """Best-effort metrics event; never raises into cache/business flow."""
    if settings is not None and not _settings_bool(settings, "stage_cache_stats_enabled", True):
        return
    try:
        conn.execute(
            "INSERT INTO stage_cache_events"
            " (created_at, kind, event, reason, stage, cache_key_short, duration_ms, size_bytes,"
            "  worker_id, avoided_attempts, avoided_tokens)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                _iso(now),
                str(kind or "stage")[:32],
                str(event or "unknown")[:32],
                str(reason or "")[:120],
                str(stage or "")[:32],
                _short_key(cache_key),
                max(0, int(duration_ms or 0)),
                max(0, int(size_bytes or 0)),
                str(worker_id or _worker_label())[:64],
                max(0, int(avoided_attempts or 0)),
                max(0, int(avoided_tokens or 0)),
            ),
        )
        if commit:
            conn.commit()
    except Exception:
        LOG.debug("stage_cache event 写入失败: %s", event, exc_info=False)


def _worker_label() -> str:
    explicit = str(os.environ.get("INSIGHT_WORKER_ID", "") or "").strip()
    return explicit[:64] if explicit else f"pid-{os.getpid()}"


def estimate_avoided_tokens(
    stage: str, settings: Any, *, title: str = "", body: str = ""
) -> int:
    """Conservative prompt-input token proxy avoided by a primary LLM cache hit.

    Uses the same chars/2 estimate as telemetry and the stage's effective input
    budget; it deliberately excludes prompt-internal tokens and output tokens,
    and is reported as an estimate (never presented as provider-billed usage).
    """
    s = (stage or "").strip().lower()
    if s not in LLM_CACHE_STAGES:
        return 0
    title_s = "" if title is None else str(title)
    body_s = "" if body is None else str(body)
    try:
        limit = 0
        if settings is not None:
            from app import input_budget

            limit = int(input_budget.effective_stage_chars(s, settings) or 0)
        if limit > 0:
            body_s = body_s[:limit]
        title_tokens = (len(title_s) + 1) // 2 if title_s else 0
        body_tokens = (len(body_s) + 1) // 2 if body_s else 0
        return max(0, title_tokens + body_tokens)
    except Exception:
        return 0


# --- lookup / store }---------


def _delete_cache_row(conn: sqlite3.Connection, cache_key: str) -> None:
    conn.execute("DELETE FROM stage_cache_articles WHERE cache_key = ?", (cache_key,))
    conn.execute("DELETE FROM stage_cache WHERE cache_key = ?", (cache_key,))


def explain_cache_miss(
    conn: sqlite3.Connection,
    *,
    content_hash: str,
    stage: str,
    namespace: str = "",
    hash_version: str = "",
    stage_version: str = "",
    schema_version: str = "",
    prompt_version: str = "",
    model_version: str = "",
    config_hash: str = "",
    article_id: str = "",
    stage_input_hash: str = "",
    now: Any = None,
) -> str:
    """Human/report-friendly miss reason (never raises; best-effort)."""
    try:
        sql = (
            "SELECT cache_key, namespace, hash_version, stage_version, schema_version,"
            " prompt_version, model_version, config_hash, expires_at FROM stage_cache"
            " WHERE content_hash = ? AND stage = ?"
            + (" AND namespace = ?" if namespace else "")
            + (
                " AND EXISTS (SELECT 1 FROM stage_cache_articles a"
                " WHERE a.cache_key = stage_cache.cache_key AND a.article_id = ?)"
                if article_id
                else ""
            )
            + " LIMIT 20"
        )
        params: tuple[Any, ...] = (str(content_hash or ""), str(stage or ""))
        if namespace:
            params = (*params, str(namespace))
        if article_id:
            params = (*params, str(article_id))
        rows = conn.execute(sql, params).fetchall()
    except sqlite3.Error:
        return "cache_unavailable"
    if not rows:
        return "not_found"
    if any(str(r["cache_key"]) == build_stage_cache_key(
        content_hash=content_hash, stage=stage, stage_version=stage_version,
        schema_version=schema_version, prompt_version=prompt_version,
        model_version=model_version, config_hash=config_hash, hash_version=hash_version,
        namespace=namespace or str(r["namespace"] or "news"),
        article_id=article_id, stage_input_hash=stage_input_hash,
    ) for r in rows):
        return "expired_or_invalid"
    reasons: list[str] = []
    for row in rows:
        expired = _parse_iso(row["expires_at"])
        if expired is not None and expired <= _now_dt(now):
            reasons.append("ttl_expired")
        fields = {
            "hash_version": hash_version,
            "stage_version": stage_version,
            "schema_version": schema_version,
            "prompt_version": prompt_version,
            "model_version": model_version,
            "config_hash": config_hash,
        }
        changed = [
            name for name, expected in fields.items()
            if str(row[name] or "") != str(expected or "")
        ]
        if changed:
            reasons.append("version_changed:" + ",".join(sorted(changed)))
    if not reasons:
        return "version_changed"
    # Preserve deterministic order and cap length.
    return "; ".join(dict.fromkeys(reasons))[:120]


def _lookup_stage_cache_read_only(
    conn: sqlite3.Connection,
    cache_key_str: str,
    components: dict[str, Any],
    *,
    stage: str | None,
    namespace: str | None,
    article_id: str | None,
    settings: Any,
    now: Any,
    record_event: bool,
    events_out: list[dict[str, Any]] | None,
) -> StageCacheEntry | None:
    """Read-only lookup for legacy worker threads (no writes/deletes/events).

    Hit telemetry/counters are deferred to the main SQLite writer via
    mark_cache_hit; misses/expired/corrupt reasons are returned in events_out.
    """
    started = time.monotonic()
    if stage is not None:
        components["stage"] = stage
    if namespace is not None:
        components["namespace"] = namespace

    def _emit(event: str, reason: str, stage_v: str, size: int = 0) -> None:
        if not record_event or events_out is None:
            return
        events_out.append({
            "event": event,
            "reason": reason,
            "stage": stage_v,
            "cache_key": cache_key_str,
            "duration_ms": int((time.monotonic() - started) * 1000),
            "size_bytes": size,
        })

    actual_stage = str(components.get("stage") or stage or "")
    if settings is not None and _settings_int(
        settings, "stage_cache_ttl_seconds", CACHE_DEFAULT_TTL_SECONDS
    ) <= 0:
        _emit("skip", "ttl_disabled", actual_stage)
        return None
    try:
        row = conn.execute(
            "SELECT * FROM stage_cache WHERE cache_key = ?", (cache_key_str,)
        ).fetchone()
    except sqlite3.Error:
        _emit("fallback", "cache_unavailable", actual_stage)
        return None
    if row is not None:
        actual_stage = str(components.get("stage") or stage or row["stage"]) or ""
    if row is None:
        reason = "not_found"
        if components.get("content_hash") and actual_stage:
            try:
                reason = explain_cache_miss(
                    conn,
                    content_hash=str(components.get("content_hash") or ""),
                    stage=actual_stage,
                    namespace=str(components.get("namespace") or namespace or ""),
                    hash_version=str(components.get("hash_version") or ""),
                    stage_version=str(components.get("stage_version") or ""),
                    schema_version=str(components.get("schema_version") or ""),
                    prompt_version=str(components.get("prompt_version") or ""),
                    model_version=str(components.get("model_version") or ""),
                    config_hash=str(components.get("config_hash") or ""),
                    article_id=str(components.get("article_id") or article_id or ""),
                    stage_input_hash=str(components.get("stage_input_hash") or ""),
                    now=now,
                )
            except Exception:
                reason = "not_found"
        _emit("miss", reason, actual_stage)
        return None
    current = _now_dt(now)
    expires = _parse_iso(row["expires_at"])
    if expires is not None and expires <= current:
        _emit("expired", "ttl_expired", actual_stage, int(row["size_bytes"] or 0))
        return None
    try:
        result = json.loads(row["result_json"])
    except (TypeError, ValueError):
        result = None
    valid = False
    reason = "corrupt_json"
    if isinstance(result, dict):
        try:
            expected_hash = analysis_contract.sha256_prefixed(
                analysis_contract.canonical_json(result)
            )
        except (TypeError, ValueError):
            expected_hash = ""
        stored_hash = str(row["result_hash"] or "")
        if stored_hash and stored_hash != expected_hash:
            valid = False
            reason = "corrupt_hash"
        else:
            valid, reason = validate_stage_result(actual_stage or str(row["stage"]), result)
    if valid:
        cacheable, why = is_cacheable_execution(
            actual_stage or str(row["stage"]), str(row["engine"] or ""), bool(row["degraded"])
        )
        if not cacheable:
            _emit("invalidate", why, actual_stage, int(row["size_bytes"] or 0))
            return None
    if not valid:
        _emit("corrupt", reason, actual_stage, int(row["size_bytes"] or 0))
        return None
    try:
        meta = json.loads(row["meta_json"] or "{}")
    except (TypeError, ValueError):
        meta = {}
    try:
        avoided_tokens = int(row["avoided_tokens_est"] or 0)
    except (IndexError, KeyError, TypeError, ValueError):
        avoided_tokens = 0
    return StageCacheEntry(
        cache_key=cache_key_str,
        result=result,
        engine=str(row["engine"] or ""),
        model=str(row["model"] or ""),
        prompt_version=str(row["prompt_version"] or ""),
        degraded=bool(row["degraded"]),
        fallback_reason=str(row["fallback_reason"] or ""),
        meta=meta if isinstance(meta, dict) else {},
        content_hash=str(row["content_hash"] or ""),
        hash_version=str(row["hash_version"] or ""),
        stage=str(row["stage"] or ""),
        stage_version=str(row["stage_version"] or ""),
        schema_version=str(row["schema_version"] or ""),
        model_version=str(row["model_version"] or ""),
        config_hash=str(row["config_hash"] or ""),
        created_at=str(row["created_at"] or ""),
        expires_at=str(row["expires_at"]) if row["expires_at"] else None,
        hit_count=int(row["hit_count"] or 0) + 1,
        size_bytes=int(row["size_bytes"] or 0),
        avoided_tokens_est=avoided_tokens,
    )


def mark_cache_hit(
    conn: sqlite3.Connection,
    *,
    key: StageCacheKey | Mapping[str, Any] | None = None,
    entry: StageCacheEntry | None = None,
    article_id: str = "",
    stage: str = "",
    namespace: str = "",
    content_hash: str = "",
    settings: Any = None,
    now: Any = None,
    commit: bool = False,
    duration_ms: int = 0,
    avoided_tokens_est: int | None = None,
) -> bool:
    """Deferred hit counter/association/event write (main writer only)."""
    components: dict[str, Any] = {}
    if isinstance(key, StageCacheKey):
        components = key.as_dict()
    elif isinstance(key, Mapping):
        components = dict(key)
    cache_key_str = str(entry.cache_key if entry is not None else components.get("cache_key") or "")
    if not cache_key_str:
        return False
    actual_stage = str(stage or (entry.stage if entry is not None else components.get("stage") or ""))
    ns = str(namespace or components.get("namespace") or "news")
    ch = str(content_hash or (entry.content_hash if entry is not None else components.get("content_hash") or ""))
    now_s = _iso(now)
    try:
        cursor = conn.execute(
            "UPDATE stage_cache SET hit_count = hit_count + 1, last_hit_at = ?"
            " WHERE cache_key = ?",
            (now_s, cache_key_str),
        )
        updated = int(getattr(cursor, "rowcount", 0) or 0)
        # Only link the article when the cache row still exists; a concurrent
        # TTL/LRU/purge delete can make the UPDATE affect zero rows and the
        # association table has no FK to clean up dangling references.
        if article_id and updated > 0:
            conn.execute(
                "INSERT OR IGNORE INTO stage_cache_articles"
                " (cache_key, namespace, article_id, content_hash, linked_at)"
                " VALUES (?,?,?,?,?)",
                (cache_key_str, ns, str(article_id), ch, now_s),
            )
        if commit:
            conn.commit()
    except sqlite3.Error:
        LOG.debug("stage_cache hit 计数更新失败（忽略）", exc_info=False)
        try:
            if commit and conn.in_transaction:
                conn.rollback()
        except sqlite3.Error:
            pass
    avoided_attempts = 1 if actual_stage in LLM_CACHE_STAGES else 0
    tokens = (
        int(avoided_tokens_est)
        if avoided_tokens_est is not None
        else int(entry.avoided_tokens_est if entry is not None else 0)
    )
    record_cache_event(
        conn,
        event="hit",
        reason="cache_hit",
        stage=actual_stage,
        cache_key=cache_key_str,
        duration_ms=duration_ms,
        size_bytes=int(entry.size_bytes if entry is not None else 0),
        now=now,
        commit=commit,
        settings=settings,
        avoided_attempts=avoided_attempts,
        avoided_tokens=tokens,
    )
    return True


def lookup_stage_cache(
    conn: sqlite3.Connection,
    cache_key: str | None = None,
    *,
    key: StageCacheKey | Mapping[str, Any] | None = None,
    stage: str | None = None,
    namespace: str | None = None,
    article_id: str | None = None,
    settings: Any = None,
    now: Any = None,
    record_event: bool = True,
    commit: bool = True,
    expected: Mapping[str, Any] | None = None,
    read_only: bool = False,
    events_out: list[dict[str, Any]] | None = None,
) -> StageCacheEntry | None:
    """Read-through lookup.  Corrupt/expired rows are removed and treated as miss."""
    started = time.monotonic()
    components: dict[str, Any] = {}
    if isinstance(key, StageCacheKey):
        components = key.as_dict()
    elif isinstance(key, Mapping):
        components = dict(key)
    cache_key_str = str(cache_key or components.get("cache_key") or "")
    if not cache_key_str:
        return None
    if read_only:
        return _lookup_stage_cache_read_only(
            conn,
            cache_key_str,
            components,
            stage=stage,
            namespace=namespace,
            article_id=article_id,
            settings=settings,
            now=now,
            record_event=record_event,
            events_out=events_out,
        )
    if settings is not None and _settings_int(
        settings, "stage_cache_ttl_seconds", CACHE_DEFAULT_TTL_SECONDS
    ) <= 0:
        # TTL=0 disables the cache entirely: existing unexpired rows must not
        # be served either (never "expire never"; direct skip, no write).
        _event_safe(
            conn, event="skip", reason="ttl_disabled",
            stage=str(components.get("stage") or stage or ""),
            cache_key=cache_key_str, now=now, settings=settings, commit=commit,
        )
        return None
    if stage is not None:
        components["stage"] = stage
    if namespace is not None:
        components["namespace"] = namespace
    row: Any = None
    try:
        row = conn.execute(
            "SELECT * FROM stage_cache WHERE cache_key = ?", (cache_key_str,)
        ).fetchone()
    except sqlite3.Error:
        _event_safe(conn, event="fallback", reason="cache_unavailable", stage=str(components.get("stage") or stage or ""), cache_key=cache_key_str, duration_ms=int((time.monotonic() - started) * 1000), now=now, settings=settings)
        return None
    actual_stage = str(components.get("stage") or stage or (row["stage"] if row is not None else ""))
    if row is None:
        reason = "not_found"
        exp = expected or components
        if exp.get("content_hash") and actual_stage:
            reason = explain_cache_miss(
                conn,
                content_hash=str(exp.get("content_hash") or ""),
                stage=actual_stage,
                namespace=str(exp.get("namespace") or namespace or ""),
                hash_version=str(exp.get("hash_version") or ""),
                stage_version=str(exp.get("stage_version") or ""),
                schema_version=str(exp.get("schema_version") or ""),
                prompt_version=str(exp.get("prompt_version") or ""),
                model_version=str(exp.get("model_version") or ""),
                config_hash=str(exp.get("config_hash") or ""),
                article_id=str(exp.get("article_id") or article_id or ""),
                stage_input_hash=str(exp.get("stage_input_hash") or ""),
                now=now,
            )
        if record_event:
            _event_safe(conn, event="miss", reason=reason, stage=actual_stage, cache_key=cache_key_str, duration_ms=int((time.monotonic() - started) * 1000), now=now, settings=settings, commit=commit)
        return None
    current = _now_dt(now)
    expires = _parse_iso(row["expires_at"])
    if expires is not None and expires <= current:
        try:
            size = int(row["size_bytes"] or 0)
            _delete_cache_row(conn, cache_key_str)
            if commit:
                conn.commit()
            if record_event:
                _event_safe(conn, event="expired", reason="ttl_expired", stage=actual_stage, cache_key=cache_key_str, size_bytes=size, duration_ms=int((time.monotonic() - started) * 1000), now=now, settings=settings, commit=commit)
        except sqlite3.Error:
            try:
                if commit:
                    conn.rollback()
            except sqlite3.Error:
                pass
        return None
    try:
        result = json.loads(row["result_json"])
    except (TypeError, ValueError):
        result = None
    valid = False
    reason = "corrupt_json"
    if isinstance(result, dict):
        try:
            expected_hash = analysis_contract.sha256_prefixed(
                analysis_contract.canonical_json(result)
            )
        except (TypeError, ValueError):
            expected_hash = ""
        stored_hash = str(row["result_hash"] or "")
        if stored_hash and stored_hash != expected_hash:
            valid = False
            reason = "corrupt_hash"
        else:
            valid, reason = validate_stage_result(actual_stage or str(row["stage"]), result)
    if valid:
        cacheable, why = is_cacheable_execution(
            actual_stage or str(row["stage"]), str(row["engine"] or ""), bool(row["degraded"])
        )
        if not cacheable:
            valid = False
            reason = f"non_cacheable:{why}"
            try:
                size = int(row["size_bytes"] or 0)
                _delete_cache_row(conn, cache_key_str)
                if commit:
                    conn.commit()
                if record_event:
                    _event_safe(conn, event="invalidate", reason=why, stage=actual_stage, cache_key=cache_key_str, size_bytes=size, duration_ms=int((time.monotonic() - started) * 1000), now=now, settings=settings, commit=commit)
            except sqlite3.Error:
                try:
                    if commit:
                        conn.rollback()
                except sqlite3.Error:
                    pass
            return None
    if not valid:
        try:
            size = int(row["size_bytes"] or 0)
            _delete_cache_row(conn, cache_key_str)
            if commit:
                conn.commit()
            if record_event:
                _event_safe(conn, event="corrupt", reason=reason, stage=actual_stage, cache_key=cache_key_str, size_bytes=size, duration_ms=int((time.monotonic() - started) * 1000), now=now, settings=settings, commit=commit)
        except sqlite3.Error:
            try:
                if commit:
                    conn.rollback()
            except sqlite3.Error:
                pass
        return None
    # Hit: update counters/association best-effort; a locked/read-only update
    # must not turn a valid cache hit into an execution failure.
    now_s = _iso(now)
    try:
        conn.execute(
            "UPDATE stage_cache SET hit_count = hit_count + 1, last_hit_at = ?"
            " WHERE cache_key = ?",
            (now_s, cache_key_str),
        )
        if article_id:
            conn.execute(
                "INSERT OR IGNORE INTO stage_cache_articles"
                " (cache_key, namespace, article_id, content_hash, linked_at)"
                " VALUES (?,?,?,?,?)",
                (
                    cache_key_str,
                    str(components.get("namespace") or namespace or row["namespace"] or "news"),
                    str(article_id),
                    str(row["content_hash"] or ""),
                    now_s,
                ),
            )
        if commit:
            conn.commit()
    except sqlite3.Error:
        LOG.debug("stage_cache hit 计数更新失败（忽略）", exc_info=False)
        try:
            if commit and conn.in_transaction:
                conn.rollback()
        except sqlite3.Error:
            pass
    latency_ms = int((time.monotonic() - started) * 1000)
    hit_stage = actual_stage or str(row["stage"] or "")
    avoided_attempts = 1 if hit_stage in LLM_CACHE_STAGES else 0
    avoided_tokens = 0
    if avoided_attempts:
        try:
            avoided_tokens = int(row["avoided_tokens_est"] or 0)
        except (IndexError, KeyError, TypeError, ValueError):
            avoided_tokens = 0
    if record_event:
        _event_safe(conn, event="hit", reason="cache_hit", stage=actual_stage, cache_key=cache_key_str, size_bytes=int(row["size_bytes"] or 0), duration_ms=latency_ms, avoided_attempts=avoided_attempts, avoided_tokens=avoided_tokens, now=now, settings=settings, commit=commit)
    try:
        meta = json.loads(row["meta_json"] or "{}")
    except (TypeError, ValueError):
        meta = {}
    return StageCacheEntry(
        cache_key=cache_key_str,
        result=result,
        engine=str(row["engine"] or ""),
        model=str(row["model"] or ""),
        prompt_version=str(row["prompt_version"] or ""),
        degraded=bool(row["degraded"]),
        fallback_reason=str(row["fallback_reason"] or ""),
        meta=meta if isinstance(meta, dict) else {},
        content_hash=str(row["content_hash"] or ""),
        hash_version=str(row["hash_version"] or ""),
        stage=str(row["stage"] or ""),
        stage_version=str(row["stage_version"] or ""),
        schema_version=str(row["schema_version"] or ""),
        model_version=str(row["model_version"] or ""),
        config_hash=str(row["config_hash"] or ""),
        created_at=str(row["created_at"] or ""),
        expires_at=str(row["expires_at"]) if row["expires_at"] else None,
        hit_count=int(row["hit_count"] or 0) + 1,
        size_bytes=int(row["size_bytes"] or 0),
        avoided_tokens_est=int(row["avoided_tokens_est"] or 0),
    )


def _event_safe(
    conn: sqlite3.Connection,
    *,
    event: str,
    reason: str = "",
    stage: str = "",
    cache_key: str = "",
    duration_ms: int = 0,
    size_bytes: int = 0,
    now: Any = None,
    settings: Any = None,
    commit: bool = False,
    worker_id: str = "",
    avoided_attempts: int = 0,
    avoided_tokens: int = 0,
) -> None:
    try:
        record_cache_event(
            conn,
            event=event,
            reason=reason,
            stage=stage,
            cache_key=cache_key,
            duration_ms=duration_ms,
            size_bytes=size_bytes,
            now=now,
            commit=commit,
            settings=settings,
            worker_id=worker_id,
            avoided_attempts=avoided_attempts,
            avoided_tokens=avoided_tokens,
        )
    except Exception:
        LOG.debug("stage_cache event 写入异常（忽略）", exc_info=False)


def store_stage_cache(
    conn: sqlite3.Connection,
    *,
    result: Any,
    content_hash: str = "",
    stage: str = "",
    stage_version: str = "",
    cache_key: str | None = None,
    key: StageCacheKey | None = None,
    namespace: str = "news",
    article_id: str | None = None,
    hash_version: str = "",
    schema_version: str = "",
    prompt_version: str = "",
    model_version: str = "",
    config_hash: str = "",
    stage_input_hash: str = "",
    stage_key_ref: str = "",
    engine: str = "",
    model: str = "",
    degraded: bool = False,
    fallback_reason: str = "",
    meta: dict[str, Any] | None = None,
    avoided_tokens_est: int = 0,
    ttl_seconds: int | None = None,
    settings: Any = None,
    now: Any = None,
    commit: bool = True,
    enforce_capacity: bool = True,
) -> bool:
    """Idempotently upsert a validated result + article association.

    Returns True when stored; invalid results are skipped (never cached).
    SQLite errors are swallowed and recorded as metrics events so callers can
    always continue with normal execution.
    """
    s = (stage or "").strip().lower()
    if key is not None and key.stage:
        s = str(key.stage).strip().lower()
    if not s:
        return False
    if key is not None:
        cache_key_str = key.cache_key
        namespace = key.namespace or namespace
        content_hash = key.content_hash or content_hash
        hash_version = key.hash_version or hash_version
        stage_version = key.stage_version or stage_version
        schema_version = key.schema_version or schema_version
        prompt_version = key.prompt_version or prompt_version
        model_version = key.model_version or model_version
        config_hash = key.config_hash or config_hash
        stage_input_hash = key.stage_input_hash or stage_input_hash
        stage_key_ref = key.stage_key_ref or stage_key_ref
    else:
        cache_key_str = cache_key or build_stage_cache_key(
            content_hash=content_hash,
            stage=s,
            stage_version=stage_version,
            schema_version=schema_version,
            prompt_version=prompt_version,
            model_version=model_version,
            config_hash=config_hash,
            hash_version=hash_version,
            namespace=namespace,
            article_id=str(article_id or ""),
            stage_input_hash=str(stage_input_hash or ""),
        )
    cacheable, why = is_cacheable_execution(s, str(engine or ""), bool(degraded))
    if not cacheable:
        _event_safe(conn, event="skip", reason=why, stage=s, cache_key=cache_key_str, now=now, settings=settings, commit=commit)
        return False
    # TTL=0 explicitly disables persistence (never means "expire never").
    ttl = ttl_seconds
    if ttl is None:
        ttl = _settings_int(settings, "stage_cache_ttl_seconds", CACHE_DEFAULT_TTL_SECONDS) if settings is not None else CACHE_DEFAULT_TTL_SECONDS
    if int(ttl) <= 0:
        _event_safe(conn, event="skip", reason="ttl_disabled", stage=s, cache_key=cache_key_str, now=now, settings=settings, commit=commit)
        return False
    valid, reason = validate_stage_result(s, result)
    if not valid:
        _event_safe(conn, event="schema_invalid", reason=reason, stage=s, cache_key=cache_key_str, now=now, settings=settings, commit=commit)
        return False
    try:
        serialized = analysis_contract.canonical_json(result)
    except (TypeError, ValueError):
        _event_safe(conn, event="schema_invalid", reason="result_not_json", stage=s, cache_key=cache_key_str, now=now, settings=settings, commit=commit)
        return False
    encoded = serialized.encode("utf-8")
    max_entry = _settings_int(settings, "stage_result_max_bytes", 65536) if settings is not None else 65536
    if not max_entry or max_entry <= 0:
        max_entry = 65536
    if len(encoded) > max_entry:
        _event_safe(conn, event="schema_invalid", reason="result_too_large", stage=s, cache_key=cache_key_str, now=now, settings=settings, commit=commit)
        return False
    result_hash = analysis_contract.sha256_prefixed(serialized)
    safe_meta = sanitize_cache_meta(meta or {})
    meta_json = analysis_contract.canonical_json(safe_meta)
    current = _now_dt(now)
    now_s = _iso(current)
    expires_at = _iso(current + dt.timedelta(seconds=int(ttl)))
    size_bytes = len(encoded) + len(meta_json.encode("utf-8"))
    try:
        conn.execute(
            "INSERT INTO stage_cache (cache_key, namespace, content_hash, hash_version,"
            " stage, stage_version, schema_version, prompt_version, model_version,"
            " config_hash, stage_input_hash, stage_key_ref, result_json, result_hash,"
            " engine, model, degraded, fallback_reason, meta_json, created_at, updated_at,"
            " expires_at, size_bytes, avoided_tokens_est)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(cache_key) DO UPDATE SET"
            " namespace=excluded.namespace, content_hash=excluded.content_hash,"
            " hash_version=excluded.hash_version, stage=excluded.stage,"
            " stage_version=excluded.stage_version, schema_version=excluded.schema_version,"
            " prompt_version=excluded.prompt_version, model_version=excluded.model_version,"
            " config_hash=excluded.config_hash, stage_input_hash=excluded.stage_input_hash,"
            " stage_key_ref=excluded.stage_key_ref, result_json=excluded.result_json,"
            " result_hash=excluded.result_hash, engine=excluded.engine, model=excluded.model,"
            " degraded=excluded.degraded, fallback_reason=excluded.fallback_reason,"
            " meta_json=excluded.meta_json, updated_at=excluded.updated_at,"
            " expires_at=excluded.expires_at, size_bytes=excluded.size_bytes,"
            " avoided_tokens_est=excluded.avoided_tokens_est",
            (
                cache_key_str, str(namespace or "news"), str(content_hash or ""),
                str(hash_version or ""), s, str(stage_version or ""),
                str(schema_version or ""), str(prompt_version or ""),
                str(model_version or ""), str(config_hash or ""),
                str(stage_input_hash or ""), str(stage_key_ref or ""),
                serialized, result_hash, str(engine or ""), str(model or ""),
                1 if degraded else 0, str(fallback_reason or "")[:120],
                meta_json, now_s, now_s, expires_at, size_bytes,
                max(0, int(avoided_tokens_est or 0)),
            ),
        )
        if article_id:
            conn.execute(
                "INSERT OR IGNORE INTO stage_cache_articles"
                " (cache_key, namespace, article_id, content_hash, linked_at)"
                " VALUES (?,?,?,?,?)",
                (cache_key_str, str(namespace or "news"), str(article_id), str(content_hash or ""), now_s),
            )
        record_cache_event(
            conn, event="store", reason="stored", stage=s, cache_key=cache_key_str,
            size_bytes=size_bytes, now=now, commit=False, settings=settings,
        )
        if enforce_capacity:
            _enforce_capacity(conn, settings=settings, now=now, commit=False)
        if commit:
            conn.commit()
        return True
    except sqlite3.Error as exc:
        LOG.warning("stage_cache 写入失败（回退正常执行）: %s", type(exc).__name__)
        try:
            if commit and conn.in_transaction:
                conn.rollback()
        except sqlite3.Error:
            pass
        _event_safe(conn, event="fallback", reason="store_failed", stage=s, cache_key=cache_key_str, now=now, settings=settings, commit=False)
        return False


def _enforce_capacity(
    conn: sqlite3.Connection, *, settings: Any, now: Any = None, commit: bool = False
) -> int:
    """Evict expired then LRU rows beyond max entries/bytes.  Best-effort."""
    max_entries = _settings_int(settings, "stage_cache_max_entries", CACHE_DEFAULT_MAX_ENTRIES) if settings is not None else CACHE_DEFAULT_MAX_ENTRIES
    max_bytes = _settings_int(settings, "stage_cache_max_bytes", CACHE_DEFAULT_MAX_BYTES) if settings is not None else CACHE_DEFAULT_MAX_BYTES
    removed = 0
    current = _now_dt(now)
    try:
        # 1) expired first
        expired = conn.execute(
            "SELECT cache_key, size_bytes FROM stage_cache"
            " WHERE expires_at IS NOT NULL AND expires_at <= ?",
            (_iso(current),),
        ).fetchall()
        for row in expired:
            _delete_cache_row(conn, str(row["cache_key"]))
            record_cache_event(
                conn, event="expired", reason="ttl_expired", stage="",
                cache_key=str(row["cache_key"]), size_bytes=int(row["size_bytes"] or 0),
                now=now, commit=False, settings=settings,
            )
            removed += 1
        # 2) entry cap
        if max_entries > 0:
            total = int(conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0])
            if total > max_entries:
                victims = conn.execute(
                    "SELECT cache_key, size_bytes FROM stage_cache"
                    " ORDER BY COALESCE(last_hit_at, created_at) ASC, created_at ASC, cache_key ASC"
                    " LIMIT ?",
                    (total - max_entries,),
                ).fetchall()
                for row in victims:
                    _delete_cache_row(conn, str(row["cache_key"]))
                    record_cache_event(
                        conn, event="evict", reason="max_entries", stage="",
                        cache_key=str(row["cache_key"]), size_bytes=int(row["size_bytes"] or 0),
                        now=now, commit=False, settings=settings,
                    )
                    removed += 1
        # 3) byte cap
        if max_bytes > 0:
            row = conn.execute("SELECT COALESCE(SUM(size_bytes),0) FROM stage_cache").fetchone()
            total_bytes = int(row[0]) if row else 0
            if total_bytes > max_bytes:
                over = total_bytes - max_bytes
                victims = conn.execute(
                    "SELECT cache_key, size_bytes FROM stage_cache"
                    " ORDER BY COALESCE(last_hit_at, created_at) ASC, created_at ASC, cache_key ASC"
                ).fetchall()
                freed = 0
                for victim in victims:
                    if freed >= over:
                        break
                    _delete_cache_row(conn, str(victim["cache_key"]))
                    record_cache_event(
                        conn, event="evict", reason="max_bytes", stage="",
                        cache_key=str(victim["cache_key"]),
                        size_bytes=int(victim["size_bytes"] or 0),
                        now=now, commit=False, settings=settings,
                    )
                    freed += int(victim["size_bytes"] or 0)
                    removed += 1
        if commit and removed:
            conn.commit()
    except sqlite3.Error:
        LOG.debug("stage_cache 容量清理失败（忽略）", exc_info=False)
    return removed


def prune_stage_cache(
    conn: sqlite3.Connection,
    *,
    settings: Any = None,
    now: Any = None,
    commit: bool = True,
    event_retention_days: int | None = None,
) -> dict[str, int]:
    """Evict expired/oversized rows and old metrics events (maintenance)."""
    removed = _enforce_capacity(conn, settings=settings, now=now, commit=False)
    days = event_retention_days
    if days is None and settings is not None:
        days = _settings_int(settings, "stage_cache_event_retention_days", 30)
    events_removed = 0
    query_entries_removed = 0
    if days is not None and int(days) > 0:
        try:
            cutoff = _iso(_now_dt(now) - dt.timedelta(days=int(days)))
            events_removed = int(conn.execute("DELETE FROM stage_cache_events WHERE created_at < ?", (cutoff,)).rowcount)
        except sqlite3.Error:
            events_removed = 0
    try:
        # Expired query vectors are never served; prune bounds the shared table
        # even when no search traffic triggers lazy eviction.
        query_entries_removed = int(
            conn.execute(
                "DELETE FROM query_embedding_cache WHERE expires_at <= ?",
                (_iso(_now_dt(now)),),
            ).rowcount
        )
    except sqlite3.Error:
        query_entries_removed = 0
    try:
        if commit:
            conn.commit()
    except sqlite3.Error:
        pass
    return {
        "entries_removed": removed,
        "events_removed": events_removed,
        "query_embedding_entries_removed": query_entries_removed,
    }


def enforce_cache_capacity(
    conn: sqlite3.Connection,
    *,
    settings: Any = None,
    now: Any = None,
    commit: bool = True,
) -> int:
    """Public best-effort TTL/LRU capacity enforcement (used after batch writes)."""
    return _enforce_capacity(conn, settings=settings, now=now, commit=commit)


# --- per-article revoke / privacy deletion


def delete_article_cache(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    reason: str = "article_delete",
    settings: Any = None,
    now: Any = None,
    commit: bool = True,
) -> dict[str, int]:
    """Unlink/delete cache entries for one article.

    Entries shared with other articles are kept (only the link is removed);
    entries exclusively associated with this article are deleted.
    """
    result = {"unlinked": 0, "deleted": 0}
    try:
        keys = [
            str(r["cache_key"])
            for r in conn.execute(
                "SELECT cache_key FROM stage_cache_articles WHERE namespace = ? AND article_id = ?",
                (str(namespace or "news"), str(article_id)),
            ).fetchall()
        ]
        if not keys:
            return result
        result["unlinked"] = int(conn.execute(
            "DELETE FROM stage_cache_articles WHERE namespace = ? AND article_id = ?",
            (str(namespace or "news"), str(article_id)),
        ).rowcount)
        for key in keys:
            remaining = conn.execute(
                "SELECT 1 FROM stage_cache_articles WHERE cache_key = ? LIMIT 1", (key,)
            ).fetchone()
            if remaining is None:
                cur = conn.execute("DELETE FROM stage_cache WHERE cache_key = ?", (key,))
                if cur.rowcount:
                    result["deleted"] += 1
                record_cache_event(
                    conn, event="invalidate", reason=reason, cache_key=key,
                    now=now, commit=False, settings=settings,
                )
        if commit:
            conn.commit()
    except sqlite3.Error as exc:
        LOG.debug("删除文章阶段缓存失败: %s", type(exc).__name__)
        try:
            if commit and conn.in_transaction:
                conn.rollback()
        except sqlite3.Error:
            pass
    return result


revoke_article_cache = delete_article_cache


def purge_stage_cache(
    conn: sqlite3.Connection,
    *,
    namespace: str | None = None,
    article_id: str | None = None,
    reason: str = "privacy_purge",
    settings: Any = None,
    now: Any = None,
    commit: bool = True,
) -> int:
    """Privacy purge: delete matching cache rows (including shared links)."""
    deleted = 0
    try:
        if article_id is not None:
            keys = [
                str(r["cache_key"])
                for r in conn.execute(
                    "SELECT cache_key FROM stage_cache_articles WHERE namespace = ? AND article_id = ?",
                    (str(namespace or "news"), str(article_id)),
                ).fetchall()
            ]
            for key in keys:
                _delete_cache_row(conn, key)
                deleted += 1
                record_cache_event(
                    conn, event="invalidate", reason=reason, cache_key=key,
                    now=now, commit=False, settings=settings,
                )
            conn.execute(
                "DELETE FROM stage_cache_articles WHERE namespace = ? AND article_id = ?",
                (str(namespace or "news"), str(article_id)),
            )
        elif namespace is not None:
            # Privacy hook: remove shared query vectors/events for this namespace too.
            try:
                from app import query_cache

                query_cache.purge_query_cache(
                    conn=conn, namespace=str(namespace), reason=reason, reset_process=True
                )
            except Exception:
                LOG.debug("清理 query embedding 隐私缓存失败（忽略）", exc_info=False)
            keys_ns = [
                str(r["cache_key"])
                for r in conn.execute(
                    "SELECT DISTINCT cache_key FROM stage_cache_articles WHERE namespace = ?",
                    (str(namespace),),
                ).fetchall()
            ]
            conn.execute(
                "DELETE FROM stage_cache_articles WHERE namespace = ?", (str(namespace),)
            )
            for key in keys_ns:
                remaining = conn.execute(
                    "SELECT 1 FROM stage_cache_articles WHERE cache_key = ? LIMIT 1", (key,)
                ).fetchone()
                if remaining is not None:
                    continue
                cur = conn.execute("DELETE FROM stage_cache WHERE cache_key = ?", (key,))
                deleted += int(cur.rowcount)
                record_cache_event(
                    conn, event="invalidate", reason=reason, cache_key=key,
                    now=now, commit=False, settings=settings,
                )
            # Entries carrying this namespace but no association at all.
            try:
                orphan = conn.execute(
                    "SELECT cache_key FROM stage_cache WHERE namespace = ?"
                    " AND NOT EXISTS (SELECT 1 FROM stage_cache_articles a"
                    " WHERE a.cache_key = stage_cache.cache_key)",
                    (str(namespace),),
                ).fetchall()
                for r in orphan:
                    cur = conn.execute("DELETE FROM stage_cache WHERE cache_key = ?", (str(r["cache_key"]),))
                    deleted += int(cur.rowcount)
            except sqlite3.Error:
                pass
        else:
            count = int(conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0])
            conn.execute("DELETE FROM stage_cache_articles")
            conn.execute("DELETE FROM stage_cache")
            deleted = count
            record_cache_event(
                conn, event="invalidate", reason=reason, now=now, commit=False, settings=settings
            )
        if commit:
            conn.commit()
    except sqlite3.Error as exc:
        LOG.debug("清理阶段缓存失败: %s", type(exc).__name__)
        try:
            if commit and conn.in_transaction:
                conn.rollback()
        except sqlite3.Error:
            pass
        return 0
    return deleted


def clear_stage_cache(conn: sqlite3.Connection, *, reason: str = "manual_clear", commit: bool = True) -> int:
    return purge_stage_cache(conn, reason=reason, commit=commit)


# --- stats / report }---------


def _percentile(values: Sequence[int | float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    pos = (len(ordered) - 1) * pct
    lower = int(pos)
    upper = min(len(ordered) - 1, lower + 1)
    if lower == upper:
        return round(ordered[lower], 2)
    return round(ordered[lower] + (ordered[upper] - ordered[lower]) * (pos - lower), 2)


def cache_stats(
    conn: sqlite3.Connection,
    *,
    settings: Any = None,
    now: Any = None,
    hours: int | None = 24,
    query_cache_stats: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Aggregate cache hit rate/latency/storage/invalidation reasons safely."""
    current = _now_dt(now)
    since = _iso(current - dt.timedelta(hours=int(hours))) if hours and int(hours) > 0 else ""
    out: dict[str, Any] = {
        "window": {"hours": hours, "since": since or None, "until": _iso(current)},
        "entries": {
            "total": 0, "active": 0, "expired": 0,
            "size_bytes": 0, "avg_size_bytes": 0, "max_size_bytes": 0,
            "hits_total": 0, "by_stage": {},
        },
        "events": {
            "total": 0, "hit_rate": 0.0, "by_event": {}, "by_reason": {},
            "hit_latency_ms": {"count": 0, "mean": None, "p50": None, "p95": None, "max": None},
            "invalidation_reasons": {}, "corrupt": 0, "schema_invalid": 0,
            "fallback": 0, "evicted": 0, "expired": 0,
        },
        "storage": {
            "stage_cache_bytes": 0,
            "db_page_count": 0,
            "db_page_size": 0,
            "db_size_bytes": 0,
        },
        "query_embedding": dict(query_cache_stats) if query_cache_stats else None,
        "near_duplicates": {"total": 0, "exact_matches": 0, "near_matches": 0, "min_distance": None, "max_distance": None},
        "savings": {
            "avoided_provider_attempts": 0,
            "avoided_provider_attempts_estimated": 0,
            "estimated_avoided_tokens": 0,
            "by_stage": {},
            "estimate_basis": (
                "1 avoided provider attempt per primary LLM stage cache hit; "
                "tokens estimated from budgeted title+body chars/2 (not provider usage)"
            ),
            "source_scope": (
                "stage worker cache hit events only; legacy pipeline does not use "
                "the stage cache, historical events remain in window"
            ),
        },
    }
    try:
        rows = conn.execute(
            "SELECT cache_key, stage, size_bytes, hit_count, expires_at FROM stage_cache"
        ).fetchall()
        active = 0
        expired = 0
        total_size = 0
        max_size = 0
        total_hits = 0
        by_stage: Counter[str] = Counter()
        stage_rows = []
        for row in rows:
            size = int(row["size_bytes"] or 0)
            total_size += size
            max_size = max(max_size, size)
            total_hits += int(row["hit_count"] or 0)
            exp = _parse_iso(row["expires_at"])
            if exp is not None and exp <= current:
                expired += 1
            else:
                active += 1
                by_stage[str(row["stage"] or "")] += 1
            stage_rows.append(row)
        total_entries = len(stage_rows)
        out["entries"] = {
            "total": total_entries,
            "active": active,
            "expired": expired,
            "size_bytes": total_size,
            "avg_size_bytes": int(total_size / total_entries) if total_entries else 0,
            "max_size_bytes": max_size,
            "hits_total": total_hits,
            "by_stage": dict(sorted(by_stage.items())),
        }
        out["storage"]["stage_cache_bytes"] = total_size
    except sqlite3.Error:
        pass
    try:
        page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
        page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
        out["storage"].update({
            "db_page_count": page_count,
            "db_page_size": page_size,
            "db_size_bytes": page_count * page_size,
        })
    except (sqlite3.Error, TypeError, ValueError):
        pass
    try:
        try:
            event_sql = (
                "SELECT event, reason, stage, duration_ms, size_bytes, worker_id,"
                " avoided_attempts, avoided_tokens FROM stage_cache_events"
                " WHERE kind <> 'query_embedding'"
                + (" AND created_at >= ?" if since else "")
            )
            event_rows = conn.execute(event_sql, ((since,) if since else ())).fetchall()
        except sqlite3.Error:
            # Pre-WP5 database (read-only report without migration): keep old metrics.
            event_sql = (
                "SELECT event, reason, stage, duration_ms, size_bytes FROM stage_cache_events"
                + (" WHERE created_at >= ?" if since else "")
            )
            event_rows = conn.execute(event_sql, ((since,) if since else ())).fetchall()
        by_event: Counter[str] = Counter()
        by_reason: Counter[str] = Counter()
        invalid_reasons: Counter[str] = Counter()
        latencies: list[int] = []
        hit_count = miss_count = corrupt = schema_invalid = fallback = evicted = expired_count = 0
        hit_by_stage: Counter[str] = Counter()
        saved_attempts = 0
        saved_tokens = 0
        savings_by_stage: dict[str, dict[str, int]] = {}
        for row in event_rows:
            event = str(row["event"] or "")
            reason = str(row["reason"] or "")
            by_event[event] += 1
            if event == "hit":
                hit_count += 1
                latencies.append(int(row["duration_ms"] or 0))
                hit_stage = str(row["stage"] or "")
                hit_by_stage[hit_stage] += 1
                row_keys = row.keys() if hasattr(row, "keys") else []
                avoided_a = int(row["avoided_attempts"] or 0) if "avoided_attempts" in row_keys else 0
                avoided_t = int(row["avoided_tokens"] or 0) if "avoided_tokens" in row_keys else 0
                if avoided_a or avoided_t:
                    saved_attempts += avoided_a
                    saved_tokens += avoided_t
                    bucket = savings_by_stage.setdefault(
                        hit_stage or "unknown",
                        {
                            "hits": 0,
                            "avoided_provider_attempts": 0,
                            "avoided_provider_attempts_estimated": 0,
                            "estimated_avoided_tokens": 0,
                        },
                    )
                    bucket["hits"] += 1
                    bucket["avoided_provider_attempts"] += avoided_a
                    bucket["avoided_provider_attempts_estimated"] += avoided_a
                    bucket["estimated_avoided_tokens"] += avoided_t
            elif event == "miss":
                miss_count += 1
            elif event == "corrupt":
                corrupt += 1
            elif event == "schema_invalid":
                schema_invalid += 1
            elif event == "fallback":
                fallback += 1
            elif event == "evict":
                evicted += 1
            elif event == "expired":
                expired_count += 1
            if event in ("invalidate", "expired", "evict", "corrupt", "fallback", "schema_invalid"):
                if reason:
                    invalid_reasons[f"{event}:{reason}"] += 1
            if reason:
                by_reason[reason] += 1
        total_events = len(event_rows)
        lookups = hit_count + miss_count
        latency_summary = {
            "count": len(latencies),
            "mean": round(sum(latencies) / len(latencies), 2) if latencies else None,
            "p50": _percentile(latencies, 0.50),
            "p95": _percentile(latencies, 0.95),
            "max": max(latencies) if latencies else None,
        }
        out["events"] = {
            "total": total_events,
            "hit_rate": round(hit_count / lookups, 4) if lookups else 0.0,
            "by_event": dict(by_event),
            "by_reason": dict(by_reason),
            "hit_by_stage": dict(sorted(hit_by_stage.items())),
            "hit_latency_ms": latency_summary,
            "invalidation_reasons": dict(invalid_reasons),
            "corrupt": corrupt,
            "schema_invalid": schema_invalid,
            "fallback": fallback,
            "evicted": evicted,
            "expired": expired_count,
        }
        out["savings"] = {
            "avoided_provider_attempts": saved_attempts,
            "avoided_provider_attempts_estimated": saved_attempts,
            "estimated_avoided_tokens": saved_tokens,
            "by_stage": dict(sorted(savings_by_stage.items())),
            "estimate_basis": (
                "1 avoided provider attempt per primary LLM stage cache hit; "
                "tokens estimated from budgeted title+body chars/2 (not provider usage)"
            ),
            "source_scope": (
                "stage worker cache hit events only; legacy pipeline does not use "
                "the stage cache, historical events remain in window"
            ),
        }
    except sqlite3.Error:
        pass
    if query_cache_stats is None:
        try:
            from app import query_cache

            out["query_embedding"] = query_cache.query_cache_stats(
                conn=conn, hours=int(hours) if hours else 0, now=current
            )
        except Exception:
            out["query_embedding"] = None
    try:
        from app import similarity

        out["near_duplicates"] = similarity.hint_stats(conn)
    except sqlite3.Error:
        pass
    return out
