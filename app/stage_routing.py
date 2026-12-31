"""WP6 stage-level engine routing and deterministic canary selection.

Each stage has an independent mode: legacy (default, existing behaviour), shadow
(existing primary path unchanged, rule candidate recorded to a redacted table) or
rules (explicitly run the existing deterministic rules as the primary engine).
Canary matching is deterministic per (stage, article_id) so retries/reanalysis keep
the same decision; source allowlist and percentage are validated in settings.
"""

from __future__ import annotations

import hashlib
import logging
import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

LOG = logging.getLogger("news_insight.stage_routing")

STAGES: tuple[str, ...] = ("classify", "relevance", "tags", "value")
MODES: tuple[str, ...] = ("legacy", "shadow", "rules")

# Rule versions are recorded alongside engine metadata / shadow rows so offline
# comparisons and stored results are traceable when rules change.
CATEGORY_RULE_VERSION = "category-rules-v1"
INDUSTRY_RULE_VERSION = "industry-rules-v1"
RELEVANCE_RULE_VERSION = "relevance-rules-v1"
TAGS_RULE_VERSION = "tags-rules-v1"
VALUE_RULE_VERSION = "value-rules-v1"


@dataclass(frozen=True)
class RouteDecision:
    """Effective routing decision for one stage on one article."""

    stage: str
    mode: str  # validated configured mode: legacy | shadow | rules
    primary: str  # primary engine path: legacy | rules
    shadow: bool  # whether rule candidates should be recorded
    canary_applied: bool
    reason: str


def _bucket(stage: str, article_id: str) -> float:
    """Deterministic bucket in [0, 100) for percentage canary selection."""
    digest = hashlib.sha256(f"wp6:{stage}:{article_id}".encode()).hexdigest()
    return int(digest[:8], 16) % 10000 / 100.0


def _stage_sources(settings: Any, stage: str) -> tuple[str, ...]:
    specific = getattr(settings, f"{stage}_canary_sources", ()) or ()
    if specific:
        return tuple(str(s) for s in specific)
    global_sources = getattr(settings, "stage_engine_canary_sources", ()) or ()
    return tuple(str(s) for s in global_sources)


def _stage_percent(settings: Any, stage: str) -> float:
    specific = getattr(settings, f"{stage}_canary_percent", None)
    if specific is not None:
        value = float(specific)
    else:
        global_percent = getattr(settings, "stage_engine_canary_percent", None)
        value = 100.0 if global_percent is None else float(global_percent)
    if not math.isfinite(value):
        return 0.0
    if value < 0 or value > 100:
        LOG.warning("%s canary percent out of range; treating as 0", stage)
        return 0.0
    return value


def canary_matches(
    settings: Any, stage: str, *, source: str = "", article_id: str = ""
) -> tuple[bool, str]:
    """Return (selected, reason) for a stage canary selection."""
    sources = _stage_sources(settings, stage)
    if any("\x00" in s for s in sources):
        return False, "invalid_canary_sources"
    if sources and str(source or "") not in sources:
        return False, "source_not_in_canary"
    percent = _stage_percent(settings, stage)
    if percent <= 0:
        return False, "percent_zero"
    if percent >= 100:
        return True, "canary_matched"
    if _bucket(stage, str(article_id or "")) < percent:
        return True, "canary_matched"
    return False, "percent_not_selected"


def resolve_stage_route(
    settings: Any, stage: str, *, source: str = "", article_id: str = ""
) -> RouteDecision:
    """Resolve the effective route for a stage; unsafe config falls back to legacy."""
    if stage not in STAGES:
        return RouteDecision(stage, "legacy", "legacy", False, False, "unknown_stage")
    mode = str(getattr(settings, f"{stage}_engine_mode", "legacy") or "legacy").lower()
    if mode not in MODES:
        LOG.warning("%s engine mode %r invalid; fallback legacy", stage, mode)
        return RouteDecision(stage, "legacy", "legacy", False, False, "invalid_mode_fallback")
    if mode == "legacy":
        return RouteDecision(stage, "legacy", "legacy", False, False, "legacy")
    selected, reason = canary_matches(
        settings, stage, source=source, article_id=article_id
    )
    if not selected:
        return RouteDecision(stage, mode, "legacy", False, False, reason)
    if mode == "rules":
        return RouteDecision(stage, "rules", "rules", False, True, "canary_matched")
    return RouteDecision(stage, "shadow", "legacy", True, True, "canary_matched")


def rule_version_for(stage: str, dimension: str = "") -> str:
    if stage == "classify":
        return INDUSTRY_RULE_VERSION if dimension == "industry" else CATEGORY_RULE_VERSION
    return {
        "relevance": RELEVANCE_RULE_VERSION,
        "tags": TAGS_RULE_VERSION,
        "value": VALUE_RULE_VERSION,
    }.get(stage, "")


def build_stage_metadata(
    *,
    stage: str,
    engine: str,
    confidence: float | None,
    fallback_reason: str = "",
    model_version: str = "",
    prompt_version: str = "",
    rule_version: str = "",
    dimension: str = "",
    route: RouteDecision | None = None,
    cache_hit: bool = False,
) -> dict[str, Any]:
    """Sanitized traceability metadata recorded in analyzed_articles.engine_metadata_json."""
    item: dict[str, Any] = {
        "stage": stage,
        "engine": str(engine or ""),
        "model_version": str(model_version or "") if engine == "llm" else "",
        "rule_version": str(rule_version or ""),
        "prompt_version": str(prompt_version or "") if engine == "llm" else "",
        "confidence": (round(float(confidence), 4) if confidence is not None else None),
        "fallback_reason": str(fallback_reason or ""),
        "cache_hit": bool(cache_hit),
    }
    if dimension:
        item["dimension"] = dimension
    if route is not None:
        item["mode"] = route.mode
        item["canary_applied"] = route.canary_applied
    return item


def build_engine_metadata(
    stage_items: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """Build engine metadata for one stage; classify carries category/industry."""
    return {str(k): dict(v) for k, v in stage_items.items() if v}


def legacy_fallback_reason(settings: Any, llm: Any, *, primary_rules: bool) -> str:
    """Classify why the deterministic fallback path was taken (no secrets/text)."""
    if primary_rules:
        return "rules_mode"
    if bool(getattr(settings, "llm_kill_switch", False)):
        return "kill_switch"
    try:
        available = bool(getattr(llm, "available", False))
    except Exception:
        available = False
    return "llm_error" if available else "llm_unavailable"


def build_projection_metadata(
    rows_by_stage: Mapping[str, Any],
    results: Mapping[str, Any],
) -> dict[str, Any]:
    """Reconstruct engine metadata from WP4 stage rows/results for projection.

    Per-dimension engines/rules come only from that dimension's result fields;
    cache hit rows keep the underlying engine/model/prompt/version/confidence and
    mark cache_hit separately instead of overwriting engine with 'cache'.
    """
    out: dict[str, Any] = {}

    def _row(stage: str) -> Mapping[str, Any]:
        row: Any = rows_by_stage.get(stage)
        if row is None:
            return {}
        try:
            return dict(row)
        except Exception:
            return {}

    classify_row = _row("classify")
    classify_res = results.get("classify") or {}
    classify_cache = str(classify_row.get("engine") or "") == "cache"
    if classify_row or classify_res:
        dims: dict[str, Any] = {}
        for dim, id_key, conf_key, engine_key in (
            ("category", "category", "category_confidence", "category_engine"),
            ("industry", "industry", "industry_confidence", "industry_engine"),
        ):
            engine = str(classify_res.get(engine_key) or "").strip()
            label = str(classify_res.get(id_key) or "")
            if not label and not engine:
                continue
            if not engine:
                continue
            dim_conf = classify_res.get(conf_key)
            fallback = str(classify_row.get("fallback_reason") or "") if engine != "llm" else ""
            dims[dim] = build_stage_metadata(
                stage="classify", engine=engine,
                confidence=float(dim_conf) if isinstance(dim_conf, (int, float)) else None,
                fallback_reason=fallback,
                model_version=str(classify_row.get("model") or "") if engine == "llm" else "",
                prompt_version=(
                    str(classify_row.get("prompt_version") or "") if engine == "llm" else ""
                ),
                rule_version=rule_version_for("classify", dim) if engine == "rules" else "",
                dimension=dim,
                cache_hit=classify_cache,
            )
        if dims:
            out["classify"] = dims
    for stage, engine_key, score_key in (
        ("relevance", "relevance_engine", "relevance_score"),
        ("tags", "tag_engine", None),
        ("value", "value_engine", "value_score"),
    ):
        row = _row(stage)
        res = results.get(stage) or {}
        if not row and not res:
            continue
        result_engine_key = "engine" if stage == "value" else engine_key
        engine = str(res.get(result_engine_key) or "").strip()
        if not engine:
            raw_row_engine = str(row.get("engine") or "").strip()
            engine = raw_row_engine if raw_row_engine not in ("", "cache") else ""
        if not engine and not res:
            continue
        cache_hit = str(row.get("engine") or "") == "cache"
        conf_val: Any = None
        if score_key and res.get(score_key) is not None:
            conf_val = res.get(score_key)
        elif stage == "tags" and isinstance(res.get("hits"), list):
            vals = [
                float(h.get("confidence") or 0) for h in res["hits"] if isinstance(h, dict)
            ]
            conf_val = max(vals) if vals else 0.0
        elif row.get("confidence") is not None:
            conf_val = row.get("confidence")
        fallback = str(row.get("fallback_reason") or "") if engine != "llm" else ""
        raw_rule = str(row.get("rule_version") or "")
        if engine == "rules":
            rule_ver = raw_rule or rule_version_for(stage)
        elif engine == "deterministic":
            rule_ver = raw_rule or rule_version_for(stage)
        else:
            rule_ver = ""
        out[stage] = build_stage_metadata(
            stage=stage, engine=engine,
            confidence=float(conf_val) if isinstance(conf_val, (int, float)) else None,
            fallback_reason=fallback,
            model_version=str(row.get("model") or "") if engine == "llm" else "",
            prompt_version=str(row.get("prompt_version") or "") if engine == "llm" else "",
            rule_version=rule_ver,
            cache_hit=cache_hit,
        )
    return out
