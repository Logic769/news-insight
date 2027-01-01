"""WP4 stage executors: run real business stages and return derived results only.

Each executor reuses the existing tagging/relevance/extraction/valuation helpers
and the WP2 LLMClient/telemetry stage scope. No prompts, raw body, or secrets are
written to analysis_stage_results; normalize/embedding store hashes/pointers.
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, cast

from app import db, input_budget, model_runtime, shadow_results, stage_routing, telemetry, valuation
from app.analysis_contract import canonical_json, sha256_prefixed
from app.extraction import EXTRACTION_PROMPT_VERSION, extract_article, load_schemas
from app.extractors.base import locate_span
from app.llm import LLMBudgetExceeded, LLMCircuitOpen, LLMError, LLMPauseError
from app.relevance import (
    RELEVANCE_PROMPT_VERSION,
    RelevanceHit,
    rule_relevance_hit,
    score_relevance,
)
from app.tagging import (
    CATEGORY_PROMPT_VERSION,
    CLASSIFY_PROMPT_VERSION,
    FALLBACK_CATEGORY,
    INDUSTRY_PROMPT_VERSION,
    TAGGING_PROMPT_VERSION,
    CategoryHit,
    IndustryHit,
    TagHit,
    classify_article,
    classify_article_and_industry,
    classify_industry,
    load_categories,
    load_industries,
    load_vocab,
    tag_article,
    tag_with_rules,
    tags_for_category,
    tags_for_unclassified,
)


@dataclass(frozen=True)
class ArticleInput:
    namespace: str
    article_id: str
    content_hash: str
    hash_version: str
    source: str
    url: str
    title: str
    body: str
    body_html: str | None
    published_at: str | None
    published_at_utc: str | None
    timezone: str
    content_length: int
    source_updated_at: str | None


@dataclass
class StageExecutionResult:
    result: dict[str, Any] | None
    engine: str = ""
    model: str = ""
    prompt_version: str = ""
    degraded: bool = False
    fallback_reason: str = ""
    duration_ms: int = 0
    provider_attempts: int = 0
    status: str = "succeeded"
    embedding: dict[str, Any] | None = None
    extra: dict[str, Any] = field(default_factory=dict)


class StageExecutionError(RuntimeError):
    def __init__(
        self,
        category: str,
        summary: str = "",
        *,
        retryable: bool = True,
        retry_after_seconds: float | None = None,
        provider_attempts: int = 0,
        duration_ms: int = 0,
        degraded: bool = False,
        fallback_reason: str = "",
    ) -> None:
        super().__init__(summary or category)
        self.category = category
        self.summary = summary or category
        self.retryable = retryable
        self.retry_after_seconds = retry_after_seconds
        self.provider_attempts = provider_attempts
        self.duration_ms = duration_ms
        self.degraded = degraded
        self.fallback_reason = fallback_reason


def load_article_input(conn: sqlite3.Connection, row: dict[str, Any]) -> ArticleInput | None:
    raw = conn.execute(
        "SELECT * FROM analysis_article_inputs WHERE namespace=? AND article_id=?"
        " AND content_hash=? AND hash_version=?",
        (row["namespace"], row["article_id"], row["content_hash"], row["hash_version"]),
    ).fetchone()
    if raw is None:
        return None
    item = dict(raw)
    return ArticleInput(
        namespace=str(item["namespace"]),
        article_id=str(item["article_id"]),
        content_hash=str(item["content_hash"]),
        hash_version=str(item["hash_version"]),
        source=str(item.get("source") or ""),
        url=str(item.get("url") or ""),
        title=str(item.get("title") or ""),
        body=str(item.get("body") or ""),
        body_html=item.get("body_html"),
        published_at=item.get("published_at"),
        published_at_utc=item.get("published_at_utc"),
        timezone=str(item.get("timezone") or ""),
        content_length=int(item.get("content_length") or 0),
        source_updated_at=item.get("source_updated_at"),
    )


def _classify_prompt_version(categories: list[Any], industries: list[Any]) -> str:
    if categories and industries:
        return CLASSIFY_PROMPT_VERSION
    if categories:
        return CATEGORY_PROMPT_VERSION
    if industries:
        return INDUSTRY_PROMPT_VERSION
    return ""


def _llm_degraded(stage: str, engine: str) -> bool:
    if stage not in ("classify", "relevance", "tags", "extract", "value"):
        return False
    return engine in ("rules", "deterministic", "local")


def _exception_category(
    exc: BaseException, state: telemetry.StageState, settings: Any, llm: Any
) -> StageExecutionError:
    if isinstance(exc, StageExecutionError):
        exc.provider_attempts = max(exc.provider_attempts, int(state.attempts or 0))
        exc.duration_ms = max(exc.duration_ms, int(state.duration_ms or 0))
        return exc
    retry_after = getattr(exc, "retry_after", None)
    duration = int(state.duration_ms or 0)
    attempts = int(state.attempts or 0)
    if isinstance(exc, LLMBudgetExceeded) or getattr(exc, "status", "") == "budget_rejected":
        return StageExecutionError(
            "budget", "LLM budget blocked", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    if isinstance(exc, LLMCircuitOpen) or getattr(exc, "status", "") == "circuit_open":
        return StageExecutionError(
            "circuit_open", "LLM circuit open", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    if isinstance(exc, LLMError):
        status = str(getattr(exc, "status", "") or "")
        if status == "kill_switch":
            return StageExecutionError(
                "kill_switch", "LLM kill switch", retryable=True, provider_attempts=attempts,
                duration_ms=duration,
            )
        if status in ("429",) or getattr(exc, "http_status", None) == 429:
            return StageExecutionError(
                "rate_limit", "LLM rate limited", retryable=True,
                retry_after_seconds=retry_after, provider_attempts=attempts, duration_ms=duration,
            )
        if status == "timeout":
            return StageExecutionError(
                "timeout", "LLM timeout", retryable=True, retry_after_seconds=retry_after,
                provider_attempts=attempts, duration_ms=duration,
            )
        if status == "network_error":
            return StageExecutionError(
                "network", "LLM network error", retryable=True, provider_attempts=attempts,
                duration_ms=duration,
            )
        if status == "5xx":
            return StageExecutionError(
                "server_error", "LLM server error", retryable=True,
                retry_after_seconds=retry_after, provider_attempts=attempts,
                duration_ms=duration,
            )
        if status == "parse_failed":
            return StageExecutionError(
                "schema_invalid", "LLM response schema invalid", retryable=False,
                provider_attempts=attempts, duration_ms=duration,
            )
        if status == "client_error":
            http_status = getattr(exc, "http_status", None)
            category = "auth_config" if http_status in (401, 403) else "invalid_request"
            return StageExecutionError(
                category, f"LLM HTTP {http_status or 0}", retryable=False,
                provider_attempts=attempts, duration_ms=duration,
            )
        return StageExecutionError(
            "internal", f"LLM {status or 'error'}", retryable=True,
            provider_attempts=attempts, duration_ms=duration,
        )
    if isinstance(exc, LLMPauseError):
        return StageExecutionError(
            "budget", "LLM paused", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    if isinstance(exc, LookupError):
        return StageExecutionError(
            "input_missing", str(exc)[:200] or "input_missing", retryable=True,
            provider_attempts=attempts, duration_ms=duration,
        )
    return StageExecutionError(
        "internal", type(exc).__name__, retryable=True, provider_attempts=attempts,
        duration_ms=duration,
    )


def _provider_failure_from_state(
    state: telemetry.StageState, settings: Any, llm: Any
) -> StageExecutionError | None:
    """Business helpers degrade to rules on LLMError; surface transient/schema failures.

    Budget/circuit/kill-switch pause control flow propagates as LLMPauseError and is
    handled in the caller. Unavailable LLM (no key / demo / kill switch) remains an
    explicit degraded rule result, never labelled llm.
    """
    if state.engine == "llm":
        return None
    if bool(getattr(settings, "llm_kill_switch", False)):
        return None
    try:
        available = bool(getattr(llm, "available", False))
    except Exception:
        available = False
    if not available:
        return None
    status = str(state.last_status or "")
    attempts = int(state.attempts or 0)
    duration = int(state.duration_ms or 0)
    retry_after = state.retry_after
    if status == "429":
        return StageExecutionError(
            "rate_limit", "LLM rate limited", retryable=True,
            retry_after_seconds=retry_after, provider_attempts=attempts, duration_ms=duration,
        )
    if status == "timeout":
        return StageExecutionError(
            "timeout", "LLM timeout", retryable=True, retry_after_seconds=retry_after,
            provider_attempts=attempts, duration_ms=duration,
        )
    if status == "network_error":
        return StageExecutionError(
            "network", "LLM network error", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    if status == "5xx":
        return StageExecutionError(
            "server_error", "LLM server error", retryable=True,
            retry_after_seconds=retry_after, provider_attempts=attempts,
            duration_ms=duration,
        )
    if status == "parse_failed":
        return StageExecutionError(
            "schema_invalid", "LLM response schema invalid", retryable=False,
            provider_attempts=attempts, duration_ms=duration,
        )
    if status == "client_error":
        category = "auth_config" if state.last_http_status in (401, 403) else "invalid_request"
        return StageExecutionError(
            category, f"LLM HTTP {state.last_http_status or 0}", retryable=False,
            provider_attempts=attempts, duration_ms=duration,
        )
    if status == "budget_rejected":
        return StageExecutionError(
            "budget", "LLM budget blocked", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    if status == "circuit_open":
        return StageExecutionError(
            "circuit_open", "LLM circuit open", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    if status == "success" and attempts > 0:
        return StageExecutionError(
            "schema_invalid", "LLM output schema invalid", retryable=False,
            provider_attempts=attempts, duration_ms=duration,
        )
    if status not in ("", "kill_switch", "local_inference", "skipped") and attempts > 0:
        return StageExecutionError(
            "internal", f"LLM {status}", retryable=True, provider_attempts=attempts,
            duration_ms=duration,
        )
    return None


def _run_llm_call(
    stage: str,
    prompt_version: str,
    settings: Any,
    llm: Any,
    call: Any,
    *,
    finish: Any,
    finish_fallback_reason: str = "",
) -> tuple[Any, telemetry.StageState]:
    state: telemetry.StageState | None = None
    pending: BaseException | None = None
    outcome: Any = None
    try:
        with telemetry.stage_scope(stage, prompt_version=prompt_version, settings=settings) as state:
            outcome = call()
            finished = finish(outcome)
            if isinstance(finished, tuple) and len(finished) == 2:
                engine = str(finished[0] or "")
                reasons = finished[1]
                state.finish(engine, fallback_reason=reasons)
            else:
                engine = str(finished or "")
                state.finish(engine, fallback_reason=finish_fallback_reason or None)
    except Exception as exc:
        pending = exc
    assert state is not None
    if pending is not None:
        raise _exception_category(pending, state, settings, llm) from pending
    failure = _provider_failure_from_state(state, settings, llm)
    if failure is not None:
        raise failure
    return outcome, state


def _stage_normalize(settings: Any, inp: ArticleInput) -> StageExecutionResult:
    body = inp.body or ""
    with telemetry.stage_scope("normalize", prompt_version="normalize-v1", settings=settings) as state:
        result = {
            "source": inp.source,
            "published_at": inp.published_at,
            "published_at_utc": inp.published_at_utc,
            "title_hash": sha256_prefixed(canonical_json({"title": inp.title})),
            "body_hash": sha256_prefixed(canonical_json({"body": body})),
            "body_length": len(body),
        }
        state.finish("deterministic", status="success")
        state.fallback_reason = ""
    return StageExecutionResult(
        result=result, engine="deterministic", model="", prompt_version="normalize-v1",
        degraded=False, fallback_reason="",
        duration_ms=int(state.duration_ms or 0),
    )


def _stage_classify(settings: Any, llm: Any, inp: ArticleInput) -> StageExecutionResult:
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    prompt_version = _classify_prompt_version(categories, industries)
    route = stage_routing.resolve_stage_route(
        settings, "classify", source=inp.source, article_id=inp.article_id
    )
    engine_mode = "rules" if route.primary == "rules" else None

    def call() -> dict[str, Any]:
        hit = None
        industry_hit = None
        if categories and industries:
            classification = classify_article_and_industry(
                settings, llm, categories, industries, inp.title, inp.body,
                engine_mode=engine_mode,
            )
            hit = classification.category
            industry_hit = classification.industry
        elif categories:
            hit = classify_article(
                settings, llm, categories, inp.title, inp.body, engine_mode=engine_mode
            )
        elif industries:
            industry_hit = classify_industry(
                settings, llm, industries, inp.title, inp.body, engine_mode=engine_mode
            )
        engines = [
            str(getattr(item, "engine", "") or "")
            for item in (hit, industry_hit)
            if item is not None
        ]
        engine = "llm" if "llm" in engines else ("rules" if "rules" in engines else "none")
        cat_id = hit.category_id if hit is not None else ""
        ind_id = industry_hit.industry_id if industry_hit is not None else ""
        payload = {
            "category": cat_id,
            "category_confidence": hit.confidence if hit is not None and cat_id else None,
            "category_engine": hit.engine if hit is not None else "",
            "industry": ind_id,
            "industry_confidence": (
                industry_hit.confidence if industry_hit is not None and ind_id else None
            ),
            "industry_engine": industry_hit.engine if industry_hit is not None else "",
            "_stage_engine": engine,
        }
        return payload

    def finish(payload: dict[str, Any]) -> str:
        engine = str(payload.pop("_stage_engine", "none"))
        if route.primary == "rules" and engine == "rules":
            return (engine, "rules_mode")  # type: ignore[return-value]
        return engine

    payload, state = _run_llm_call(
        "classify", prompt_version, settings, llm, call, finish=finish
    )
    engine = state.engine
    degraded = _llm_degraded("classify", engine)
    extra: dict[str, Any] = {}
    dims: dict[str, Any] = {}
    for dim, id_key, conf_key, engine_key in (
        ("category", "category", "category_confidence", "category_engine"),
        ("industry", "industry", "industry_confidence", "industry_engine"),
    ):
        dim_engine = str(payload.get(engine_key) or "")
        label = str(payload.get(id_key) or "")
        if not label and not dim_engine:
            continue
        conf = payload.get(conf_key)
        fallback = state.fallback_reason if dim_engine in ("rules", "none") else ""
        dims[dim] = stage_routing.build_stage_metadata(
            stage="classify",
            engine=dim_engine,
            confidence=float(conf) if isinstance(conf, (int, float)) else None,
            fallback_reason=fallback,
            model_version=str(getattr(settings, "llm_model", "") or ""),
            prompt_version=prompt_version,
            rule_version=(
                stage_routing.rule_version_for("classify", dim)
                if dim_engine == "rules"
                else ""
            ),
            dimension=dim,
            route=route,
        )
    if dims:
        extra["engine_metadata"] = dims
    conf_values = [
        float(payload[key])
        for key in ("category_confidence", "industry_confidence")
        if isinstance(payload.get(key), (int, float))
    ]
    extra["confidence"] = max(conf_values) if conf_values else None
    extra["rule_version"] = (
        stage_routing.rule_version_for("classify", "category")
        if str(payload.get("category_engine") or "") == "rules"
        else (
            stage_routing.rule_version_for("classify", "industry")
            if str(payload.get("industry_engine") or "") == "rules"
            else ""
        )
    )
    if route.shadow:
        try:
            cand_cat = None
            cand_ind = None
            if categories and industries:
                candidate = classify_article_and_industry(
                    settings, llm, categories, industries, inp.title, inp.body,
                    engine_mode="rules",
                )
                cand_cat, cand_ind = candidate.category, candidate.industry
            elif categories:
                cand_cat = classify_article(
                    settings, llm, categories, inp.title, inp.body, engine_mode="rules"
                )
            elif industries:
                cand_ind = classify_industry(
                    settings, llm, industries, inp.title, inp.body, engine_mode="rules"
                )
            base_cat = (
                CategoryHit(
                    str(payload.get("category") or ""),
                    float(payload.get("category_confidence") or 0.0),
                    "",
                    str(payload.get("category_engine") or ""),
                )
                if payload.get("category") or payload.get("category_engine")
                else None
            )
            base_ind = (
                IndustryHit(
                    str(payload.get("industry") or ""),
                    float(payload.get("industry_confidence") or 0.0),
                    "",
                    str(payload.get("industry_engine") or ""),
                )
                if payload.get("industry") or payload.get("industry_engine")
                else None
            )
            extra["shadow_rows"] = shadow_results.build_classify_shadow_rows(
                namespace=inp.namespace,
                article_id=inp.article_id,
                source=inp.source,
                baseline_category=base_cat,
                baseline_industry=base_ind,
                candidate_category=cand_cat,
                candidate_industry=cand_ind,
                baseline_engine="",
                baseline_model=str(getattr(settings, "llm_model", "") or ""),
                baseline_prompt_version=prompt_version,
                baseline_rule_version="",
                baseline_fallback_reason=state.fallback_reason,
                ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
            )
        except Exception:
            extra["shadow_rows"] = []
    return StageExecutionResult(
        result=payload, engine=engine,
        model=str(getattr(settings, "llm_model", "")) if engine == "llm" else "",
        prompt_version=prompt_version, degraded=degraded,
        fallback_reason=state.fallback_reason if degraded else "",
        duration_ms=int(state.duration_ms or 0), provider_attempts=int(state.attempts or 0),
        extra=extra,
    )


def _stage_relevance(settings: Any, llm: Any, inp: ArticleInput, prior: dict[str, Any]) -> StageExecutionResult:
    classify = prior.get("classify") or {}
    category = str(classify.get("category") or "")
    confidence = classify.get("category_confidence")
    category_confidence = float(confidence) if isinstance(confidence, (int, float)) else None
    route = stage_routing.resolve_stage_route(
        settings, "relevance", source=inp.source, article_id=inp.article_id
    )

    def call() -> Any:
        return score_relevance(
            settings, llm, title=inp.title, body=inp.body,
            category=category, category_confidence=category_confidence,
            engine_mode="rules" if route.primary == "rules" else None,
        )

    def finish(value: Any) -> Any:
        engine = str(getattr(value, "engine", "") or "none")
        if route.primary == "rules" and engine == "rules":
            return (engine, "rules_mode")
        return engine

    hit, state = _run_llm_call(
        "relevance", RELEVANCE_PROMPT_VERSION, settings, llm, call,
        finish=finish,
    )
    result = {
        "relevance_score": float(hit.score),
        "relevance_engine": str(hit.engine),
        "relevance_reason": str(hit.reason),
    }
    engine = str(hit.engine)
    degraded = _llm_degraded("relevance", engine)
    extra: dict[str, Any] = {
        "confidence": float(hit.score),
        "rule_version": (
            stage_routing.rule_version_for("relevance") if engine == "rules" else ""
        ),
        "engine_metadata": stage_routing.build_stage_metadata(
            stage="relevance",
            engine=engine,
            confidence=float(hit.score),
            fallback_reason=state.fallback_reason if degraded else "",
            model_version=str(getattr(settings, "llm_model", "") or ""),
            prompt_version=RELEVANCE_PROMPT_VERSION,
            rule_version=(
                stage_routing.rule_version_for("relevance") if engine == "rules" else ""
            ),
            route=route,
        ),
    }
    if route.shadow:
        try:
            candidate = rule_relevance_hit(
                title=inp.title, body=inp.body,
                category=category, category_confidence=category_confidence,
            )
            row = shadow_results.build_relevance_shadow_row(
                namespace=inp.namespace,
                article_id=inp.article_id,
                source=inp.source,
                baseline=hit,
                candidate=candidate,
                baseline_model=str(getattr(settings, "llm_model", "") or ""),
                baseline_prompt_version=RELEVANCE_PROMPT_VERSION,
                baseline_fallback_reason=state.fallback_reason if degraded else "",
                ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
            )
            extra["shadow_rows"] = [row] if row is not None else []
        except Exception:
            extra["shadow_rows"] = []
    return StageExecutionResult(
        result=result, engine=engine,
        model=str(getattr(settings, "llm_model", "")) if engine == "llm" else "",
        prompt_version=RELEVANCE_PROMPT_VERSION, degraded=degraded,
        fallback_reason=state.fallback_reason if degraded else "",
        duration_ms=int(state.duration_ms or 0), provider_attempts=int(state.attempts or 0),
        extra=extra,
    )


def _stage_tags(settings: Any, llm: Any, inp: ArticleInput, prior: dict[str, Any]) -> StageExecutionResult:
    classify = prior.get("classify") or {}
    category = str(classify.get("category") or "")
    route = stage_routing.resolve_stage_route(
        settings, "tags", source=inp.source, article_id=inp.article_id
    )
    _, tags = load_vocab(settings.vocab_dir)
    _, categories = load_categories(settings.vocab_dir)
    scope: list[Any] = list(tags)
    other_fallback = False
    if categories and category:
        scope = tags_for_category(categories, tags, category)
        if category == FALLBACK_CATEGORY:
            other_fallback = True
        elif not scope:
            scope = []

    def call() -> tuple[list[Any], str, bool]:
        if categories and category and not scope:
            return [], "none", False
        hits, engine = tag_article(
            settings, llm, scope, inp.title, inp.body,
            engine_mode="rules" if route.primary == "rules" else None,
        )
        return hits, (engine or "none"), False

    def finish(outcome: tuple[list[Any], str, bool]) -> Any:
        _hits, engine, other = outcome
        if route.primary == "rules" and engine == "rules":
            return (engine, "rules_mode")
        return engine

    # Special-case other fallback outside the LLM result interval.
    if other_fallback:
        with telemetry.stage_scope(
            "tags", prompt_version=TAGGING_PROMPT_VERSION, settings=settings
        ) as state:
            tag_body_chars = input_budget.stage_char_limit("tags", settings) or settings.tag_body_chars
            tag_body = input_budget.body_for_stage(
                settings, "tags", inp.title, inp.body,
                body_html=inp.body_html, max_chars=tag_body_chars,
            )
            hits = tag_with_rules(
                tags_for_unclassified(tags), inp.title, tag_body,
                max_tags=settings.max_tags_per_article, body_chars=tag_body_chars,
            )
            engine = "rules" if hits else "none"
            state.finish(engine, fallback_reason="other_rule_fallback")
        result = {
            "hits": [
                {"tag": h.tag_id, "confidence": h.confidence,
                 "evidence": str(h.evidence or "")[:200], "engine": h.engine}
                for h in hits
            ],
            "tag_engine": engine if hits else "",
        }
        extra: dict[str, Any] = {
            "confidence": max((h.confidence for h in hits), default=0.0),
            "rule_version": stage_routing.rule_version_for("tags"),
            "engine_metadata": stage_routing.build_stage_metadata(
                stage="tags",
                engine="rules",
                confidence=max((h.confidence for h in hits), default=0.0),
                fallback_reason="other_rule_fallback",
                model_version="",
                prompt_version=TAGGING_PROMPT_VERSION,
                rule_version=stage_routing.rule_version_for("tags"),
                route=route,
            ),
        }
        if route.shadow:
            try:
                extra["shadow_rows"] = [
                    shadow_results.build_tags_shadow_row(
                        namespace=inp.namespace,
                        article_id=inp.article_id,
                        source=inp.source,
                        baseline_hits=hits,
                        candidate_hits=hits,
                        baseline_engine="rules",
                        baseline_model="",
                        baseline_prompt_version=TAGGING_PROMPT_VERSION,
                        baseline_fallback_reason="other_rule_fallback",
                        ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                    )
                ]
            except Exception:
                extra["shadow_rows"] = []
        return StageExecutionResult(
            result=result, engine=engine, prompt_version=TAGGING_PROMPT_VERSION,
            degraded=True, fallback_reason="other_rule_fallback",
            duration_ms=int(state.duration_ms or 0),
            extra=extra,
        )
    if categories and category and not scope:
        return StageExecutionResult(
            result={"hits": [], "tag_engine": ""}, engine="none",
            prompt_version=TAGGING_PROMPT_VERSION, degraded=False, fallback_reason="",
            extra={
                "engine_metadata": stage_routing.build_stage_metadata(
                    stage="tags",
                    engine="none",
                    confidence=None,
                    fallback_reason="empty_tag_scope",
                    model_version="",
                    prompt_version=TAGGING_PROMPT_VERSION,
                    rule_version="",
                    route=route,
                )
            },
        )

    outcome, state = _run_llm_call(
        "tags", TAGGING_PROMPT_VERSION, settings, llm, call, finish=finish
    )
    hits, engine, _other = outcome
    result = {
        "hits": [
            {"tag": h.tag_id, "confidence": h.confidence,
             "evidence": str(h.evidence or "")[:200], "engine": h.engine}
            for h in hits
        ],
        "tag_engine": engine if (engine != "none" or hits) else "",
    }
    degraded = _llm_degraded("tags", engine)
    extra = {
        "confidence": max((h.confidence for h in hits), default=0.0),
        "rule_version": (
            stage_routing.rule_version_for("tags") if engine == "rules" else ""
        ),
        "engine_metadata": stage_routing.build_stage_metadata(
            stage="tags",
            engine=engine,
            confidence=max((h.confidence for h in hits), default=0.0),
            fallback_reason=state.fallback_reason if degraded else "",
            model_version=str(getattr(settings, "llm_model", "") or ""),
            prompt_version=TAGGING_PROMPT_VERSION,
            rule_version=(
                stage_routing.rule_version_for("tags") if engine == "rules" else ""
            ),
            route=route,
        ),
    }
    if route.shadow:
        try:
            tag_body_chars = (
                input_budget.stage_char_limit("tags", settings) or settings.tag_body_chars
            )
            body_text = input_budget.body_for_stage(
                settings, "tags", inp.title, inp.body, max_chars=tag_body_chars
            )
            candidate_hits = tag_with_rules(
                scope,
                inp.title,
                body_text,
                max_tags=settings.max_tags_per_article,
                body_chars=tag_body_chars,
            )
            extra["shadow_rows"] = [
                shadow_results.build_tags_shadow_row(
                    namespace=inp.namespace,
                    article_id=inp.article_id,
                    source=inp.source,
                    baseline_hits=hits,
                    candidate_hits=candidate_hits,
                    baseline_engine=engine,
                    baseline_model=str(getattr(settings, "llm_model", "") or ""),
                    baseline_prompt_version=TAGGING_PROMPT_VERSION,
                    baseline_fallback_reason=state.fallback_reason if degraded else "",
                    ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                )
            ]
        except Exception:
            extra["shadow_rows"] = []
    return StageExecutionResult(
        result=result, engine=engine,
        model=str(getattr(settings, "llm_model", "")) if engine == "llm" else "",
        prompt_version=TAGGING_PROMPT_VERSION, degraded=degraded,
        fallback_reason=state.fallback_reason if degraded else "",
        duration_ms=int(state.duration_ms or 0), provider_attempts=int(state.attempts or 0),
        extra=extra,
    )


def _stage_extract(settings: Any, llm: Any, inp: ArticleInput, prior: dict[str, Any]) -> StageExecutionResult:
    classify = prior.get("classify") or {}
    category = str(classify.get("category") or "")
    tags_res = prior.get("tags") or {}
    hits_value = tags_res.get("hits")
    raw_hits: list[Any] = hits_value if isinstance(hits_value, list) else []
    tag_hits = [
        TagHit(
            tag_id=str(item.get("tag") or ""),
            confidence=float(item.get("confidence") or 0.0),
            evidence=str(item.get("evidence") or ""),
            engine=str(item.get("engine") or "rules"),
        )
        for item in raw_hits
        if isinstance(item, dict) and item.get("tag")
    ]
    schemas = load_schemas(settings.vocab_dir / "schemas")
    extract_input_holder: dict[str, Any] = {}

    def call() -> list[Any]:
        extract_limit = input_budget.effective_stage_chars("extract", settings) or int(
            getattr(settings, "extract_body_chars", 6000)
        )
        prepared = input_budget.prepare_extract_input(
            settings, title=inp.title, body=inp.body, body_html=inp.body_html,
        )
        extract_input_holder["input"] = prepared
        extract_body = prepared.text
        extract_settings = settings
        if extract_limit != int(getattr(settings, "extract_body_chars", extract_limit)):
            try:
                import dataclasses

                if dataclasses.is_dataclass(settings):
                    extract_settings = dataclasses.replace(
                        cast(Any, settings), extract_body_chars=extract_limit
                    )
            except Exception:
                extract_settings = settings
        return extract_article(
            extract_settings, llm, schemas, tag_hits, inp.title, extract_body,
            published_at_utc=inp.published_at_utc, published_at=inp.published_at,
            category=category,
        )

    def finish(items: list[Any]) -> str:
        return str(items[0].engine) if items else "none"

    items, state = _run_llm_call(
        "extract", EXTRACTION_PROMPT_VERSION, settings, llm, call, finish=finish
    )
    results = []
    prepared_input = extract_input_holder.get("input")

    def _map_evidence_span(field_obj: Any, raw_text: str) -> tuple[tuple[int, int] | None, str]:
        raw = str(raw_text or "")
        # First prefer locating the exact evidence text in the original body
        # (legacy, segmented and normalized text all keep the original body).
        if raw and inp.body:
            direct = locate_span(inp.body, raw)
            if direct is not None:
                return direct, "original"
        span = getattr(field_obj, "evidence_span", None)
        if span is not None and prepared_input is not None:
            try:
                mapped = prepared_input.map_span(int(span[0]), int(span[1]))
            except (TypeError, ValueError, IndexError):
                mapped = None
            if mapped is not None and inp.body:
                a, b = mapped
                if 0 <= a < b <= len(inp.body):
                    if not raw:
                        return (a, b), "original"
                    compact_raw = "".join(ch for ch in raw if not ch.isspace())
                    compact_slice = "".join(ch for ch in inp.body[a:b] if not ch.isspace())
                    if compact_raw and compact_raw in compact_slice:
                        return (a, b), "original"
        return None, "unavailable"

    for item in items:
        payload_fields = []
        for f in item.fields:
            raw_text_val = str(f.raw_text or "")[:500]
            orig_span, span_space = _map_evidence_span(f, raw_text_val)
            field_payload: dict[str, Any] = {
                "name": f.name,
                "value": f.value,
                "raw_text": raw_text_val,
                "confidence": f.confidence,
                "verified": bool(f.verified) and orig_span is not None,
                "evidence_span_space": span_space,
            }
            if orig_span is not None:
                # Original-character span for the evidence text so a cached
                # extraction can always be traced back to the original body.
                field_payload["evidence_span"] = {
                    "start": int(orig_span[0]), "end": int(orig_span[1])
                }
            payload_fields.append(field_payload)
        results.append(
            {
                "schema_id": item.schema_id,
                "engine": item.engine,
                "fields": payload_fields,
            }
        )
    extract_engine = str(results[0]["engine"]) if results else "none"
    degraded = any(
        str(r["engine"]) in ("rules", "deterministic", "local") for r in results
    )
    engine = extract_engine
    return StageExecutionResult(
        result={"results": results, "extract_engine": extract_engine},
        engine=engine,
        model=str(getattr(settings, "llm_model", "")) if engine == "llm" else "",
        prompt_version=EXTRACTION_PROMPT_VERSION, degraded=degraded,
        fallback_reason=state.fallback_reason if degraded else "",
        duration_ms=int(state.duration_ms or 0), provider_attempts=int(state.attempts or 0),
    )


def _stage_value(
    settings: Any, llm: Any, inp: ArticleInput, prior: dict[str, Any], runtime: Any | None
) -> StageExecutionResult:
    classify = prior.get("classify") or {}
    category = str(classify.get("category") or "")
    confidence = classify.get("category_confidence")
    category_confidence = float(confidence) if isinstance(confidence, (int, float)) else None
    route = stage_routing.resolve_stage_route(
        settings, "value", source=inp.source, article_id=inp.article_id
    )
    extract_res = prior.get("extract") or {}
    results_value = extract_res.get("results")
    raw_results: list[Any] = results_value if isinstance(results_value, list) else []
    flat_fields: dict[str, Any] = {}
    for item in raw_results:
        if not isinstance(item, dict):
            continue
        for fld in item.get("fields") or []:
            if not isinstance(fld, dict):
                continue
            if fld.get("value") not in (None, "", [], {}):
                flat_fields[str(fld.get("name"))] = fld.get("value")
    rubric: dict[str, Any] | None = None
    try:
        rubric = valuation.load_value_rubric(settings.vocab_dir)
    except Exception:
        rubric = None
    active_runtime = runtime if runtime is not None else model_runtime.get_active_runtime()

    def call() -> dict[str, Any]:
        return valuation.score_article_value(
            settings, llm, title=inp.title, body=inp.body, category=category,
            category_confidence=category_confidence, extractions=flat_fields,
            source=inp.source, published_at=inp.published_at, runtime=active_runtime,
            prototype_index=None, rubric=rubric,
            engine_mode="rules" if route.primary == "rules" else None,
        )

    def finish(payload: dict[str, Any]) -> Any:
        engine = str((payload or {}).get("engine") or "rules")
        if route.primary == "rules" and engine == "rules":
            return (engine, "rules_mode")
        return engine

    result, state = _run_llm_call(
        "value", valuation.PROMPT_VERSION, settings, llm, call, finish=finish
    )
    engine = str(result.get("engine") or "rules")
    degraded = _llm_degraded("value", engine)
    fallback_reason = ""
    if degraded:
        if engine == "deterministic":
            fallback_reason = "other_cap_short_circuit"
        else:
            fallback_reason = state.fallback_reason or "rules"
    extra: dict[str, Any] = {
        "confidence": result.get("value_score"),
        "rule_version": (
            stage_routing.rule_version_for("value")
            if engine in ("rules", "deterministic")
            else ""
        ),
        "engine_metadata": stage_routing.build_stage_metadata(
            stage="value",
            engine=engine,
            confidence=result.get("value_score"),
            fallback_reason=fallback_reason,
            model_version=str(result.get("model") or ""),
            prompt_version=str(result.get("prompt_version") or valuation.PROMPT_VERSION),
            rule_version=(
                stage_routing.rule_version_for("value")
                if engine in ("rules", "deterministic")
                else ""
            ),
            route=route,
        ),
    }
    if route.shadow and engine != "deterministic":
        try:
            candidate = valuation.score_article_value(
                settings, llm, title=inp.title, body=inp.body, category=category,
                category_confidence=category_confidence, extractions=flat_fields,
                source=inp.source, published_at=inp.published_at, runtime=active_runtime,
                prototype_index=None, rubric=rubric, engine_mode="rules",
            )
            row = shadow_results.build_value_shadow_row(
                namespace=inp.namespace,
                article_id=inp.article_id,
                source=inp.source,
                baseline=result,
                candidate=candidate,
                baseline_model=str(getattr(settings, "llm_model", "") or ""),
                baseline_prompt_version=valuation.PROMPT_VERSION,
                baseline_fallback_reason=fallback_reason,
                ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
            )
            extra["shadow_rows"] = [row] if row is not None else []
        except Exception:
            extra["shadow_rows"] = []
    return StageExecutionResult(
        result=result, engine=engine,
        model=str(result.get("model") or (settings.llm_model if engine == "llm" else "")),
        prompt_version=str(result.get("prompt_version") or valuation.PROMPT_VERSION),
        degraded=degraded, fallback_reason=fallback_reason,
        duration_ms=int(state.duration_ms or 0), provider_attempts=int(state.attempts or 0),
        extra=extra,
    )


def _stage_embedding(
    settings: Any,
    inp: ArticleInput,
    runtime: Any | None,
    existing_embedding: dict[str, Any] | None = None,
) -> StageExecutionResult:
    started = time.monotonic()
    model = str(getattr(settings, "local_embed_model", "") or "local")
    embed_chars = input_budget.effective_embed_chars(settings)
    text = db.article_embed_text(inp.title, inp.body, max_chars=embed_chars)
    text_hash = db.embedding_text_hash(text)
    content_hash, hash_version = db.embedding_source_signature(
        content_hash=inp.content_hash,
        hash_version=inp.hash_version,
        title=inp.title,
        body=inp.body,
    )
    preprocess_version = str(
        getattr(settings, "embedding_preprocess_version", db.EMBEDDING_PREPROCESS_VERSION)
        or db.EMBEDDING_PREPROCESS_VERSION
    )
    if existing_embedding and db.embedding_reusable(
        existing_embedding,
        model=model,
        text_hash=text_hash,
        content_hash=content_hash,
        hash_version=hash_version,
        preprocess_version=preprocess_version,
    ):
        vector_bytes = bytes(existing_embedding.get("vector") or b"")
        dim = int(existing_embedding.get("dim") or 0)
        if vector_bytes and dim > 0:
            with telemetry.stage_scope("embedding", prompt_version="", settings=settings) as state:
                state.finish("cache", status="success", fallback_reason="embedding_reuse")
            result = {
                "model": model, "dim": dim, "text_hash": text_hash,
                "content_hash": content_hash, "hash_version": hash_version,
                "preprocess_version": preprocess_version,
            }
            return StageExecutionResult(
                result=result, engine="cache", model=model, prompt_version="",
                degraded=False, fallback_reason="embedding_reuse",
                duration_ms=int(state.duration_ms or 0),
                embedding={
                    "model": model, "dim": dim, "vector": vector_bytes,
                    "text_hash": text_hash, "content_hash": content_hash,
                    "hash_version": hash_version, "preprocess_version": preprocess_version,
                },
            )
    with telemetry.stage_scope("embedding", prompt_version="", settings=settings) as state:
        rt = runtime
        if rt is None or not getattr(rt, "available", False):
            rt = model_runtime.get_active_runtime()
        if rt is None or not getattr(rt, "available", False):
            try:
                built = model_runtime.build_model_runtime(settings)
                if built is not None and not getattr(built, "available", False):
                    built.load()
                if built is not None and getattr(built, "available", False):
                    rt = built
            except Exception:
                rt = None
        if rt is None or not getattr(rt, "available", False):
            raise StageExecutionError(
                "input_invalid", "embedding_model_unavailable", retryable=False,
                duration_ms=max(0, int((time.monotonic() - started) * 1000)),
            )
        try:
            vectors = rt.embed_texts([text])
            if not vectors or not vectors[0]:
                raise ValueError("empty embedding")
            vec = list(vectors[0])
        except StageExecutionError:
            raise
        except Exception as exc:
            raise StageExecutionError(
                "internal", type(exc).__name__, retryable=True,
                duration_ms=max(0, int((time.monotonic() - started) * 1000)),
            ) from exc
        state.finish("local", status="success")
        state.fallback_reason = ""
        import numpy as np

        vector_bytes = np.asarray(vec, dtype="<f4").tobytes()
        result = {
            "model": model, "dim": len(vec), "text_hash": text_hash,
            "content_hash": content_hash, "hash_version": hash_version,
            "preprocess_version": preprocess_version,
        }
    return StageExecutionResult(
        result=result, engine="local", model=model, prompt_version="",
        degraded=False, fallback_reason="",
        duration_ms=int(state.duration_ms or 0),
        embedding={
            "model": model, "dim": len(vec), "vector": vector_bytes,
            "text_hash": text_hash, "content_hash": content_hash,
            "hash_version": hash_version, "preprocess_version": preprocess_version,
        },
    )


def execute_stage(
    stage: str,
    *,
    settings: Any,
    llm: Any,
    input_row: ArticleInput,
    prior_results: dict[str, Any] | None = None,
    runtime: Any | None = None,
    existing_embedding: dict[str, Any] | None = None,
) -> StageExecutionResult:
    prior = prior_results or {}
    if stage == "normalize":
        return _stage_normalize(settings, input_row)
    if stage == "classify":
        return _stage_classify(settings, llm, input_row)
    if stage == "relevance":
        return _stage_relevance(settings, llm, input_row, prior)
    if stage == "tags":
        return _stage_tags(settings, llm, input_row, prior)
    if stage == "extract":
        return _stage_extract(settings, llm, input_row, prior)
    if stage == "value":
        return _stage_value(settings, llm, input_row, prior, runtime)
    if stage == "embedding":
        return _stage_embedding(settings, input_row, runtime, existing_embedding)
    raise StageExecutionError("input_invalid", f"unknown_stage:{stage}", retryable=False)


def cached_stage_extra(
    stage: str,
    *,
    settings: Any,
    input_row: ArticleInput,
    prior_results: dict[str, Any] | None,
    result: dict[str, Any] | None,
    cached_engine: str = "",
    cached_model: str = "",
    cached_prompt_version: str = "",
    cached_fallback_reason: str = "",
    meta: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Rebuild traceability metadata and shadow rows on a WP7 cache hit.

    The cached payload is the formal primary-engine result; shadow candidates are
    recomputed with deterministic rules only (llm=None, no provider call). Engine
    metadata keeps the underlying engine/model/prompt/version/confidence and marks
    cache_hit=True (the stage row itself remains engine=cache per WP7 contract).
    """
    payload = result if isinstance(result, dict) else {}
    meta_obj: dict[str, Any] = dict(meta) if isinstance(meta, Mapping) else {}
    raw_wp6 = meta_obj.get("wp6")
    wp6_meta: dict[str, Any] = dict(raw_wp6) if isinstance(raw_wp6, dict) else {}
    base_engine = str(wp6_meta.get("engine") or cached_engine or "").strip()
    if base_engine == "cache":
        base_engine = ""
    base_model = str(wp6_meta.get("model") or cached_model or "")
    base_prompt = str(wp6_meta.get("prompt_version") or cached_prompt_version or "")
    raw_fallback = wp6_meta.get("fallback_reason", cached_fallback_reason)
    base_fallback = str(raw_fallback or "")
    stored_rule = str(meta_obj.get("rule_version") or "")
    stored_conf = meta_obj.get("confidence")
    ref_key = str(getattr(settings, "analysis_shadow_ref_key", "") or "")
    route = stage_routing.resolve_stage_route(
        settings, stage, source=input_row.source, article_id=input_row.article_id
    )
    prior = prior_results or {}
    extra: dict[str, Any] = {"shadow_rows": []}
    llm_none = cast(Any, None)

    if stage == "classify":
        _, categories = load_categories(settings.vocab_dir)
        _, industries = load_industries(settings.vocab_dir)
        dims: dict[str, Any] = {}
        conf_values: list[float] = []
        rule_values: list[str] = []
        classify_baseline_hits: dict[str, Any] = {"category": None, "industry": None}
        for dim, id_key, conf_key, engine_key, hit_cls in (
            ("category", "category", "category_confidence", "category_engine", CategoryHit),
            ("industry", "industry", "industry_confidence", "industry_engine", IndustryHit),
        ):
            label = str(payload.get(id_key) or "")
            engine = str(payload.get(engine_key) or "").strip()
            if not engine and label:
                engine = base_engine
            if not label and not engine:
                continue
            if not engine:
                continue
            conf: Any = payload.get(conf_key)
            if not isinstance(conf, (int, float)) and isinstance(stored_conf, (int, float)):
                conf = stored_conf
            fallback = base_fallback if engine != "llm" else ""
            rule_version = (
                stage_routing.rule_version_for("classify", dim) if engine == "rules" else ""
            )
            dims[dim] = stage_routing.build_stage_metadata(
                stage="classify", engine=engine,
                confidence=float(conf) if isinstance(conf, (int, float)) else None,
                fallback_reason=fallback,
                model_version=base_model if engine == "llm" else "",
                prompt_version=base_prompt if engine == "llm" else "",
                rule_version=rule_version,
                dimension=dim, route=route, cache_hit=True,
            )
            if isinstance(conf, (int, float)):
                conf_values.append(float(conf))
            if engine == "rules":
                rule_values.append(rule_version)
            if label:
                classify_baseline_hits[dim] = hit_cls(
                    label, float(conf) if isinstance(conf, (int, float)) else 0.0, "", engine
                )
        if dims:
            extra["engine_metadata"] = dims
        extra["confidence"] = max(conf_values) if conf_values else stored_conf
        extra["rule_version"] = stored_rule or (rule_values[0] if rule_values else "")
        if route.shadow:
            try:
                cand_cat = None
                cand_ind = None
                if categories and industries:
                    classify_candidate = classify_article_and_industry(
                        settings, llm_none, categories, industries,
                        input_row.title, input_row.body, engine_mode="rules",
                    )
                    cand_cat, cand_ind = classify_candidate.category, classify_candidate.industry
                elif categories:
                    cand_cat = classify_article(
                        settings, llm_none, categories, input_row.title, input_row.body,
                        engine_mode="rules",
                    )
                elif industries:
                    cand_ind = classify_industry(
                        settings, llm_none, industries, input_row.title, input_row.body,
                        engine_mode="rules",
                    )
                extra["shadow_rows"] = shadow_results.build_classify_shadow_rows(
                    namespace=input_row.namespace,
                    article_id=input_row.article_id,
                    source=input_row.source,
                    baseline_category=classify_baseline_hits["category"],
                    baseline_industry=classify_baseline_hits["industry"],
                    candidate_category=cand_cat,
                    candidate_industry=cand_ind,
                    baseline_engine="",
                    baseline_model=base_model,
                    baseline_prompt_version=base_prompt,
                    baseline_rule_version="",
                    baseline_fallback_reason=base_fallback,
                    ref_key=ref_key,
                )
            except Exception:
                extra["shadow_rows"] = []
        return extra

    if stage == "relevance":
        engine = str(payload.get("relevance_engine") or "").strip() or base_engine
        score: Any = payload.get("relevance_score")
        if not isinstance(score, (int, float)):
            score = stored_conf
        fallback = base_fallback if engine != "llm" else ""
        rule_version = stored_rule or (
            stage_routing.rule_version_for("relevance") if engine == "rules" else ""
        )
        extra["engine_metadata"] = stage_routing.build_stage_metadata(
            stage="relevance", engine=engine,
            confidence=float(score) if isinstance(score, (int, float)) else None,
            fallback_reason=fallback,
            model_version=base_model if engine == "llm" else "",
            prompt_version=base_prompt if engine == "llm" else "",
            rule_version=rule_version, route=route, cache_hit=True,
        )
        extra["confidence"] = score if isinstance(score, (int, float)) else stored_conf
        extra["rule_version"] = rule_version
        if route.shadow:
            try:
                relevance_baseline = RelevanceHit(
                    float(score) if isinstance(score, (int, float)) else 0.0,
                    engine or "none", str(payload.get("relevance_reason") or ""),
                )
                relevance_classify = prior.get("classify") or {}
                relevance_category = str(relevance_classify.get("category") or "")
                relevance_cconf = relevance_classify.get("category_confidence")
                relevance_candidate = rule_relevance_hit(
                    title=input_row.title, body=input_row.body, category=relevance_category,
                    category_confidence=(
                        float(relevance_cconf) if isinstance(relevance_cconf, (int, float)) else None
                    ),
                )
                relevance_shadow_row = shadow_results.build_relevance_shadow_row(
                    namespace=input_row.namespace,
                    article_id=input_row.article_id,
                    source=input_row.source,
                    baseline=relevance_baseline,
                    candidate=relevance_candidate,
                    baseline_model=base_model,
                    baseline_prompt_version=base_prompt,
                    baseline_fallback_reason=fallback,
                    ref_key=ref_key,
                )
                extra["shadow_rows"] = (
                    [relevance_shadow_row] if relevance_shadow_row is not None else []
                )
            except Exception:
                extra["shadow_rows"] = []
        return extra

    if stage == "tags":
        engine = str(payload.get("tag_engine") or "").strip() or base_engine
        tags_raw_hits: Any = payload.get("hits") if isinstance(payload.get("hits"), list) else []
        tags_baseline_hits = [
            TagHit(
                tag_id=str(item.get("tag") or ""),
                confidence=float(item.get("confidence") or 0.0),
                evidence=str(item.get("evidence") or ""),
                engine=str(item.get("engine") or "rules"),
            )
            for item in tags_raw_hits
            if isinstance(item, dict) and item.get("tag")
        ]
        tags_conf: Any = max((h.confidence for h in tags_baseline_hits), default=None)
        if tags_conf is None and isinstance(stored_conf, (int, float)):
            tags_conf = float(stored_conf)
        fallback = base_fallback if engine != "llm" else ""
        rule_version = stored_rule or (
            stage_routing.rule_version_for("tags") if engine == "rules" else ""
        )
        extra["engine_metadata"] = stage_routing.build_stage_metadata(
            stage="tags", engine=engine, confidence=tags_conf,
            fallback_reason=fallback,
            model_version=base_model if engine == "llm" else "",
            prompt_version=base_prompt if engine == "llm" else "",
            rule_version=rule_version, route=route, cache_hit=True,
        )
        extra["confidence"] = tags_conf if tags_conf is not None else stored_conf
        extra["rule_version"] = rule_version
        if route.shadow:
            try:
                _, tags_vocab = load_vocab(settings.vocab_dir)
                _, cats = load_categories(settings.vocab_dir)
                tags_category = str((prior.get("classify") or {}).get("category") or "")
                scope: list[Any] = list(tags_vocab)
                if cats and tags_category:
                    if tags_category == FALLBACK_CATEGORY:
                        scope = tags_for_unclassified(tags_vocab)
                    else:
                        scope = tags_for_category(cats, tags_vocab, tags_category)
                if cats and tags_category and not scope:
                    extra["shadow_rows"] = []
                else:
                    body_chars = (
                        input_budget.stage_char_limit("tags", settings)
                        or settings.tag_body_chars
                    )
                    body_text = input_budget.body_for_stage(
                        settings, "tags", input_row.title, input_row.body,
                        max_chars=body_chars,
                    )
                    candidate_hits = tag_with_rules(
                        scope, input_row.title, body_text,
                        max_tags=settings.max_tags_per_article, body_chars=body_chars,
                    )
                    extra["shadow_rows"] = [
                        shadow_results.build_tags_shadow_row(
                            namespace=input_row.namespace,
                            article_id=input_row.article_id,
                            source=input_row.source,
                            baseline_hits=tags_baseline_hits,
                            candidate_hits=candidate_hits,
                            baseline_engine=engine or "none",
                            baseline_model=base_model,
                            baseline_prompt_version=base_prompt,
                            baseline_fallback_reason=fallback,
                            ref_key=ref_key,
                        )
                    ]
            except Exception:
                extra["shadow_rows"] = []
        return extra

    if stage == "value":
        engine = str(payload.get("engine") or "").strip() or base_engine
        score = payload.get("value_score")
        if not isinstance(score, (int, float)):
            score = stored_conf
        fallback = base_fallback if engine != "llm" else ""
        if engine == "deterministic" and not fallback:
            fallback = "other_cap_short_circuit"
        rule_version = stored_rule or (
            stage_routing.rule_version_for("value")
            if engine in ("rules", "deterministic") else ""
        )
        extra["engine_metadata"] = stage_routing.build_stage_metadata(
            stage="value", engine=engine,
            confidence=float(score) if isinstance(score, (int, float)) else None,
            fallback_reason=fallback,
            model_version=(
                str(payload.get("model") or base_model) if engine == "llm" else ""
            ),
            prompt_version=(
                str(payload.get("prompt_version") or base_prompt) if engine == "llm" else ""
            ),
            rule_version=rule_version, route=route, cache_hit=True,
        )
        extra["confidence"] = score if isinstance(score, (int, float)) else stored_conf
        extra["rule_version"] = rule_version
        if route.shadow and engine != "deterministic":
            try:
                value_classify = prior.get("classify") or {}
                value_category = str(value_classify.get("category") or "")
                value_cconf = value_classify.get("category_confidence")
                extract_res = prior.get("extract") or {}
                raw_results = extract_res.get("results")
                flat_fields: dict[str, Any] = {}
                if isinstance(raw_results, list):
                    for item in raw_results:
                        if not isinstance(item, dict):
                            continue
                        for fld in item.get("fields") or []:
                            if not isinstance(fld, dict):
                                continue
                            if fld.get("value") not in (None, "", [], {}):
                                flat_fields[str(fld.get("name"))] = fld.get("value")
                rubric: dict[str, Any] | None = None
                try:
                    rubric = valuation.load_value_rubric(settings.vocab_dir)
                except Exception:
                    rubric = None
                value_candidate = valuation.score_article_value(
                    settings, llm_none,
                    title=input_row.title, body=input_row.body, category=value_category,
                    category_confidence=(
                        float(value_cconf) if isinstance(value_cconf, (int, float)) else None
                    ),
                    extractions=flat_fields, source=input_row.source,
                    published_at=input_row.published_at, runtime=None,
                    prototype_index=None, rubric=rubric, engine_mode="rules",
                )
                value_shadow_row = shadow_results.build_value_shadow_row(
                    namespace=input_row.namespace,
                    article_id=input_row.article_id,
                    source=input_row.source,
                    baseline=payload,
                    candidate=value_candidate,
                    baseline_model=base_model,
                    baseline_prompt_version=base_prompt,
                    baseline_fallback_reason=fallback,
                    ref_key=ref_key,
                )
                extra["shadow_rows"] = (
                    [value_shadow_row] if value_shadow_row is not None else []
                )
            except Exception:
                extra["shadow_rows"] = []
        return extra

    return extra
