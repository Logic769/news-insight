"""Orchestration: pull -> tag -> extract -> persist."""

from __future__ import annotations

import inspect
import logging
import sqlite3
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Any

from app import (
    analysis_contract,
    db,
    input_budget,
    model_runtime,
    shadow_results,
    stage_routing,
    telemetry,
    valuation,
)
from app.extraction import EXTRACTION_PROMPT_VERSION, extract_article, load_schemas
from app.llm import LLMBudgetExceeded, LLMClient, LLMError, LLMPauseError
from app.news_client import NewsClient, UpstreamError
from app.relevance import RELEVANCE_PROMPT_VERSION, rule_relevance_hit, score_relevance
from app.settings import Settings
from app.tagging import (
    CATEGORY_PROMPT_VERSION,
    CLASSIFY_PROMPT_VERSION,
    FALLBACK_CATEGORY,
    INDUSTRY_PROMPT_VERSION,
    TAGGING_PROMPT_VERSION,
    category_with_rules,
    classify_article,
    classify_article_and_industry,
    classify_industry,
    industry_with_rules,
    load_categories,
    load_industries,
    load_vocab,
    tag_article,
    tag_with_rules,
    tags_for_category,
    tags_for_unclassified,
)

LOG = logging.getLogger("news_insight.pipeline")


def _traced_stage(
    stage: str,
    prompt_version: str,
    settings: Settings,
    call: Any,
    engine_of: Any,
    fallback_reason_of: Any | None = None,
) -> Any:
    """在 stage 上下文内执行一次逻辑阶段，并记录统一的逻辑阶段事件。"""
    with telemetry.stage_scope(stage, prompt_version=prompt_version, settings=settings) as state:
        result = call()
        engine = str(engine_of(result) or "") if callable(engine_of) else ""
        reason = fallback_reason_of(result) if callable(fallback_reason_of) else None
        state.finish(engine, fallback_reason=reason)
        return result


@dataclass
class _AnalysisResult:
    """Everything one worker produced for one article; persistence happens on the main thread."""

    article: Any
    tag_engine: str | None = None
    category: str = ""
    category_confidence: float | None = None
    category_engine: str = ""
    industry: str = ""
    industry_confidence: float | None = None
    industry_engine: str = ""
    relevance_score: float | None = None
    relevance_engine: str = ""
    relevance_reason: str = ""
    value_result: dict[str, Any] | None = None
    hits: list = field(default_factory=list)
    results: list = field(default_factory=list)
    shadow_rows: list[dict[str, Any]] = field(default_factory=list)
    engine_metadata: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


def _classify_rule_candidates(settings, categories, industries, title, body):
    """Deterministic classification candidate used by shadow mode (no LLM)."""
    body_chars = input_budget.stage_char_limit("classify", settings) or settings.tag_body_chars
    body_text = input_budget.body_for_stage(
        settings, "classify", title, body, max_chars=body_chars
    )
    cat_hit = (
        category_with_rules(categories, title, body_text, body_chars=body_chars)
        if categories
        else None
    )
    ind_hit = (
        industry_with_rules(industries, title, body_text, body_chars=body_chars)
        if industries
        else None
    )
    return cat_hit, ind_hit


def _fallback_reason(settings, llm, route, engine: str) -> str:
    if engine in ("", "none", "llm"):
        return ""
    return stage_routing.legacy_fallback_reason(
        settings, llm, primary_rules=(route.primary == "rules")
    )


def _record_classify_metadata(
    result: _AnalysisResult,
    *,
    hit,
    industry_hit,
    route,
    prompt_version: str,
    settings,
    llm,
) -> None:
    dims: dict[str, Any] = {}
    for dim, item in (("category", hit), ("industry", industry_hit)):
        if item is None:
            continue
        engine = str(getattr(item, "engine", "") or "")
        dims[dim] = stage_routing.build_stage_metadata(
            stage="classify",
            engine=engine,
            confidence=getattr(item, "confidence", None),
            fallback_reason=_fallback_reason(settings, llm, route, engine),
            model_version=str(getattr(settings, "llm_model", "") or ""),
            prompt_version=prompt_version,
            rule_version=(
                stage_routing.rule_version_for("classify", dim) if engine == "rules" else ""
            ),
            dimension=dim,
            route=route,
        )
    if dims:
        result.engine_metadata["classify"] = dims


def _analyze_one(
    settings: Settings,
    llm: LLMClient,
    tags,
    schemas,
    art,
    categories=(),
    industries=(),
    *,
    runtime: Any | None = None,
    prototype_index: Any | None = None,
    rubric: dict[str, Any] | None = None,
) -> _AnalysisResult:
    """Run all LLM calls for one article. Must not touch SQLite: workers are stateless.

    两级：先给文章定唯一大类，再（且只在该类允许的标签里）打关键词标签。
    'other' 这类没有下游标签的大类直接跳过第二级，省一次模型调用。
    """
    result = _AnalysisResult(article=art)
    try:
        scope = list(tags)
        score_category = ""
        score_confidence: float | None = None
        hit = None
        industry_hit = None
        source = str(getattr(art, "source", "") or "")
        article_id = str(getattr(art, "id", "") or "")
        namespace = analysis_contract.configured_namespace()
        classify_route = stage_routing.resolve_stage_route(
            settings, "classify", source=source, article_id=article_id
        )
        relevance_route = stage_routing.resolve_stage_route(
            settings, "relevance", source=source, article_id=article_id
        )
        tags_route = stage_routing.resolve_stage_route(
            settings, "tags", source=source, article_id=article_id
        )
        value_route = stage_routing.resolve_stage_route(
            settings, "value", source=source, article_id=article_id
        )
        if categories and industries:
            classify_prompt = CLASSIFY_PROMPT_VERSION
        elif categories:
            classify_prompt = CATEGORY_PROMPT_VERSION
        elif industries:
            classify_prompt = INDUSTRY_PROMPT_VERSION
        else:
            classify_prompt = ""
        with telemetry.stage_scope(
            "classify", prompt_version=classify_prompt, settings=settings
        ) as classify_state:
            engine_mode = "rules" if classify_route.primary == "rules" else None
            if categories and industries:
                # 双维度都启用时合并为一次 LLM 调用；两个维度在内部独立校验、互不污染。
                classification = classify_article_and_industry(
                    settings, llm, categories, industries, art.title, art.body,
                    engine_mode=engine_mode,
                )
                hit = classification.category
                industry_hit = classification.industry
            elif categories:
                hit = classify_article(
                    settings, llm, categories, art.title, art.body, engine_mode=engine_mode
                )
            elif industries:
                industry_hit = classify_industry(
                    settings, llm, industries, art.title, art.body, engine_mode=engine_mode
                )
            engines = [
                str(getattr(item, "engine", "") or "")
                for item in (hit, industry_hit)
                if item is not None
            ]
            if "llm" in engines:
                classify_state.finish("llm")
            elif "rules" in engines:
                classify_state.finish("rules")
            else:
                classify_state.finish("none")
        _record_classify_metadata(
            result,
            hit=hit,
            industry_hit=industry_hit,
            route=classify_route,
            prompt_version=classify_prompt,
            settings=settings,
            llm=llm,
        )
        if classify_route.shadow:
            try:
                cand_cat, cand_ind = _classify_rule_candidates(
                    settings, categories, industries, art.title, art.body
                )
                baseline_fallback = ""
                if any(
                    str(getattr(item, "engine", "") or "") == "rules"
                    for item in (hit, industry_hit)
                    if item is not None
                ):
                    baseline_fallback = stage_routing.legacy_fallback_reason(
                        settings, llm, primary_rules=False
                    )
                result.shadow_rows.extend(
                    shadow_results.build_classify_shadow_rows(
                        namespace=namespace,
                        article_id=article_id,
                        source=source,
                        baseline_category=hit,
                        baseline_industry=industry_hit,
                        candidate_category=cand_cat,
                        candidate_industry=cand_ind,
                        baseline_engine="",
                        baseline_model=str(getattr(settings, "llm_model", "") or ""),
                        baseline_prompt_version=classify_prompt,
                        baseline_rule_version="",
                        baseline_fallback_reason=baseline_fallback,
                        ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                    )
                )
            except Exception:
                LOG.debug("classify shadow 候选计算失败（忽略）", exc_info=False)
        if industry_hit is not None:
            result.industry = industry_hit.industry_id
            result.industry_confidence = (
                industry_hit.confidence if industry_hit.industry_id else None
            )
            result.industry_engine = industry_hit.engine
        if hit is not None:
            result.category = hit.category_id
            result.category_confidence = hit.confidence if hit.category_id else None
            result.category_engine = hit.engine
            scope = tags_for_category(categories, tags, hit.category_id)
            score_category = hit.category_id
            score_confidence = hit.confidence if hit.category_id else None
        else:
            # 降级重跑（categories.json 缺失）：本次不做分类，写入端会保留历史
            # category；抽取路由沿用同一类别，保证抽取结果与保留的类别一致，
            # 而不是退回标签路由把别的类别的抽取事实写进来。
            stored_category = str(getattr(art, "stored_category", "") or "")
            if stored_category:
                result.category = stored_category
                score_category = stored_category
        # 独立的一次语义相关性评分：与分类、打标分开调用，避免把两个目标揉进
        # 同一个提示词后互相稀释。放在分类之后，是为了让规则降级也能用上分类
        # 先验；同时保证 other/空白名单等提前返回的路径仍带上分数。
        relevance_hit = _traced_stage(
            "relevance",
            RELEVANCE_PROMPT_VERSION,
            settings,
            lambda: score_relevance(
                settings,
                llm,
                title=art.title,
                body=art.body or "",
                category=score_category,
                category_confidence=score_confidence,
                engine_mode="rules" if relevance_route.primary == "rules" else None,
            ),
            lambda hit_: hit_.engine,
        )
        result.relevance_score = relevance_hit.score
        result.relevance_engine = relevance_hit.engine
        result.relevance_reason = relevance_hit.reason
        relevance_fallback = _fallback_reason(settings, llm, relevance_route, relevance_hit.engine)
        result.engine_metadata["relevance"] = stage_routing.build_stage_metadata(
            stage="relevance",
            engine=relevance_hit.engine,
            confidence=relevance_hit.score,
            fallback_reason=relevance_fallback,
            model_version=str(getattr(settings, "llm_model", "") or ""),
            prompt_version=RELEVANCE_PROMPT_VERSION,
            rule_version=(
                stage_routing.rule_version_for("relevance")
                if relevance_hit.engine == "rules"
                else ""
            ),
            route=relevance_route,
        )
        if relevance_route.shadow:
            try:
                candidate_relevance = rule_relevance_hit(
                    title=art.title,
                    body=art.body or "",
                    category=score_category,
                    category_confidence=score_confidence,
                )
                shadow_row = shadow_results.build_relevance_shadow_row(
                    namespace=namespace,
                    article_id=article_id,
                    source=source,
                    baseline=relevance_hit,
                    candidate=candidate_relevance,
                    baseline_model=str(getattr(settings, "llm_model", "") or ""),
                    baseline_prompt_version=RELEVANCE_PROMPT_VERSION,
                    baseline_fallback_reason=relevance_fallback,
                    ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                )
                if shadow_row is not None:
                    result.shadow_rows.append(shadow_row)
            except Exception:
                LOG.debug("relevance shadow 候选计算失败（忽略）", exc_info=False)

        def _score_value(extraction_fields: dict[str, Any]) -> None:
            """v2 价值分；任何失败都不能中断文章分析（旧 relevance 仍保留）。"""
            try:
                result.value_result = _traced_stage(
                    "value",
                    valuation.PROMPT_VERSION,
                    settings,
                    lambda: valuation.score_article_value(
                        settings,
                        llm,
                        title=art.title,
                        body=art.body or "",
                        category=score_category,
                        category_confidence=score_confidence,
                        extractions=extraction_fields,
                        source=str(getattr(art, "source", "") or ""),
                        published_at=getattr(art, "published_at", None),
                        runtime=runtime,
                        prototype_index=prototype_index,
                        rubric=rubric,
                        engine_mode="rules" if value_route.primary == "rules" else None,
                    ),
                    lambda payload: (payload or {}).get("engine", ""),
                    fallback_reason_of=lambda payload: (
                        "other_cap_short_circuit"
                        if (payload or {}).get("engine") == "deterministic"
                        else None
                    ),
                )
                payload = result.value_result or {}
                value_engine = str(payload.get("engine") or "")
                if value_engine == "deterministic":
                    value_fallback = "other_cap_short_circuit"
                elif value_engine == "rules":
                    value_fallback = stage_routing.legacy_fallback_reason(
                        settings, llm, primary_rules=(value_route.primary == "rules")
                    )
                else:
                    value_fallback = ""
                result.engine_metadata["value"] = stage_routing.build_stage_metadata(
                    stage="value",
                    engine=value_engine,
                    confidence=payload.get("value_score"),
                    fallback_reason=value_fallback,
                    model_version=str(payload.get("model") or ""),
                    prompt_version=str(payload.get("prompt_version") or ""),
                    rule_version=(
                        stage_routing.rule_version_for("value")
                        if value_engine in ("rules", "deterministic")
                        else ""
                    ),
                    route=value_route,
                )
                if value_route.shadow and value_engine != "deterministic" and payload:
                    try:
                        candidate_value = valuation.score_article_value(
                            settings,
                            llm,
                            title=art.title,
                            body=art.body or "",
                            category=score_category,
                            category_confidence=score_confidence,
                            extractions=extraction_fields,
                            source=source,
                            published_at=getattr(art, "published_at", None),
                            runtime=runtime,
                            prototype_index=prototype_index,
                            rubric=rubric,
                            engine_mode="rules",
                        )
                        shadow_row = shadow_results.build_value_shadow_row(
                            namespace=namespace,
                            article_id=article_id,
                            source=source,
                            baseline=payload,
                            candidate=candidate_value,
                            baseline_model=str(getattr(settings, "llm_model", "") or ""),
                            baseline_prompt_version=valuation.PROMPT_VERSION,
                            baseline_fallback_reason=value_fallback,
                            ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                        )
                        if shadow_row is not None:
                            result.shadow_rows.append(shadow_row)
                    except Exception:
                        LOG.debug("value shadow 候选计算失败（忽略）", exc_info=False)
            except LLMPauseError:
                raise
            except Exception as exc:
                LOG.error(
                    "价值分 v2 评分失败 %s: %s",
                    telemetry.pseudonym(art.id),
                    type(exc).__name__,
                )

        if categories and hit is not None:
            if hit.category_id == FALLBACK_CATEGORY:
                # 兜底类不做语义打标（省一次模型调用），只用规则引擎保住行业维度标签
                other_tag_chars = input_budget.effective_stage_chars("tags", settings) or settings.tag_body_chars
                other_tag_body = input_budget.body_for_stage(
                    settings, "tags", art.title, art.body,
                    body_html=getattr(art, "body_html", None),
                    max_chars=other_tag_chars,
                )
                result.hits = _traced_stage(
                    "tags",
                    TAGGING_PROMPT_VERSION,
                    settings,
                    lambda: tag_with_rules(
                        tags_for_unclassified(tags),
                        art.title,
                        other_tag_body,
                        max_tags=settings.max_tags_per_article,
                        body_chars=other_tag_chars,
                    ),
                    lambda _hits: "rules",
                    fallback_reason_of=lambda _hits: "other_rule_fallback",
                )
                result.tag_engine = "rules" if result.hits else ""
                result.engine_metadata["tags"] = stage_routing.build_stage_metadata(
                    stage="tags",
                    engine="rules",
                    confidence=max((h.confidence for h in result.hits), default=0.0),
                    fallback_reason="other_rule_fallback",
                    model_version="",
                    prompt_version=TAGGING_PROMPT_VERSION,
                    rule_version=stage_routing.rule_version_for("tags"),
                    route=tags_route,
                )
                if tags_route.shadow:
                    try:
                        result.shadow_rows.append(
                            shadow_results.build_tags_shadow_row(
                                namespace=namespace,
                                article_id=article_id,
                                source=source,
                                baseline_hits=result.hits,
                                candidate_hits=result.hits,
                                baseline_engine="rules",
                                baseline_model="",
                                baseline_prompt_version=TAGGING_PROMPT_VERSION,
                                baseline_fallback_reason="other_rule_fallback",
                                ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                            )
                        )
                    except Exception:
                        LOG.debug("tags shadow 候选计算失败（忽略）", exc_info=False)
                _score_value({})
                return result
            if not scope:
                # 类内白名单为空：明确记为未打标，而不是遗留上一次的引擎值
                LOG.warning("大类 %r 的标签白名单为空，跳过二级打标", hit.category_id)
                result.tag_engine = ""
                result.engine_metadata["tags"] = stage_routing.build_stage_metadata(
                    stage="tags",
                    engine="none",
                    confidence=None,
                    fallback_reason="empty_tag_scope",
                    model_version="",
                    prompt_version=TAGGING_PROMPT_VERSION,
                    rule_version="",
                    route=tags_route,
                )
                _score_value({})
                return result
        hits, tag_engine = _traced_stage(
            "tags",
            TAGGING_PROMPT_VERSION,
            settings,
            lambda: tag_article(
                settings,
                llm,
                scope,
                art.title,
                art.body,
                engine_mode="rules" if tags_route.primary == "rules" else None,
            ),
            lambda pair: pair[1],
        )
        result.hits = hits
        result.tag_engine = tag_engine
        tag_fallback = _fallback_reason(settings, llm, tags_route, tag_engine)
        result.engine_metadata["tags"] = stage_routing.build_stage_metadata(
            stage="tags",
            engine=tag_engine,
            confidence=max((h.confidence for h in hits), default=0.0),
            fallback_reason=tag_fallback,
            model_version=str(getattr(settings, "llm_model", "") or ""),
            prompt_version=TAGGING_PROMPT_VERSION,
            rule_version=(
                stage_routing.rule_version_for("tags")
                if tag_engine == "rules"
                else ""
            ),
            route=tags_route,
        )
        if tags_route.shadow:
            try:
                tag_body_chars = (
                    input_budget.stage_char_limit("tags", settings) or settings.tag_body_chars
                )
                tag_body_text = input_budget.body_for_stage(
                    settings, "tags", art.title, art.body, max_chars=tag_body_chars
                )
                candidate_hits = tag_with_rules(
                    scope,
                    art.title,
                    tag_body_text,
                    max_tags=settings.max_tags_per_article,
                    body_chars=tag_body_chars,
                )
                result.shadow_rows.append(
                    shadow_results.build_tags_shadow_row(
                        namespace=namespace,
                        article_id=article_id,
                        source=source,
                        baseline_hits=hits,
                        candidate_hits=candidate_hits,
                        baseline_engine=tag_engine or "none",
                        baseline_model=str(getattr(settings, "llm_model", "") or ""),
                        baseline_prompt_version=TAGGING_PROMPT_VERSION,
                        baseline_fallback_reason=tag_fallback,
                        ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                    )
                )
            except Exception:
                LOG.debug("tags shadow 候选计算失败（忽略）", exc_info=False)
        extract_limit = input_budget.effective_stage_chars("extract", settings) or int(
            getattr(settings, "extract_body_chars", 6000)
        )
        # M1: default legacy keeps rules/local extractors on the full body;
        # only explicit normalize/budget modes transform or bound this input.
        extract_body = input_budget.body_for_extract(
            settings, title=art.title, body=art.body,
            body_html=getattr(art, "body_html", None),
        )
        extract_settings = settings
        if extract_limit != int(getattr(settings, "extract_body_chars", extract_limit)):
            try:
                import dataclasses

                if dataclasses.is_dataclass(settings):
                    extract_settings = dataclasses.replace(
                        settings, extract_body_chars=extract_limit
                    )
            except Exception:
                extract_settings = settings
        results = _traced_stage(
            "extract",
            EXTRACTION_PROMPT_VERSION,
            settings,
            lambda: extract_article(
                extract_settings,
                llm,
                schemas,
                hits,
                art.title,
                extract_body,
                published_at_utc=art.published_at_utc,
                published_at=art.published_at,
                category=result.category,
            ),
            lambda extracted: (extracted[0].engine if extracted else "none"),
            fallback_reason_of=lambda extracted: (None if extracted else "no_schema"),
        )
        result.results = results
        flat_fields: dict[str, Any] = {}
        for r in results:
            for f in r.fields:
                if f.value not in (None, "", [], {}):
                    flat_fields[f.name] = f.value
        _score_value(flat_fields)
    except LLMPauseError:
        raise
    except Exception as exc:  # one bad article must not sink the batch
        result.error = telemetry.safe_error_summary(
            exc, settings, keep_message=isinstance(exc, LLMError)
        )
    return result


def _persist_result(conn, result: _AnalysisResult) -> None:
    """Write one result using savepoints only; caller batches the real commits."""
    art = result.article
    extract_engine = result.results[0].engine if result.results else "none"
    flat = [
        (r.schema_id, f.name, f.value, f.raw_text, f.confidence, f.verified)
        for r in result.results
        for f in r.fields
    ]
    db.save_analysis(
        conn,
        article_id=art.id,
        source=art.source,
        url=art.url,
        title=art.title,
        published_at=art.published_at,
        published_at_utc=art.published_at_utc,
        content_length=art.content_length,
        tag_engine=result.tag_engine or "",
        extract_engine=extract_engine,
        tags=[(h.tag_id, h.confidence, h.evidence, h.engine) for h in result.hits],
        extractions=flat,
        category=result.category,
        category_confidence=result.category_confidence,
        category_engine=result.category_engine,
        industry=result.industry,
        industry_confidence=result.industry_confidence,
        industry_engine=result.industry_engine,
        relevance_score=result.relevance_score,
        relevance_engine=result.relevance_engine,
        relevance_reason=result.relevance_reason,
        value_result=result.value_result,
        body=art.body or None,
        body_html=art.body_html or None,
        engine_metadata=result.engine_metadata or None,
        commit=False,
    )
    if result.shadow_rows:
        try:
            shadow_results.insert_shadow_rows(conn, result.shadow_rows)
        except Exception:
            LOG.warning("shadow 结果写入失败（忽略，不影响主流程）")
    if not _is_project_application(result):
        # 只有本次分类/打标也确认不再命中时才作废旧清单，避免抽取抖动误删
        try:
            if db.get_checklist(conn, art.id) is not None:
                db.delete_checklist(conn, art.id, commit=False)
        except Exception as exc:
            LOG.warning(
                "删除旧清单失败 article_ref=%s: %s",
                telemetry.pseudonym(art.id),
                type(exc).__name__,
            )
    # 站内提醒：只推「新分析出项目申报类公告」，这是策划书第 6~7 月「消息推送提醒」
    # 的最小闭环。create_notification 以 article_id 去重，--force 重分析不会重复提醒。
    if _is_project_notice(result):
        try:
            db.create_notification(
                conn,
                article_id=art.id,
                kind="project_application",
                title="新增项目申报公告",
                message=art.title,
                commit=False,
            )
        except Exception as exc:  # 通知失败不影响分析事实
            LOG.warning(
                "保存站内通知失败 article_ref=%s: %s",
                telemetry.pseudonym(art.id),
                type(exc).__name__,
            )


def _is_project_application(result: _AnalysisResult) -> bool:
    """Checklist/notification eligibility after the category router.

    A non-empty category is authoritative: the shared ``project_application`` tag
    is also whitelisted for talent_application / enterprise_certification and
    must not turn those categories into project applications.  Fall back to the
    tag only for the legacy no-category single-stage path.
    """
    if result.category:
        return result.category == "project_application"
    return any(
        h.tag_id == "project_application" and (h.confidence or 0) > 0 for h in result.hits
    )


def _is_project_notice(result: _AnalysisResult) -> bool:
    """判断一条分析结果是否值得提醒。

    标签引擎允许模型返回 confidence=0 的标签（表示「看到了但不确信」），这种标签
    在检索层已被 e7a54e3 视为无信号；提醒同样不能因为零置信度标签点亮红点。
    """
    return _is_project_application(result)


def _run_embedding_tail(settings: Settings, runtime: Any | None) -> None:
    """Best-effort bounded local embedding after analysis (never calls paid LLM)."""
    try:
        from app.backfill_embeddings import embed_missing

        embed_missing(
            settings,
            runtime=runtime,
            limit=int(getattr(settings, "embedding_tail_limit", 64)),
        )
    except Exception:
        LOG.exception("分析收尾补嵌入失败（不影响分析结果）")


def analyze_batch(
    settings: Settings,
    *,
    limit: int,
    force: bool = False,
    concurrency: int | None = None,
    runtime: Any | None = None,
) -> dict:
    workers = concurrency if concurrency is not None else settings.analyze_concurrency
    workers = max(1, min(int(workers), 200))
    # hard budget 在批次开始即止损：不发任何新的 LLM 请求，也不把任务伪装成成功。
    budget = telemetry.evaluate_budget(settings)
    if budget.get("hard_exceeded"):
        reason = str(budget.get("reason") or "budget_hard_limit")
        raise LLMBudgetExceeded(
            telemetry.budget_block_message(reason), status="budget_rejected", reason=reason
        )

    _, tags = load_vocab(settings.vocab_dir)
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    schemas = load_schemas(settings.vocab_dir / "schemas")
    llm = LLMClient(settings)
    client = NewsClient(settings)
    # 价值分 v2：语义原型索引与 rubric 在批次内复用（模型不可用/词表缺失时自动降级）。
    active_runtime = runtime if runtime is not None else model_runtime.get_active_runtime()
    value_rubric: dict[str, Any] | None = None
    try:
        value_rubric = valuation.load_value_rubric(settings.vocab_dir)
    except Exception:
        LOG.exception("价值分 v2 rubric 加载失败（评分时将使用内置兜底）")

    # 幂等建表：API 走 lifespan 已建过，但 CLI/库调用不应依赖调用方先初始化
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    trace_id = telemetry.new_trace_id()
    telemetry_job_id = telemetry.current_ids().get("job_id", "")
    run_id: int | None = None
    run_finished = False
    scanned = analyzed = skipped = errors = 0
    # 已真正 COMMIT 的篇数：异常路径用它写 runs，避免把回滚掉的篇数算进 analyzed。
    analyzed_committed = 0
    try:
        mode_guess = settings.news_source_mode
        run_id = db.record_run_start(conn, mode_guess)

        try:
            articles, mode = client.list_articles(limit=limit)
        except UpstreamError as exc:
            db.record_run_finish(
                conn,
                run_id,
                scanned=0,
                analyzed=0,
                skipped=0,
                errors=1,
                detail=telemetry.safe_error_summary(exc, settings),
            )
            run_finished = True
            raise

        conn.execute("UPDATE runs SET mode = ? WHERE id = ?", (mode, run_id))
        conn.commit()

        # hydrate_bodies deduped live rows by id before; now that we only
        # hydrate unanalyzed ones, dedupe the original list here as well so a
        # pagination-jitter duplicate cannot enter pending/regen twice.
        unique_articles: list[Any] = []
        seen_article_ids: set[str] = set()
        for art in articles:
            if art.id and art.id in seen_article_ids:
                continue
            if art.id:
                seen_article_ids.add(art.id)
            unique_articles.append(art)
        articles = unique_articles

        scanned = len(articles)
        engine_counts = {"llm": 0, "rules": 0}
        error_notes: list[str] = []
        if mode == "demo" and settings.news_source_mode == "auto" and client.fallback_reason:
            safe_reason = telemetry.sanitize_upstream_text(client.fallback_reason, settings)
            note = f"上游不可用，已回退演示数据: {safe_reason}"
            error_notes.append(note)
            LOG.warning(note)

        analyzed_set = set() if force else db.analyzed_ids(conn)
        stored_categories = {} if categories else db.analyzed_categories(conn)
        # Only hydrate articles that will actually enter the analysis queue.  The
        # old order fetched detail for every already-analysed row in the batch
        # (a full upstream round-trip per row) just to skip it afterwards.
        to_hydrate = [art for art in articles if art.id and art.title and art.id not in analyzed_set]
        hydrated_by_id = {art.id: art for art in client.hydrate_bodies(to_hydrate, mode)} if to_hydrate else {}
        pending: list[Any] = []
        for art in articles:
            if not art.id or not art.title:
                skipped += 1
                continue
            if art.id in analyzed_set:
                skipped += 1
                continue
            current = hydrated_by_id.get(art.id, art)
            if not current.body_ok or not current.body.strip():
                # 只拿标题打标会把「确无截止日」永久定档：宁可这次不入库，让下次自然重试
                errors += 1
                error_notes.append(f"{art.id}: 正文缺失，待重试")
                LOG.warning(
                    "正文缺失，跳过分析（不入库，下次重试） article_ref=%s",
                    telemetry.pseudonym(art.id),
                )
                continue
            if stored_categories.get(current.id):
                current.stored_category = stored_categories[current.id]
            pending.append(current)

        LOG.info("开始分析 %d 篇，并发=%d", len(pending), workers)
        executor: ThreadPoolExecutor | None = None
        uncommitted = 0
        done = 0

        def _commit_progress() -> None:
            nonlocal uncommitted, analyzed_committed
            if uncommitted:
                conn.commit()
                analyzed_committed = analyzed
                uncommitted = 0
            elif conn.in_transaction:
                # A failed _persist_result leaves the outer BEGIN open (the
                # savepoint only rolls back the article).  End that empty
                # transaction before blocking on LLM, or the write lock stays.
                conn.rollback()

        def _consume_result(result: _AnalysisResult) -> None:
            nonlocal done, analyzed, errors, uncommitted
            done += 1
            if result.tag_engine:
                engine_counts[result.tag_engine] = engine_counts.get(result.tag_engine, 0) + 1
            if result.error is not None:
                errors += 1
                safe_error = telemetry.sanitize_stored_error(result.error, settings)
                error_notes.append(f"{result.article.id}: {safe_error}")
                LOG.error("分析文章失败 %s: %s", result.article.id, safe_error)
            else:
                try:
                    _persist_result(conn, result)
                    analyzed += 1
                    uncommitted += 1
                except Exception as exc:  # savepoint rolls back this article only
                    errors += 1
                    safe_db_error = telemetry.safe_error_summary(exc, settings)
                    error_notes.append(
                        f"{result.article.id}: 落库失败: {safe_db_error}"
                    )
                    LOG.error("落库失败 %s: %s", result.article.id, safe_db_error)
            if uncommitted >= settings.analyze_write_batch:
                _commit_progress()
            if done % 100 == 0:
                LOG.info("分析进度 %d/%d（成功 %d，失败 %d）", done, len(pending), analyzed, errors)

        # 兼容测试/旧调用对 _analyze_one 的 monkeypatch：只有真实函数接受时才传 v2 上下文。
        _analyze_params = inspect.signature(_analyze_one).parameters
        _accepts_value_kwargs = "runtime" in _analyze_params or any(
            param.kind is inspect.Parameter.VAR_KEYWORD for param in _analyze_params.values()
        )

        def _analyze_pending(art: Any) -> _AnalysisResult:
            with telemetry.run_scope(
                trace_id=trace_id,
                job_id=telemetry_job_id,
                article_ref=telemetry.pseudonym(art.id),
            ):
                if _accepts_value_kwargs:
                    return _analyze_one(
                        settings, llm, tags, schemas, art, categories, industries,
                        runtime=active_runtime, prototype_index=None, rubric=value_rubric,
                    )
                return _analyze_one(settings, llm, tags, schemas, art, categories, industries)

        pause_error: LLMPauseError | None = None
        try:
            if workers == 1 or len(pending) <= 1:
                for art in pending:
                    # Serial path: commit any previous writes before the next LLM
                    # call; otherwise one transaction would span the whole batch.
                    _commit_progress()
                    _consume_result(_analyze_pending(art))
            else:
                executor = ThreadPoolExecutor(max_workers=min(workers, len(pending)))
                analyze_futures = [
                    executor.submit(_analyze_pending, art)
                    for art in pending
                ]
                remaining = set(analyze_futures)
                fatal_error: BaseException | None = None
                while remaining:
                    done_set, remaining = wait(remaining, timeout=0, return_when=FIRST_COMPLETED)
                    if not done_set:
                        # About to block on slow LLM futures: never hold the write
                        # transaction (SQLite's single write lock) while waiting.
                        _commit_progress()
                        done_set, remaining = wait(remaining, return_when=FIRST_COMPLETED)
                    for future in done_set:
                        if future.cancelled():
                            continue
                        try:
                            consumed = future.result()
                        except LLMPauseError as exc:
                            # 暂停：取消尚未开始的 future，但已经完成/在途的付费结果
                            # 必须继续回收并落库，避免恢复后重复分析重复计费。
                            if pause_error is None:
                                pause_error = exc
                            for pending_future in list(remaining):
                                pending_future.cancel()
                            continue
                        except BaseException as exc:
                            if fatal_error is None:
                                fatal_error = exc
                            for pending_future in list(remaining):
                                pending_future.cancel()
                            continue
                        _consume_result(consumed)
                if fatal_error is not None:
                    _commit_progress()
                    raise fatal_error
                if pause_error is not None:
                    raise pause_error
        except LLMPauseError as exc:
            pause_error = exc
        finally:
            if executor is not None:
                executor.shutdown(wait=True)
        if pause_error is not None:
            # 预算/熔断暂停：提交已完成文章；当前与剩余文章不落库，交由上层回写 queued。
            try:
                if conn.in_transaction:
                    conn.commit()
                analyzed_committed = analyzed
            except Exception:
                LOG.error("预算/熔断暂停时提交已完成文章失败")
                try:
                    conn.rollback()
                except Exception:
                    LOG.error("预算/熔断暂停时回滚事务失败")
            # 已提交文章仍要尽量补嵌入（本地模型、有界），避免暂停分支跳过补向量
            # 让已分析文章在语义索引中长期缺失。
            _run_embedding_tail(settings, active_runtime)
            detail = telemetry.safe_error_summary(pause_error, settings, keep_message=True)
            try:
                db.record_run_finish(
                    conn,
                    run_id,
                    scanned=scanned,
                    analyzed=analyzed_committed,
                    skipped=skipped,
                    errors=max(errors, 1),
                    detail=detail,
                )
                run_finished = True
            except Exception:
                LOG.error("记录暂停运行状态失败 run_id=%s", run_id)
            raise pause_error
        conn.commit()
        analyzed_committed = analyzed

        detail = "; ".join(error_notes[:10])
        db.record_run_finish(
            conn, run_id, scanned=scanned, analyzed=analyzed, skipped=skipped, errors=errors, detail=detail
        )
        run_finished = True
        result = {
            "run_id": run_id,
            "mode": mode,
            "scanned": scanned,
            "analyzed": analyzed,
            "skipped": skipped,
            "errors": errors,
            "tag_engines": engine_counts,
            "llm_enabled": llm.available,
        }
        # WP7 near-duplicate hints (metrics only; never merges/mutates articles).
        if bool(getattr(settings, "near_duplicate_hints_enabled", True)) and pending:
            try:
                from app import similarity

                namespace = analysis_contract.configured_namespace()
                for art in pending:
                    try:
                        similarity.detect_with_settings(
                            conn, settings,
                            article_id=str(art.id),
                            title=str(art.title or ""),
                            body=str(art.body or ""),
                            namespace=namespace,
                            max_candidates=200,
                        )
                    except Exception:
                        LOG.debug("近重复提示检测失败（忽略） %s", getattr(art, "id", ""))
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                LOG.debug("近重复提示批量检测失败（忽略）", exc_info=False)
        # 语义检索：提交后给缺向量/过期的已分析文章补嵌入（有界 best-effort）。
        _run_embedding_tail(settings, active_runtime)
        return result
    except Exception as exc:
        # 任何中途异常（详情补全、落库、提交）都要收尾 runs，避免永久“运行中”孤儿行。
        try:
            # Attach the run id so a failed job's auto-created runs row can be
            # matched (admin_summary uses result.run_id to avoid double count).
            exc.__dict__["run_id"] = run_id
        except Exception:
            pass
        try:
            conn.rollback()
        except Exception:
            LOG.exception("回滚未提交事务失败")
        if run_id is not None and not run_finished:
            try:
                db.record_run_finish(
                    conn,
                    run_id,
                    scanned=scanned,
                    analyzed=analyzed_committed,
                    skipped=skipped,
                    errors=max(errors, 1),
                    detail=telemetry.safe_error_summary(
                        exc, settings, keep_message=isinstance(exc, LLMError)
                    ),
                )
            except Exception:
                LOG.exception("记录失败运行状态失败 run_id=%s", run_id)
        raise
    finally:
        client.close()
        llm.close()
        conn.close()


def connect(settings: Settings) -> sqlite3.Connection:
    return db.connect(settings.db_path)
