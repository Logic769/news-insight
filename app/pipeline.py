"""Orchestration: pull -> tag -> extract -> persist."""

from __future__ import annotations

import inspect
import logging
import sqlite3
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Any

from app import (
    analysis_contract,
    db,
    ingest,
    input_budget,
    model_runtime,
    shadow_results,
    stage_cache,
    stage_routing,
    telemetry,
    valuation,
)
from app.extraction import (
    EXTRACTION_PROMPT_VERSION,
    ExtractionResult,
    FieldValue,
    extract_article,
    load_schemas,
)
from app.llm import LLMBudgetExceeded, LLMClient, LLMError, LLMPauseError
from app.news_client import NewsClient, UpstreamError
from app.relevance import (
    RELEVANCE_PROMPT_VERSION,
    RelevanceHit,
    rule_relevance_hit,
    score_relevance,
)
from app.settings import Settings
from app.tagging import (
    CATEGORY_PROMPT_VERSION,
    CLASSIFY_PROMPT_VERSION,
    FALLBACK_CATEGORY,
    INDUSTRY_PROMPT_VERSION,
    TAGGING_PROMPT_VERSION,
    CategoryHit,
    ClassificationHit,
    IndustryHit,
    TagHit,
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


class _LegacyInflight:
    def __init__(self) -> None:
        self.event = threading.Event()
        self.waiters = 0
        self.has_result = False
        self.result: Any = None
        self.error: BaseException | None = None


class _LegacyStageCache:
    """Legacy analyze_batch stage cache: worker reads are read-only, writes deferred.

    The main thread remains the only SQLite writer: workers may only run
    read-only lookups on a query_only connection; stores/hit counters are
    applied on the main connection during persistence. Same-key concurrent
    executions inside a batch coalesce via an in-process single-flight state.
    """

    def __init__(self, settings: Settings, namespace: str) -> None:
        self.settings = settings
        self.namespace = namespace
        self.enabled = bool(getattr(settings, "stage_cache_enabled", True)) and int(
            getattr(settings, "stage_cache_ttl_seconds", 0) or 0
        ) > 0
        self.versions: dict[str, str] = ingest.stage_versions(settings) if self.enabled else {}
        self.schema_versions = {
            s: stage_cache.stage_schema_version(s, settings)
            for s in stage_cache.LLM_CACHE_STAGES
        } if self.enabled else {}
        self.prompt_versions = {
            s: stage_cache.stage_prompt_version(s, settings)
            for s in stage_cache.LLM_CACHE_STAGES
        } if self.enabled else {}
        self.model_versions = {
            s: stage_cache.stage_model_version(s, settings)
            for s in stage_cache.LLM_CACHE_STAGES
        } if self.enabled else {}
        self._local = threading.local()
        self._conns: list[sqlite3.Connection] = []
        self._conn_lock = threading.Lock()
        self._inflight: dict[str, _LegacyInflight] = {}
        self._inflight_lock = threading.Lock()

    def close(self) -> None:
        with self._conn_lock:
            conns, self._conns = self._conns, []
        for conn in conns:
            try:
                conn.close()
            except sqlite3.Error:
                LOG.debug("legacy stage_cache 连接关闭失败", exc_info=False)

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            # Read-only worker connections are closed by the batch's main
            # thread after the executor has fully shut down.  Open them with
            # check_same_thread=False so close() actually releases the handle
            # instead of raising ProgrammingError and waiting for GC.
            conn = sqlite3.connect(
                str(self.settings.db_path),
                timeout=30.0,
                check_same_thread=False,
            )
            conn.row_factory = sqlite3.Row
            busy_ms = int(getattr(self.settings, "stage_persist_busy_timeout_ms", 5000) or 5000)
            conn.execute(f"PRAGMA busy_timeout={busy_ms}")
            try:
                conn.execute("PRAGMA mmap_size=268435456")
            except sqlite3.Error:
                pass
            try:
                conn.execute("PRAGMA query_only=ON")
            except sqlite3.Error:
                pass
            self._local.conn = conn
            with self._conn_lock:
                self._conns.append(conn)
        return conn

    def article_inputs(self, art: Any) -> dict[str, Any]:
        source = str(getattr(art, "source", "") or "")
        title = str(getattr(art, "title", "") or "")
        list_title = str(getattr(art, "list_title", "") or "")
        content = getattr(art, "content", None)
        raw_content = getattr(art, "raw_content", None)
        if content is None and raw_content is None:
            content = str(getattr(art, "body", "") or "")
        snap = analysis_contract.compute_analysis_snapshot(
            namespace=self.namespace,
            source=source,
            title=title,
            list_title=list_title,
            content=content,
            raw_content=raw_content,
            publish_time=getattr(art, "published_at", None),
            publish_time_utc=getattr(art, "published_at_utc", None),
        )
        return {
            "content_hash": snap["content_hash"],
            "hash_version": snap["hash_version"],
            "input_parts": snap["input_parts"],
        }

    def make_key(
        self,
        stage: str,
        inputs: dict[str, Any],
        *,
        article_id: str,
        source: str,
        upstream_digest: dict[str, Any] | None = None,
    ) -> stage_cache.StageCacheKey:
        versions = self.versions
        base_input_hash = ingest.stage_input_hash(
            stage, inputs.get("input_parts") or {}, versions
        )
        # Downstream stages depend on real upstream outputs, not just upstream
        # version constants: bind the per-run dependency digest into the hash.
        stage_input_hash = analysis_contract.sha256_prefixed(
            analysis_contract.canonical_json(
                {
                    "v": "legacy-stage-input-v2",
                    "stage": stage,
                    "article_input_hash": base_input_hash,
                    "upstream": upstream_digest if upstream_digest is not None else {},
                }
            )
        )
        return stage_cache.build_cache_key_for_stage(
            settings=self.settings,
            stage=stage,
            content_hash=str(inputs.get("content_hash") or ""),
            hash_version=str(inputs.get("hash_version") or ""),
            stage_version=str(versions.get(stage) or ""),
            schema_version=self.schema_versions.get(stage),
            prompt_version=self.prompt_versions.get(stage),
            model_version=self.model_versions.get(stage),
            namespace=self.namespace,
            stage_input_hash=stage_input_hash,
            article_id=article_id,
            source=source,
        )

    def run(
        self,
        *,
        stage: str,
        key: stage_cache.StageCacheKey,
        article_id: str,
        title: str,
        body: str,
        call: Any,
        from_payload: Any,
        pack: Any,
        ops: list[dict[str, Any]],
        allow_store: bool = True,
    ) -> tuple[Any, bool]:
        if not self.enabled:
            return call(), False
        started = time.monotonic()
        events: list[dict[str, Any]] = []
        hit = None
        try:
            hit = stage_cache.lookup_stage_cache(
                self._conn(),
                key=key,
                article_id=article_id,
                settings=self.settings,
                record_event=True,
                read_only=True,
                events_out=events,
            )
        except Exception:
            LOG.debug("legacy stage_cache 查询失败（回退执行）", exc_info=False)
        for ev in events:
            ops.append({"op": "event", **ev})
        if hit is not None:
            try:
                value = from_payload(hit.result)
                ops.append({
                    "op": "hit",
                    "stage": stage,
                    "key": key,
                    "entry": hit,
                    "article_id": article_id,
                    "duration_ms": int((time.monotonic() - started) * 1000),
                })
                return value, True
            except Exception:
                LOG.debug("legacy stage_cache 结果重建失败（回退执行）", exc_info=False)
        state: _LegacyInflight | None = None
        owner = False
        with self._inflight_lock:
            existing = self._inflight.get(key.cache_key)
            if existing is not None:
                existing.waiters += 1
                state = existing
            else:
                state = _LegacyInflight()
                self._inflight[key.cache_key] = state
                owner = True
        if not owner and state is not None:
            state.event.wait(
                timeout=max(1.0, float(getattr(self.settings, "llm_timeout", 60) or 60) * 4.0)
            )
            if state.error is None and state.has_result:
                return state.result, False
            return call(), False
        assert state is not None
        try:
            value = call()
            state.result = value
            state.has_result = True
            try:
                packed = pack(value)
            except Exception:
                LOG.debug("legacy stage_cache payload 构造失败（跳过写入）", exc_info=False)
                packed = None
            if isinstance(packed, dict) and packed.get("result") is not None:
                if allow_store:
                    ops.append({
                        "op": "store",
                        "stage": stage,
                        "key": key,
                        "article_id": article_id,
                        "avoided_tokens_est": stage_cache.estimate_avoided_tokens(
                            stage, self.settings, title=title, body=body
                        ),
                        **packed,
                    })
                else:
                    # Never cache a downstream result computed from a degraded /
                    # non-primary upstream stage in the same run.
                    ops.append({
                        "op": "event",
                        "event": "skip",
                        "reason": "upstream_degraded",
                        "stage": stage,
                        "cache_key": key.cache_key,
                    })
            return value, False
        except BaseException as exc:
            state.error = exc
            raise
        finally:
            state.event.set()
            with self._inflight_lock:
                self._inflight.pop(key.cache_key, None)


def _traced_stage(
    stage: str,
    prompt_version: str,
    settings: Settings,
    call: Any,
    engine_of: Any,
    fallback_reason_of: Any | None = None,
    cache_hit_of: Any | None = None,
) -> Any:
    """在 stage 上下文内执行一次逻辑阶段，并记录统一的逻辑阶段事件。"""
    with telemetry.stage_scope(stage, prompt_version=prompt_version, settings=settings) as state:
        result = call()
        engine = str(engine_of(result) or "") if callable(engine_of) else ""
        reason = fallback_reason_of(result) if callable(fallback_reason_of) else None
        if callable(cache_hit_of) and cache_hit_of():
            state.finish("cache")
        elif state.blocked_status:
            state.finish(engine, fallback_reason=(state.blocked_reason or state.blocked_status))
        else:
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
    cache_ops: list[dict[str, Any]] = field(default_factory=list)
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
    cache: _LegacyStageCache | None = None,
) -> _AnalysisResult:
    """Run all LLM calls for one article. Must not touch SQLite: workers are stateless.

    两级：先给文章定唯一大类，再（且只在该类允许的标签里）打关键词标签。
    'other' 这类没有下游标签的大类直接跳过第二级，省一次模型调用。
    """
    result = _AnalysisResult(article=art)
    cache_ops = result.cache_ops
    cache_ctx = cache if (cache is not None and cache.enabled) else None
    cache_inputs: dict[str, Any] | None = None
    if cache_ctx is not None:
        try:
            cache_inputs = cache_ctx.article_inputs(art)
        except Exception:
            LOG.debug("legacy stage_cache 输入指纹计算失败（禁用本次缓存）", exc_info=False)
            cache_inputs = None

    def _stage_key(
        stage: str,
        article_id: str,
        source: str,
        upstream_digest: dict[str, Any] | None = None,
    ) -> stage_cache.StageCacheKey | None:
        if cache_ctx is None or cache_inputs is None:
            return None
        try:
            return cache_ctx.make_key(
                stage,
                cache_inputs,
                article_id=article_id,
                source=source,
                upstream_digest=upstream_digest,
            )
        except Exception:
            LOG.debug("legacy stage_cache key 构造失败: stage=%s", stage, exc_info=False)
            return None

    def _cached(
        stage: str,
        article_id: str,
        source: str,
        call: Any,
        from_payload: Any,
        pack: Any,
        upstream_digest: dict[str, Any] | None = None,
        allow_store: bool = True,
    ) -> tuple[Any, bool]:
        if cache_ctx is None or cache_inputs is None:
            return call(), False
        key = _stage_key(stage, article_id, source, upstream_digest=upstream_digest)
        if key is None:
            return call(), False
        return cache_ctx.run(
            stage=stage,
            key=key,
            article_id=article_id,
            title=str(getattr(art, "title", "") or ""),
            body=str(getattr(art, "body", "") or ""),
            call=call,
            from_payload=from_payload,
            pack=pack,
            ops=cache_ops,
            allow_store=allow_store,
        )

    stage_primary_ok: dict[str, bool] = {
        "classify": True,
        "relevance": True,
        "tags": True,
        "extract": True,
        "value": True,
    }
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
        classify_cache_hit = {"hit": False}

        def _classify_from_payload(payload: dict[str, Any]) -> Any:
            c_eng = str(payload.get("category_engine") or "llm")
            i_eng = str(payload.get("industry_engine") or "llm")
            c_hit = CategoryHit(
                str(payload.get("category") or ""),
                float(payload.get("category_confidence") or 0.0),
                "",
                c_eng,
            )
            i_hit = IndustryHit(
                str(payload.get("industry") or ""),
                float(payload.get("industry_confidence") or 0.0),
                "",
                i_eng,
            )
            if categories and industries:
                return ClassificationHit(c_hit, i_hit)
            if categories:
                return c_hit
            return i_hit

        def _classify_pack(value: Any) -> dict[str, Any] | None:
            cat = None
            ind = None
            if categories and industries:
                cat = getattr(value, "category", None)
                ind = getattr(value, "industry", None)
            elif categories:
                cat = value
            elif industries:
                ind = value
            else:
                return None

            def _dim(item: Any, id_attr: str) -> tuple[str, float | None, str]:
                if item is None:
                    return "", None, ""
                ident = str(getattr(item, id_attr, "") or "")
                conf = getattr(item, "confidence", None)
                return (
                    ident,
                    float(conf) if ident and isinstance(conf, (int, float)) else None,
                    str(getattr(item, "engine", "") or ""),
                )

            c_id, c_conf, c_eng = _dim(cat, "category_id")
            i_id, i_conf, i_eng = _dim(ind, "industry_id")
            engines = [e for e in (c_eng, i_eng) if e]
            is_llm = bool(engines) and all(e == "llm" for e in engines)
            engine = "llm" if is_llm else (engines[0] if engines else "none")
            fallback = "" if is_llm else (
                "rules_mode" if classify_route.primary == "rules" else "llm_error"
            )
            confs = [c for c in (c_conf, i_conf) if c is not None]
            conf = max(confs) if confs else None
            model = str(getattr(settings, "llm_model", "") or "") if is_llm else ""
            return {
                "result": {
                    "category": c_id,
                    "category_confidence": c_conf,
                    "category_engine": c_eng,
                    "industry": i_id,
                    "industry_confidence": i_conf,
                    "industry_engine": i_eng,
                },
                "engine": engine,
                "model": model,
                "prompt_version": classify_prompt,
                "degraded": not is_llm,
                "fallback_reason": fallback,
                "confidence": conf,
                "meta": {
                    "wp6": {
                        "engine": engine,
                        "model": model,
                        "prompt_version": classify_prompt,
                        "fallback_reason": fallback,
                    },
                    "confidence": conf,
                    "rule_version": "",
                },
            }

        def _run_classify() -> Any:
            if not (categories or industries):
                return None
            engine_mode = "rules" if classify_route.primary == "rules" else None

            def _call() -> Any:
                if categories and industries:
                    # 双维度都启用时合并为一次 LLM 调用；两个维度在内部独立校验、互不污染。
                    return classify_article_and_industry(
                        settings, llm, categories, industries, art.title, art.body,
                        engine_mode=engine_mode,
                    )
                if categories:
                    return classify_article(
                        settings, llm, categories, art.title, art.body, engine_mode=engine_mode
                    )
                return classify_industry(
                    settings, llm, industries, art.title, art.body, engine_mode=engine_mode
                )

            value, cached = _cached(
                "classify", article_id, source, _call, _classify_from_payload, _classify_pack
            )
            classify_cache_hit["hit"] = cached
            return value

        with telemetry.stage_scope(
            "classify", prompt_version=classify_prompt, settings=settings
        ) as classify_state:
            classification = _run_classify()
            if classification is not None:
                if categories and industries:
                    hit = classification.category
                    industry_hit = classification.industry
                elif categories:
                    hit = classification
                elif industries:
                    industry_hit = classification
            engines = [
                str(getattr(item, "engine", "") or "")
                for item in (hit, industry_hit)
                if item is not None
            ]
            if classify_cache_hit["hit"]:
                classify_state.finish("cache")
            elif "llm" in engines:
                classify_state.finish("llm")
            elif "rules" in engines:
                classify_state.finish("rules")
            else:
                classify_state.finish("none")
        if categories or industries:
            stage_primary_ok["classify"] = bool(engines) and all(e == "llm" for e in engines)
        else:
            stage_primary_ok["classify"] = True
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
        relevance_upstream = {
            "category": result.category,
            "category_confidence": score_confidence,
            "category_engine": result.category_engine,
            "industry": result.industry,
            "industry_engine": result.industry_engine,
        }
        relevance_cache_hit = {"hit": False}

        def _relevance_from_payload(payload: dict[str, Any]) -> Any:
            return RelevanceHit(
                float(payload.get("relevance_score") or 0.0),
                str(payload.get("relevance_engine") or "llm"),
                str(payload.get("relevance_reason") or ""),
            )

        def _relevance_pack(hit_obj: Any) -> dict[str, Any]:
            engine = str(getattr(hit_obj, "engine", "") or "")
            is_llm = engine == "llm"
            fallback = "" if is_llm else (
                "rules_mode" if relevance_route.primary == "rules" else "llm_error"
            )
            model = str(getattr(settings, "llm_model", "") or "") if is_llm else ""
            return {
                "result": {
                    "relevance_score": float(hit_obj.score),
                    "relevance_engine": engine,
                    "relevance_reason": str(hit_obj.reason),
                },
                "engine": engine,
                "model": model,
                "prompt_version": RELEVANCE_PROMPT_VERSION,
                "degraded": not is_llm,
                "fallback_reason": fallback,
                "confidence": float(hit_obj.score),
                "meta": {
                    "wp6": {
                        "engine": engine,
                        "model": model,
                        "prompt_version": RELEVANCE_PROMPT_VERSION,
                        "fallback_reason": fallback,
                    },
                    "confidence": float(hit_obj.score),
                    "rule_version": "",
                },
            }

        def _run_relevance() -> Any:
            def _call() -> Any:
                return score_relevance(
                    settings,
                    llm,
                    title=art.title,
                    body=art.body or "",
                    category=score_category,
                    category_confidence=score_confidence,
                    engine_mode="rules" if relevance_route.primary == "rules" else None,
                )

            value, cached = _cached(
                "relevance", article_id, source, _call,
                _relevance_from_payload, _relevance_pack,
                upstream_digest=relevance_upstream,
                allow_store=bool(stage_primary_ok["classify"]),
            )
            relevance_cache_hit["hit"] = cached
            return value

        relevance_hit = _traced_stage(
            "relevance",
            RELEVANCE_PROMPT_VERSION,
            settings,
            _run_relevance,
            lambda hit_: hit_.engine,
            cache_hit_of=lambda: relevance_cache_hit["hit"],
        )
        result.relevance_score = relevance_hit.score
        result.relevance_engine = relevance_hit.engine
        result.relevance_reason = relevance_hit.reason
        stage_primary_ok["relevance"] = str(relevance_hit.engine) == "llm"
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
                value_cache_hit = {"hit": False}

                def _value_pack(payload_v: Any) -> dict[str, Any] | None:
                    if not isinstance(payload_v, dict):
                        return None
                    engine_v = str(payload_v.get("engine") or "")
                    is_llm = engine_v == "llm"
                    if engine_v == "deterministic":
                        fallback_v = "other_cap_short_circuit"
                    elif is_llm:
                        fallback_v = ""
                    elif engine_v == "rules":
                        fallback_v = (
                            "rules_mode" if value_route.primary == "rules" else "llm_error"
                        )
                    else:
                        fallback_v = "llm_error"
                    model_v = str(
                        payload_v.get("model") or (getattr(settings, "llm_model", "") if is_llm else "")
                        or ""
                    )
                    prompt_v = str(payload_v.get("prompt_version") or valuation.PROMPT_VERSION)
                    return {
                        "result": payload_v,
                        "engine": engine_v,
                        "model": model_v,
                        "prompt_version": prompt_v,
                        "degraded": not is_llm,
                        "fallback_reason": fallback_v,
                        "confidence": payload_v.get("value_score"),
                        "meta": {
                            "wp6": {
                                "engine": engine_v,
                                "model": model_v,
                                "prompt_version": prompt_v,
                                "fallback_reason": fallback_v,
                            },
                            "confidence": payload_v.get("value_score"),
                            "rule_version": (
                                stage_routing.rule_version_for("value")
                                if engine_v in ("rules", "deterministic")
                                else ""
                            ),
                        },
                    }

                def _run_value() -> Any:
                    def _call() -> Any:
                        return valuation.score_article_value(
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
                        )

                    value_upstream = {
                        "category": score_category,
                        "category_confidence": score_confidence,
                        "category_engine": result.category_engine,
                        "flat_fields": extraction_fields,
                        "extract_engine": (
                            str(getattr(result.results[0], "engine", ""))
                            if result.results
                            else "none"
                        ),
                        "tag_engine": result.tag_engine or "",
                        "tags": [
                            {
                                "tag": h.tag_id,
                                "confidence": h.confidence,
                                "engine": h.engine,
                            }
                            for h in (result.hits or [])
                        ],
                    }
                    value_v, cached_v = _cached(
                        "value", article_id, source, _call,
                        lambda cached_payload: cached_payload,
                        _value_pack,
                        upstream_digest=value_upstream,
                        allow_store=bool(
                            stage_primary_ok["classify"]
                            and stage_primary_ok["tags"]
                            and stage_primary_ok["extract"]
                        ),
                    )
                    value_cache_hit["hit"] = cached_v
                    return value_v

                result.value_result = _traced_stage(
                    "value",
                    valuation.PROMPT_VERSION,
                    settings,
                    _run_value,
                    lambda payload: (payload or {}).get("engine", ""),
                    fallback_reason_of=lambda payload: (
                        "other_cap_short_circuit"
                        if (payload or {}).get("engine") == "deterministic"
                        else None
                    ),
                    cache_hit_of=lambda: value_cache_hit["hit"],
                )
                payload = result.value_result or {}
                value_engine = str(payload.get("engine") or "")
                stage_primary_ok["value"] = value_engine == "llm"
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
                stage_primary_ok["tags"] = False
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
                stage_primary_ok["tags"] = False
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
        tags_upstream = {
            "category": result.category,
            "category_confidence": result.category_confidence,
            "category_engine": result.category_engine,
            "scope": sorted(str(getattr(t, "id", "")) for t in scope),
        }
        tags_cache_hit = {"hit": False}

        def _tags_from_payload(payload: dict[str, Any]) -> tuple[list[Any], str]:
            hits_value = payload.get("hits")
            raw_hits: list[Any] = hits_value if isinstance(hits_value, list) else []
            out_hits = [
                TagHit(
                    tag_id=str(item.get("tag") or ""),
                    confidence=float(item.get("confidence") or 0.0),
                    evidence=str(item.get("evidence") or ""),
                    engine=str(item.get("engine") or "llm"),
                )
                for item in raw_hits
                if isinstance(item, dict) and item.get("tag")
            ]
            return out_hits, str(payload.get("tag_engine") or "")

        def _tags_pack(value: Any) -> dict[str, Any] | None:
            if not isinstance(value, tuple) or len(value) != 2:
                return None
            pack_hits, engine = value
            is_llm = str(engine or "") == "llm" and all(
                str(getattr(h, "engine", "") or "") == "llm" for h in pack_hits
            )
            engine_s = "llm" if is_llm else str(engine or "none")
            fallback = "" if is_llm else (
                "rules_mode" if tags_route.primary == "rules" else "llm_error"
            )
            model = str(getattr(settings, "llm_model", "") or "") if is_llm else ""
            conf = max((float(getattr(h, "confidence", 0.0) or 0.0) for h in pack_hits), default=0.0)
            return {
                "result": {
                    "hits": [
                        {
                            "tag": str(getattr(h, "tag_id", "") or ""),
                            "confidence": float(getattr(h, "confidence", 0.0) or 0.0),
                            "evidence": str(getattr(h, "evidence", "") or ""),
                            "engine": str(getattr(h, "engine", "") or ""),
                        }
                        for h in pack_hits
                    ],
                    "tag_engine": str(engine or ""),
                },
                "engine": engine_s,
                "model": model,
                "prompt_version": TAGGING_PROMPT_VERSION,
                "degraded": not is_llm,
                "fallback_reason": fallback,
                "confidence": conf,
                "meta": {
                    "wp6": {
                        "engine": engine_s,
                        "model": model,
                        "prompt_version": TAGGING_PROMPT_VERSION,
                        "fallback_reason": fallback,
                    },
                    "confidence": conf,
                    "rule_version": "",
                },
            }

        def _run_tags() -> Any:
            def _call() -> Any:
                return tag_article(
                    settings,
                    llm,
                    scope,
                    art.title,
                    art.body,
                    engine_mode="rules" if tags_route.primary == "rules" else None,
                )

            value, cached = _cached(
                "tags", article_id, source, _call, _tags_from_payload, _tags_pack,
                upstream_digest=tags_upstream,
                allow_store=bool(stage_primary_ok["classify"]),
            )
            tags_cache_hit["hit"] = cached
            return value

        hits, tag_engine = _traced_stage(
            "tags",
            TAGGING_PROMPT_VERSION,
            settings,
            _run_tags,
            lambda pair: pair[1],
            cache_hit_of=lambda: tags_cache_hit["hit"],
        )
        result.hits = hits
        result.tag_engine = tag_engine
        stage_primary_ok["tags"] = str(tag_engine or "") == "llm" and all(
            str(getattr(h, "engine", "") or "") == "llm" for h in hits
        )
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
        extract_upstream = {
            "category": result.category,
            "category_confidence": result.category_confidence,
            "category_engine": result.category_engine,
            "tag_engine": result.tag_engine or "",
            "hits": [
                {
                    "tag": h.tag_id,
                    "confidence": h.confidence,
                    "engine": h.engine,
                }
                for h in (hits or [])
            ],
            "extract_body_chars": extract_limit,
            # Bind the cache key to the exact text handed to the extractor:
            # body_html changes (with identical content/raw_content) alter
            # extract_body in normalize modes and must not hit stale results.
            "extract_body_hash": analysis_contract.sha256_prefixed(extract_body or ""),
            "input_budget_mode": str(getattr(settings, "input_budget_mode", "legacy") or "legacy"),
        }
        extract_cache_hit = {"hit": False}

        def _extract_from_payload(payload: dict[str, Any]) -> list[Any]:
            out: list[Any] = []
            results_value = payload.get("results")
            raw_results: list[Any] = results_value if isinstance(results_value, list) else []
            for item in raw_results:
                if not isinstance(item, dict):
                    continue
                fields: list[Any] = []
                for fld in item.get("fields") or []:
                    if not isinstance(fld, dict) or not fld.get("name"):
                        continue
                    span = fld.get("evidence_span")
                    span_tuple = None
                    if isinstance(span, (list, tuple)) and len(span) == 2:
                        try:
                            span_tuple = (int(span[0]), int(span[1]))
                        except (TypeError, ValueError):
                            span_tuple = None
                    raw_warnings = fld.get("warnings")
                    fields.append(
                        FieldValue(
                            name=str(fld.get("name")),
                            value=fld.get("value"),
                            raw_text=str(fld.get("raw_text") or ""),
                            confidence=float(fld.get("confidence") or 0.0),
                            verified=bool(fld.get("verified")),
                            normalized_value=fld.get("normalized_value"),
                            evidence_span=span_tuple,
                            engine=str(fld.get("engine") or ""),
                            version=str(fld.get("version") or ""),
                            warnings=(
                                tuple(str(w) for w in raw_warnings)
                                if isinstance(raw_warnings, list)
                                else ()
                            ),
                        )
                    )
                item_warnings = item.get("warnings")
                out.append(
                    ExtractionResult(
                        schema_id=str(item.get("schema_id") or ""),
                        fields=fields,
                        engine=str(item.get("engine") or "llm"),
                        engine_version=str(item.get("engine_version") or ""),
                        warnings=(
                            tuple(str(w) for w in item_warnings)
                            if isinstance(item_warnings, list)
                            else ()
                        ),
                    )
                )
            return out

        def _extract_pack(value: Any) -> dict[str, Any] | None:
            if not isinstance(value, list) or not value:
                return None
            results_payload: list[dict[str, Any]] = []
            for item_obj in value:
                fields_payload: list[dict[str, Any]] = []
                for fld_obj in getattr(item_obj, "fields", []) or []:
                    fld_payload: dict[str, Any] = {
                        "name": str(fld_obj.name),
                        "value": fld_obj.value,
                        "raw_text": str(fld_obj.raw_text or ""),
                        "confidence": float(fld_obj.confidence),
                        "verified": bool(fld_obj.verified),
                    }
                    normalized = getattr(fld_obj, "normalized_value", None)
                    if normalized is not None:
                        fld_payload["normalized_value"] = normalized
                    span = getattr(fld_obj, "evidence_span", None)
                    if isinstance(span, (tuple, list)) and len(span) == 2:
                        try:
                            fld_payload["evidence_span"] = [int(span[0]), int(span[1])]
                        except (TypeError, ValueError):
                            pass
                    if getattr(fld_obj, "engine", ""):
                        fld_payload["engine"] = str(fld_obj.engine)
                    if getattr(fld_obj, "version", ""):
                        fld_payload["version"] = str(fld_obj.version)
                    fld_warnings = getattr(fld_obj, "warnings", ()) or ()
                    if fld_warnings:
                        fld_payload["warnings"] = [str(w) for w in fld_warnings]
                    fields_payload.append(fld_payload)
                item_payload: dict[str, Any] = {
                    "schema_id": str(item_obj.schema_id),
                    "engine": str(item_obj.engine),
                    "fields": fields_payload,
                }
                if getattr(item_obj, "engine_version", ""):
                    item_payload["engine_version"] = str(item_obj.engine_version)
                item_warnings = getattr(item_obj, "warnings", ()) or ()
                if item_warnings:
                    item_payload["warnings"] = [str(w) for w in item_warnings]
                results_payload.append(item_payload)
            engines = [str(getattr(r, "engine", "") or "") for r in value]
            extract_engine = engines[0] if engines else "none"
            is_llm = bool(engines) and all(e == "llm" for e in engines)
            engine = "llm" if is_llm else (engines[0] if engines else "none")
            fallback = "" if is_llm else "llm_error"
            model = str(getattr(settings, "llm_model", "") or "") if is_llm else ""
            return {
                "result": {
                    "results": results_payload,
                    "extract_engine": extract_engine,
                },
                "engine": engine,
                "model": model,
                "prompt_version": EXTRACTION_PROMPT_VERSION,
                "degraded": not is_llm,
                "fallback_reason": fallback,
                "confidence": None,
                "meta": {
                    "wp6": {
                        "engine": engine,
                        "model": model,
                        "prompt_version": EXTRACTION_PROMPT_VERSION,
                        "fallback_reason": fallback,
                    },
                    "confidence": None,
                    "rule_version": "",
                },
            }

        def _run_extract() -> Any:
            def _call() -> Any:
                return extract_article(
                    extract_settings,
                    llm,
                    schemas,
                    hits,
                    art.title,
                    extract_body,
                    published_at_utc=art.published_at_utc,
                    published_at=art.published_at,
                    category=result.category,
                )

            value, cached = _cached(
                "extract", article_id, source, _call,
                _extract_from_payload, _extract_pack,
                upstream_digest=extract_upstream,
                allow_store=bool(
                    stage_primary_ok["classify"] and stage_primary_ok["tags"]
                ),
            )
            extract_cache_hit["hit"] = cached
            return value

        results = _traced_stage(
            "extract",
            EXTRACTION_PROMPT_VERSION,
            settings,
            _run_extract,
            lambda extracted: (extracted[0].engine if extracted else "none"),
            fallback_reason_of=lambda extracted: (None if extracted else "no_schema"),
            cache_hit_of=lambda: extract_cache_hit["hit"],
        )
        result.results = results
        stage_primary_ok["extract"] = bool(results) and all(
            str(getattr(r, "engine", "") or "") == "llm" for r in results
        )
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


def _apply_legacy_cache_ops(conn, result: _AnalysisResult, settings: Settings) -> None:
    """Main-thread writer applies deferred stage-cache stores/hits/events."""
    ops = getattr(result, "cache_ops", None) or []
    if not ops:
        return
    for op in ops:
        try:
            kind = str(op.get("op") or "")
            if kind == "store":
                key = op.get("key")
                if key is None:
                    continue
                stage_cache.store_stage_cache(
                    conn,
                    key=key,
                    result=op.get("result"),
                    engine=str(op.get("engine") or ""),
                    model=str(op.get("model") or ""),
                    degraded=bool(op.get("degraded")),
                    fallback_reason=str(op.get("fallback_reason") or ""),
                    meta=op.get("meta") if isinstance(op.get("meta"), dict) else {},
                    avoided_tokens_est=int(op.get("avoided_tokens_est") or 0),
                    article_id=str(op.get("article_id") or ""),
                    settings=settings,
                    commit=False,
                    enforce_capacity=False,
                )
            elif kind == "hit":
                entry = op.get("entry")
                if entry is None:
                    continue
                stage_cache.mark_cache_hit(
                    conn,
                    key=op.get("key"),
                    entry=entry,
                    article_id=str(op.get("article_id") or ""),
                    settings=settings,
                    commit=False,
                    duration_ms=int(op.get("duration_ms") or 0),
                )
            elif kind == "event":
                stage_cache.record_cache_event(
                    conn,
                    event=str(op.get("event") or "miss"),
                    reason=str(op.get("reason") or ""),
                    stage=str(op.get("stage") or ""),
                    cache_key=str(op.get("cache_key") or ""),
                    duration_ms=int(op.get("duration_ms") or 0),
                    size_bytes=int(op.get("size_bytes") or 0),
                    settings=settings,
                    commit=False,
                )
        except Exception:
            LOG.debug("legacy stage_cache 延迟写入失败（忽略）", exc_info=False)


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
    cache_ctx: _LegacyStageCache | None = None
    if bool(getattr(settings, "stage_cache_enabled", True)) and int(
        getattr(settings, "stage_cache_ttl_seconds", 0) or 0
    ) > 0:
        try:
            cache_ctx = _LegacyStageCache(settings, analysis_contract.configured_namespace())
        except Exception:
            LOG.debug("legacy stage_cache 初始化失败（禁用本次缓存）", exc_info=False)
            cache_ctx = None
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
                    if cache_ctx is not None:
                        _apply_legacy_cache_ops(conn, result, settings)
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
                        cache=cache_ctx,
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
        if cache_ctx is not None:
            try:
                stage_cache.enforce_cache_capacity(conn, settings=settings, commit=True)
            except Exception:
                LOG.debug("legacy stage_cache 容量清理失败（忽略）", exc_info=False)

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
        if cache_ctx is not None:
            cache_ctx.close()
        conn.close()


def connect(settings: Settings) -> sqlite3.Connection:
    return db.connect(settings.db_path)
