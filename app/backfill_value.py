"""Backfill article value scores (v2) into the versioned score table."""

from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from app import analysis_contract, db, shadow_results, stage_routing, telemetry, valuation
from app.llm import LLMClient, LLMPauseError
from app.model_runtime import LocalModelRuntime
from app.pipeline import connect
from app.settings import Settings

LOG = logging.getLogger("news_insight.backfill_value")


def _flat_extractions(article: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fields in (article.get("extractions") or {}).values():
        if not isinstance(fields, dict):
            continue
        for name, cell in fields.items():
            value = cell.get("value") if isinstance(cell, dict) else cell
            if value not in (None, "", [], {}):
                out[str(name)] = value
    return out


def _eligible_rows(conn, version: str, *, force: bool) -> list[dict[str, Any]]:
    condition = "" if force else "(v.article_id IS NULL OR v.engine = 'rules')"
    sql = (
        "SELECT a.article_id, a.category, a.relevance_score, COALESCE(v.engine, '') AS old_engine"
        " FROM analyzed_articles a"
        " LEFT JOIN article_value_scores v ON v.article_id = a.article_id AND v.score_version = ?"
        + (" WHERE " + condition if condition else "")
        # 缺失行永远优先；规则兜底行其次。否则 LLM 持续失败时规则行会占满 --limit，
        # 排在后面的缺失文章永远轮不到（且每次被重复重写）。
        + " ORDER BY CASE WHEN v.article_id IS NULL THEN 0 ELSE 1 END, a.article_id"
    )
    return [dict(row) for row in conn.execute(sql, (version,)).fetchall()]


def _pick(rows: list[dict[str, Any]], *, limit: int, sample: int | None) -> list[dict[str, Any]]:
    if sample is None:
        return rows[:limit]
    target = min(sample, limit)
    if target <= 0:
        return []
    buckets: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        score = row.get("relevance_score")
        band = "missing" if score is None else ("high" if score >= 0.795 else ("medium" if score >= 0.6 else "low"))
        buckets.setdefault((str(row.get("category") or ""), band), []).append(row)
    picked: list[dict[str, Any]] = []
    keys = sorted(buckets)
    idx = 0
    while len(picked) < target:
        progressed = False
        for key in keys:
            bucket = buckets[key]
            if idx < len(bucket):
                picked.append(bucket[idx])
                progressed = True
                if len(picked) >= target:
                    break
        if not progressed:
            break
        idx += 1
    return picked


def _build_embed_runtime(settings: Settings) -> LocalModelRuntime | None:
    if settings.embedding_backend == "none":
        return None
    try:
        runtime = LocalModelRuntime(
            embed_model=settings.local_embed_model,
            rerank_model="",
            cache_dir=settings.local_model_cache,
            threads=settings.local_model_threads,
            dim=settings.embedding_dim,
            rerank_enabled=False,
            manifest_path=str(getattr(settings, "model_manifest_path", "") or ""),
            embed_sha256=str(getattr(settings, "local_embed_sha256", "") or ""),
            embed_revision=str(getattr(settings, "local_embed_revision", "") or ""),
        )
        return runtime if runtime.load() else None
    except Exception:
        LOG.exception("加载价值分嵌入模型失败，本次跳过语义辅助特征")
        return None


def _score_one(
    settings: Settings,
    llm: LLMClient,
    row: dict[str, Any],
    *,
    rubric: dict[str, Any],
    runtime: LocalModelRuntime | None,
    prototype_index: dict[str, Any] | None,
) -> tuple[str, dict[str, Any]]:
    article_id = str(row["article_id"])
    route = stage_routing.resolve_stage_route(
        settings, "value", source=str(row.get("source") or ""),
        article_id=article_id,
    )
    with telemetry.run_scope(
        trace_id=telemetry.new_trace_id(),
        article_ref=telemetry.pseudonym(article_id),
    ):
        with telemetry.stage_scope(
            "value", prompt_version=valuation.PROMPT_VERSION, settings=settings
        ) as state:
            result = valuation.score_article_value(
                settings,
                llm,
                title=str(row.get("title") or ""),
                body=str(row.get("body") or ""),
                category=str(row.get("category") or ""),
                category_confidence=row.get("category_confidence"),
                extractions=row.get("extractions") or {},
                source=str(row.get("source") or ""),
                published_at=row.get("published_at"),
                runtime=runtime,
                prototype_index=prototype_index,
                rubric=rubric,
                engine_mode="rules" if route.primary == "rules" else None,
            )
            engine = str(result.get("engine") or "")
            state.finish(
                engine,
                fallback_reason=(
                    "other_cap_short_circuit" if engine == "deterministic"
                    else ("rules_mode" if route.primary == "rules" and engine == "rules" else None)
                ),
            )
    return article_id, result


def backfill_values(
    settings: Settings,
    *,
    limit: int = 50,
    version: str = "value-v2",
    dry_run: bool = False,
    force: bool = False,
    sample: int | None = None,
    workers: int | None = None,
) -> dict[str, Any]:
    """Compute v2 value scores for missing / rules-fallback rows (or all with force).

    Limit is the max rows processed this run; sample enables deterministic round-robin
    selection across category × old-score strata (useful for pilot sets). LLM failures
    fall back to engine=rules (stored for audit and retried by a later run).
    """
    if limit < 0:
        raise ValueError(f"limit 不能为负数（收到 {limit}）")
    if sample is not None and sample <= 0:
        raise ValueError(f"sample 必须为正整数（收到 {sample}）")
    if version != valuation.SCORE_VERSION:
        raise ValueError(f"暂只支持评分版本 {valuation.SCORE_VERSION}（收到 {version}）")
    db.init_db(settings.db_path)
    conn = connect(settings)
    started = time.monotonic()
    llm: LLMClient | None = None
    try:
        eligible = _eligible_rows(conn, version, force=force)
        picked = _pick(eligible, limit=limit, sample=sample)
        stats_before = db.value_score_stats(conn, score_version=version)
        if dry_run:
            return {
                "version": version,
                "dry_run": True,
                "eligible": len(eligible),
                "selected": len(picked),
                "remaining": len(eligible) - len(picked),
                "existing": stats_before["total"],
                "bands": stats_before["bands"],
            }
        if not picked:
            stats = db.value_score_stats(conn, score_version=version)
            return {
                "version": version,
                "dry_run": False,
                "eligible": len(eligible),
                "selected": 0,
                "written": 0,
                "errors": 0,
                "rules": 0,
                "remaining": len(eligible),
                "bands": stats["bands"],
                "engines": stats["engines"],
                "statuses": stats["statuses"],
                "elapsed_seconds": round(time.monotonic() - started, 2),
            }
        rubric = valuation._resolve_rubric(settings, None)
        llm = LLMClient(settings)
        runtime = None
        prototype_index = None
        detail_by_id: dict[str, dict[str, Any]] = {}
        for row in picked:
            article = db.get_article(conn, str(row["article_id"]))
            if article is None:
                continue
            article["extractions"] = _flat_extractions(article)
            detail_by_id[str(row["article_id"])] = article
        workers = workers if workers is not None else settings.value_backfill_workers
        workers = max(1, min(int(workers), 32, len(detail_by_id) or 1))
        LOG.info("待回填价值分 %d 篇（版本 %s），并发=%d，评分口径=%s", len(detail_by_id), version, workers, valuation.PROMPT_VERSION)
        results: list[tuple[str, dict[str, Any]]] = []
        errors = 0
        if workers == 1 or len(detail_by_id) <= 1:
            for article in detail_by_id.values():
                try:
                    results.append(_score_one(settings, llm, article, rubric=rubric, runtime=runtime, prototype_index=prototype_index))
                except LLMPauseError:
                    raise
                except Exception as exc:
                    errors += 1
                    LOG.warning(
                        "价值分 v2 评分失败 article_ref=%s error=%s",
                        telemetry.pseudonym(article.get("article_id")),
                        telemetry.safe_error_summary(exc, settings),
                    )
        else:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {
                    executor.submit(_score_one, settings, llm, article, rubric=rubric, runtime=runtime, prototype_index=prototype_index): article["article_id"]
                    for article in detail_by_id.values()
                }
                for fut in as_completed(futures):
                    try:
                        results.append(fut.result())
                    except LLMPauseError:
                        raise
                    except Exception as exc:
                        errors += 1
                        LOG.warning(
                            "价值分 v2 评分失败 article_ref=%s error=%s",
                            telemetry.pseudonym(futures[fut]),
                            telemetry.safe_error_summary(exc, settings),
                        )
        written = 0
        rules = 0
        for article_id, result in results:
            try:
                if db.save_value_score(conn, article_id=article_id, result=result, score_version=version, commit=True):
                    written += 1
                    if result.get("engine") == "rules":
                        rules += 1
                    article = detail_by_id.get(article_id) or {}
                    route = stage_routing.resolve_stage_route(
                        settings, "value", source=str(article.get("source") or ""),
                        article_id=article_id,
                    )
                    value_engine = str(result.get("engine") or "rules")
                    value_fallback = ""
                    if value_engine == "deterministic":
                        value_fallback = "other_cap_short_circuit"
                    elif value_engine == "rules":
                        value_fallback = stage_routing.legacy_fallback_reason(
                            settings, llm, primary_rules=(route.primary == "rules")
                        )
                    meta = stage_routing.build_stage_metadata(
                        stage="value",
                        engine=value_engine,
                        confidence=result.get("value_score"),
                        fallback_reason=value_fallback,
                        model_version=str(result.get("model") or ""),
                        prompt_version=str(
                            result.get("prompt_version") or valuation.PROMPT_VERSION
                        ),
                        rule_version=(
                            stage_routing.rule_version_for("value")
                            if value_engine in ("rules", "deterministic")
                            else ""
                        ),
                        route=route,
                    )
                    db.merge_engine_metadata(
                        conn,
                        article_id=article_id,
                        stage="value",
                        metadata=meta,
                        commit=True,
                    )
                    if route.shadow and result.get("engine") != "deterministic":
                        try:
                            candidate = valuation.score_article_value(
                                settings, llm,
                                title=str(article.get("title") or ""),
                                body=str(article.get("body") or ""),
                                category=str(article.get("category") or ""),
                                category_confidence=article.get("category_confidence"),
                                extractions=article.get("extractions") or {},
                                source=str(article.get("source") or ""),
                                published_at=article.get("published_at"),
                                runtime=runtime,
                                prototype_index=prototype_index,
                                rubric=rubric,
                                engine_mode="rules",
                            )
                            shadow_row = shadow_results.build_value_shadow_row(
                                namespace=analysis_contract.configured_namespace(),
                                article_id=article_id,
                                source=str(article.get("source") or ""),
                                baseline=result,
                                candidate=candidate,
                                baseline_model=str(getattr(settings, "llm_model", "") or ""),
                                baseline_prompt_version=valuation.PROMPT_VERSION,
                                baseline_fallback_reason=(
                                    "rules_mode" if result.get("engine") == "rules" else ""
                                ),
                                ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                            )
                            if shadow_row is not None:
                                shadow_results.insert_shadow_rows(conn, [shadow_row])
                        except Exception:
                            LOG.debug("value shadow 回填记录失败（忽略）")
                else:
                    errors += 1
                    LOG.warning(
                        "价值分写入跳过（文章不存在） article_ref=%s",
                        telemetry.pseudonym(article_id),
                    )
            except Exception as exc:
                errors += 1
                LOG.warning(
                    "保存价值分失败 article_ref=%s error=%s",
                    telemetry.pseudonym(article_id),
                    telemetry.safe_error_summary(exc, settings),
                )
        remaining_rows = _eligible_rows(conn, version, force=False)
        stats = db.value_score_stats(conn, score_version=version)
        elapsed = round(time.monotonic() - started, 2)
        LOG.info("价值分回填结束：写入 %d，错误 %d，剩余 %d，耗时 %.1fs", written, errors, len(remaining_rows), elapsed)
        return {
            "version": version,
            "dry_run": False,
            "eligible": len(eligible),
            "selected": len(detail_by_id),
            "written": written,
            "errors": errors,
            "rules": rules,
            "remaining": len(remaining_rows),
            "bands": stats["bands"],
            "engines": stats["engines"],
            "statuses": stats["statuses"],
            "avg": stats["avg"],
            "elapsed_seconds": elapsed,
            "workers": workers,
        }
    finally:
        if llm is not None:
            llm.close()
        conn.close()
