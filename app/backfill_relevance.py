"""Backfill the semantic relevance score for already analyzed articles.

Re-running `analyze --force` would repeat tagging and extraction, which are the
expensive LLM calls whose answers already exist. This module only fills the
relevance columns; every other derived field is left untouched.
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from app import analysis_contract, db, shadow_results, stage_routing, telemetry
from app.llm import LLMClient, LLMPauseError
from app.pipeline import connect
from app.relevance import (
    RELEVANCE_PROMPT_VERSION,
    RelevanceHit,
    rule_relevance_hit,
    score_relevance,
)
from app.settings import Settings

LOG = logging.getLogger("news_insight.backfill_relevance")


def _missing_relevance(conn, limit: int) -> list[dict[str, Any]]:
    limit = max(limit, 0)
    rows = conn.execute(
        "SELECT article_id, source, title, body, category, category_confidence FROM analyzed_articles"
        " WHERE relevance_score IS NULL"
        " ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC"
        " LIMIT ?",
        (limit,),
    ).fetchall()
    return [dict(row) for row in rows]


def _score(settings: Settings, llm: LLMClient, row: dict[str, Any]) -> tuple[str, RelevanceHit]:
    route = stage_routing.resolve_stage_route(
        settings, "relevance", source=str(row.get("source") or ""),
        article_id=str(row.get("article_id") or ""),
    )
    with telemetry.run_scope(
        trace_id=telemetry.new_trace_id(),
        article_ref=telemetry.pseudonym(row["article_id"]),
    ):
        with telemetry.stage_scope(
            "relevance", prompt_version=RELEVANCE_PROMPT_VERSION, settings=settings
        ) as state:
            hit = score_relevance(
                settings,
                llm,
                title=row["title"] or "",
                body=row["body"] or "",
                category=row["category"] or "",
                category_confidence=row["category_confidence"],
                engine_mode="rules" if route.primary == "rules" else None,
            )
            state.finish(
                hit.engine,
                fallback_reason=(
                    "rules_mode" if route.primary == "rules" and hit.engine == "rules" else None
                ),
            )
    return row["article_id"], hit


def backfill_relevance(settings: Settings, *, limit: int = 500, workers: int | None = None) -> dict[str, Any]:
    if limit < 0:
        raise ValueError(f"limit 不能为负数（收到 {limit}）")
    db.init_db(settings.db_path)
    conn = connect(settings)
    llm = LLMClient(settings)
    scanned = analyzed = skipped = errors = 0
    engines: dict[str, int] = {}
    try:
        rows = _missing_relevance(conn, limit)
        scanned = len(rows)
        if not rows:
            remaining = conn.execute(
                "SELECT COUNT(*) FROM analyzed_articles WHERE relevance_score IS NULL"
            ).fetchone()[0]
            return {
                "scanned": 0,
                "analyzed": 0,
                "skipped": 0,
                "errors": 0,
                "remaining": int(remaining),
                "engines": {},
            }
        workers = workers if workers is not None else settings.analyze_concurrency
        workers = max(1, min(int(workers), 100, len(rows)))
        row_by_id = {str(r["article_id"]): r for r in rows}
        LOG.info("待回填语义相关性 %d 篇，并发=%d", len(rows), workers)
        results: list[tuple[str, RelevanceHit]] = []
        if workers == 1:
            for row in rows:
                try:
                    results.append(_score(settings, llm, row))
                except LLMPauseError:
                    raise
                except Exception as exc:
                    LOG.warning(
                        "语义相关性评分失败 article_ref=%s error=%s",
                        telemetry.pseudonym(row["article_id"]),
                        telemetry.safe_error_summary(exc, settings),
                    )
                    errors += 1
        else:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {executor.submit(_score, settings, llm, row): row for row in rows}
                for future in as_completed(futures):
                    row = futures[future]
                    try:
                        results.append(future.result())
                    except LLMPauseError:
                        raise
                    except Exception as exc:
                        LOG.warning(
                            "语义相关性评分失败 article_ref=%s error=%s",
                            telemetry.pseudonym(row["article_id"]),
                            telemetry.safe_error_summary(exc, settings),
                        )
                        errors += 1
        for article_id, hit in results:
            row = row_by_id.get(str(article_id), {})
            route = stage_routing.resolve_stage_route(
                settings, "relevance", source=str(row.get("source") or ""),
                article_id=str(article_id),
            )
            if llm.available and hit.engine == "rules" and route.primary != "rules":
                # score_relevance falls back to a rule score on a transient
                # LLM error; set_relevance only fills NULL rows, so persisting
                # that would pin a low-quality score forever.  Treat as failed.
                errors += 1
                LOG.warning(
                    "语义相关性 LLM 失败，跳过不落规则分 article_ref=%s",
                    telemetry.pseudonym(article_id),
                )
                continue
            if db.set_relevance(
                conn,
                article_id=article_id,
                score=hit.score,
                engine=hit.engine,
                reason=hit.reason,
                commit=False,
            ):
                analyzed += 1
                engines[hit.engine] = engines.get(hit.engine, 0) + 1
                meta = stage_routing.build_stage_metadata(
                    stage="relevance",
                    engine=hit.engine,
                    confidence=hit.score,
                    fallback_reason=(
                        stage_routing.legacy_fallback_reason(
                            settings, llm, primary_rules=(route.primary == "rules")
                        )
                        if hit.engine == "rules"
                        else ""
                    ),
                    model_version=str(getattr(settings, "llm_model", "") or ""),
                    prompt_version=RELEVANCE_PROMPT_VERSION,
                    rule_version=(
                        stage_routing.rule_version_for("relevance")
                        if hit.engine == "rules"
                        else ""
                    ),
                    route=route,
                )
                db.merge_engine_metadata(
                    conn,
                    article_id=str(article_id),
                    stage="relevance",
                    metadata=meta,
                    commit=False,
                )
                if route.shadow:
                    try:
                        candidate = rule_relevance_hit(
                            title=str(row.get("title") or ""),
                            body=str(row.get("body") or ""),
                            category=str(row.get("category") or ""),
                            category_confidence=row.get("category_confidence"),
                        )
                        shadow_row = shadow_results.build_relevance_shadow_row(
                            namespace=analysis_contract.configured_namespace(),
                            article_id=str(article_id),
                            source=str(row.get("source") or ""),
                            baseline=hit,
                            candidate=candidate,
                            baseline_model=str(getattr(settings, "llm_model", "") or ""),
                            baseline_prompt_version=RELEVANCE_PROMPT_VERSION,
                            baseline_fallback_reason=(
                                "rules_mode" if hit.engine == "rules" else ""
                            ),
                            ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                        )
                        if shadow_row is not None:
                            shadow_results.insert_shadow_rows(conn, [shadow_row])
                    except Exception:
                        LOG.debug("relevance shadow 回填记录失败（忽略）")
            else:
                skipped += 1
        conn.commit()
        remaining = conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles WHERE relevance_score IS NULL"
        ).fetchone()[0]
    finally:
        conn.close()
        llm.close()
    return {
        "scanned": scanned,
        "analyzed": analyzed,
        "skipped": skipped,
        "errors": errors,
        "remaining": int(remaining),
        "engines": engines,
    }
