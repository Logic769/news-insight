"""Backfill the controlled industry field for already analyzed articles.

Analyzing 480 rows with `analyze --force` would re-run tagging and extraction
(expensive LLM calls whose answers already exist). This module only fills the
industry columns; every other derived field is left untouched.
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from app import analysis_contract, db, shadow_results, stage_routing, telemetry
from app.llm import LLMClient, LLMPauseError
from app.pipeline import connect
from app.settings import Settings
from app.tagging import INDUSTRY_PROMPT_VERSION, IndustryHit, classify_industry, load_industries

LOG = logging.getLogger("news_insight.backfill_industries")


def _missing_industries(conn, limit: int) -> list[dict[str, Any]]:
    limit = max(limit, 0)
    rows = conn.execute(
        "SELECT article_id, source, title, body FROM analyzed_articles"
        " WHERE industry IS NULL OR industry = ''"
        " ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC"
        " LIMIT ?",
        (limit,),
    ).fetchall()
    return [dict(row) for row in rows]


def _classify(settings: Settings, llm: LLMClient, industries, row: dict[str, Any]) -> tuple[str, IndustryHit]:
    route = stage_routing.resolve_stage_route(
        settings, "classify", source=str(row.get("source") or ""),
        article_id=str(row.get("article_id") or ""),
    )
    with telemetry.run_scope(
        trace_id=telemetry.new_trace_id(),
        article_ref=telemetry.pseudonym(row["article_id"]),
    ):
        with telemetry.stage_scope(
            "classify", prompt_version=INDUSTRY_PROMPT_VERSION, settings=settings
        ) as state:
            hit = classify_industry(
                settings, llm, industries, row["title"] or "", row["body"] or "",
                engine_mode="rules" if route.primary == "rules" else None,
            )
            state.finish(
                hit.engine,
                fallback_reason=(
                    "rules_mode" if route.primary == "rules" and hit.engine == "rules" else None
                ),
            )
    return row["article_id"], hit


def backfill_industries(settings: Settings, *, limit: int = 500, workers: int | None = None) -> dict[str, Any]:
    if limit < 0:
        raise ValueError(f"limit 不能为负数（收到 {limit}）")
    db.init_db(settings.db_path)
    _, industries = load_industries(settings.vocab_dir)
    if not industries:
        raise RuntimeError("industries.json 不存在或为空，无法回填行业")
    conn = connect(settings)
    llm = LLMClient(settings)
    scanned = analyzed = skipped = errors = 0
    engines: dict[str, int] = {}
    try:
        rows = _missing_industries(conn, limit)
        scanned = len(rows)
        if not rows:
            remaining = conn.execute(
                "SELECT COUNT(*) FROM analyzed_articles WHERE industry IS NULL OR industry = ''"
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
        LOG.info("待回填行业 %d 篇，并发=%d", len(rows), workers)
        results: list[tuple[str, IndustryHit]] = []
        if workers == 1:
            for row in rows:
                try:
                    results.append(_classify(settings, llm, industries, row))
                except LLMPauseError:
                    raise
                except Exception as exc:
                    LOG.warning(
                        "行业分类失败 article_ref=%s error=%s",
                        telemetry.pseudonym(row["article_id"]),
                        telemetry.safe_error_summary(exc, settings),
                    )
                    errors += 1
        else:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {executor.submit(_classify, settings, llm, industries, row): row for row in rows}
                for future in as_completed(futures):
                    row = futures[future]
                    try:
                        results.append(future.result())
                    except LLMPauseError:
                        raise
                    except Exception as exc:
                        LOG.warning(
                            "行业分类失败 article_ref=%s error=%s",
                            telemetry.pseudonym(row["article_id"]),
                            telemetry.safe_error_summary(exc, settings),
                        )
                        errors += 1
        for article_id, hit in results:
            row = row_by_id.get(str(article_id), {})
            route = stage_routing.resolve_stage_route(
                settings, "classify", source=str(row.get("source") or ""),
                article_id=str(article_id),
            )
            if not hit.industry_id:
                skipped += 1
                continue
            if db.set_industry(
                conn,
                article_id=article_id,
                industry=hit.industry_id,
                confidence=hit.confidence,
                engine=hit.engine,
                commit=False,
            ):
                analyzed += 1
                engines[hit.engine] = engines.get(hit.engine, 0) + 1
                meta = stage_routing.build_stage_metadata(
                    stage="classify",
                    engine=hit.engine,
                    confidence=hit.confidence,
                    fallback_reason=(
                        stage_routing.legacy_fallback_reason(
                            settings, llm, primary_rules=(route.primary == "rules")
                        )
                        if hit.engine == "rules"
                        else ""
                    ),
                    model_version=str(getattr(settings, "llm_model", "") or ""),
                    prompt_version=INDUSTRY_PROMPT_VERSION,
                    rule_version=(
                        stage_routing.rule_version_for("classify", "industry")
                        if hit.engine == "rules"
                        else ""
                    ),
                    dimension="industry",
                    route=route,
                )
                db.merge_engine_metadata(
                    conn,
                    article_id=str(article_id),
                    stage="classify",
                    metadata={"industry": meta},
                    commit=False,
                )
                if route.shadow:
                    try:
                        candidate = classify_industry(
                            settings, llm, industries, str(row.get("title") or ""),
                            str(row.get("body") or ""), engine_mode="rules",
                        )
                        rows_shadow = shadow_results.build_classify_shadow_rows(
                            namespace=analysis_contract.configured_namespace(),
                            article_id=str(article_id),
                            source=str(row.get("source") or ""),
                            baseline_category=None,
                            baseline_industry=hit,
                            candidate_category=None,
                            candidate_industry=candidate,
                            baseline_engine="",
                            baseline_model=str(getattr(settings, "llm_model", "") or ""),
                            baseline_prompt_version=INDUSTRY_PROMPT_VERSION,
                            baseline_rule_version="",
                            baseline_fallback_reason=(
                                "rules_mode" if hit.engine == "rules" else ""
                            ),
                            ref_key=str(getattr(settings, "analysis_shadow_ref_key", "") or ""),
                        )
                        if rows_shadow:
                            shadow_results.insert_shadow_rows(conn, rows_shadow)
                    except Exception:
                        LOG.debug("industry shadow 回填记录失败（忽略）")
            else:
                skipped += 1
        conn.commit()
        remaining = conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles WHERE industry IS NULL OR industry = ''"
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
