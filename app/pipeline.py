"""Orchestration: pull -> tag -> extract -> persist."""

from __future__ import annotations

import logging
import sqlite3
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from dataclasses import dataclass, field
from typing import Any

from app import checklist_service, db
from app.extraction import extract_article, load_schemas
from app.llm import LLMClient
from app.news_client import NewsClient, UpstreamError
from app.relevance import score_relevance
from app.settings import Settings
from app.tagging import (
    FALLBACK_CATEGORY,
    classify_article,
    classify_industry,
    load_categories,
    load_industries,
    load_vocab,
    tag_article,
    tag_with_rules,
    tags_for_category,
    tags_for_unclassified,
)

LOG = logging.getLogger("news_insight.pipeline")


@dataclass
class _ChecklistRegen:
    """A skipped article whose derived checklist is missing and can be rebuilt."""

    article: Any
    source: checklist_service.ChecklistInput


def _checklist_regen_source(conn, art) -> _ChecklistRegen | None:
    """Read what a missing checklist needs, on the main thread (SQLite owner)."""
    # The common case is an already-analysed article that still has its checklist:
    # check that cheaply first, otherwise every skipped row pays for a full get_article.
    if db.get_checklist(conn, art.id) is not None:
        return None
    detail = db.get_article(conn, art.id)
    if not detail:
        return None
    source = checklist_service.checklist_input_from_detail(detail)
    if source is None:
        return None
    return _ChecklistRegen(article=art, source=source)


def _build_missing_checklist(settings: Settings, llm: LLMClient, regen: _ChecklistRegen):
    """LLM-only worker body; persistence stays on the main thread."""
    return regen.article.id, checklist_service.build_for_input(settings, regen.source, llm=llm)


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
    hits: list = field(default_factory=list)
    results: list = field(default_factory=list)
    checklist: tuple[str, list] | None = None
    error: str | None = None


def _analyze_one(
    settings: Settings, llm: LLMClient, tags, schemas, art, categories=(), industries=()
) -> _AnalysisResult:
    """Run all LLM calls for one article. Must not touch SQLite: workers are stateless.

    两级：先给文章定唯一大类，再（且只在该类允许的标签里）打关键词标签。
    'other' 这类没有下游标签的大类直接跳过第二级，省一次模型调用。
    """
    result = _AnalysisResult(article=art)
    try:
        if industries:
            industry_hit = classify_industry(settings, llm, industries, art.title, art.body)
            result.industry = industry_hit.industry_id
            result.industry_confidence = industry_hit.confidence if industry_hit.industry_id else None
            result.industry_engine = industry_hit.engine
        scope = list(tags)
        score_category = ""
        score_confidence: float | None = None
        if categories:
            hit = classify_article(settings, llm, categories, art.title, art.body)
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
        relevance_hit = score_relevance(
            settings,
            llm,
            title=art.title,
            body=art.body or "",
            category=score_category,
            category_confidence=score_confidence,
        )
        result.relevance_score = relevance_hit.score
        result.relevance_engine = relevance_hit.engine
        result.relevance_reason = relevance_hit.reason
        if categories:
            if hit.category_id == FALLBACK_CATEGORY:
                # 兜底类不做语义打标（省一次模型调用），只用规则引擎保住行业维度标签
                result.hits = tag_with_rules(
                    tags_for_unclassified(tags),
                    art.title,
                    art.body,
                    max_tags=settings.max_tags_per_article,
                    body_chars=settings.tag_body_chars,
                )
                result.tag_engine = "rules" if result.hits else ""
                return result
            if not scope:
                # 类内白名单为空：明确记为未打标，而不是遗留上一次的引擎值
                LOG.warning("大类 %r 的标签白名单为空，跳过二级打标", hit.category_id)
                result.tag_engine = ""
                return result
        hits, tag_engine = tag_article(settings, llm, scope, art.title, art.body)
        result.hits = hits
        result.tag_engine = tag_engine
        results = extract_article(
            settings,
            llm,
            schemas,
            hits,
            art.title,
            art.body,
            published_at_utc=art.published_at_utc,
            published_at=art.published_at,
            category=result.category,
        )
        result.results = results
        app_result = next(
            (r for r in results if r.schema_id == "project_application" and r.fields),
            None,
        )
        if app_result is not None:
            try:
                fields, raw_texts, verified = checklist_service.field_payload(app_result.fields)
                checklist = checklist_service.build_for_input(
                    settings,
                    checklist_service.ChecklistInput(
                        article_id=art.id,
                        title=art.title,
                        body=art.body,
                        fields=fields,
                        raw_texts=raw_texts,
                        verified=verified,
                    ),
                    llm=llm,
                )
                result.checklist = (checklist.engine, checklist_service.items_payload(checklist))
            except Exception:  # 清单失败不能把整篇标记为错误
                LOG.exception("生成申报清单失败 %s", art.id)
    except Exception as exc:  # one bad article must not sink the batch
        result.error = str(exc) or exc.__class__.__name__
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
        body=art.body or None,
        body_html=art.body_html or None,
        commit=False,
    )
    if result.checklist is not None:
        engine, items = result.checklist
        try:
            db.save_checklist(conn, article_id=art.id, engine=engine, items=items, commit=False)
        except Exception:  # 清单是派生视图，失败不影响已抽取事实
            LOG.exception("保存申报清单失败 %s", art.id)
    elif not _is_project_application(result):
        # 只有本次分类/打标也确认不再命中时才作废旧清单，避免抽取抖动误删
        try:
            if db.get_checklist(conn, art.id) is not None:
                db.delete_checklist(conn, art.id, commit=False)
        except Exception:
            LOG.exception("删除旧清单失败 %s", art.id)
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
        except Exception:  # 通知失败不影响分析事实
            LOG.exception("保存站内通知失败 %s", art.id)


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

    _, tags = load_vocab(settings.vocab_dir)
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    schemas = load_schemas(settings.vocab_dir / "schemas")
    llm = LLMClient(settings)
    client = NewsClient(settings)

    # 幂等建表：API 走 lifespan 已建过，但 CLI/库调用不应依赖调用方先初始化
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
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
            db.record_run_finish(conn, run_id, scanned=0, analyzed=0, skipped=0, errors=1, detail=str(exc))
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
            note = f"上游不可用，已回退演示数据: {client.fallback_reason}"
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
        regen_pending: list[_ChecklistRegen] = []
        for art in articles:
            if not art.id or not art.title:
                skipped += 1
                continue
            if art.id in analyzed_set:
                # 已分析但缺清单（上次生成失败）时补生成，否则清单会永久缺失
                regen = _checklist_regen_source(conn, art)
                if regen is not None:
                    regen_pending.append(regen)
                skipped += 1
                continue
            current = hydrated_by_id.get(art.id, art)
            if not current.body_ok or not current.body.strip():
                # 只拿标题打标会把「确无截止日」永久定档：宁可这次不入库，让下次自然重试
                errors += 1
                error_notes.append(f"{art.id}: 正文缺失，待重试")
                LOG.warning("正文缺失，跳过分析（不入库，下次重试） %s", art.id)
                continue
            if stored_categories.get(current.id):
                current.stored_category = stored_categories[current.id]
            pending.append(current)

        if regen_pending:
            # 历史文章缺清单不应串行阻塞整批：与正常分析共用同一并发池的容量。
            regen_workers = max(1, min(workers, len(regen_pending)))
            LOG.info("补生成缺失清单 %d 篇，并发=%d", len(regen_pending), regen_workers)
            built = []
            if regen_workers == 1 or len(regen_pending) == 1:
                for item in regen_pending:
                    try:
                        built.append(_build_missing_checklist(settings, llm, item))
                    except Exception:
                        LOG.exception("补生成清单失败 %s", item.article.id)
            else:
                with ThreadPoolExecutor(max_workers=regen_workers) as regen_executor:
                    futures = {
                        regen_executor.submit(_build_missing_checklist, settings, llm, item): item
                        for item in regen_pending
                    }
                    for future in as_completed(futures):
                        item = futures[future]
                        try:
                            built.append(future.result())
                        except Exception:
                            LOG.exception("补生成清单失败 %s", item.article.id)
            for article_id, checklist in built:
                try:
                    db.save_checklist(
                        conn,
                        article_id=article_id,
                        engine=checklist.engine,
                        items=checklist_service.items_payload(checklist),
                        commit=False,
                    )
                    LOG.info("补生成缺失清单 %s", article_id)
                except Exception:  # 补生成失败不影响本次 skip 语义
                    LOG.exception("保存补生成清单失败 %s", article_id)
            conn.commit()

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
                error_notes.append(f"{result.article.id}: {result.error}")
                LOG.error("分析文章失败 %s: %s", result.article.id, result.error)
            else:
                try:
                    _persist_result(conn, result)
                    analyzed += 1
                    uncommitted += 1
                except Exception as exc:  # savepoint rolls back this article only
                    errors += 1
                    error_notes.append(f"{result.article.id}: 落库失败: {exc}")
                    LOG.exception("落库失败 %s", result.article.id)
            if uncommitted >= settings.analyze_write_batch:
                _commit_progress()
            if done % 100 == 0:
                LOG.info("分析进度 %d/%d（成功 %d，失败 %d）", done, len(pending), analyzed, errors)

        try:
            if workers == 1 or len(pending) <= 1:
                for art in pending:
                    # Serial path: commit any previous writes before the next LLM
                    # call; otherwise one transaction would span the whole batch.
                    _commit_progress()
                    _consume_result(_analyze_one(settings, llm, tags, schemas, art, categories, industries))
            else:
                executor = ThreadPoolExecutor(max_workers=min(workers, len(pending)))
                analyze_futures = [
                    executor.submit(_analyze_one, settings, llm, tags, schemas, art, categories, industries)
                    for art in pending
                ]
                remaining = set(analyze_futures)
                while remaining:
                    done_set, remaining = wait(remaining, timeout=0, return_when=FIRST_COMPLETED)
                    if not done_set:
                        # About to block on slow LLM futures: never hold the write
                        # transaction (SQLite's single write lock) while waiting.
                        _commit_progress()
                        done_set, remaining = wait(remaining, return_when=FIRST_COMPLETED)
                    for future in done_set:
                        _consume_result(future.result())
        finally:
            if executor is not None:
                executor.shutdown(wait=True)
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
        # 语义检索：提交后给缺向量/过期的已分析文章补嵌入（best-effort，失败只记日志）。
        try:
            from app import model_runtime as _model_runtime_mod
            from app.backfill_embeddings import embed_missing

            embed_missing(
                settings,
                runtime=runtime if runtime is not None else _model_runtime_mod.get_active_runtime(),
            )
        except Exception:
            LOG.exception("分析完成后补嵌入失败（不影响分析结果）")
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
                    detail=f"{type(exc).__name__}: {exc}",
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
