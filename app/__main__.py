"""CLI entry: `python -m app analyze --limit 10`."""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import sys

from app import db
from app.backfill import BackfillUsageError, backfill_bodies
from app.backfill_industries import backfill_industries
from app.backfill_relevance import backfill_relevance
from app.backfill_value import backfill_values
from app.jobs import ANALYZE_LOCK
from app.llm import LLMPauseError
from app.pipeline import analyze_batch
from app.prune import prune
from app.settings import load_settings


def main() -> int:
    # Delegated CLIs keep their own full argparse surface (WP3).
    if len(sys.argv) > 1 and sys.argv[1] == "reconcile":
        from app.reconcile import main as reconcile_main

        return reconcile_main(sys.argv[2:])
    if len(sys.argv) > 1 and sys.argv[1] == "reconcile-health":
        from app.reconcile_health import main as reconcile_health_main

        return reconcile_health_main(sys.argv[2:])
    if len(sys.argv) > 1 and sys.argv[1] in ("freshness", "freshness-report"):
        from app.freshness import main as freshness_main

        return freshness_main(sys.argv[2:])
    if len(sys.argv) > 1 and sys.argv[1] in ("stage-worker", "worker"):
        from app.stage_worker import main as stage_worker_main

        return stage_worker_main(sys.argv[2:])
    parser = argparse.ArgumentParser(prog="news-insight")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_an = sub.add_parser("analyze", help="跑一批分析")
    p_an.add_argument("--limit", type=int, default=10)
    p_an.add_argument("--force", action="store_true")
    p_an.add_argument("--concurrency", type=int, default=None, help="并发分析线程数，默认取 ANALYZE_CONCURRENCY")

    p_pr = sub.add_parser("prune", help="删除超过保留期的分析结果")
    p_pr.add_argument("--days", type=int, default=None, help="保留天数，默认取 RETENTION_DAYS")
    p_pr.add_argument("--dry-run", action="store_true", help="只统计不删除")
    p_pr.add_argument("--vacuum", action="store_true", help="清理后执行 VACUUM 回收磁盘")


    p_bf = sub.add_parser("backfill-bodies", help="从新闻 API 补正文与正文 HTML（不调用 LLM，可重复运行）")
    p_bf.add_argument("--limit", type=int, default=500)
    p_bf.add_argument("--batch", type=int, default=50)

    p_bi = sub.add_parser("backfill-industries", help="为已分析文章补受控行业分类（可重复运行）")
    p_bi.add_argument("--limit", type=int, default=500)
    p_bi.add_argument("--workers", type=int, default=None)

    p_br = sub.add_parser("backfill-relevance", help="为已分析文章补语义相关性评分（可重复运行）")
    p_br.add_argument("--limit", type=int, default=500)
    p_br.add_argument("--workers", type=int, default=None)

    p_bv = sub.add_parser("backfill-value", help="为已分析文章计算价值分 v2（版本化，可重复运行）")
    p_bv.add_argument("--version", default="value-v2")
    p_bv.add_argument("--limit", type=int, default=50)
    p_bv.add_argument("--dry-run", action="store_true")
    p_bv.add_argument("--force", action="store_true")
    p_bv.add_argument("--sample", type=int, default=None, help="按分类×旧分档分层抽样的评测/试点数量")
    p_bv.add_argument("--workers", type=int, default=None)

    p_be = sub.add_parser("backfill-embeddings", help="为已分析文章补语义检索嵌入向量（有界可重试，可重复运行）")
    p_be.add_argument("--limit", type=int, default=500)
    p_be.add_argument("--batch", type=int, default=32)
    p_be.add_argument("--force", action="store_true")
    p_be.add_argument("--max-attempts", type=int, default=None, help="每篇重试上限，默认 EMBEDDING_RETRY_MAX_ATTEMPTS")
    p_be.add_argument("--retry-base-seconds", type=float, default=None)
    p_be.add_argument("--retry-max-seconds", type=float, default=None)
    p_be.add_argument("--dry-run", action="store_true", help="只统计 backlog/可补偿条数，不写向量")
    p_be.add_argument("--report", action="store_true", help="输出完整补偿报告 JSON（含 backlog/retryable/status）")

    p_eh = sub.add_parser("embedding-health", help="输出 embedding backlog/coverage health（只读统计）")
    p_eh.add_argument("--no-probe", action="store_true", help="不尝试加载本地嵌入模型探测可用性")
    p_eh.add_argument("--format", choices=("json",), default="json")

    sub.add_parser("download-models", help="下载本地嵌入/重排模型到 LOCAL_MODEL_CACHE（Docker build 用）")
    p_vm = sub.add_parser(
        "verify-models",
        help="按 MODEL_MANIFEST.json / 哈希配置校验本地模型权重（离线，fail-closed）",
    )
    p_vm.add_argument("--manifest", default="", help="清单路径；默认取 MODEL_MANIFEST_PATH 或 <LOCAL_MODEL_CACHE>/MODEL_MANIFEST.json")

    p_cr = sub.add_parser("cost-report", help="输出 LLM 成本/延迟报表（JSON，按日期/job/stage/engine/model 分组）")
    p_cr.add_argument("--days", type=int, default=7, help="统计最近 N 天（UTC），默认 7")
    p_cr.add_argument("--since", default=None, help="起始日期 YYYY-MM-DD（UTC），优先于 --days")
    p_cr.add_argument(
        "--group-by",
        default="date,stage,engine,model",
        help="分组字段，逗号分隔：date,job,stage,engine,model",
    )
    p_cr.add_argument("--job", default=None, help="只统计指定 job_id")

    sub.add_parser("init", help="初始化数据库")
    sub.add_parser("health", help="打印当前配置")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    settings = load_settings()

    if args.cmd == "init":
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        db.init_db(settings.db_path)
        print(json.dumps({"ok": True, "db": str(settings.db_path)}))
        return 0
    if args.cmd == "embedding-health":
        from app.backfill_embeddings import embedding_health

        result = embedding_health(settings, probe_model=not bool(args.no_probe))
        print(json.dumps(result, ensure_ascii=False))
        return 2 if result.get("database_available") is False else 0
    if args.cmd == "health":
        print(json.dumps({
            "llm_enabled": settings.llm_enabled,
            "llm_kill_switch": settings.llm_kill_switch,
            "news_source_mode": settings.news_source_mode,
            "news_base_url": settings.news_base_url,
            "db": str(settings.db_path),
            "retention_days": settings.retention_days,
            "value_score_active": settings.value_score_active,
        }, ensure_ascii=False))
        return 0
    if args.cmd == "cost-report":
        from app.telemetry import run_cost_report

        try:
            report = run_cost_report(
                settings,
                days=args.days,
                since=args.since,
                group_by=args.group_by,
                job=args.job,
            )
        except ValueError as exc:
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 2
        print(json.dumps(report, ensure_ascii=False))
        return 0
    if args.cmd == "backfill-bodies":
        try:
            result = backfill_bodies(settings, limit=args.limit, batch=args.batch)
        except (RuntimeError, BackfillUsageError) as exc:
            # demo 模式拒绝回填 / 参数不合法：都是使用问题，不是崩溃，别让用户看 traceback。
            # 只捕 BackfillUsageError：裸 ValueError 会把内部意外 bug 也静默成退出码 2。
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 2
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.cmd == "backfill-industries":
        result = backfill_industries(settings, limit=args.limit, workers=args.workers)
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.cmd == "backfill-relevance":
        result = backfill_relevance(settings, limit=args.limit, workers=args.workers)
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.cmd == "backfill-value":
        try:
            result = backfill_values(
                settings,
                limit=args.limit,
                version=args.version,
                dry_run=args.dry_run,
                force=args.force,
                sample=args.sample,
                workers=args.workers,
            )
        except ValueError as exc:
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 2
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if args.cmd == "backfill-embeddings":
        from app.backfill_embeddings import compensate_embeddings

        try:
            result = compensate_embeddings(
                settings,
                limit=args.limit,
                batch=args.batch,
                force=args.force,
                max_attempts=args.max_attempts,
                retry_base_seconds=args.retry_base_seconds,
                retry_max_seconds=args.retry_max_seconds,
                dry_run=bool(args.dry_run),
            )
        except (RuntimeError, ValueError, sqlite3.Error) as exc:
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 2
        if args.report:
            print(json.dumps(result, ensure_ascii=False))
            return 2 if result.get("status") == "unavailable" else 0
        if result.get("status") == "unavailable":
            if args.dry_run:
                print(json.dumps(result, ensure_ascii=False))
                return 2
            print(
                json.dumps(
                    {
                        "error": result.get("unavailable_reason") or "embedding_unavailable",
                        "status": "unavailable",
                        "unavailable_reason": result.get("unavailable_reason") or "embedding_unavailable",
                    },
                    ensure_ascii=False,
                ),
                file=sys.stderr,
            )
            return 2
        if result.get("status") == "dry_run":
            print(json.dumps(result, ensure_ascii=False))
            return 0
        print(
            json.dumps(
                {key: result[key] for key in ("embedded", "skipped", "failed", "remaining")},
                ensure_ascii=False,
            )
        )
        return 0
    if args.cmd == "download-models":
        from app.backfill_embeddings import download_models

        print(json.dumps(download_models(settings), ensure_ascii=False))
        return 0
    if args.cmd == "verify-models":
        from app import model_runtime

        manifest = args.manifest or getattr(settings, "model_manifest_path", "") or ""
        try:
            verification = model_runtime.verify_model_cache(
                settings.local_model_cache,
                manifest_path=manifest,
                embed_model=settings.local_embed_model,
                rerank_model=settings.local_rerank_model,
                rerank_enabled=settings.rerank_enabled,
                embed_sha256=settings.local_embed_sha256,
                rerank_sha256=settings.local_rerank_sha256,
                embed_revision=settings.local_embed_revision,
                rerank_revision=settings.local_rerank_revision,
                require_manifest=True,
            )
        except model_runtime.ModelIntegrityError as exc:
            print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
            return 1
        print(json.dumps({"ok": True, **verification}, ensure_ascii=False))
        return 0

    if args.cmd == "prune":
        result = prune(
            settings, days=args.days, dry_run=args.dry_run, do_vacuum=args.vacuum
        )
        print(json.dumps(result, ensure_ascii=False))
        return 0

    # Only the analyze command binds/acquires the global analysis lock; other
    # CLI commands (embedding-health/backfill/prune/init) must not mutate the
    # process-global lock binding.
    ANALYZE_LOCK.bind_data_dir(settings.data_dir)
    if not ANALYZE_LOCK.acquire(blocking=False):
        print(
            json.dumps({"error": "已有分析任务在运行，请稍后再试"}, ensure_ascii=False),
            file=sys.stderr,
        )
        return 2
    try:
        settings.data_dir.mkdir(parents=True, exist_ok=True)
        db.init_db(settings.db_path)
        # We hold ANALYZE_LOCK, so no other process is running a batch.  An API
        # worker started while a CLI held the lock skips stale-job recovery;
        # once the lock is ours, perform it here so interrupted jobs do not
        # linger as queued forever.
        conn = db.connect(settings.db_path)
        try:
            stale = db.mark_stale_jobs_failed(conn, data_dir=settings.data_dir)
            if stale:
                logging.getLogger("news_insight.main").warning(
                    "CLI 标记 %d 个中断的旧分析任务为 failed", stale
                )
        finally:
            conn.close()
        try:
            result = analyze_batch(
                settings, limit=args.limit, force=args.force, concurrency=args.concurrency
            )
        except LLMPauseError as exc:
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 2
    finally:
        ANALYZE_LOCK.release()
    # CLI 定时批处理也要执行保留期清理，否则只有 API/job 路径会删旧数据。
    try:
        prune(settings)
    except Exception:
        logging.getLogger("news_insight.main").exception("分析后清理过期数据失败")
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
