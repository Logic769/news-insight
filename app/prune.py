"""Retention: delete analysis results older than RETENTION_DAYS."""

from __future__ import annotations

import logging
import sqlite3
import time
from typing import Any

from app import db
from app.settings import Settings

LOG = logging.getLogger("news_insight.prune")


def prune(
    settings: Settings,
    *,
    days: int | None = None,
    dry_run: bool = False,
    do_vacuum: bool = False,
) -> dict:
    retention = settings.retention_days if days is None else days
    if retention <= 0:
        result: dict[str, Any] = {
            "skipped": True,
            "reason": "RETENTION_DAYS<=0，保留全部数据",
            "retention_days": retention,
        }
        shadow = _shadow_only_cleanup(settings, dry_run=dry_run)
        history = _search_history_cleanup(settings, dry_run=dry_run)
        deleted: dict = {}
        deleted.update(shadow.get("deleted") or {})
        deleted.update(history.get("deleted") or {})
        result["deleted"] = deleted
        result.update({k: v for k, v in shadow.items() if k != "deleted"})
        result.update({k: v for k, v in history.items() if k != "deleted"})
        # WP9: 幂等键 TTL 清理与业务保留期解耦；RETENTION_DAYS<=0 也要清过期键。
        result.update(_idempotency_cleanup(settings, dry_run=dry_run))
        # WP10: shadow 文件保留期独立于文章保留期，也要独立清理。
        result.update(_extraction_shadow_cleanup(settings, dry_run=dry_run))
        return result
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    if dry_run:
        # 预览只读统计，不跑 init_db：init_db 会做补列、清空旧归一列、重建索引等
        # 迁移写入，运维只查看「将删除多少数据」不应顺带切换共享库的检索投影。
        result = _dry_run(settings, retention)
        result.update(_extraction_shadow_cleanup(settings, dry_run=True))
        return result
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        try:
            result = db.prune_old_data(
                conn,
                retention_days=retention,
                dry_run=dry_run,
                shadow_retention_days=settings.analysis_shadow_retention_days,
                worker_heartbeat_retention_days=settings.stage_worker_heartbeat_retention_days,
                seq_state_retention_days=settings.ingest_seq_state_retention_days,
                search_history_retention_days=settings.user_search_history_retention_days,
            )
        except sqlite3.OperationalError as exc:
            # 只读部署下清理整个跑不了，这不是错误而是部署形态的既定差异：把
            # ERROR + traceback 降成 DEBUG + 一句结论，避免每次启动都刷一屏
            # 「看起来坏了」的日志，真出问题（磁盘满、schema 缺列）仍按 ERROR 抛。
            if db.is_readonly_error(exc):
                LOG.debug("数据库只读，跳过保留期清理：%s", exc)
                return {
                    "skipped": True,
                    "reason": "数据库只读，跳过清理",
                    "retention_days": retention,
                }
            raise
        # WP7: bound cache events/expired entries with the same maintenance run.
        try:
            from app import stage_cache

            cache_pruned = stage_cache.prune_stage_cache(
                conn, settings=settings, commit=True
            )
            result["cache_pruned"] = cache_pruned
        except Exception:
            LOG.debug("WP7 stage cache prune 失败（忽略）", exc_info=False)
        # WP3: bound expired concurrency leases / budget reservations / circuit outcomes.
        try:
            now_epoch = time.time()
            conn.execute("DELETE FROM concurrency_leases WHERE expires_at <= ?", (now_epoch,))
            conn.execute(
                "UPDATE llm_budget_reservations SET status='expired', settled_at=?"
                " WHERE status='reserved' AND expires_at <= ?",
                (db._now_utc(), now_epoch),
            )
            conn.execute(
                "DELETE FROM llm_circuit_outcomes WHERE ts < ?",
                (now_epoch - 7 * 24 * 3600,),
            )
            conn.commit()
        except sqlite3.Error:
            LOG.debug("WP3 resilience 过期行清理失败（忽略）", exc_info=False)
        # WP10: heartbeat/seq/history cleanup is part of prune_old_data so the
        # dry-run preview reports the same counts. Keep the legacy top-level
        # key for callers/operators that watched the old maintenance summary.
        result["worker_heartbeats_pruned"] = int(
            (result.get("deleted") or {}).get("stage_worker_heartbeats", 0)
        )
        # WP9: 清理过期的 Idempotency-Key 记录（不参与业务保留期，按 expires_at）。
        try:
            from app import idempotency

            result["idempotency_keys_pruned"] = idempotency.cleanup_expired(conn)
            conn.commit()
        except sqlite3.Error:
            LOG.debug("过期幂等键清理失败（忽略）", exc_info=False)
        result.update(_extraction_shadow_cleanup(settings, dry_run=False))
        if do_vacuum and not dry_run:
            db.vacuum(conn)
            result["vacuumed"] = True
        LOG.info(
            "清理完成 retention_days=%s dry_run=%s deleted=%s",
            retention,
            dry_run,
            result.get("deleted"),
        )
        return result
    finally:
        conn.close()


_DRY_RUN_TABLES = (
    "notification_reads",
    "article_tags",
    "extractions",
    "article_checklists",
    "favorites",
    "browse_history",
    "notifications",
    "analyzed_articles",
    "runs",
    "analysis_jobs",
    "llm_attempts",
    "llm_stage_events",
    "analysis_article_inputs",
    "analysis_stage_runs",
    "analysis_stage_results",
    "ingest_events",
    "analysis_runs",
    "operation_logs",
    "sessions",
    "analysis_shadow_results",
    "embedding_backfill_state",
    "stage_worker_heartbeats",
    "ingest_article_seq_state",
    "user_search_history",
)


def _dry_run(settings: Settings, retention: int) -> dict:
    """只读预览：以 mode=ro 打开现有库，不创建、不迁移、不写入任何字节。"""
    if not settings.db_path.exists():
        return {
            "cutoff": db._retention_cutoff(retention),
            "retention_days": retention,
            "dry_run": True,
            "deleted": {name: 0 for name in _DRY_RUN_TABLES},
            "idempotency_keys_pruned": 0,
            "worker_heartbeats_pruned": 0,
        }
    target = settings.db_path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(target, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        existing_tables = {
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        missing = [name for name in _DRY_RUN_TABLES if name not in existing_tables]
        if missing:
            # 旧版本创建的库还没跑过 init_db：预览不能迁移（会写库），也不能像
            # 旧实现那样直接查不存在的表抛 no such table，明确提示先初始化。
            return {
                "skipped": True,
                "reason": f"数据库尚未初始化（缺少表 {', '.join(missing)}），请先运行 init",
                "retention_days": retention,
                "missing_tables": missing,
                "idempotency_keys_pruned": 0,
            }
        result = db.prune_old_data(
            conn,
            retention_days=retention,
            dry_run=True,
            shadow_retention_days=settings.analysis_shadow_retention_days,
            worker_heartbeat_retention_days=settings.stage_worker_heartbeat_retention_days,
            seq_state_retention_days=settings.ingest_seq_state_retention_days,
            search_history_retention_days=settings.user_search_history_retention_days,
        )
    except sqlite3.OperationalError as exc:
        if db.is_readonly_error(exc):
            return {
                "skipped": True,
                "reason": "数据库只读，跳过清理",
                "retention_days": retention,
                "idempotency_keys_pruned": 0,
            }
        raise
    finally:
        conn.close()
    result.update(_idempotency_cleanup(settings, dry_run=True))
    result["worker_heartbeats_pruned"] = int(
        (result.get("deleted") or {}).get("stage_worker_heartbeats", 0)
    )
    LOG.info(
        "清理完成 retention_days=%s dry_run=%s deleted=%s",
        retention,
        True,
        result.get("deleted"),
    )
    return result


def _search_history_cleanup(settings: Settings, *, dry_run: bool) -> dict:
    """Global 180d search-history cleanup for silent users (RETENTION_DAYS<=0 path)."""
    out: dict = {"deleted": {"user_search_history": 0}}
    try:
        if not settings.db_path.exists():
            return out
        retention = max(1, int(settings.user_search_history_retention_days))
        if dry_run:
            target = settings.db_path.resolve().as_uri() + "?mode=ro"
            conn = sqlite3.connect(target, uri=True)
            try:
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='user_search_history'"
                ).fetchone()
                count = (
                    db.prune_user_search_history(
                        conn, retention_days=retention, dry_run=True
                    )
                    if exists
                    else 0
                )
            finally:
                conn.close()
            out["deleted"]["user_search_history"] = count
            return out
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        try:
            count = db.prune_user_search_history(conn, retention_days=retention, dry_run=False)
            conn.commit()
            out["deleted"]["user_search_history"] = count
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        if db.is_readonly_error(exc):
            out["search_history_cleanup"] = "database_readonly_skipped"
        else:
            LOG.debug("搜索历史清理失败（忽略）: %s", type(exc).__name__)
    except sqlite3.Error:
        LOG.debug("搜索历史清理失败（忽略）", exc_info=False)
    return out


def _extraction_shadow_cleanup(settings: Settings, *, dry_run: bool) -> dict:
    """Bound extraction_shadow JSONL files independently of article retention."""
    try:
        from app import extraction_shadow

        return {
            "extraction_shadow_files_pruned": int(
                extraction_shadow.prune_shadow_files(settings, dry_run=dry_run)
            )
        }
    except Exception:
        LOG.debug("extraction shadow 文件清理失败（忽略）", exc_info=False)
        return {"extraction_shadow_files_pruned": 0}


def _shadow_only_cleanup(settings: Settings, *, dry_run: bool) -> dict:
    """Shadow retention is independent of article retention (even when days<=0)."""
    out: dict = {
        "shadow_retention_days": settings.analysis_shadow_retention_days,
        "shadow_cleanup": "independent_of_article_retention",
        "deleted": {"analysis_shadow_results": 0},
    }
    try:
        if not settings.db_path.exists():
            return out
        if dry_run:
            target = settings.db_path.resolve().as_uri() + "?mode=ro"
            conn = sqlite3.connect(target, uri=True)
            conn.row_factory = sqlite3.Row
            try:
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='analysis_shadow_results'"
                ).fetchone()
                count = (
                    db.prune_analysis_shadow(
                        conn,
                        shadow_retention_days=settings.analysis_shadow_retention_days,
                        dry_run=True,
                        commit=False,
                    )
                    if exists
                    else 0
                )
            finally:
                conn.close()
            out["deleted"]["analysis_shadow_results"] = count
            return out
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        try:
            out["deleted"]["analysis_shadow_results"] = db.prune_analysis_shadow(
                conn,
                shadow_retention_days=settings.analysis_shadow_retention_days,
                dry_run=False,
                commit=True,
            )
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        if db.is_readonly_error(exc):
            out["shadow_cleanup"] = "database_readonly_skipped"
        else:
            LOG.debug("shadow 独立清理失败（忽略）: %s", type(exc).__name__)
    return out


def _idempotency_cleanup(settings: Settings, *, dry_run: bool) -> dict:
    """清理过期 Idempotency-Key；与 RETENTION_DAYS 无关（TTL 独立）。

    dry_run 只读统计将清理行数，不写库；表不存在（旧库/尚未初始化）视为 0。
    """
    out: dict = {"idempotency_keys_pruned": 0}
    try:
        if not settings.db_path.exists():
            return out
        if dry_run:
            target = settings.db_path.resolve().as_uri() + "?mode=ro"
            conn = sqlite3.connect(target, uri=True)
            try:
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='idempotency_keys'"
                ).fetchone()
                if exists is None:
                    return out
                from app import idempotency

                now_iso = idempotency._now_iso()
                out["idempotency_keys_pruned"] = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM idempotency_keys WHERE expires_at <= ?",
                        (now_iso,),
                    ).fetchone()[0]
                )
            finally:
                conn.close()
            return out
        conn = db.connect(settings.db_path)
        try:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='idempotency_keys'"
            ).fetchone()
            if exists is None:
                return out
            from app import idempotency

            out["idempotency_keys_pruned"] = idempotency.cleanup_expired(conn)
            conn.commit()
            return out
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        if db.is_readonly_error(exc):
            out["idempotency_cleanup"] = "database_readonly_skipped"
            return out
        LOG.debug("幂等键清理失败（忽略）: %s", type(exc).__name__)
        return out
    except sqlite3.Error:
        LOG.debug("幂等键清理失败（忽略）", exc_info=False)
        return out
