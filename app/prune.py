"""Retention: delete analysis results older than RETENTION_DAYS."""

from __future__ import annotations

import logging
import sqlite3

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
        return {
            "skipped": True,
            "reason": "RETENTION_DAYS<=0，保留全部数据",
            "retention_days": retention,
        }
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    if dry_run:
        # 预览只读统计，不跑 init_db：init_db 会做补列、清空旧归一列、重建索引等
        # 迁移写入，运维只查看「将删除多少数据」不应顺带切换共享库的检索投影。
        return _dry_run(settings, retention)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        try:
            result = db.prune_old_data(conn, retention_days=retention, dry_run=dry_run)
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
)


def _dry_run(settings: Settings, retention: int) -> dict:
    """只读预览：以 mode=ro 打开现有库，不创建、不迁移、不写入任何字节。"""
    if not settings.db_path.exists():
        return {
            "cutoff": db._retention_cutoff(retention),
            "retention_days": retention,
            "dry_run": True,
            "deleted": {name: 0 for name in _DRY_RUN_TABLES},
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
            }
        result = db.prune_old_data(conn, retention_days=retention, dry_run=True)
    except sqlite3.OperationalError as exc:
        if db.is_readonly_error(exc):
            return {
                "skipped": True,
                "reason": "数据库只读，跳过清理",
                "retention_days": retention,
            }
        raise
    finally:
        conn.close()
    LOG.info(
        "清理完成 retention_days=%s dry_run=%s deleted=%s",
        retention,
        True,
        result.get("deleted"),
    )
    return result
